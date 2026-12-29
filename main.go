package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

func main() {
	hostname, _ := os.Hostname()
	listen := flag.String("listen", ":7070", "address for the other machines")
	port := flag.String("port", "8080", "local port for agents, or for llama-server on a node")
	join := flag.String("join", "", "gateway to join as a node, like 192.168.1.10:7070")
	name := flag.String("name", hostname, "name of this node")
	model := flag.String("model", "", "model file, the same on every node")
	flag.Parse()

	config, client, err := secure(os.Getenv("CORTEXPLANE_SECRET"))
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: *listen, TLSConfig: config, ErrorLog: log.New(io.Discard, "", 0)}
	if *join != "" {
		log.Fatal(runNode(server, client, *join, *name, *model, *port, flag.Args()))
	}

	g := &gateway{client: client, machines: map[string]*machine{}, speeds: map[link]float64{}}
	server.Handler = http.HandlerFunc(g.heartbeat)
	go func() { log.Fatal(server.ListenAndServeTLS("", "")) }()
	log.Printf("agents: http://127.0.0.1:%s/v1, nodes: %s", *port, *listen)
	log.Fatal(http.ListenAndServe("127.0.0.1:"+*port, g))
}

type gateway struct {
	client   *http.Client
	mu       sync.Mutex
	machines map[string]*machine
	speeds   map[link]float64
	chats    []*chat // quietest first
}

type link struct{ from, to *machine }

type machine struct {
	report
	addr    string
	queue   time.Duration
	silence *time.Timer
	ctx     context.Context
	cancel  context.CancelFunc
}

type chat struct {
	id, key               string
	busy                  bool
	current               *machine
	files                 map[*machine]state
	tokens, bytes, answer int
}

type chatRequest struct {
	Messages []json.RawMessage
	Tools    json.RawMessage
	Stream   bool
}

func (g *gateway) heartbeat(w http.ResponseWriter, r *http.Request) {
	var about report
	json.NewDecoder(r.Body).Decode(&about)
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	_, port, _ := net.SplitHostPort(about.Listen)
	addr := net.JoinHostPort(host, port)
	g.mu.Lock()
	defer g.mu.Unlock()
	m := g.machines[addr]
	if m == nil {
		log.Printf("%s joined, reads %.0f and writes %.0f tokens/s", about.Name, about.Read, about.Write)
		m = &machine{addr: addr}
		m.ctx, m.cancel = context.WithCancel(context.Background())
		m.silence = time.AfterFunc(time.Minute, func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.drop(m, "it went silent")
		})
		g.machines[addr] = m
	}
	m.report = about
	m.silence.Reset(3 * time.Second)
	fmt.Fprint(w, "{}")
}

func (g *gateway) drop(m *machine, why string) {
	if g.machines[m.addr] == m {
		log.Printf("*** lost %s: %s", m.Name, why)
		delete(g.machines, m.addr)
		m.cancel()
	}
}

func (g *gateway) pickMachine(c *chat, prompt int) (*machine, time.Duration) {
	var best *machine
	var bestWork, bestTotal time.Duration
	for _, m := range g.machines {
		unread := prompt - min(c.files[m].Tokens, prompt-1)
		seconds := float64(unread)/m.Read + float64(c.answer)/m.Write
		work := time.Duration(seconds * float64(time.Second))
		total := m.queue + work
		if m == c.current {
			total = total * 4 / 5 // dont hop for less than 20%
		}
		if best == nil || total < bestTotal {
			best, bestWork, bestTotal = m, work, total
		}
	}
	return best, bestWork
}

func (g *gateway) findChat(in chatRequest) (*chat, string) {
	var found *chat
	var key string
	hash := sha256.New()
	hash.Write(in.Tools)
	for _, message := range in.Messages {
		hash.Write(message)
		key = string(hash.Sum(nil))
		for _, c := range g.chats {
			if c.key == key && !c.busy {
				found = c
			}
		}
	}
	if found == nil {
		found = g.newChat()
	}
	return found, key
}

func (g *gateway) newChat() *chat {
	c := &chat{id: fmt.Sprint("chat-", len(g.chats)+1), answer: 200, files: map[*machine]state{}}
	quiet := slices.IndexFunc(g.chats, func(old *chat) bool { return !old.busy })
	if len(g.chats) >= 50 && quiet >= 0 {
		c.id = g.chats[quiet].id
		g.chats = slices.Delete(g.chats, quiet, quiet+1)
	}
	g.chats = append(g.chats, c)
	return c
}

func (g *gateway) release(c *chat) {
	c.busy = false
	i := slices.Index(g.chats, c)
	g.chats = append(slices.Delete(g.chats, i, i+1), c)
}

func (g *gateway) run(ctx context.Context, body []byte, in chatRequest) (reply, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	c, key := g.findChat(in)
	c.busy = true
	defer g.release(c)

	prompt := c.tokens + max(1, (len(body)-c.bytes)*2/7)
	for try := 0; try < 3 && len(g.machines) > 0; try++ {
		m, work := g.pickMachine(c, prompt)
		start := time.Now()
		out, err := g.send(ctx, m, c, body, work)
		if err != nil && ctx.Err() == nil {
			g.drop(m, err.Error())
			continue
		}
		if out.State.SHA256 == "" { // not saved, keep the old files
			return out, err
		}
		log.Printf("%s: %s on %s took %.1fs, guessed %.1fs, read %d of %d tokens", c.id, out.Action, m.Name,
			time.Since(start).Seconds(), work.Seconds(), out.Read, out.Read+out.Cached)
		c.key, c.current = key, m
		c.files[m] = out.State
		c.bytes, c.tokens = len(body), out.State.Tokens
		c.answer = c.tokens - out.Cached - out.Read
		for _, other := range g.machines {
			if g.worthCopying(m, other) {
				go g.copy(c, m, other, out.State)
			}
		}
		return out, nil
	}
	return reply{Status: http.StatusServiceUnavailable}, errors.New("no machine could run this")
}

func (g *gateway) send(ctx context.Context, m *machine, c *chat, body []byte, work time.Duration) (reply, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	context.AfterFunc(m.ctx, cancel)
	step := request{Body: body, State: c.files[m]}
	step.State.Chat = c.id
	out := reply{Status: http.StatusServiceUnavailable}
	m.queue += work
	g.mu.Unlock() // the caller locked it
	err := call(ctx, g.client, "https://"+m.addr+"/run", "", step, &out)
	g.mu.Lock()
	m.queue -= work
	return out, err
}

func (g *gateway) worthCopying(from, to *machine) bool {
	speed, known := g.speeds[link{from, to}]
	breakEven := to.Read * from.TokenSize
	return from != to && from.Group == to.Group && (!known || speed > breakEven)
}

func (g *gateway) copy(c *chat, from, to *machine, file state) {
	start := time.Now()
	err := call(to.ctx, g.client, "https://"+to.addr+"/copy", "", request{State: file, From: from.addr}, new(state))
	took := time.Since(start).Seconds()
	g.mu.Lock()
	defer g.mu.Unlock()
	if err != nil {
		log.Printf("no copy from %s to %s: %v", from.Name, to.Name, err)
		return
	}
	speed := float64(file.Tokens) * from.TokenSize / took
	g.speeds[link{from, to}] = speed
	c.files[to] = file
	log.Printf("%s: copied from %s to %s at %.0f MB/s", c.id, from.Name, to.Name, speed/1e6)
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var in chatRequest
	body, _ := io.ReadAll(r.Body)
	json.Unmarshal(body, &in)
	fromBrowser := r.Header.Get("Origin") != ""
	out, err := reply{Status: http.StatusBadRequest}, errors.New("expected a chat request")
	if len(in.Messages) > 0 && !fromBrowser {
		out, err = g.run(r.Context(), body, in)
	}
	if err != nil {
		out.Body, _ = json.Marshal(map[string]any{"error": map[string]string{"message": err.Error()}})
	}
	w.Header().Set("Content-Type", "application/json")
	if in.Stream && out.Status == http.StatusOK {
		w.Header().Set("Content-Type", "text/event-stream")
		out.Body = toStream(out.Body)
	}
	w.WriteHeader(out.Status)
	w.Write(out.Body)
}

func toStream(body []byte) []byte {
	var answer map[string]any
	json.Unmarshal(body, &answer)
	answer["object"] = "chat.completion.chunk"
	for _, item := range answer["choices"].([]any) {
		choice := item.(map[string]any)
		message := choice["message"].(map[string]any)
		calls, _ := message["tool_calls"].([]any)
		for i, call := range calls {
			call.(map[string]any)["index"] = i
		}
		choice["delta"] = message
	}
	chunk, _ := json.Marshal(answer)
	return fmt.Appendf(nil, "data: %s\n\ndata: [DONE]\n\n", chunk)
}

func secure(secret string) (*tls.Config, *http.Client, error) {
	if len(secret) < 32 {
		return nil, nil, errors.New("set CORTEXPLANE_SECRET first, openssl rand -hex 32 makes a good one")
	}
	seed := sha256.Sum256([]byte(secret))
	key := ed25519.NewKeyFromSeed(seed[:])
	expires := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"cortexplane"}, NotAfter: expires}
	der, _ := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	trusted := x509.NewCertPool()
	trusted.AddCert(cert)
	config := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ServerName:   "cortexplane", RootCAs: trusted,
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: trusted,
	}
	return config, &http.Client{Transport: &http.Transport{TLSClientConfig: config.Clone()}}, nil
}

func post(ctx context.Context, client *http.Client, url, key string, in any) (*http.Response, error) {
	body, _ := json.Marshal(in)
	req, err := http.NewRequestWithContext(ctx, "POST", url, strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	return client.Do(req)
}

func call(ctx context.Context, client *http.Client, url, key string, in, out any) error {
	resp, err := post(ctx, client, url, key, in)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s: %s", resp.Status, message)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
