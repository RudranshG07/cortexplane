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

	g := &gateway{client: client, machines: map[string]*machine{}}
	server.Handler = http.HandlerFunc(g.heartbeat)
	log.Printf("agents: http://127.0.0.1:%s/v1, nodes: %s", *port, *listen)
	log.Fatal(server.ListenAndServeTLS("", ""))
}

type gateway struct {
	client   *http.Client
	mu       sync.Mutex
	machines map[string]*machine
}

type machine struct {
	report
	addr    string
	queue   time.Duration
	silence *time.Timer
	ctx     context.Context
	cancel  context.CancelFunc
}

type chat struct {
	current *machine
	files   map[*machine]state
	answer  int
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
