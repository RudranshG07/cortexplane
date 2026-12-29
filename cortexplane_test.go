package main

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPickMachine(t *testing.T) {
	fast := &machine{report: report{Name: "fast", Read: 850, Write: 85}}
	slow := &machine{report: report{Name: "slow", Read: 75, Write: 50}}
	g := &gateway{machines: map[string]*machine{"fast": fast, "slow": slow}}
	c := &chat{answer: 50, current: slow, files: map[*machine]state{slow: {Tokens: 4000}}}
	check := func(queue time.Duration, want *machine) {
		slow.queue = queue
		if got, _ := g.pickMachine(c, 4020); got != want {
			t.Errorf("queue %v: picked %s, want %s", queue, got.Name, want.Name)
		}
	}
	check(0, slow)
	check(4500*time.Millisecond, slow)
	check(7*time.Second, fast)
}

func TestWorthCopying(t *testing.T) {
	from := &machine{report: report{TokenSize: 28.7e3}}
	slow := &machine{report: report{Read: 75}}
	fast := &machine{report: report{Read: 850}}
	g := &gateway{speeds: map[link]float64{{from, slow}: 2.5e6, {from, fast}: 2.5e6}}
	if !g.worthCopying(from, slow) || g.worthCopying(from, fast) {
		t.Error("over the internet, only the slow machine should get a copy")
	}
}

type fakeLlama struct {
	dir            string
	held           int
	dead, diskFull atomic.Bool
}

func (f *fakeLlama) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var in struct{ Filename string }
	json.Unmarshal(body, &in)
	file, reply := filepath.Join(f.dir, in.Filename), "{}"
	switch r.URL.Query().Get("action") {
	case "save":
		if f.diskFull.Load() {
			f.held = 4
			w.WriteHeader(http.StatusInternalServerError)
		}
		os.WriteFile(file, make([]byte, f.held), 0o600)
	case "restore":
		saved, _ := os.ReadFile(file)
		f.held = len(saved)
	default:
		if f.dead.Load() {
			panic(http.ErrAbortHandler)
		}
		cached := min(f.held, len(body)-1)
		read := len(body) - cached
		f.held = len(body) + 2
		reply = fmt.Sprintf(`{"choices":[{"message":{"content":"ok"}}],"timings":{"cache_n":%d,
			"prompt_n":%d,"prompt_ms":%d,"predicted_n":2,"predicted_ms":2}}`, cached, read, read)
	}
	fmt.Fprint(w, reply)
}

func TestMachineDies(t *testing.T) {
	config, client, _ := secure(strings.Repeat("s", 32))
	g := &gateway{client: client, machines: map[string]*machine{}, speeds: map[link]float64{}}
	join := func(name string) (*node, *fakeLlama) {
		llama := &fakeLlama{dir: t.TempDir()}
		n := &node{llama: httptest.NewServer(llama).URL, dir: llama.dir, client: client}
		listener, _ := net.Listen("tcp", "127.0.0.1:0")
		go (&http.Server{Handler: n.handler(), TLSConfig: config}).ServeTLS(listener, "", "")
		n.about.Store(&report{Name: name, Listen: listener.Addr().String(), Read: 1000, Write: 1000})
		about, _ := json.Marshal(n.about.Load())
		beat := httptest.NewRequest("POST", "/", strings.NewReader(string(about)))
		beat.RemoteAddr = listener.Addr().String()
		g.heartbeat(httptest.NewRecorder(), beat)
		return n, llama
	}
	messages := fmt.Sprintf(`{"content":%q}`, strings.Repeat("word ", 500))
	ask := func(want string) {
		t.Helper()
		var in chatRequest
		body := []byte(`{"messages":[` + messages + `]}`)
		json.Unmarshal(body, &in)
		out, err := g.run(t.Context(), body, in)
		if err != nil || out.Action != want || want != "rebuild" && out.Read > 200 {
			t.Fatalf("want %s, got %s after reading %d: %v", want, out.Action, out.Read, err)
		}
		messages += `,{"content":"ok"},{"content":"tool result"}`
	}
	_, llama := join("a")
	ask("rebuild")
	for i := range 60 {
		g.run(t.Context(), []byte("{}"), chatRequest{Messages: []json.RawMessage{{byte(i)}}})
		ask("load")
	}
	if len(g.chats) != 50 {
		t.Errorf("kept %d chats, want 50", len(g.chats))
	}
	b, _ := join("b")
	stranger := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	if _, err := stranger.Get("https://" + b.about.Load().Listen); err == nil {
		t.Error("let a stranger in")
	}
	ask("wait")
	for copied := false; !copied; time.Sleep(time.Millisecond) {
		g.mu.Lock()
		copied = len(g.speeds) > 0
		g.mu.Unlock()
	}
	llama.diskFull.Store(true)
	ask("wait")
	ask("load")
	llama.dead.Store(true)
	ask("load")
	os.Truncate(b.path(b.loaded.Chat), 9)
	b.loaded = state{}
	ask("rebuild")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("POST", "/", strings.NewReader(`{"stream":true,"messages":[{}]}`)))
	if !strings.Contains(w.Body.String(), `"delta":{"content":"ok"}`) || w.Header().Get("Content-Type") != "text/event-stream" {
		t.Errorf("bad stream: %v %s", w.Header(), w.Body)
	}
}
