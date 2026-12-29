package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type state struct {
	Chat, SHA256 string // llama.cpp crashes on a broken file
	Tokens       int
}

type report struct {
	Name, Listen, Group    string
	Read, Write, TokenSize float64
}

type request struct {
	Body  []byte
	State state
	From  string
}

type reply struct {
	Action               string
	Status, Cached, Read int
	Body                 []byte
	State                state
}

type node struct {
	llama, key, dir string
	client          *http.Client
	about           atomic.Pointer[report]
	mu              sync.Mutex
	loaded          state
}

func runNode(server *http.Server, client *http.Client, join, name, model, port string, args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	_, sum, err := checksum(model)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "cortexplane-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	version, _ := exec.Command("llama-server", "--version").CombinedOutput()
	build, _, _ := strings.Cut(string(version), "\n")
	n := &node{llama: "http://127.0.0.1:" + port, key: rand.Text(), dir: dir, client: client}
	n.about.Store(&report{Name: name, Listen: server.Addr, Group: sum + build})
	args = append([]string{"-m", model, "--host", "127.0.0.1", "--port", port, "--slot-save-path", dir,
		"-np", "1", "-cram", "0", "--no-webui"}, args...)
	llama := exec.Command("llama-server", args...)
	llama.Env = append(os.Environ(), "LLAMA_API_KEY="+n.key)
	if err := llama.Start(); err != nil {
		return err
	}
	defer llama.Process.Kill()
	go func() { llama.Wait(); stop() }()

	n.warmUp(ctx)
	server.Handler = n.handler()
	go func() { log.Print(server.ListenAndServeTLS("", "")); stop() }()
	for ctx.Err() == nil {
		if err := call(ctx, client, "https://"+join, "", n.about.Load(), new(any)); err != nil {
			log.Printf("gateway: %v", err)
		}
		time.Sleep(time.Second)
	}
	return errors.New("node or llama-server stopped")
}

func (n *node) warmUp(ctx context.Context) {
	text := strings.Repeat("blue seven river ", 70)
	body := `{"max_tokens":24,"ignore_eos":true,"messages":[{"role":"user","content":"` + text + `"}]}`
	for ctx.Err() == nil {
		out, _ := n.run(ctx, request{Body: []byte(body)})
		if out.Status == http.StatusOK {
			return
		}
		log.Printf("waiting for llama-server %s", out.Body)
		time.Sleep(time.Second)
	}
}

func (n *node) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/run", handle(n.run))
	mux.HandleFunc("/copy", handle(n.copy))
	mux.Handle("/state/", http.StripPrefix("/state/", http.FileServer(http.Dir(n.dir))))
	return mux
}

func handle[T any](do func(context.Context, request) (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var in request
		json.NewDecoder(r.Body).Decode(&in)
		out, err := do(r.Context(), in)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(out)
	}
}

func (n *node) run(ctx context.Context, step request) (reply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := reply{Action: n.load(ctx, step.State)}
	n.loaded = state{}
	body := map[string]any{}
	json.Unmarshal(step.Body, &body)
	body["id_slot"] = 0
	body["cache_prompt"] = true
	body["stream"] = false
	resp, err := post(ctx, http.DefaultClient, n.llama+"/v1/chat/completions", n.key, body)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	out.Status = resp.StatusCode
	out.Body, err = io.ReadAll(resp.Body)
	if err != nil || out.Status != http.StatusOK {
		return out, err
	}
	var answer struct{ Timings map[string]float64 }
	json.Unmarshal(out.Body, &answer)
	timings := answer.Timings
	written := int(timings["predicted_n"])
	out.Cached, out.Read = int(timings["cache_n"]), int(timings["prompt_n"])
	out.State = state{Chat: step.State.Chat, Tokens: out.Cached + out.Read + written}
	about := *n.about.Load()
	size, err := n.save(ctx, &out.State)
	if err != nil {
		log.Printf("state not saved: %v", err)
	} else {
		about.TokenSize = float64(size) / float64(out.State.Tokens)
	}
	n.loaded = out.State
	if written > 1 && out.Read >= 64 {
		about.Read = 1000 * timings["prompt_n"] / timings["prompt_ms"]
		about.Write = 1000 * timings["predicted_n"] / timings["predicted_ms"]
	}
	n.about.Store(&about)
	return out, nil
}

func (n *node) load(ctx context.Context, want state) string {
	if want == n.loaded {
		return "wait"
	}
	_, sum, err := checksum(n.path(want.Chat))
	if err != nil || sum != want.SHA256 || n.slot(ctx, "restore", want.Chat) != nil {
		return "rebuild"
	}
	return "load"
}

func (n *node) save(ctx context.Context, s *state) (int64, error) {
	temp := rand.Text()
	defer os.Remove(n.path(temp))
	if err := n.slot(ctx, "save", temp); err != nil {
		return 0, err
	}
	size, sum, err := checksum(n.path(temp))
	if err != nil {
		return 0, err
	}
	if err := os.Rename(n.path(temp), n.path(s.Chat)); err != nil {
		return 0, err
	}
	s.SHA256 = sum
	return size, nil
}

func (n *node) slot(ctx context.Context, action, name string) error {
	file := map[string]string{"filename": filepath.Base(n.path(name))}
	return call(ctx, http.DefaultClient, n.llama+"/slots/0?action="+action, n.key, file, new(any))
}

func (n *node) path(name string) string {
	return filepath.Join(n.dir, filepath.Base(name)+".state")
}

func checksum(path string) (int64, string, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer file.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, file)
	return size, fmt.Sprintf("%x", hash.Sum(nil)), err
}

func (n *node) copy(ctx context.Context, in request) (state, error) {
	resp, err := post(ctx, n.client, "https://"+in.From+"/state/"+in.State.Chat+".state", "", nil)
	if err != nil {
		return state{}, err
	}
	defer resp.Body.Close()
	file, err := os.CreateTemp(n.dir, "")
	if err != nil {
		return state{}, err
	}
	defer os.Remove(file.Name())
	io.Copy(file, resp.Body)
	file.Close()
	if _, sum, _ := checksum(file.Name()); sum != in.State.SHA256 {
		return state{}, errors.New("the copy is broken")
	}
	return in.State, os.Rename(file.Name(), n.path(in.State.Chat))
}
