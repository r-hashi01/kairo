// Command testkairod is a kairod for the SDKs' tests of ADR 0105, in any
// language: its clock is moved on, and one submission is held before it
// reaches the engine, by requests, so that a test puts the end of the
// retention where it wants it, with no waiting and no race with real time.
//
// It prints {"url","sock"} once it serves, and stops when its standard input
// ends (with the test's process, however that ends). Beside kairod's API:
//
//	POST /test/advance?ms=N    moves the clock on
//	POST /test/hold?run=ID     holds the next submission of run ID
//	GET  /test/held            answers once that submission is held
//	POST /test/release         lets it go on
//	GET  /test/posted          the submissions so far
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/r-hashi01/kairo/api"
	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/protocol"
)

// holder holds the next submission of run until it is released.
type holder struct {
	mu     sync.Mutex
	run    string
	held   chan struct{}
	free   chan struct{}
	posted []json.RawMessage
}

func (h *holder) submitted(body []byte) {
	var b struct {
		RunID string `json:"run_id"`
	}
	_ = json.Unmarshal(body, &b) // the API answers for a bad one
	h.mu.Lock()
	h.posted = append(h.posted, json.RawMessage(body))
	if h.run == "" || b.RunID != h.run {
		h.mu.Unlock()
		return
	}
	h.run = ""
	held, free := h.held, h.free
	h.mu.Unlock()
	close(held)
	<-free
}

func main() {
	dir := flag.String("dir", "", "directory of the data and the socket (short: a unix socket's path is)")
	ttl := flag.Duration("idempotency-ttl", time.Hour, "engine.Config.IdempotencyTTL")
	flag.Parse()
	var skew atomic.Int64
	// RecentRuns 1: a finished run is soon answered by its marker, which
	// expires with the retention.
	e, err := engine.New(engine.Config{Shards: 1, RecentRuns: 1, NoSync: true, DataDir: filepath.Join(*dir, "data"), IdempotencyTTL: *ttl,
		Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }})
	if err != nil {
		log.Fatal(err)
	}
	if err := e.Start(); err != nil {
		log.Fatal(err)
	}
	sock := filepath.Join(*dir, "w.sock")
	workers, err := net.Listen("unix", sock)
	if err != nil {
		log.Fatal(err)
	}
	go (&protocol.Server{E: e}).Serve(workers)

	h := &holder{}
	kairod := (&api.API{E: e}).Handler()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /test/advance", func(w http.ResponseWriter, r *http.Request) {
		ms, err := strconv.ParseInt(r.URL.Query().Get("ms"), 10, 64)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		skew.Add(int64(time.Duration(ms) * time.Millisecond))
	})
	mux.HandleFunc("POST /test/hold", func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.run, h.held, h.free = r.URL.Query().Get("run"), make(chan struct{}), make(chan struct{})
	})
	mux.HandleFunc("GET /test/held", func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		held := h.held
		h.mu.Unlock()
		select {
		case <-held:
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("POST /test/release", func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.run = ""
		if h.free != nil {
			close(h.free)
			h.free = nil
		}
	})
	mux.HandleFunc("GET /test/posted", func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		defer h.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(h.posted)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/runs" {
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(b))
			h.submitted(b)
		}
		kairod.ServeHTTP(w, r)
	})
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	go func() { log.Fatal(http.Serve(l, mux)) }()
	if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"url": "http://" + l.Addr().String(), "sock": sock}); err != nil {
		log.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
}
