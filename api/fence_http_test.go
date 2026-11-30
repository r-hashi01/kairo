package api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/wal"
)

// takeOver tells e its storage was taken over, as a refused write would
// (ADR 0091).
func takeOver(e *engine.Engine) {
	e.StorageError(fmt.Errorf("test: %w", wal.ErrFenced))
}

// After a takeover, a workflow claim is answered 503, not an empty 200:
// the client must learn the server cannot serve it, and go to the new
// owner. A long poll already waiting is answered too.
func TestWorkflowClaimAfterTakeoverIsUnavailable(t *testing.T) {
	e := newRegistryEngine(t)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	h := (&API{E: e}).Handler()
	claim := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/workflow-drives/claim", strings.NewReader(body)))
		return w
	}
	polled := make(chan *httptest.ResponseRecorder, 1)
	go func() { polled <- claim(`{"owner":"o","lease_ms":1000,"timeout_ms":600000}`) }()
	// The long poll may be waiting already or come after the takeover:
	// either way it is answered 503.
	if w := claim(`{"owner":"o","lease_ms":1000}`); w.Code != http.StatusOK {
		t.Fatalf("claim before the takeover: %d %s", w.Code, w.Body)
	}
	takeOver(e)
	if w := claim(`{"owner":"o","lease_ms":1000}`); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("claim after the takeover: %d %s, want 503", w.Code, w.Body)
	}
	select {
	case w := <-polled:
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("long poll after the takeover: %d %s, want 503", w.Code, w.Body)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("a long poll was left waiting after the takeover")
	}
}

// A run's event stream ends when the engine stops after a takeover, with
// an "error" event and no "done": the client reconnects to the new owner
// instead of hanging on a server that will publish nothing.
func TestStreamEndsAfterTakeover(t *testing.T) {
	e := newRegistryEngine(t)
	h := (&API{E: e, Dir: t.TempDir()}).Handler()
	if w := postPlanDefinition(t, h, "gate", "w", "go"); w.Code != http.StatusOK && w.Code != http.StatusCreated {
		t.Fatalf("register: %d %s", w.Code, w.Body)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	r, err := e.Submit(context.Background(), engine.SubmitRequest{Plan: "gate", Tenant: "t"})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/runs/" + r.RunID + "/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stream: %d", resp.StatusCode)
	}
	read := make(chan []byte, 1)
	go func() {
		b, _ := io.ReadAll(resp.Body) // until the server ends the stream
		read <- b
	}()
	takeOver(e)
	select {
	case b := <-read:
		if !bytes.Contains(b, []byte("event: error")) || bytes.Contains(b, []byte("event: done")) {
			t.Fatalf("stream after the takeover: %q, want an error event and no done", b)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the stream stayed open after the takeover")
	}
}
