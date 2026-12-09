package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/wal"
)

// breakingSink fails every append once broken: a log that went bad for good.
type breakingSink struct {
	*wal.MemSink
	broken *atomic.Bool
}

func (s breakingSink) Append(b []byte) error {
	if s.broken.Load() {
		return errors.New("disk on fire")
	}
	return s.MemSink.Append(b)
}

// A claim of a workflow whose lane stopped, by its id, is answered 503,
// also for a long poll already waiting for it (ADR 0093).
func TestClaimOfAStoppedLanesWorkflowIsUnavailable(t *testing.T) {
	var broken atomic.Bool
	e, err := engine.New(engine.Config{Shards: 1, Sinks: func(tier engine.Tier, _ int) (wal.Sink, error) {
		if tier != engine.TierMemory {
			return nil, nil
		}
		return breakingSink{&wal.MemSink{}, &broken}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	waiting := make(chan struct{}, 1)
	h := (&API{E: e, Dir: t.TempDir(), longPoll: func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	}}).Handler()
	for _, def := range []string{
		`{"name":"kairo.workflow","root":{"kind":"wait","id":"done","signal":"done"}}`,
		`{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`,
	} {
		if w := postRegistryJSON(t, h, "/v1/plans", []byte(def)); w.Code != http.StatusOK && w.Code != http.StatusCreated {
			t.Fatalf("register: %d %s", w.Code, w.Body)
		}
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	mt := engine.TierMemory
	if _, err := e.Submit(context.Background(), engine.SubmitRequest{Plan: "kairo.workflow", RunID: "wf", Tier: &mt, Tenant: "t",
		Input: json.RawMessage(`{"workflow":"orders","version":"1"}`), Drive: true}); err != nil {
		t.Fatal(err)
	}
	claim := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/workflow-drives/claim", strings.NewReader(body)))
		return w
	}
	// Claimed by one driver; another waits for it in a long poll.
	if w := claim(`{"owner":"a","lease_ms":60000,"run_id":"wf"}`); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"claim"`) {
		t.Fatalf("first claim: %d %s", w.Code, w.Body)
	}
	polled := make(chan *httptest.ResponseRecorder, 1)
	go func() { polled <- claim(`{"owner":"b","lease_ms":60000,"run_id":"wf","timeout_ms":600000}`) }()
	<-waiting // the long poll waits for the workflow
	broken.Store(true)
	// The next write finds the log failed: the lane stops.
	if _, err := e.Submit(context.Background(), engine.SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt}); !errors.Is(err, engine.ErrLaneFailed) {
		t.Fatalf("the start that finds the log failed: %v", err)
	}
	select {
	case w := <-polled:
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("the long poll: %d %s, want 503", w.Code, w.Body)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the long poll was left waiting after the lane stopped")
	}
	if w := claim(`{"owner":"c","lease_ms":60000,"run_id":"wf"}`); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("a claim after the lane stopped: %d %s, want 503", w.Code, w.Body)
	}
}
