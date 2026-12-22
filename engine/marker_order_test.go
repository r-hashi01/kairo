package engine

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/wal"
)

// gatedKeep holds the keeping of run "a"'s output until free is closed:
// its marker is logged after the runs that finish meanwhile, though it
// finished first (issue 261).
type gatedKeep struct {
	*blob.Mem
	held, free chan struct{}
}

func (b *gatedKeep) Put(k string, v []byte) error {
	if strings.HasPrefix(k, "kept/a#") {
		close(b.held)
		<-b.free
	}
	return b.Mem.Put(k, v)
}

// markerOrderEngine: one shard, its runs' markers capped at max; run "a"
// keeps its output (held by the gate), the others do not.
// Its done log is sink, which retires record by record.
func markerOrderEngine(t *testing.T, dir string, sink *wal.MemSink, max int, skew *atomic.Int64, gate *gatedKeep) (*Engine, func(id string)) {
	t.Helper()
	cfg := Config{Shards: 1, RecentRuns: 1, IdempotencyMax: max, DataDir: dir, NoSync: true,
		DoneLogs: func(int) (wal.Sink, error) { return sink, nil },
		Now:      func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }}
	if gate != nil {
		cfg.Blobs = gate
	}
	e := newEngine(t, cfg)
	mustPlan(t, e, fiveNodes)
	e.RegisterExecutor([]string{"llm"}, 8, echoExec())
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	run := func(id string) {
		t.Helper()
		if _, err := submit(e, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &ft, RunID: id, KeepOutput: id == "a"}); err != nil {
			t.Fatal(err)
		}
		wait(t, e, id)
	}
	return e, run
}

// Markers expire by when their runs finished, not by the order they were
// logged in: a marker logged late (its output kept first) is not what
// keeps the runs after it, nor makes the cap drop one of them, and the log
// is retired only behind the first marker logged that is still needed
// (issue 261).
func TestMarkersExpireByWhenTheRunFinished(t *testing.T) {
	defer func(n int) { markerRetireEvery = n }(markerRetireEvery)
	markerRetireEvery = 1 // the done log retired at every expiry
	ft := TierFile
	t.Run("ttl", func(t *testing.T) {
		// A finished first, its marker logged after B's and C's; A's
		// retention ends with B's and C's not: B and C are found, A is not.
		var skew atomic.Int64
		gate := &gatedKeep{blob.NewMem(), make(chan struct{}), make(chan struct{})}
		release := sync.OnceFunc(func() { close(gate.free) })
		defer release()
		dir, sink := t.TempDir(), &wal.MemSink{}
		e, run := markerOrderEngine(t, dir, sink, 2, &skew, gate)
		run("a")
		<-gate.held
		skew.Add(int64(25 * time.Hour))
		run("b")
		run("c")
		waitFor(t, func() bool { _, ok := e.marker("c"); return ok })
		release()
		waitFor(t, func() bool { return !e.Finished("a") })
		for _, id := range []string{"b", "c"} {
			if _, err := e.Get(context.Background(), id); err != nil {
				t.Fatalf("%s, within its retention: %v", id, err)
			}
		}
		if _, err := e.Get(context.Background(), "a"); err == nil {
			t.Fatal("a is found, its retention ended")
		}
		// The log was not retired past B's and C's markers: a restart
		// finds them.
		e.Close()
		e, _ = markerOrderEngine(t, dir, sink, 2, &skew, nil)
		defer e.Close()
		for _, id := range []string{"b", "c"} {
			if _, err := e.Get(context.Background(), id); err != nil {
				t.Fatalf("%s after a restart, within its retention: %v", id, err)
			}
		}
	})
	t.Run("cap", func(t *testing.T) {
		// Three markers kept at most. A finished first, its marker logged
		// after B's and C's; once A's retention ended and D finished, B, C
		// and D are within theirs: none of them is dropped for the cap.
		var skew atomic.Int64
		gate := &gatedKeep{blob.NewMem(), make(chan struct{}), make(chan struct{})}
		release := sync.OnceFunc(func() { close(gate.free) })
		defer release()
		e, run := markerOrderEngine(t, t.TempDir(), &wal.MemSink{}, 3, &skew, gate)
		defer e.Close()
		run("a")
		<-gate.held
		skew.Add(int64(2 * time.Second))
		run("b")
		run("c")
		waitFor(t, func() bool { _, ok := e.marker("c"); return ok })
		release()
		waitFor(t, func() bool { return !e.Finished("a") })
		skew.Add(int64(24*time.Hour - time.Second)) // a's retention ends, b's and c's not
		run("d")
		waitFor(t, func() bool { _, ok := e.marker("d"); return ok })
		for _, id := range []string{"b", "c", "d"} {
			if _, err := e.Get(context.Background(), id); err != nil {
				t.Fatalf("%s, within its retention: %v", id, err)
			}
		}
		r, err := e.Submit(context.Background(), SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &ft, RunID: "b"})
		if err != nil || !r.Existing {
			t.Fatalf("b submitted again within its retention: existing %v, %v", r.Existing, err)
		}
	})
}
