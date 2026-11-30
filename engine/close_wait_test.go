package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// Close releases whoever waits on a run it will not finish (issue 146):
// Wait returns ErrClosed instead of waiting for its caller's deadline, or
// forever, and leaves no registration behind. So do the calls that wait
// for a shard's answer.
func TestCloseReleasesWaiters(t *testing.T) {
	e := newEngine(t, Config{Shards: 2})
	mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	mt := TierMemory
	id, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt})
	if err != nil {
		t.Fatal(err)
	}
	const waiters = 3
	waited := make(chan error, waiters)
	for range waiters {
		go func() {
			_, err := e.Wait(context.Background(), id) // no deadline
			waited <- err
		}()
	}
	waitFor(t, func() bool {
		e.waitMu.Lock()
		defer e.waitMu.Unlock()
		return len(e.waiters[id]) == waiters
	})
	e.Close()
	for range waiters {
		select {
		case err := <-waited:
			if !errors.Is(err, ErrClosed) {
				t.Fatalf("Wait after Close: %v, want ErrClosed", err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("Wait was left waiting after Close")
		}
	}
	e.waitMu.Lock()
	left := len(e.waiters)
	e.waitMu.Unlock()
	if left != 0 {
		t.Fatalf("%d runs still have waiters registered after Close", left)
	}
	// Calls made after Close do not wait either.
	if _, err := e.Wait(context.Background(), id); !errors.Is(err, ErrClosed) {
		t.Fatalf("Wait after Close: %v", err)
	}
	if _, err := e.Get(context.Background(), id); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close: %v", err)
	}
	if _, err := e.ApplySignal(context.Background(), id, SignalRequest{Name: "go", ID: "s-1", Payload: json.RawMessage(`1`)}); !errors.Is(err, ErrClosed) {
		t.Fatalf("ApplySignal after Close: %v", err)
	}
	if _, err := e.Children(context.Background(), id); !errors.Is(err, ErrClosed) {
		t.Fatalf("Children after Close: %v", err)
	}
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt}); !errors.Is(err, ErrClosed) || errors.Is(err, ErrFenced) {
		t.Fatalf("Submit after Close: %v", err)
	}
}

// A run that finishes while the engine closes gives its waiter either its
// result or ErrClosed, never both, and no registration is left.
func TestCloseRacingAFinish(t *testing.T) {
	for i := 0; i < 20; i++ {
		e := newEngine(t, Config{Shards: 1})
		mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		mt := TierMemory
		id, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt})
		if err != nil {
			t.Fatal(err)
		}
		waited := make(chan error, 1)
		go func() {
			ri, err := e.Wait(context.Background(), id)
			if err == nil && ri.Status != "completed" {
				err = errors.New("finished as " + ri.Status)
			}
			waited <- err
		}()
		waitFor(t, func() bool {
			e.waitMu.Lock()
			defer e.waitMu.Unlock()
			return len(e.waiters[id]) == 1
		})
		e.Signal(id, "go", json.RawMessage(`1`))
		e.Close()
		select {
		case err := <-waited:
			if err != nil && !errors.Is(err, ErrClosed) {
				t.Fatalf("Wait: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("Wait was left waiting")
		}
		e.waitMu.Lock()
		left := len(e.waiters)
		e.waitMu.Unlock()
		if left != 0 {
			t.Fatalf("%d runs still have waiters registered", left)
		}
	}
}
