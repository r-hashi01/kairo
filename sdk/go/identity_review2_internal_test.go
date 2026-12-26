package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
)

// Every refusal of a submission of a child made before generations leaves
// the store as it was: of another input, under another parent (Parent),
// under a parent that can no longer have it. Not a generation is given,
// to the child or its parent (ADR 0065, 0097, 0099).
func TestRefusalsOfAnOldChildChangeNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		in      string
		opts    []RunOption
		prepare func(mem *MemStore)
		want    error
	}{
		{"another input", "b", []RunOption{WithID("c"), Parent("p")}, nil, ErrRequestMismatch},
		{"another parent", "a", []RunOption{WithID("c"), Parent("q")}, nil, ErrParentUnavailable},
		{"its parent finished", "a", []RunOption{WithID("c")}, func(mem *MemStore) {
			mem.mu.Lock()
			mem.runs["p"].Status = "completed"
			mem.mu.Unlock()
		}, ErrParentUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mem := NewMemStore()
			k, err := Open(ctx, Options{Store: mem, Mode: Suspend})
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			Workflow(k, "hold", func(ctx *Context, _ string) (string, error) { return WaitFor[string](ctx, "go") })
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			for _, id := range []string{"p", "q"} {
				if _, err := k.Submit(ctx, "hold", "x", WithID(id)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := k.Submit(ctx, "hold", "a", WithID("c"), Parent("p")); err != nil {
				t.Fatal(err)
			}
			stripGenerations(mem, "p", "q", "c")
			if tc.prepare != nil {
				tc.prepare(mem)
			}
			before := memSnapshot(mem)
			if _, err := k.Submit(ctx, "hold", tc.in, tc.opts...); !errors.Is(err, tc.want) {
				t.Fatalf("want %v: %v", tc.want, err)
			}
			if after := memSnapshot(mem); !reflect.DeepEqual(before, after) {
				t.Fatalf("the refusal changed the store:\nbefore %+v\nafter  %+v", before, after)
			}
		})
	}
}

// loserStore, once armed, has the transaction on id lose a race: its
// function reads no run, then another process's run of the id is
// committed (then runs), and the transaction fails, rolled back.
type loserStore struct {
	*MemStore
	id   string
	then func()
}

func (s *loserStore) WithRun(ctx context.Context, id string, fn func(*RunRow) (*Changes, error)) error {
	if id == s.id && s.then != nil {
		then := s.then
		s.then = nil
		if _, err := fn(nil); err != nil {
			return err
		}
		then()
		return errors.New("duplicate key value violates unique constraint")
	}
	return s.MemStore.WithRun(ctx, id, fn)
}

// A reach is published once the transaction that checked or made the call
// has committed (ADR 0062, 0099): not while it may still roll back, when
// another process's call of the id, of another request, could be recovered
// for it; and before the call it made can settle.
func TestReachIsPublishedAfterCommit(t *testing.T) {
	ctx := context.Background()
	s := &loserStore{MemStore: NewMemStore(), id: "p/call"}
	k, err := Open(ctx, Options{Store: s, Mode: Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var mu sync.Mutex
	var seen []bool // whether the reach was published, as each handler ran
	Action(k, "pay", Unprotected, func(tc *TaskContext, _ int) (string, error) {
		mu.Lock()
		seen = append(seen, k.rt.reachedBy(tc.RunID, "g"))
		mu.Unlock()
		return "paid", nil
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.runs["p"] = &RunRow{ID: "p", Generation: "g", Workflow: "w", Plan: planWorkflow, Status: "running"}
	s.mu.Unlock()
	c := &Context{Context: ctx, id: "p", gen: "g", k: k, div: newDivergence()}
	// Losing to another process's call of another input: not reached while
	// its transaction is not committed, and refused.
	var advance bool
	var advanceErr error
	s.then = func() {
		s.mu.Lock()
		s.runs["p/call"] = &RunRow{ID: "p/call", Generation: "winner", Parent: "p", ParentGeneration: "g", Plan: planWait + "go",
			Status: "running", Input: json.RawMessage(`{"in":1}`), InputDigestVersion: 1, InputDigest: mustRequest(t, requestWait, "go", nil, "1").digest}
		s.mu.Unlock()
		advance, advanceErr = k.rt.mayAdvance(ctx, "p/call", false)
	}
	_, err = k.callRun(c, planWait+"go", waitRoot("go", 0), json.RawMessage("null"), "p/call")
	if advance || !errors.Is(advanceErr, errParentNotReached) {
		t.Fatalf("the winner's call before the loser rolled back: may advance %v, %v", advance, advanceErr)
	}
	if !errors.Is(err, ErrRequestMismatch) {
		t.Fatalf("the losing call: %v", err)
	}
	if k.rt.reachedBy("p/call", "g") {
		t.Fatal("reached after the refusal")
	}
	// Made: published once committed, before its step settles it.
	if _, err := k.callRunTo(&Context{Context: ctx, id: "p", gen: "g", k: k, div: newDivergence()}, planCall+"pay", nil, json.RawMessage("1"), "p/pay", ""); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 || !seen[0] {
		t.Fatalf("the reach, as its step ran: %v", seen)
	}
	if k.rt.reachedBy("p/pay", "g") {
		t.Fatal("still reached once the call returned")
	}
}

// replayRead marks the Context of the Replay under test: a read of it is
// told apart from the reads of the drives that run beside it.
type replayRead struct{}

// swapOnRead, once armed, runs then right after the Replay's read of id.
type swapOnRead struct {
	*MemStore
	id    string
	armMu sync.Mutex
	then  func()
}

func (s *swapOnRead) arm(then func()) {
	s.armMu.Lock()
	s.then = then
	s.armMu.Unlock()
}

func (s *swapOnRead) armed() bool {
	s.armMu.Lock()
	defer s.armMu.Unlock()
	return s.then != nil
}

func (s *swapOnRead) Get(ctx context.Context, id string) (*RunRow, error) {
	r, err := s.MemStore.Get(ctx, id)
	if id == s.id && ctx.Value(replayRead{}) != nil {
		s.armMu.Lock()
		then := s.then
		s.then = nil
		s.armMu.Unlock()
		if then != nil {
			then()
		}
	}
	return r, err
}

// Replay uses the records of the run of the id it read first, and only
// those: if, meanwhile, the run's tree is removed and another run of the
// id made (of the same input: its calls have the same digests), its
// records are not mixed in; the evaluation stops (ADR 0097, 0099).
func TestReplayIsOfTheRunItRead(t *testing.T) {
	ctx := context.Background()
	s := &swapOnRead{MemStore: NewMemStore(), id: "w"}
	open := func(store Store, receipt string) *Kairo {
		k, err := Open(ctx, Options{Store: store})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { k.Close() })
		Action(k, "pay", Real, func(_ *TaskContext, _ string) (string, error) { return receipt, nil })
		Workflow(k, "order", func(c *Context, in string) (string, error) { return Call[string](c, "pay", in) })
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return k
	}
	a, b := open(s, "receipt1"), open(s.MemStore, "receipt2")
	if out, err := Run[string](ctx, a, "order", "same", WithID("w")); err != nil || out != "receipt1" {
		t.Fatalf("run 1: %q, %v", out, err)
	}
	s.arm(func() {
		if n, err := s.RemoveFinished(ctx, 1<<60, 10); n != 1 || err != nil {
			t.Errorf("removing run 1: %d, %v", n, err)
		}
		if out, err := Run[string](ctx, b, "order", "same", WithID("w")); err != nil || out != "receipt2" {
			t.Errorf("run 2: %q, %v", out, err)
		}
	})
	res, err := a.Replay(context.WithValue(ctx, replayRead{}, true), "w")
	if err != nil {
		t.Fatal(err)
	}
	if s.armed() {
		t.Fatal("the run was not made again")
	}
	if res.Outcome != ReplayBoundary || res.Boundary == nil || res.Boundary.Status != "missing" || res.Output != nil {
		t.Fatalf("the replay: %+v (output %s)", res, res.Output)
	}
}
