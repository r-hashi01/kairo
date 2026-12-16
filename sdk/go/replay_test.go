package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

func TestRecordOnlyReplayUsesSavedCallsAndStopsAtBoundary(t *testing.T) {
	ctx := context.Background()
	k, err := Open(ctx, Options{Store: NewMemStore()})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()

	var actions atomic.Int32
	Action(k, "double", Unprotected, func(_ *TaskContext, n int) (int, error) {
		actions.Add(1)
		return n * 2, nil
	})
	Workflow(k, "calculate", func(ctx *Context, n int) (int, error) {
		value, err := Call[int](ctx, "double", n)
		if err != nil {
			return 0, err
		}
		return value + 1, nil
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := Run[int](ctx, k, "calculate", 2, WithID("replay-records-1"))
	if err != nil || got != 5 {
		t.Fatalf("Run = %d, %v", got, err)
	}
	before, err := k.Get(ctx, "replay-records-1")
	if err != nil {
		t.Fatal(err)
	}

	replay, err := k.Replay(ctx, "replay-records-1")
	if err != nil {
		t.Fatal(err)
	}
	var output int
	if err := json.Unmarshal(replay.Output, &output); err != nil {
		t.Fatal(err)
	}
	if replay.Outcome != ReplayCompleted || output != 5 || replay.Err != nil {
		t.Fatalf("Replay = outcome %q, output %s, err %v", replay.Outcome, replay.Output, replay.Err)
	}
	if len(replay.Calls) != 1 || replay.Calls[0].Kind != "call" || replay.Calls[0].Name != "double" || replay.Calls[0].Status != "completed" {
		t.Fatalf("calls = %#v", replay.Calls)
	}
	if actions.Load() != 1 {
		t.Fatalf("action ran during replay: %d runs", actions.Load())
	}

	// Change the function registered for the same saved version. The broad
	// error handling must not turn an unrecorded call into a completed replay.
	Workflow(k, "calculate", func(ctx *Context, n int) (int, error) {
		_, _ = Call[int](ctx, "double", n)
		_, _ = Call[int](ctx, "new-call", n)
		return 99, nil
	}, Draining())
	replay, err = k.Replay(ctx, "replay-records-1")
	if err != nil {
		t.Fatal(err)
	}
	if replay.Outcome != ReplayBoundary || replay.Boundary == nil || replay.Boundary.Name != "new-call" || replay.Boundary.Status != "missing" || replay.Err == nil {
		t.Fatalf("boundary replay = %#v", replay)
	}
	if len(replay.Calls) != 2 {
		t.Fatalf("boundary calls = %#v", replay.Calls)
	}
	if actions.Load() != 1 {
		t.Fatalf("action ran during boundary replay: %d runs", actions.Load())
	}
	after, err := k.Get(ctx, "replay-records-1")
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != before.Status || !after.Updated.Equal(before.Updated) || string(after.Output) != string(before.Output) {
		t.Fatalf("replay changed root: before %#v, after %#v", before, after)
	}
}

// holdStore holds the read of one run's row until released, so that a test
// decides which read of a replay is answered first.
type holdStore struct {
	Store
	mu      sync.Mutex
	id      string // the run whose Get is held
	entered chan struct{}
	release chan struct{}
}

func (s *holdStore) Get(ctx context.Context, id string) (*RunRow, error) {
	s.mu.Lock()
	held := s.id != "" && id == s.id
	s.mu.Unlock()
	if held {
		close(s.entered)
		<-s.release
	}
	return s.Store.Get(ctx, id)
}

// replayOfPair opens a process on store with workflow "pair", which leaves
// its call pay(1), in the second branch of Parallel, recorded and its run
// unfinished the first time; then it replays it with par, which calls
// pay(2) in the first branch and pay(1) in the second. The replay stops at
// pay(2), whose record is missing. before is called with the run id of
// pay(1) before the replay.
func replayOfPair(t *testing.T, store Store, par func(ctx *Context) error, before func(k *Kairo, pay1 string)) ReplayResult {
	t.Helper()
	ctx := context.Background()
	k, err := Open(ctx, Options{Store: store, Mode: Suspend})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { k.Close() })
	Action(k, "pay", Real, func(_ *TaskContext, n int) (int, error) { return n, nil })
	var parallel atomic.Bool
	Workflow(k, "pair", func(ctx *Context, _ int) (int, error) {
		if !parallel.Load() {
			// pay(1) in the branch it is replayed in (a call's id has its lane).
			err := Parallel(ctx,
				func(*Context) error { return nil },
				func(b *Context) error { _, err := Call[int](b, "pay", 1); return err },
			)
			if err != nil {
				return 0, err
			}
			return 0, RetryWorkflow(errors.New("the process stops"))
		}
		return 0, par(ctx)
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := Run[int](ctx, k, "pair", 0, WithID("w")); !errors.Is(err, ErrSuspended) {
		t.Fatalf("first drive: %v", err)
	}
	kids, err := k.Children(ctx, "w")
	if err != nil || len(kids) != 1 {
		t.Fatalf("children: %v, %v", kids, err)
	}
	before(k, kids[0].RunID)
	parallel.Store(true)
	res, err := k.Replay(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// requireBothCalls: the replay stopped at pay(2), and has both calls it
// reached in parallel, by input (the order they are read in is not theirs).
func requireBothCalls(t *testing.T, res ReplayResult) {
	t.Helper()
	if res.Outcome != ReplayBoundary || res.Boundary == nil || string(res.Boundary.Input) != "2" || res.Boundary.Status != "missing" {
		t.Fatalf("replay = %q, boundary %+v", res.Outcome, res.Boundary)
	}
	got := map[string]string{}
	for _, c := range res.Calls {
		got[string(c.Input)] = c.Status
	}
	if len(res.Calls) != 2 || got["1"] != "completed" || got["2"] != "missing" {
		t.Fatalf("calls = %+v, want pay(1) completed and pay(2) missing, once each", res.Calls)
	}
}

// A branch of Parallel that has not read its call when a branch beside it
// stops the evaluation still reads it: the calls reached in parallel are
// all in the outcome, however the scheduler ran the branches.
func TestReplayGivesTheCallsOfABranchThatStartedLate(t *testing.T) {
	res := replayOfPair(t, NewMemStore(), func(ctx *Context) error {
		stopped := make(chan struct{})
		return Parallel(ctx,
			func(a *Context) error {
				defer close(stopped)
				_, err := Call[int](a, "pay", 2)
				return err
			},
			func(b *Context) error {
				<-stopped // its call is made after the evaluation stopped at the other's
				_, err := Call[int](b, "pay", 1)
				return err
			},
		)
	}, func(*Kairo, string) {})
	requireBothCalls(t, res)
}

// The outcome waits for the read of a branch that is answered after the
// evaluation stopped: here the record of pay(1) is read only once pay(2)'s
// missing record has stopped it.
func TestReplayGivesTheCallsOfABranchAnsweredLate(t *testing.T) {
	hold := &holdStore{Store: NewMemStore(), entered: make(chan struct{}), release: make(chan struct{})}
	res := replayOfPair(t, hold, func(ctx *Context) error {
		return Parallel(ctx,
			func(a *Context) error {
				<-hold.entered // the other branch's read is under way
				_, err := Call[int](a, "pay", 2)
				close(hold.release) // the evaluation has stopped
				return err
			},
			func(b *Context) error {
				_, err := Call[int](b, "pay", 1)
				return err
			},
		)
	}, func(_ *Kairo, pay1 string) {
		hold.mu.Lock()
		hold.id = pay1
		hold.mu.Unlock()
	})
	requireBothCalls(t, res)
}

// Whether a Replay had stopped is decided once, as Parallel begins: a branch
// made late in a wide Parallel, after an earlier one stopped the evaluation,
// still reads its call. Here pay(1) has a record and the 63 others none.
func TestReplayGivesTheCallsOfEveryBranchOfAWideParallel(t *testing.T) {
	const n = 64
	res := replayOfPair(t, NewMemStore(), func(ctx *Context) error {
		fns := make([]func(*Context) error, n)
		for i := range fns {
			fns[i] = func(b *Context) error { _, err := Call[int](b, "pay", i); return err }
		}
		return Parallel(ctx, fns...)
	}, func(*Kairo, string) {})
	if res.Outcome != ReplayBoundary {
		t.Fatalf("replay = %q", res.Outcome)
	}
	got := map[string]string{}
	for _, c := range res.Calls {
		got[string(c.Input)] = c.Status
	}
	if len(res.Calls) != n || len(got) != n {
		t.Fatalf("%d calls (%d inputs) of %d branches: %+v", len(res.Calls), len(got), n, res.Calls)
	}
	for i := range n {
		want := "missing"
		if i == 1 {
			want = "completed"
		}
		if s := got[strconv.Itoa(i)]; s != want {
			t.Fatalf("pay(%d) = %q, want %q", i, s, want)
		}
	}
}
