package kairo

import (
	"context"
	"encoding/json"
	"errors"
	goruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// What Close leaves of a real step it races (issue #273): a step whose
// intent is recorded has its handler started, and one whose handler never
// started has none recorded. The orders are made by gates, not by time.

// intentGate holds, once armed, a transaction that records the intent of a
// real step: before it begins (the intent on its own, of a step that waited
// for its limits), or once it has committed.
type intentGate struct {
	Store
	before  bool
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func newIntentGate(s Store) *intentGate {
	return &intentGate{Store: s, entered: make(chan struct{}), release: make(chan struct{})}
}

func (s *intentGate) hold() {
	s.once.Do(func() {
		close(s.entered)
		<-s.release
	})
}

func (s *intentGate) WithRun(ctx context.Context, id string, fn func(*RunRow) (*Changes, error)) error {
	if !s.armed.Load() {
		return s.Store.WithRun(ctx, id, fn)
	}
	if s.before {
		s.hold()
		return s.Store.WithRun(ctx, id, fn)
	}
	intent := false
	err := s.Store.WithRun(ctx, id, func(row *RunRow) (*Changes, error) {
		ch, err := fn(row)
		intent = err == nil && ch != nil && recordsIntent(ch.Events)
		return ch, err
	})
	if intent {
		s.hold()
	}
	return err
}

func recordsIntent(events []json.RawMessage) bool {
	for _, e := range events {
		if strings.Contains(string(e), `"intent"`) {
			return true
		}
	}
	return false
}

// intentRecorded says whether the only call of workflow id has an intent
// recorded: the next process takes its step as one that may have run.
func intentRecorded(t *testing.T, s *MemStore, id string) bool {
	t.Helper()
	rows, err := s.Children(context.Background(), id)
	if err != nil || len(rows) > 1 {
		t.Fatalf("calls of %s: %d, %v", id, len(rows), err)
	}
	for _, row := range rows {
		s.mu.Lock()
		defer s.mu.Unlock()
		return recordsIntent(s.events[row.ID])
	}
	return false
}

func within(t *testing.T, what string, c <-chan struct{}) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(10 * time.Second):
		t.Fatal(what)
	}
}

func inBackground(f func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	return done
}

// payWorkflow is a process whose workflow w calls the real action pay once.
func payWorkflow(t *testing.T, o Options, pay func(*TaskContext) (string, error), opts ...ActionOption) *Kairo {
	t.Helper()
	k, err := Open(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	Action(k, "pay", Real, func(t *TaskContext, _ any) (string, error) { return pay(t) }, opts...)
	Workflow(k, "w", func(ctx *Context, _ any) (string, error) { return Call[string](ctx, "pay", nil) })
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return k
}

// finishElsewhere has the next process, a lease period later, go on with
// workflow w until it finishes or stops for review: its result, and how
// often pay ran there.
func finishElsewhere(t *testing.T, mem Store) (string, int32) {
	t.Helper()
	ctx := context.Background()
	var runs, skew atomic.Int64
	skew.Store(int64(time.Hour))
	k := payWorkflow(t, Options{Store: mem, Mode: Suspend, Owner: "next", Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }},
		func(*TaskContext) (string, error) { runs.Add(1); return "paid", nil })
	defer k.Close()
	for range 5 {
		if _, _, err := k.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		if out, err := Await[string](ctx, k, "w"); err == nil {
			return out, int32(runs.Load())
		} else if !errors.Is(err, ErrSuspended) {
			t.Fatal(err)
		}
		rows, err := k.Children(ctx, "w")
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if r.Status == "blocked" {
				return "blocked", int32(runs.Load())
			}
		}
		skew.Add(int64(time.Hour))
	}
	t.Fatal("the workflow neither finished nor stopped for review")
	return "", 0
}

// Close while the transaction that dispatches a real step, its intent with
// it, is under way on a goroutine of the application's, which Close does not
// wait for: the step's handler starts before Close returns.
func TestCloseWhileAStepIsCommitted(t *testing.T) {
	cutOff := func(t *TaskContext) (string, error) {
		<-t.Done()
		return "", t.Err()
	}
	race := func(t *testing.T, k *Kairo, gate *intentGate, runs *atomic.Int32, dispatch func()) {
		t.Helper()
		before := runs.Load()
		gate.armed.Store(true)
		dispatched := inBackground(dispatch)
		within(t, "pay was never dispatched", gate.entered)
		closed := inBackground(func() { k.Close() })
		within(t, "Close did not reach the runtime", k.rt.closedCh)
		close(gate.release)
		within(t, "Close did not return", closed)
		atClose := runs.Load()
		within(t, "what dispatched pay did not return", dispatched)
		if atClose != before+1 {
			t.Fatalf("pay's handler started %d times before Close returned, its intent recorded: want 1", atClose-before)
		}
		if n := runs.Load(); n != atClose {
			t.Fatalf("pay's handler started %d times after Close returned", n-atClose)
		}
	}
	t.Run("suspend mode, by Run", func(t *testing.T) {
		gate := newIntentGate(NewMemStore())
		var runs atomic.Int32
		k := payWorkflow(t, Options{Store: gate, Mode: Suspend, Owner: "k"}, func(t *TaskContext) (string, error) {
			runs.Add(1)
			return cutOff(t)
		})
		race(t, k, gate, &runs, func() { _, _ = Run[string](context.Background(), k, "w", nil, WithID("w")) })
	})
	// In wait mode a drive is in the background: the application's Tick
	// starts the second attempt of a step whose first failed for now.
	t.Run("wait mode, by Tick", func(t *testing.T) {
		ctx := context.Background()
		mem := NewMemStore()
		gate := newIntentGate(mem)
		var skew atomic.Int64
		var runs atomic.Int32
		k := payWorkflow(t, Options{Store: gate, Mode: Wait, Owner: "k", ManualTimers: true, Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }},
			func(t *TaskContext) (string, error) {
				if runs.Add(1) == 1 {
					return "", Retryable(errors.New("busy"))
				}
				return cutOff(t)
			}, MaxAttempts(2))
		if _, err := k.Submit(ctx, "w", nil, WithID("w")); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			if due, err := mem.DueTimers(ctx, time.Now().Add(time.Hour).UnixMilli(), 1); err != nil {
				t.Fatal(err)
			} else if len(due) == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the first attempt was not put off")
			}
		}
		skew.Store(int64(20 * time.Second)) // past its backoff, within the leases
		race(t, k, gate, &runs, func() { _, _, _ = k.Tick(ctx) })
	})
}

// Close while, and from where, the observer is told of a call that began:
// its step is committed, its intent with it, and not carried out yet.
func TestCloseWhileACallIsObserved(t *testing.T) {
	for _, from := range []string{"another goroutine", "the observer"} {
		t.Run(from, func(t *testing.T) {
			ctx := context.Background()
			mem := NewMemStore()
			var k *Kairo
			var runs, atClose atomic.Int32
			atClose.Store(-1)
			entered, release := make(chan struct{}), make(chan struct{})
			k = payWorkflow(t, Options{Store: mem, Mode: Suspend, Owner: "k", Observe: func(o Observation) {
				if o.Kind != ObsRunStarted || o.Action != "pay" {
					return
				}
				if from == "the observer" {
					k.Close()
					atClose.Store(runs.Load())
					return
				}
				close(entered)
				<-release
			}}, func(t *TaskContext) (string, error) {
				runs.Add(1)
				<-t.Done()
				return "", t.Err()
			})
			ran := inBackground(func() { _, _ = Run[string](ctx, k, "w", nil, WithID("w")) })
			if from != "the observer" {
				within(t, "pay was never called", entered)
				within(t, "Close did not return", inBackground(func() { k.Close() }))
				atClose.Store(runs.Load())
				close(release)
			}
			within(t, "Run did not return", ran)
			if !intentRecorded(t, mem, "w") {
				t.Fatal("no intent recorded: nothing was raced")
			}
			if n := atClose.Load(); n != 1 {
				t.Fatalf("pay's handler started %d times before Close returned, its intent recorded: want 1", n)
			}
		})
	}
}

// A real step that passes its limits as the process closes has no intent
// recorded and does not run: the next process runs it, once.
func TestCloseBeforeAWaitingStepsIntent(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	gate := newIntentGate(mem)
	gate.before = true
	var runs atomic.Int32
	limits := func(string) (DestinationLimits, error) { // read as the step is admitted: it is dispatched without its intent
		gate.armed.Store(true)
		return DestinationLimits{}, nil
	}
	k := payWorkflow(t, Options{Store: gate, Mode: Suspend, Owner: "k", DestinationLimits: limits},
		func(t *TaskContext) (string, error) { runs.Add(1); return "", t.Err() })
	ran := inBackground(func() { _, _ = Run[string](ctx, k, "w", nil, WithID("w")) })
	within(t, "pay was never admitted", gate.entered)
	closed := inBackground(func() { k.Close() })
	within(t, "Close did not reach the runtime", k.rt.closedCh)
	close(gate.release)
	within(t, "Close did not return", closed)
	within(t, "Run did not return", ran)
	if runs.Load() != 0 || intentRecorded(t, mem, "w") {
		t.Fatalf("pay ran %d times, its intent recorded: %v; want neither, once the process closes", runs.Load(), intentRecorded(t, mem, "w"))
	}
	if out, n := finishElsewhere(t, mem); out != "paid" || n != 1 {
		t.Fatalf("the next process: %q, pay ran %d times", out, n)
	}
}

// The same while Close still waits for a workflow function to return, and
// the steps running here record their outcomes: the step that did not start
// has none, and does not fail its call.
func TestCloseWithAWorkflowStillReturning(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	gate := newIntentGate(mem)
	gate.before = true
	var runs atomic.Int32
	k, err := Open(ctx, Options{Store: gate, Mode: Wait, Owner: "k", DestinationLimits: func(string) (DestinationLimits, error) {
		gate.armed.Store(true)
		return DestinationLimits{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	Action(k, "pay", Real, func(*TaskContext, any) (string, error) { runs.Add(1); return "", nil })
	stopped, leave := make(chan struct{}), make(chan struct{})
	Workflow(k, "w", func(ctx *Context, _ any) (string, error) {
		out, err := Call[string](ctx, "pay", nil)
		close(stopped)
		<-leave
		return out, err
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Submit(ctx, "w", nil, WithID("w")); err != nil {
		t.Fatal(err)
	}
	within(t, "pay was never admitted", gate.entered)
	closed := inBackground(func() { k.Close() })
	within(t, "the workflow was not stopped", stopped)
	for deadline := time.Now().Add(10 * time.Second); !k.rt.isStopping(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("Close did not stop the runtime")
		}
	}
	close(gate.release)
	within(t, "the step did not end", inBackground(k.rt.idle))
	if k.rt.isClosed() {
		t.Fatal("the runtime closed before its workflow returned")
	}
	calls, err := k.Children(ctx, "w")
	if err != nil || len(calls) != 1 || calls[0].Status != "running" || runs.Load() != 0 || intentRecorded(t, mem, "w") {
		t.Fatalf("the call: %+v, %v; pay ran %d times", calls, err, runs.Load())
	}
	close(leave)
	within(t, "Close did not return", closed)
	if out, n := finishElsewhere(t, mem); out != "paid" || n != 1 {
		t.Fatalf("the next process: %q, pay ran %d times", out, n)
	}
}

// A workflow run once the process has closed starts nothing: the next
// process runs it, with nothing to review.
func TestRunAfterClose(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	var runs atomic.Int32
	k := payWorkflow(t, Options{Store: mem, Mode: Suspend, Owner: "k"}, func(*TaskContext) (string, error) { runs.Add(1); return "", nil })
	k.Close()
	_, err := Run[string](ctx, k, "w", nil, WithID("w"))
	if err == nil {
		t.Fatal("a workflow finished in a closed process")
	}
	if runs.Load() != 0 || intentRecorded(t, mem, "w") {
		t.Fatalf("Run after Close (%v): pay ran %d times, its intent recorded: %v; want neither", err, runs.Load(), intentRecorded(t, mem, "w"))
	}
	if out, n := finishElsewhere(t, mem); out != "paid" || n != 1 {
		t.Fatalf("the next process: %q, pay ran %d times", out, n)
	}
}

// Close waits for a call that a workflow function it leaves behind has under
// way, being recorded: it does not return before that is over.
func TestCloseWaitsForACallUnderWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		gate := newIntentGate(NewMemStore())
		gate.before = true // the transaction that records the call
		k, err := Open(ctx, Options{Store: gate, Mode: Suspend, Owner: "k"})
		if err != nil {
			t.Fatal(err)
		}
		never := make(chan struct{})
		defer close(never)
		Action(k, "pay", Real, func(*TaskContext, any) (string, error) { return "", nil })
		Workflow(k, "w", func(ctx *Context, _ any) (string, error) {
			if _, err := WaitFor[string](ctx, "go"); err != nil {
				return "", err
			}
			gate.armed.Store(true)
			_, _ = Call[string](ctx, "pay", nil)
			<-never
			return "", nil
		})
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := k.Submit(ctx, "w", nil, WithID("w")); err != nil {
			t.Fatal(err)
		}
		go func() { _ = k.Signal(ctx, "w", "go", "x") }()
		within(t, "pay was never called", gate.entered)
		closed := inBackground(func() { k.Close() })
		synctest.Wait() // everything that can go on has
		select {
		case <-closed:
			t.Error("Close returned with a call being recorded")
		default:
		}
		close(gate.release)
		within(t, "Close did not return", closed)
	})
}

// A workflow function that ends its goroutine (runtime.Goexit, as
// testing.T.FailNow does) ends its drive in the background: what waits for
// the drive goes on, and no outcome is recorded.
func TestAWorkflowFunctionThatEndsItsGoroutine(t *testing.T) {
	ctx := context.Background()
	k, err := Open(ctx, Options{Store: NewMemStore(), Mode: Suspend, Owner: "k"})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	Workflow(k, "w", func(ctx *Context, _ any) (string, error) {
		if _, err := WaitFor[string](ctx, "go"); err != nil {
			return "", err
		}
		goruntime.Goexit()
		return "", nil
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Submit(ctx, "w", nil, WithID("w")); err != nil {
		t.Fatal(err)
	}
	within(t, "Signal did not return", inBackground(func() { _ = k.Signal(ctx, "w", "go", "x") }))
	if w, err := k.Get(ctx, "w"); err != nil || w.Status != "running" {
		t.Fatalf("the workflow: %+v, %v", w, err)
	}
}

// A drive that Close stops ends as the call it has under way answers. At a
// wait not settled the workflow is suspended: the next process does not
// replay it before the wait settles. In Parallel a branch beside the wait may
// have more to do, which would wait for it: the next process replays it at
// once.
func TestCloseWhileAWorkflowReachesAWait(t *testing.T) {
	for _, c := range []struct {
		where  string
		drives int32 // by the next process, before the wait settles
	}{{"the workflow", 0}, {"a child workflow", 0}, {"a branch of Parallel", 1}} {
		t.Run(c.where, func(t *testing.T) {
			ctx := context.Background()
			gate := newIntentGate(NewMemStore())
			gate.before = true // the transaction that records the wait
			never := make(chan struct{})
			defer close(never)
			open := func(owner string, s Store, reach, beside func()) *Kairo {
				k, err := Open(ctx, Options{Store: s, Mode: Suspend, Owner: owner})
				if err != nil {
					t.Fatal(err)
				}
				wait := func(ctx *Context) (string, error) { reach(); return WaitFor[string](ctx, "go") }
				Workflow(k, "sub", func(ctx *Context, _ any) (string, error) { return wait(ctx) })
				Workflow(k, "w", func(ctx *Context, _ any) (out string, err error) {
					if _, err := WaitFor[string](ctx, "first"); err != nil {
						return "", err
					}
					switch c.where {
					case "a child workflow":
						return Child[string](ctx, "sub", nil)
					case "a branch of Parallel":
						err = Parallel(ctx,
							func(ctx *Context) (err error) { out, err = wait(ctx); return err },
							func(*Context) error { beside(); return nil })
						return out, err
					}
					return wait(ctx)
				})
				if err := k.Start(ctx); err != nil {
					t.Fatal(err)
				}
				return k
			}
			k := open("k", gate, func() { gate.armed.Store(true) }, func() { <-never })
			if _, err := k.Submit(ctx, "w", nil, WithID("w")); err != nil {
				t.Fatal(err)
			}
			go func() { _ = k.Signal(ctx, "w", "first", "x") }()
			within(t, "the wait was not reached", gate.entered)
			closed := inBackground(func() { k.Close() })
			within(t, "Close did not stop the drive", k.bgCtx.Done())
			close(gate.release)
			within(t, "Close did not return", closed)

			var drives atomic.Int32
			next := open("next", gate.Store, func() { drives.Add(1) }, func() {})
			defer next.Close()
			if _, _, err := next.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			if n := drives.Load(); n != c.drives {
				t.Fatalf("the next process replayed the workflow %d times before its wait settled: want %d", n, c.drives)
			}
			if err := next.Signal(ctx, waiting(t, next), "go", "yes"); err != nil {
				t.Fatal(err)
			}
			if out, err := Await[string](ctx, next, "w"); err != nil || out != "yes" {
				t.Fatalf("the workflow, its wait settled: %q, %v", out, err)
			}
		})
	}
}

// waiting is the workflow that waits for the signal go: w, or its child.
func waiting(t *testing.T, k *Kairo) string {
	t.Helper()
	calls, err := k.Children(context.Background(), "w")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range calls {
		if r.Plan == planWorkflow {
			return r.RunID
		}
	}
	return "w"
}
