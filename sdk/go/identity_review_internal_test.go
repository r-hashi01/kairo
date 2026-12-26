package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// memState is the whole MemStore.
type memState struct {
	runs   map[string]RunRow
	events map[string]int
	timers map[string]map[uint32]TimerRow
	leases map[string]map[uint32]LeaseRow
}

func memSnapshot(m *MemStore) memState {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := memState{runs: map[string]RunRow{}, events: map[string]int{}, timers: map[string]map[uint32]TimerRow{}, leases: map[string]map[uint32]LeaseRow{}}
	for id, r := range m.runs {
		st.runs[id] = *copyRow(r)
		st.events[id] = len(m.events[id])
		st.timers[id] = maps.Clone(m.timers[id])
		st.leases[id] = maps.Clone(m.leases[id])
	}
	return st
}

// A submission with Parent that a child made before generations refuses
// changes nothing: not its parent's generation either (the parent is given
// one only for a run to be made under it), nor the child's (ADR 0097,
// 0099).
func TestRefusedAttachedChildChangesNoGeneration(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	k, err := Open(ctx, Options{Store: mem, Mode: Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	Workflow(k, "hold", func(ctx *Context, _ any) (string, error) { return WaitFor[string](ctx, "go") })
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Submit(ctx, "hold", nil, WithID("parent")); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Submit(ctx, "hold", "a", WithID("child"), Parent("parent")); err != nil {
		t.Fatal(err)
	}
	// Both made before generations (ADR 0097): none on the rows, their
	// waits, timers and leases.
	mem.mu.Lock()
	for _, r := range mem.runs {
		r.Generation, r.ParentGeneration = "", ""
	}
	for _, ts := range mem.timers {
		for k, t := range ts {
			t.Generation = ""
			ts[k] = t
		}
	}
	for _, ls := range mem.leases {
		for k, l := range ls {
			l.Generation = ""
			ls[k] = l
		}
	}
	mem.mu.Unlock()
	before := memSnapshot(mem)
	_, err = k.Submit(ctx, "hold", "b", WithID("child"), Parent("parent"))
	var m *RequestMismatchError
	if !errors.As(err, &m) || m.RunID != "child" {
		t.Fatalf("another input: %v", err)
	}
	if after := memSnapshot(mem); !reflect.DeepEqual(before, after) {
		t.Fatalf("the refusal changed the store:\nbefore %+v\nafter  %+v", before, after)
	}
	// A new child under the parent: the parent is given its generation
	// then, and the child made under it.
	if _, err := k.Submit(ctx, "hold", "c", WithID("child-2"), Parent("parent")); err != nil {
		t.Fatal(err)
	}
	p, _ := mem.Get(ctx, "parent")
	c, _ := mem.Get(ctx, "child-2")
	if p == nil || c == nil || p.Generation == "" || c.ParentGeneration != p.Generation {
		t.Fatalf("the parent %+v, the new child %+v", p, c)
	}
}

// gateStore stops a transaction on run id, before it reads the run, until
// released.
type gateStore struct {
	*MemStore
	id      string
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
	armedAt atomic.Bool // armed once: checks after it are counted
	// inTx, if set, is called in each transaction on id once its function
	// has returned (with its error): before the store commits or rolls
	// back. ctx is the transaction's: a drive's Context for a check.
	inTx func(ctx context.Context, err error)
	// committed, if set, is called once each transaction on id has ended:
	// after the store committed it (err nil) or rolled it back.
	committed func(ctx context.Context, err error)
}

func (s *gateStore) WithRun(ctx context.Context, id string, fn func(*RunRow) (*Changes, error)) error {
	if id == s.id && s.armed.CompareAndSwap(true, false) {
		close(s.entered)
		<-s.release
	}
	if id == s.id && s.inTx != nil {
		inner := fn
		fn = func(row *RunRow) (*Changes, error) {
			ch, err := inner(row)
			s.inTx(ctx, err)
			return ch, err
		}
	}
	err := s.MemStore.WithRun(ctx, id, fn)
	if id == s.id && s.committed != nil {
		s.committed(ctx, err)
	}
	return err
}

// A replay's reach of a call is published once the call is checked with
// its request, or made: not before. Stopped just before its check, the
// call may not be recovered (mayAdvance false); refused, it never may; a
// call checked, or made, may as before (ADR 0062, 0099).
func TestReachIsPublishedOnceChecked(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		replay string
		match  bool
	}{{"mismatch", "9007199254740993", false}, {"match", "9007199254740992", true}} {
		t.Run(tc.name, func(t *testing.T) {
			var now atomic.Int64
			now.Store(time.Now().UnixMilli())
			s := &gateStore{MemStore: NewMemStore(), entered: make(chan struct{}), release: make(chan struct{})}
			k, err := Open(ctx, Options{Store: s, Mode: Suspend, Lease: time.Minute, Now: func() time.Time { return time.UnixMilli(now.Load()) }})
			if err != nil {
				t.Fatal(err)
			}
			gate := make(chan struct{})
			out1 := make(chan struct{}, 1) // the step of the call w2 makes runs
			// Released whatever the test does (a failure, or a mutation
			// that keeps a step from coming), before the process closes.
			var releaseOnce, gateOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(s.release) }) }
			open := func() { gateOnce.Do(func() { close(gate) }) }
			defer k.Close()
			defer open()
			defer release()
			Action(k, "pay", Real, func(_ *TaskContext, amount json.Number) (string, error) {
				if amount == "1" {
					out1 <- struct{}{}
					<-gate // a call that is out
				}
				return "paid " + amount.String(), nil
			})
			var amount atomic.Value
			amount.Store("9007199254740992")
			var drives atomic.Int32
			Workflow(k, "w", func(ctx *Context, _ any) (string, error) {
				out, err := Call[string](ctx, "pay", json.Number(amount.Load().(string)))
				if drives.Add(1) == 1 {
					return "", RetryWorkflow(errors.New("replay me"))
				}
				return out, err
			})
			Workflow(k, "w2", func(ctx *Context, _ any) (string, error) { return Call[string](ctx, "pay", json.Number("1")) })
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := Run[string](ctx, k, "w", nil, WithID("w")); !errors.Is(err, ErrSuspended) {
				t.Fatalf("the first drive: %v", err)
			}
			pay := callID("w", planCall+"pay", "9007199254740992", 0)
			wRow, err := s.MemStore.Get(ctx, "w")
			if err != nil || wRow == nil {
				t.Fatalf("w: %v", err)
			}
			// In the transaction that checks the call, refused, the reach is
			// never published, not even until the store rolls back: another
			// goroutine could recover the call meanwhile.
			// A drive's check of the call counts once its transaction has
			// committed. In a transaction that checked it and has not yet
			// committed, its reach is not published, unless an earlier
			// check committed (another drive of w may be under way).
			var publishedRefused, refusedOnce, publishedUncommitted atomic.Bool
			var checks atomic.Int32
			s.committed = func(ctx context.Context, err error) {
				if _, drive := ctx.(*Context); drive && err == nil && s.armedAt.Load() {
					checks.Add(1)
				}
			}
			s.inTx = func(ctx context.Context, err error) {
				if refused(err) {
					refusedOnce.Store(true)
				}
				if _, drive := ctx.(*Context); drive && err == nil && s.armedAt.Load() && checks.Load() == 0 && k.rt.reachedBy(pay, wRow.Generation) {
					publishedUncommitted.Store(true)
				}
				if err != nil && k.rt.reachedBy(pay, wRow.Generation) {
					publishedRefused.Store(true)
				}
			}
			amount.Store(tc.replay)
			s.id = pay
			s.armedAt.Store(true)
			s.armed.Store(true)
			now.Add(2 * time.Minute.Milliseconds()) // its lease, given up, expires
			res := make(chan error, 1)
			var out string
			go func() {
				var err error
				out, err = Run[string](ctx, k, "w", nil, WithID("w"))
				res <- err
			}()
			select {
			case <-s.entered:
			case err := <-res:
				t.Fatalf("the replay returned before it reached the call: %q, %v", out, err)
			}
			// The drive stopped here has not checked the call. Another drive
			// of w may be under way too (the retry the first asked for, or
			// the one its call's outcome starts): it may have checked the
			// call (and published its reach), or finished w (then no reach
			// matters). A reach published means some drive's check of the
			// call committed first: none is published before a check.
			if ok, err := k.rt.mayAdvance(ctx, pay, false); ok && checks.Load() == 0 {
				t.Fatalf("before its check: may advance %v, %v, though no drive's check of the call committed", ok, err)
			}
			release()
			err = <-res
			if publishedUncommitted.Load() {
				t.Fatal("the reach was published in the transaction that checked the call, before it committed")
			}
			// The retry the first drive asked for may drive w too, and hold
			// its drive lease: Run then returns ErrSuspended, and that drive
			// is the one that reaches the call.
			if tc.match {
				if errors.Is(err, ErrSuspended) {
					waitCondition(t, func() bool { r, _ := s.Get(ctx, "w"); return r != nil && r.Status == "completed" })
					r, _ := s.Get(ctx, "w")
					out, err = string(r.Output), nil
					if out != `"paid 9007199254740992"` {
						t.Fatalf("the replay: %s", out)
					}
					return
				}
				if err != nil || out != "paid 9007199254740992" {
					t.Fatalf("the replay: %q, %v", out, err)
				}
				return
			}
			if !errors.Is(err, ErrRequestMismatch) && !errors.Is(err, ErrSuspended) {
				t.Fatalf("the replay: %v", err)
			}
			waitCondition(t, refusedOnce.Load)
			if publishedRefused.Load() {
				t.Fatal("refused: the reach was published in the transaction that refused the call")
			}
			if ok, err := k.rt.mayAdvance(ctx, pay, false); ok || !errors.Is(err, errParentNotReached) {
				t.Fatalf("refused: may advance %v, %v", ok, err)
			}
			// A call made (by another run): reached, while it is out.
			go func() {
				_, err := Run[string](ctx, k, "w2", nil, WithID("w2"))
				res <- err
			}()
			made := callID("w2", planCall+"pay", "1", 0)
			select {
			case <-out1:
			case err := <-res:
				t.Fatalf("w2 returned before its call's step ran: %v", err)
			}
			// Published once its transaction committed, before its step was
			// carried out: so while the step runs.
			if ok, err := k.rt.mayAdvance(ctx, made, false); !ok {
				t.Fatalf("a call made, its step running: may advance %v, %v (its reach is not published)", ok, err)
			}
			open()
			<-res
		})
	}
}

// Replay checks the records it reaches as a drive does (ADR 0099): one
// made for another request is not used; the evaluation stops at it, and
// nothing is written.
func TestReplayChecksTheRecords(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	k, err := Open(ctx, Options{Store: mem, Mode: Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	Action(k, "pay", Real, func(_ *TaskContext, amount json.Number) (string, error) { return "paid " + amount.String(), nil })
	var amount atomic.Value
	amount.Store("9007199254740992")
	Workflow(k, "w", func(ctx *Context, _ any) (string, error) {
		return Call[string](ctx, "pay", json.Number(amount.Load().(string)))
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if out, err := Run[string](ctx, k, "w", nil, WithID("w")); err != nil || out != "paid 9007199254740992" {
		t.Fatalf("the run: %q, %v", out, err)
	}
	before := memSnapshot(mem)
	amount.Store("9007199254740993")
	res, err := k.Replay(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	var m *RequestMismatchError
	if res.Outcome != ReplayBoundary || res.Boundary == nil || res.Boundary.Status != "mismatch" || res.Output != nil ||
		!errors.As(res.Err, &m) || !errors.Is(res.Err, ErrRequestMismatch) {
		t.Fatalf("the replay with another amount: %+v", res)
	}
	if after := memSnapshot(mem); !reflect.DeepEqual(before, after) {
		t.Fatal("the replay wrote")
	}
	amount.Store("9007199254740992")
	if res, err := k.Replay(ctx, "w"); err != nil || res.Outcome != ReplayCompleted || string(res.Output) != strconv.Quote("paid 9007199254740992") {
		t.Fatalf("the replay with its amount: %+v %v", res, err)
	}
}

// drifting is JSON that changes each time it is made: 9007199254740992,
// then 9007199254740993, ...
type drifting struct{ n *atomic.Int64 }

func (d drifting) MarshalJSON() ([]byte, error) {
	return []byte(strconv.FormatInt(9007199254740992+d.n.Add(1)-1, 10)), nil
}

// A call's or a child's input is made JSON once: its id, its row's input,
// its digest and what its handler (or function) gets are all of that text
// (ADR 0099).
func TestInputIsMadeJSONOnce(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	k, err := Open(ctx, Options{Store: mem, Mode: Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var got atomic.Value
	Action(k, "pay", Real, func(_ *TaskContext, amount json.Number) (string, error) {
		got.Store(amount.String())
		return "paid", nil
	})
	var kid atomic.Value
	Workflow(k, "kid", func(_ *Context, amount json.Number) (string, error) {
		kid.Store(amount.String())
		return "", nil
	})
	var n1, n2, n3 atomic.Int64
	Workflow(k, "w", func(ctx *Context, _ any) (string, error) {
		if _, err := Call[string](ctx, "pay", drifting{&n1}); err != nil {
			return "", err
		}
		_, err := Child[string](ctx, "kid", drifting{&n2})
		return "", err
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := Run[string](ctx, k, "w", drifting{&n3}, WithID("w")); err != nil {
		t.Fatal(err)
	}
	const first = "9007199254740992"
	for _, c := range []struct {
		id, kind, name, plan string
		input                string
		n                    *atomic.Int64
	}{
		{callID("w", planCall+"pay", first, 0), requestAction, "pay", planCall + "pay", `{"in":` + first + `}`, &n1},
		{callID("w", planWorkflow+"/kid", first, 0), requestWorkflow, "kid", planWorkflow, "", &n2},
		{"w", requestWorkflow, "w", planWorkflow, "", &n3},
	} {
		row, err := mem.Get(ctx, c.id)
		if err != nil || row == nil {
			t.Fatalf("no run %s (made JSON %d times): %v", c.id, c.n.Load(), err)
		}
		_, _, _, in, ok := rowRequest(row)
		if !ok || string(in) != first || c.input != "" && string(row.Input) != c.input {
			t.Fatalf("%s keeps %s", c.id, row.Input)
		}
		if q := mustRequest(t, c.kind, c.name, nil, first); row.InputDigest != q.digest {
			t.Fatalf("%s: its digest is not its input's", c.id)
		}
		if c.n.Load() != 1 {
			t.Fatalf("%s: made JSON %d times", c.id, c.n.Load())
		}
	}
	if got.Load() != first || kid.Load() != first {
		t.Fatalf("the handler got %v, the child %v", got.Load(), kid.Load())
	}
}

// afterCheckStore runs then once, right after the first transaction on id
// that found a run of it, once armed.
type afterCheckStore struct {
	*MemStore
	id    string
	armed atomic.Bool
	then  func(ctx context.Context)
}

func (s *afterCheckStore) WithRun(ctx context.Context, id string, fn func(*RunRow) (*Changes, error)) error {
	found := false
	err := s.MemStore.WithRun(ctx, id, func(row *RunRow) (*Changes, error) {
		found = row != nil
		return fn(row)
	})
	if err == nil && found && id == s.id && s.armed.CompareAndSwap(true, false) {
		s.then(ctx)
	}
	return err
}

// A call a replay reached and checked gives its result, not that of
// another run of its id made after the check (ADR 0097, 0099).
func TestCallResultIsOfTheCallChecked(t *testing.T) {
	ctx := context.Background()
	var now atomic.Int64
	now.Store(time.Now().UnixMilli())
	s := &afterCheckStore{MemStore: NewMemStore()}
	k, err := Open(ctx, Options{Store: s, Mode: Suspend, Lease: time.Minute, Now: func() time.Time { return time.UnixMilli(now.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var paid atomic.Int32
	Action(k, "pay", Unprotected, func(_ *TaskContext, _ int) (string, error) {
		return "paid #" + strconv.Itoa(int(paid.Add(1))), nil
	})
	var drives atomic.Int32
	// What each drive's call gave: the drive that checked the call is the
	// one judged (a later drive may check the call made again, of the same
	// request under the same run, and take it).
	var mu sync.Mutex
	gave := map[int32]string{}
	driveOf := map[*Context]int32{}
	Workflow(k, "w", func(ctx *Context, _ any) (string, error) {
		d := drives.Add(1)
		mu.Lock()
		driveOf[ctx] = d
		mu.Unlock()
		out, err := Call[string](ctx, "pay", 1)
		mu.Lock()
		gave[d] = fmt.Sprintf("%q, %v", out, err)
		mu.Unlock()
		if d == 1 {
			return "", RetryWorkflow(errors.New("replay me"))
		}
		return out, err
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := Run[string](ctx, k, "w", nil, WithID("w")); !errors.Is(err, ErrSuspended) {
		t.Fatalf("the first drive: %v", err)
	}
	pay := callID("w", planCall+"pay", "1", 0)
	var checkedBy atomic.Int32
	s.id = pay
	s.then = func(ctx context.Context) {
		// Right after the replay checked it, the call's run is made again:
		// another run of its id, with another result. The drive that
		// checked it is the one whose Context the store was given.
		c, _ := ctx.(*Context)
		mu.Lock()
		checkedBy.Store(driveOf[c])
		mu.Unlock()
		w, _ := s.Get(ctx, "w")
		s.mu.Lock()
		delete(s.runs, pay)
		delete(s.events, pay)
		s.mu.Unlock()
		q, err := callRequest(planCall+"pay", json.RawMessage("1"), "")
		if err == nil {
			_, err = k.rt.run(ctx, planCall+"pay", map[string]any{"in": 1}, pay, runSpec{parent: "w", parentGen: w.Generation, request: q})
		}
		if err != nil {
			t.Error(err)
		}
		k.rt.idle()
	}
	s.armed.Store(true)
	now.Add(2 * time.Minute.Milliseconds())
	out, err := Run[string](ctx, k, "w", nil, WithID("w"))
	if s.armed.Load() {
		t.Fatalf("the call was not checked: %q, %v", out, err)
	}
	// The drive that checked the call may still be returning from it when
	// another drive's Run has returned.
	waitCondition(t, func() bool { mu.Lock(); defer mu.Unlock(); _, ok := gave[checkedBy.Load()]; return ok })
	mu.Lock()
	got, ok := gave[checkedBy.Load()]
	mu.Unlock()
	if !ok || strings.HasPrefix(got, `"paid #2"`) || strings.HasSuffix(got, "<nil>") {
		t.Fatalf("drive %d, which checked the call, was given %s (Run: %q, %v)", checkedBy.Load(), got, out, err)
	}
}

// Waiting for a call, a drive takes its outcome only: another run of the
// call's id, made while it waited, is not it (ADR 0097, 0099).
func TestCallWaitedForIsTheCallChecked(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	k, err := Open(ctx, Options{Store: mem})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	gate := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(gate) })
	var paid atomic.Int32
	Action(k, "pay", Unprotected, func(_ *TaskContext, _ int) (string, error) {
		n := paid.Add(1)
		if n == 1 {
			<-gate
		}
		return "paid #" + strconv.Itoa(int(n)), nil
	})
	type called struct {
		out string
		err error
	}
	got := make(chan called, 1)
	Workflow(k, "w", func(ctx *Context, _ any) (string, error) {
		out, err := Call[string](ctx, "pay", 1)
		got <- called{out, err}
		return out, err
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Submit(ctx, "w", nil, WithID("w")); err != nil {
		t.Fatal(err)
	}
	pay := callID("w", planCall+"pay", "1", 0)
	waitCondition(t, func() bool { return paid.Load() == 1 })
	// The call's run made again while the drive waits for it, and finished.
	w, _ := mem.Get(ctx, "w")
	mem.mu.Lock()
	delete(mem.runs, pay)
	delete(mem.events, pay)
	delete(mem.leases, pay)
	mem.mu.Unlock()
	q, err := callRequest(planCall+"pay", json.RawMessage("1"), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := k.rt.run(ctx, planCall+"pay", map[string]any{"in": 1}, pay, runSpec{parent: "w", parentGen: w.Generation, request: q}); err != nil {
		t.Fatal(err)
	}
	// What the drive's call gives, once the other run settled: the call's
	// result lost, told apart from the workflow's (ADR 0099).
	c := <-got
	var lost *ResultLostError
	if c.out == "paid #2" || !errors.Is(c.err, ErrResultLost) || !errors.As(c.err, &lost) || lost.Call != pay || lost.Workflow != "w" || lost.Reason != ReasonRunReplaced ||
		!strings.Contains(c.err.Error(), pay) || !strings.Contains(c.err.Error(), "workflow w") {
		t.Fatalf("the call gave %q, %v", c.out, c.err)
	}
	// The workflow returned it: it is not failed for it, and the call is
	// not made again.
	waitCondition(t, func() bool {
		k.mu.Lock()
		defer k.mu.Unlock()
		return len(k.driving) == 0
	})
	release.Do(func() { close(gate) })
	k.rt.idle()
	if ri, err := k.Get(ctx, "w"); err != nil || ri.Finished() {
		t.Fatalf("the workflow: %+v, %v", ri, err)
	}
	if paid.Load() != 2 {
		t.Fatalf("paid %d times", paid.Load())
	}
}
