package kairo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/r-hashi01/kairo/httpaction"
)

// ADR 0097: an id used again, after its earlier run's tree was removed
// (ADR 0054), is another run. What was begun for the earlier run and comes
// late (a handler's outcome, a callback, a timer, a recovery read before,
// the earlier run's workflow drive) changes nothing of the new run.

const reusedID = "reused"

// reuse is a process whose finished trees are removed a minute after they
// finish, with leases that do not expire in a test.
func reuse(t *testing.T, opts Options) (*Kairo, *MemStore) {
	t.Helper()
	mem := NewMemStore()
	opts.Store, opts.KeepFinished = mem, time.Minute
	if opts.Lease == 0 {
		opts.Lease = time.Hour
	}
	k, err := Open(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { k.Close() })
	return k, mem
}

// again cancels workflow reusedID's run, lets its tree be removed, and
// starts workflow w again with the same id and input.
func again(t *testing.T, k *Kairo) {
	t.Helper()
	ctx := context.Background()
	synctest.Wait()
	if err := k.Cancel(ctx, reusedID); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	time.Sleep(2 * time.Minute)
	if err := k.rt.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Get(ctx, reusedID); !errors.Is(err, ErrUnknownRun) {
		t.Fatalf("the earlier run was not removed: %v", err)
	}
	if _, err := k.Submit(ctx, "w", "x", WithID(reusedID)); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
}

// onlyCall is workflow reusedID's one call.
func onlyCall(t *testing.T, k *Kairo) RunInfo {
	t.Helper()
	kids, err := k.Children(context.Background(), reusedID)
	if err != nil || len(kids) != 1 {
		t.Fatalf("calls of the run: %+v, %v", kids, err)
	}
	return kids[0]
}

func stepLease(t *testing.T, mem *MemStore, run string) LeaseRow {
	t.Helper()
	all, err := mem.ExpiredLeases(context.Background(), math.MaxInt64, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range all {
		if l.Run == run && l.Act != 0 {
			return l
		}
	}
	t.Fatalf("no step lease of %s in %+v", run, all)
	return LeaseRow{}
}

// gated: the first attempt (the earlier run's) returns what old gives, and
// ignores cancellation; the later ones what next gives.
func gated(calls *atomic.Int32, old, next chan string) func(*TaskContext, string) (string, error) {
	return func(tc *TaskContext, in string) (string, error) {
		if calls.Add(1) == 1 {
			return <-old, nil
		}
		return <-next, nil
	}
}

func TestLateOutcomeOfAnEarlierRunChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		k, mem := reuse(t, Options{})
		var calls atomic.Int32
		old, next := make(chan string), make(chan string)
		Action(k, "held", Unprotected, gated(&calls, old, next))
		Workflow(k, "w", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "held", in) })
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := k.Submit(ctx, "w", "x", WithID(reusedID)); err != nil {
			t.Fatal(err)
		}
		again(t, k)
		call := onlyCall(t, k)
		held := stepLease(t, mem, call.RunID)
		old <- "old" // the earlier run's handler returns now
		synctest.Wait()
		if c := onlyCall(t, k); c.Status != "running" {
			t.Fatalf("the new run's call after the earlier outcome: %s %s", c.Status, c.Output)
		}
		if l := stepLease(t, mem, call.RunID); l != held {
			t.Fatalf("the new attempt's lease changed: %+v, was %+v", l, held)
		}
		next <- "new"
		out, err := Await[string](ctx, k, reusedID)
		if err != nil || out != "new" {
			t.Fatalf("the new run: %q, %v", out, err)
		}
		if n := calls.Load(); n != 2 {
			t.Fatalf("handler calls: %d", n)
		}
	})
}

func TestCallbackOfAnEarlierRunChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		const secret = "s3cret"
		k, _ := reuse(t, Options{HTTP: HTTPOptions{Secret: secret}})
		var calls atomic.Int32
		old, next := make(chan string), make(chan string)
		Action(k, "held", Unprotected, gated(&calls, old, next))
		Workflow(k, "w", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "held", in) })
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := k.Submit(ctx, "w", "x", WithID(reusedID)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		oldGen := onlyCall(t, k).generation
		again(t, k)
		call := onlyCall(t, k)
		if call.generation == "" || call.generation == oldGen {
			t.Fatalf("generations: earlier %q, new %q", oldGen, call.generation)
		}
		callback := func(gen string, output string) int {
			body, _ := json.Marshal(map[string]any{"run_id": call.RunID, "act": 1, "attempt": 1,
				"result": map[string]any{"output": json.RawMessage(`"` + output + `"`)}})
			url := "/kairo/callback"
			if gen != "" {
				url += "?" + callbackGenerationParam + "=" + gen
			}
			req := httptest.NewRequest(http.MethodPost, url, bytes.NewReader(body))
			req.Header.Set("Kairo-Signature", httpaction.Sign(secret, body, time.Now()))
			rec := httptest.NewRecorder()
			k.Handler().ServeHTTP(rec, req)
			return rec.Code
		}
		// The earlier run's (a callback URL made for it), and one made before
		// generations (no generation): neither applies.
		for _, gen := range []string{oldGen, ""} {
			if code := callback(gen, "old"); code != http.StatusNotFound {
				t.Fatalf("callback of generation %q: %d", gen, code)
			}
			synctest.Wait()
			if c := onlyCall(t, k); c.Status != "running" {
				t.Fatalf("the new run's call after a callback of generation %q: %s %s", gen, c.Status, c.Output)
			}
		}
		// The new run's own applies.
		if code := callback(call.generation, "cb"); code != http.StatusOK {
			t.Fatalf("the new run's callback: %d", code)
		}
		out, err := Await[string](ctx, k, reusedID)
		if err != nil || out != "cb" {
			t.Fatalf("the new run: %q, %v", out, err)
		}
		close(old)
		close(next)
	})
}

func TestTimerOfAnEarlierRunChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		k, mem := reuse(t, Options{})
		var calls atomic.Int32
		Action(k, "flaky", Unprotected, func(tc *TaskContext, in string) (string, error) {
			calls.Add(1)
			return "", Retryable(errors.New("not yet"))
		}, MaxAttempts(3), Backoff(time.Hour))
		Workflow(k, "w", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "flaky", in) })
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := k.Submit(ctx, "w", "x", WithID(reusedID)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		timers := func() []TimerRow {
			all, err := mem.DueTimers(ctx, math.MaxInt64, 100)
			if err != nil {
				t.Fatal(err)
			}
			return all
		}
		earlier := timers()
		if len(earlier) != 1 {
			t.Fatalf("the earlier run's backoff timers: %+v", earlier)
		}
		again(t, k)
		armed := timers()
		if len(armed) != 1 || armed[0].Timer != earlier[0].Timer || armed[0].Generation == earlier[0].Generation {
			t.Fatalf("the new run's timers %+v, the earlier run's %+v", armed, earlier)
		}
		// The earlier run's timer, fired late (as its process held it).
		if err := k.rt.fire(ctx, earlier[0]); !errors.Is(err, errStaleRun) {
			t.Fatalf("firing the earlier run's timer: %v", err)
		}
		synctest.Wait()
		if n := calls.Load(); n != 2 {
			t.Fatalf("attempts: %d (the new run's second started early)", n)
		}
		if after := timers(); len(after) != 1 || after[0] != armed[0] {
			t.Fatalf("the new run's timer after: %+v, was %+v", after, armed)
		}
	})
}

func TestRecoveryReadForAnEarlierRunChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		k, mem := reuse(t, Options{})
		var calls atomic.Int32
		old, next := make(chan string), make(chan string)
		Action(k, "held", Unprotected, gated(&calls, old, next))
		Workflow(k, "w", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "held", in) })
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := k.Submit(ctx, "w", "x", WithID(reusedID)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// A sweep read the earlier run's step lease (as expired) ...
		read := stepLease(t, mem, onlyCall(t, k).RunID)
		again(t, k)
		held := stepLease(t, mem, read.Run)
		if held.Generation == read.Generation {
			t.Fatalf("the leases share a generation: %+v %+v", held, read)
		}
		// ... and takes it up only now, or puts it off.
		if err := k.rt.recover(ctx, read); !errors.Is(err, errStaleRun) {
			t.Fatalf("recovering the earlier run's lease: %v", err)
		}
		putOff := read
		putOff.Owner, putOff.Until = "", 1
		if err := mem.HandOver(ctx, putOff); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if l := stepLease(t, mem, read.Run); l != held {
			t.Fatalf("the new attempt's lease: %+v, was %+v", l, held)
		}
		if c := onlyCall(t, k); c.Status != "running" || calls.Load() != 2 {
			t.Fatalf("the new run's call: %s, attempts %d", c.Status, calls.Load())
		}
		next <- "new"
		if out, err := Await[string](ctx, k, reusedID); err != nil || out != "new" {
			t.Fatalf("the new run: %q, %v", out, err)
		}
		close(old)
	})
}

func TestDriveOfAnEarlierRunChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		k, _ := reuse(t, Options{})
		var drives, calls atomic.Int32
		oldDrive, newDrive := make(chan struct{}), make(chan struct{})
		var oldErr atomic.Value
		Action(k, "a", Unprotected, func(tc *TaskContext, in string) (string, error) {
			calls.Add(1)
			return "from " + in, nil
		})
		Workflow(k, "w", func(ctx *Context, in string) (string, error) {
			if drives.Add(1) == 1 {
				<-oldDrive // the earlier run's drive, past its run's end
				out, err := Call[string](ctx, "a", "earlier")
				if err != nil {
					oldErr.Store(err)
				}
				return out, err
			}
			<-newDrive
			return Call[string](ctx, "a", "new")
		})
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := k.Submit(ctx, "w", "x", WithID(reusedID)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		ri, err := k.Get(ctx, reusedID)
		if err != nil {
			t.Fatal(err)
		}
		oldGen := ri.generation
		again(t, k)
		if n := drives.Load(); n != 2 {
			t.Fatalf("drives: %d (the new run was not driven while the earlier run's drive went on)", n)
		}
		close(oldDrive)
		synctest.Wait()
		if kids, err := k.Children(ctx, reusedID); err != nil || len(kids) != 0 {
			t.Fatalf("children of the new run made by the earlier run's drive: %+v, %v", kids, err)
		}
		if ri, err := k.Get(ctx, reusedID); err != nil || ri.Status != "running" {
			t.Fatalf("the new run after the earlier run's drive: %+v, %v", ri, err)
		}
		if n := calls.Load(); n != 0 {
			t.Fatalf("calls: %d", n)
		}
		// What that drive does when it ends: it finishes, cancels, settles
		// the tree of the run it drove, not of the new one.
		if err := k.runs.signalGen(ctx, reusedID, oldGen, "done", map[string]any{"ok": true, "value": "earlier"}); !errors.Is(err, errStaleRun) {
			t.Fatalf("finishing for the earlier run: %v", err)
		}
		if err := k.runs.cancelGen(ctx, reusedID, oldGen); !errors.Is(err, errStaleRun) {
			t.Fatalf("cancelling for the earlier run: %v", err)
		}
		q, err := callRequest(planCall+"a", json.RawMessage(`"earlier"`), "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := k.rt.run(ctx, planCall+"a", map[string]any{"in": "earlier"}, reusedID+"/made-by-earlier", runSpec{parent: reusedID, parentGen: oldGen, request: q}); !errors.Is(err, errStaleRun) {
			t.Fatalf("a child made for the earlier run: %v", err)
		}
		close(newDrive)
		if out, err := Await[string](ctx, k, reusedID); err != nil || out != "from new" {
			t.Fatalf("the new run: %q, %v", out, err)
		}
		call := onlyCall(t, k)
		if err := k.settleDescendants(ctx, reusedID, oldGen); err != nil {
			t.Fatal(err)
		}
		if c := onlyCall(t, k); c.Status != call.Status {
			t.Fatalf("the new run's call after settling the earlier run's tree: %s, was %s", c.Status, call.Status)
		}
		if err, _ := oldErr.Load().(error); !errors.Is(err, errStaleRun) && !errors.Is(err, ErrCancelled) {
			t.Fatalf("the earlier run's drive's call: %v", err)
		}
	})
}

// stripGenerations makes run id's tree as a version before generations
// left it (ADR 0097).
func stripGenerations(mem *MemStore, ids ...string) {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	for _, id := range ids {
		r := mem.runs[id]
		r.Generation, r.ParentGeneration = "", ""
		for k, t := range mem.timers[id] {
			t.Generation = ""
			mem.timers[id][k] = t
		}
		for k, l := range mem.leases[id] {
			l.Generation = ""
			mem.leases[id][k] = l
		}
	}
}

func TestRunMadeBeforeGenerationsTakesOneWithWhatItHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		mem := NewMemStore()
		// A process of a version before generations made the run, and
		// stopped with its call's step out.
		k1, err := Open(ctx, Options{Store: mem, Owner: "k1", Lease: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		Action(k1, "held", Unprotected, func(tc *TaskContext, in string) (string, error) {
			<-tc.Done()
			return "", tc.Err()
		})
		Workflow(k1, "w", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "held", in) })
		if err := k1.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := k1.Submit(ctx, "w", "x", WithID(reusedID)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		call := onlyCall(t, k1)
		if err := k1.Close(); err != nil {
			t.Fatal(err)
		}
		stripGenerations(mem, reusedID, call.RunID)

		k2, err := Open(ctx, Options{Store: mem, Owner: "k2", Lease: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		defer k2.Close()
		var calls atomic.Int32
		Action(k2, "held", Unprotected, func(tc *TaskContext, in string) (string, error) {
			calls.Add(1)
			return "done", nil
		})
		Workflow(k2, "w", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "held", in) })
		if err := k2.Start(ctx); err != nil {
			t.Fatal(err)
		}
		// A callback the earlier version made carries no generation: it
		// applies to no run. The call is given its generation, with its
		// lease.
		if err := k2.rt.complete(ctx, call.RunID, 1, 1, "", result{Output: json.RawMessage(`"old"`)}); !errors.Is(err, errStaleRun) {
			t.Fatalf("a callback without a generation: %v", err)
		}
		row, err := mem.Get(ctx, call.RunID)
		if err != nil || row.Generation == "" || row.Status != "running" {
			t.Fatalf("the call after: %+v, %v", row, err)
		}
		if l := stepLease(t, mem, call.RunID); l.Generation != row.Generation {
			t.Fatalf("its lease: %+v, generation %s", l, row.Generation)
		}
		// The leases of the stopped process expire. The sweep gives the
		// workflow its generation (and its call its parent's), drives it,
		// and its replay takes the call's step up.
		time.Sleep(2 * time.Minute)
		if err := k2.rt.tick(ctx); err != nil {
			t.Fatal(err)
		}
		out, err := Await[string](ctx, k2, reusedID)
		if err != nil || out != "done" {
			t.Fatalf("the run: %q, %v", out, err)
		}
		wf, err := mem.Get(ctx, reusedID)
		if err != nil || wf.Generation == "" {
			t.Fatalf("the workflow: %+v, %v", wf, err)
		}
		if c := onlyCall(t, k2); c.parentGeneration != wf.Generation || c.Output == nil {
			t.Fatalf("its call: parent generation %q (want %q), %s", c.parentGeneration, wf.Generation, c.Output)
		}
		if n := calls.Load(); n != 1 {
			t.Fatalf("attempts here: %d", n)
		}
	})
}

// A step lease without generation left of a run that is gone (as a version
// before generations could leave it) is of no run: the sweep ends it,
// instead of putting it off forever.
func TestLeaseWithoutGenerationOfNoRunEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		k, mem := reuse(t, Options{Lease: time.Minute})
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		mem.mu.Lock()
		mem.leases["gone"] = map[uint32]LeaseRow{1: {Run: "gone", Act: 1, Attempt: 1, Owner: "stopped", Until: 0}}
		mem.mu.Unlock()
		if err := k.rt.tick(ctx); err != nil {
			t.Fatal(err)
		}
		all, err := mem.ExpiredLeases(ctx, math.MaxInt64, 100)
		if err != nil || len(all) != 0 {
			t.Fatalf("leases after the sweep: %+v, %v", all, err)
		}
	})
}

// A child is advanced only once its parent's replay reached it (ADR 0062),
// and reaching it for an earlier run of the parent's id is not reaching it
// for the run now (ADR 0097). Process A drives the earlier run: its drive
// stays at the call (suspend mode: it waits for this process to be idle,
// and the earlier call's handler goes on), marked as reaching it. B removes
// that tree, runs the id again under a version of w that A has not (so A
// cannot replay it), and stops with the new call's step out. A's sweep must
// not take the new call up: no replay of the new run reached it.
func TestReachOfAnEarlierRunDoesNotAdvanceTheNewRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		mem := NewMemStore()
		open := func(owner, version string, held func(*TaskContext, string) (string, error)) *Kairo {
			k, err := Open(ctx, Options{Store: mem, Owner: owner, Mode: Suspend, KeepFinished: time.Minute, Lease: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			Action(k, "held", Unprotected, held)
			Workflow(k, "w", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "held", in) }, WorkflowVersion(version))
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			return k
		}
		earlier := make(chan struct{})
		var heldInA atomic.Int32
		a := open("a", "v1", func(tc *TaskContext, in string) (string, error) {
			if heldInA.Add(1) == 1 {
				<-earlier // the earlier run's handler: goes on past its run
			}
			return "from a", nil
		})
		defer func() { close(earlier); a.Close() }()
		go func() { _, _ = Run[string](ctx, a, "w", "x", WithID(reusedID)) }()
		synctest.Wait()

		b := open("b", "v2", func(tc *TaskContext, in string) (string, error) {
			<-tc.Done() // runs until b stops
			return "", tc.Err()
		})
		if err := b.Cancel(ctx, reusedID); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Minute)
		if err := b.rt.tick(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Get(ctx, reusedID); !errors.Is(err, ErrUnknownRun) {
			t.Fatalf("the earlier run was not removed: %v", err)
		}
		go func() { _, _ = Run[string](ctx, b, "w", "x", WithID(reusedID)) }()
		synctest.Wait()
		call := onlyCall(t, b)
		b.Close()
		synctest.Wait()
		events := func() int {
			mem.mu.Lock()
			defer mem.mu.Unlock()
			return len(mem.events[call.RunID])
		}
		before := events()

		time.Sleep(2 * time.Minute) // b's leases expire
		if err := a.rt.tick(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if after := events(); after != before {
			t.Fatalf("the new run's call, which no replay of the new run reached, went on: %d events, was %d", after, before)
		}
		if n := heldInA.Load(); n != 1 {
			t.Fatalf("held ran %d times in a", n)
		}
	})
}

// A drive begun for a run of an id (its generation given) that goes on
// after that run's tree was removed makes no run of the id (ADR 0097):
// what it would make is a new run, which the drive is not of. Its run's
// existence and generation are checked in the transaction that would
// make one. The id is then free for a new run as usual.
func TestDriveOfARemovedRunMakesNoRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		k, _ := reuse(t, Options{})
		var drives atomic.Int32
		Workflow(k, "w", func(ctx *Context, in string) (string, error) {
			drives.Add(1)
			return "done " + in, nil
		})
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if out, err := Run[string](ctx, k, "w", "x", WithID(reusedID)); err != nil || out != "done x" {
			t.Fatalf("the earlier run: %q, %v", out, err)
		}
		ri, err := k.Get(ctx, reusedID)
		if err != nil {
			t.Fatal(err)
		}
		earlierGen := ri.generation
		time.Sleep(2 * time.Minute)
		if err := k.rt.tick(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := k.Get(ctx, reusedID); !errors.Is(err, ErrUnknownRun) {
			t.Fatalf("the earlier run was not removed: %v", err)
		}
		// The earlier run's drive goes on now (as one begun with its start,
		// holding the drive lease's token).
		raw, _ := json.Marshal("x")
		if _, err := k.drive(ctx, reusedID, earlierGen, "w", raw, "", 1); !errors.Is(err, errStaleRun) {
			t.Fatalf("the earlier run's drive: %v", err)
		}
		if _, err := k.Get(ctx, reusedID); !errors.Is(err, ErrUnknownRun) {
			t.Fatalf("the earlier run's drive made a run of the id: %v", err)
		}
		if n := drives.Load(); n != 1 {
			t.Fatalf("the workflow ran %d times", n)
		}
		// A new run of the id is made and goes on as usual.
		if out, err := Run[string](ctx, k, "w", "y", WithID(reusedID)); err != nil || out != "done y" {
			t.Fatalf("the new run: %q, %v", out, err)
		}
		if ri, err := k.Get(ctx, reusedID); err != nil || ri.generation == "" || ri.generation == earlierGen {
			t.Fatalf("the new run: %+v, %v", ri, err)
		}
	})
}
