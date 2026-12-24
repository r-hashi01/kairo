package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/task"
	"github.com/r-hashi01/kairo/wal"
)

const workflowPlan = `{"name":"kairo.workflow","root":{"kind":"wait","id":"done","signal":"done"}}`
const childWaitPlan = `{"name":"child-wait","root":{"kind":"wait","id":"hold","signal":"go"}}`
const childStepPlan = `{"name":"child-step","root":{"kind":"step","id":"work","action":"llm"}}`

func registerParentPlans(t testing.TB, e *Engine) {
	t.Helper()
	mustPlan(t, e, workflowPlan)
	mustPlan(t, e, childWaitPlan)
	mustPlan(t, e, childStepPlan)
}

func TestParentAttachAndSettlementHaveOneOrder(t *testing.T) {
	e := newEngine(t, Config{Shards: 4, DataDir: t.TempDir(), NoSync: true})
	defer e.Close()
	registerParentPlans(t, e)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		parent := "race-parent-" + strconv.Itoa(i)
		child := "race-child-" + strconv.Itoa(i)
		if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", RunID: parent}); err != nil {
			t.Fatal(err)
		}
		ready := make(chan struct{})
		finishErr := make(chan error, 1)
		childErr := make(chan error, 1)
		go func() {
			<-ready
			finishErr <- e.FinishWorkflow(context.Background(), parent, json.RawMessage(`{"ok":true}`))
		}()
		go func() {
			<-ready
			_, err := e.Submit(context.Background(), SubmitRequest{Plan: "child-wait", Tenant: "t", RunID: child, Parent: parent})
			childErr <- err
		}()
		close(ready)
		fe, ce := <-finishErr, <-childErr
		switch {
		case fe == nil && errors.Is(ce, ErrParentUnavailable):
		case errors.Is(fe, ErrChildrenUnsettled) && ce == nil:
			if err := e.CancelTree(context.Background(), child, "settle race child"); err != nil {
				t.Fatal(err)
			}
			wait(t, e, child)
			if err := e.FinishWorkflow(context.Background(), parent, json.RawMessage(`{"ok":true}`)); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("finish=%v child=%v", fe, ce)
		}
		wait(t, e, parent)
	}
}

func TestReusedParentIDAcceptsNewChildren(t *testing.T) {
	e := newEngine(t, Config{Shards: 1, DataDir: t.TempDir(), NoSync: true, RecentRuns: 1})
	defer e.Close()
	registerParentPlans(t, e)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	none := TierNone
	finish := func(id string) {
		if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &none, RunID: id}); err != nil {
			t.Fatal(err)
		}
		if err := e.FinishWorkflow(context.Background(), id, json.RawMessage(`{"ok":true}`)); err != nil {
			t.Fatal(err)
		}
		wait(t, e, id)
	}
	finish("reused-parent")
	finish("evicts-parent")
	if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &none, RunID: "reused-parent"}); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e, SubmitRequest{Plan: "child-wait", Tenant: "t", Tier: &none, RunID: "new-child", Parent: "reused-parent"}); err != nil {
		t.Fatalf("new lifetime retained the old closed flag: %v", err)
	}
}

func TestParentTreeGuardsSettlement(t *testing.T) {
	e := newEngine(t, Config{Shards: 2, DataDir: t.TempDir(), NoSync: true, EvictAfter: time.Millisecond})
	defer e.Close()
	registerParentPlans(t, e)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}

	if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", RunID: "parent"}); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e, SubmitRequest{Plan: "child-wait", Tenant: "t", RunID: "child", Parent: "parent"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		ri, err := e.Get(context.Background(), "child")
		return err == nil && ri.Evicted
	})
	children, err := e.Children(context.Background(), "parent")
	if err != nil || len(children) != 1 || children[0].RunID != "child" || children[0].Parent != "parent" {
		t.Fatalf("children: %+v %v", children, err)
	}
	if err := e.FinishWorkflow(context.Background(), "parent", json.RawMessage(`{"ok":true}`)); !errors.Is(err, ErrChildrenUnsettled) {
		t.Fatalf("finish with an active child: %v", err)
	}
	if err := e.CancelTree(context.Background(), "parent", "stop"); !errors.Is(err, ErrChildrenUnsettled) {
		t.Fatalf("cancel with an active child: %v", err)
	}

	e.Signal("child", "go", json.RawMessage(`{"child":true}`))
	if ri := wait(t, e, "child"); ri.Status != "completed" {
		t.Fatalf("child: %+v", ri)
	}
	children, err = e.Children(context.Background(), "parent")
	if err != nil || len(children) != 1 || children[0].Status != "completed" {
		t.Fatalf("finished child: %+v %v", children, err)
	}
	if err := e.FinishWorkflow(context.Background(), "parent", json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	if ri := wait(t, e, "parent"); ri.Status != "completed" {
		t.Fatalf("parent: %+v", ri)
	}
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "child-wait", Tenant: "t", RunID: "late", Parent: "parent"}); !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("attach after parent settlement: %v", err)
	}
}

func TestChildrenUseCreationOrderWithinOneMillisecond(t *testing.T) {
	at := time.UnixMilli(1_800_000_000_000)
	e := newEngine(t, Config{Shards: 4, DataDir: t.TempDir(), NoSync: true, Now: func() time.Time { return at }})
	defer e.Close()
	registerParentPlans(t, e)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", RunID: "parent"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"z-first", "a-second"} {
		if _, err := submit(e, SubmitRequest{Plan: "child-wait", Tenant: "t", RunID: id, Parent: "parent"}); err != nil {
			t.Fatal(err)
		}
	}
	children, err := e.Children(context.Background(), "parent")
	if err != nil || len(children) != 2 || children[0].RunID != "z-first" || children[1].RunID != "a-second" {
		t.Fatalf("children: %+v %v", children, err)
	}
}

func TestFinishedChildRelationExpiresWithMarker(t *testing.T) {
	defer func(n int) { markerRetireEvery = n }(markerRetireEvery)
	markerRetireEvery = 1
	var skew atomic.Int64
	e := newEngine(t, Config{Shards: 1, DataDir: t.TempDir(), NoSync: true,
		Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }})
	defer e.Close()
	registerParentPlans(t, e)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &ft, RunID: "expiry-parent"}); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e, SubmitRequest{Plan: "child-wait", Tenant: "t", Tier: &ft, RunID: "expiry-child", Parent: "expiry-parent"}); err != nil {
		t.Fatal(err)
	}
	e.Signal("expiry-child", "go", nil)
	wait(t, e, "expiry-child")
	if children, err := e.Children(context.Background(), "expiry-parent"); err != nil || len(children) != 1 {
		t.Fatalf("before expiry: %+v %v", children, err)
	}
	skew.Store(int64(25 * time.Hour))
	if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &ft, RunID: "expiry-trigger"}); err != nil {
		t.Fatal(err)
	}
	if err := e.FinishWorkflow(context.Background(), "expiry-trigger", json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	wait(t, e, "expiry-trigger")
	waitFor(t, func() bool {
		children, err := e.Children(context.Background(), "expiry-parent")
		return err == nil && len(children) == 0
	})
}

func TestRecoveredChildWaitsUntilReached(t *testing.T) {
	dir := t.TempDir()
	ft := TierFile
	start := func() *Engine {
		e := newEngine(t, Config{Shards: 2, DataDir: dir, NoSync: true})
		registerParentPlans(t, e)
		return e
	}

	e1 := start()
	if err := e1.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e1, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &ft, RunID: "parent"}); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e1, SubmitRequest{Plan: "child-step", Tenant: "t", Tier: &ft, RunID: "child", Parent: "parent"}); err != nil {
		t.Fatal(err)
	}
	e1.Close()

	e2 := start()
	defer e2.Close()
	dispatched := make(chan string, 2)
	e2.RegisterExecutor([]string{"llm"}, 1, ExecutorFunc(func(_ context.Context, tk *task.Task, _ func([]byte)) task.Result {
		dispatched <- tk.RunID
		return task.Result{Output: json.RawMessage(`{"ok":true}`)}
	}))
	if err := e2.Start(); err != nil {
		t.Fatal(err)
	}

	// A known task sent after recovery is the first dispatch. With one worker,
	// this also proves that recovery did not enqueue the unreached child.
	if _, err := submit(e2, SubmitRequest{Plan: "child-step", Tenant: "t", RunID: "probe"}); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-dispatched:
		if id != "probe" {
			t.Fatalf("recovered child dispatched before it was reached: %s", id)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("probe was not dispatched")
	}
	wait(t, e2, "probe")

	children, err := e2.Children(context.Background(), "parent")
	if err != nil || len(children) != 1 || children[0].RunID != "child" || children[0].Parent != "parent" {
		t.Fatalf("children after restart: %+v %v", children, err)
	}
	res, err := e2.Submit(context.Background(), SubmitRequest{Plan: "child-step", Tenant: "t", Tier: &ft, RunID: "child", Parent: "parent"})
	if err != nil || !res.Existing {
		t.Fatalf("reach recovered child: %+v %v", res, err)
	}
	select {
	case id := <-dispatched:
		if id != "child" {
			t.Fatalf("dispatch after reach: %s", id)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("reached child was not dispatched")
	}
	if ri := wait(t, e2, "child"); ri.Status != "completed" {
		t.Fatalf("child after restart: %+v", ri)
	}
	if err := e2.FinishWorkflow(context.Background(), "parent", json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	if ri := wait(t, e2, "parent"); ri.Status != "completed" {
		t.Fatalf("parent after restart: %+v", ri)
	}
}

// Issue 246: a recovered tree keeps its children, in whatever order the
// shards recover the parent and the child: Children lists the child, and
// the parent's settlement waits for an unfinished one (ADR 0067).
func TestRecoveredTreeKeepsItsChildren(t *testing.T) {
	for _, tc := range []struct {
		parentShard, childShard int
		done                    bool
	}{{1, 0, false}, {0, 1, false}, {0, 0, false}, {0, 0, true}, {1, 0, true}, {0, 1, true}} {
		t.Run(fmt.Sprintf("parent%d-child%d-done%v", tc.parentShard, tc.childShard, tc.done), func(t *testing.T) {
			st := newSharedStorage()
			start := func() *Engine {
				cfg := st.config()
				cfg.Shards = 2
				e := newEngine(t, cfg)
				registerParentPlans(t, e)
				if err := e.Start(); err != nil {
					t.Fatal(err)
				}
				return e
			}
			e := start()
			n := 0
			p, c := idOn(e, tc.parentShard, &n), idOn(e, tc.childShard, &n)
			ft := TierFile
			ctx := context.Background()
			if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &ft, RunID: p}); err != nil {
				t.Fatal(err)
			}
			if _, err := submit(e, SubmitRequest{Plan: "child-wait", Tenant: "t", Tier: &ft, RunID: c, Parent: p, KeepOutput: true}); err != nil {
				t.Fatal(err)
			}
			if tc.done {
				e.Signal(c, "go", json.RawMessage("1"))
				wait(t, e, c)
				waitFor(t, func() bool { _, ok := e.marker(c); return ok })
			}
			e.Close()
			e = start()
			defer e.Close()
			if kids, err := e.Children(ctx, p); err != nil || len(kids) != 1 || kids[0].RunID != c {
				t.Fatalf("children after the restart: %+v %v", kids, err)
			}
			if tc.done {
				return
			}
			if err := e.CancelTree(ctx, p, "x"); !errors.Is(err, ErrChildrenUnsettled) {
				t.Fatalf("the parent cancelled with its child going on: %v", err)
			}
			if err := e.FinishWorkflow(ctx, p, json.RawMessage(`{"ok":true}`)); !errors.Is(err, ErrChildrenUnsettled) {
				t.Fatalf("the parent finished with its child going on: %v", err)
			}
		})
	}
}

// Issue 246: a new run of a parent's id, once the earlier run's marker
// expired, does not take the earlier run's children, then and after a
// restart.
func TestNewRunOfAParentIDHasNoEarlierChildren(t *testing.T) {
	st := newSharedStorage()
	start := func() *Engine {
		e := newEngine(t, st.config())
		registerParentPlans(t, e)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := start()
	ft := TierFile
	ctx := context.Background()
	if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &ft, RunID: "p"}); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e, SubmitRequest{Plan: "child-wait", Tenant: "t", Tier: &ft, RunID: "c", Parent: "p", KeepOutput: true}); err != nil {
		t.Fatal(err)
	}
	e.Signal("c", "go", json.RawMessage("1"))
	wait(t, e, "c")
	if err := e.FinishWorkflow(ctx, "p", json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	wait(t, e, "p")
	e.Close()
	st.skew.Store(int64(25 * time.Hour)) // the earlier run's markers expire
	e = start()
	if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &ft, RunID: "p"}); err != nil {
		t.Fatal(err)
	}
	if kids, err := e.Children(ctx, "p"); err != nil || len(kids) != 0 {
		t.Fatalf("the new run's children: %+v %v", kids, err)
	}
	e.Close()
	e = start()
	defer e.Close()
	if kids, err := e.Children(ctx, "p"); err != nil || len(kids) != 0 {
		t.Fatalf("the new run's children after a restart: %+v %v", kids, err)
	}
}

// A child that outlived the run of its parent it was attached to (that run
// ended without it: an unguarded cancel) is not a child of the parent's
// next run, before and after a restart, in whatever order the shards
// recover them: neither listed nor waited for. The child itself is kept
// (ADR 0103).
func TestChildOutlivingItsParentRunIsNotTheNextRunsAfterARestart(t *testing.T) {
	for _, tc := range []struct {
		parentShard, childShard int
		done                    bool
	}{{1, 0, false}, {0, 1, false}, {0, 0, false}, {0, 0, true}, {1, 0, true}, {0, 1, true}} {
		t.Run(fmt.Sprintf("parent%d-child%d-done%v", tc.parentShard, tc.childShard, tc.done), func(t *testing.T) {
			st := newSharedStorage()
			start := func() *Engine {
				cfg := st.config()
				cfg.Shards = 2
				e := newEngine(t, cfg)
				registerParentPlans(t, e)
				if err := e.Start(); err != nil {
					t.Fatal(err)
				}
				return e
			}
			e := start()
			n := 0
			p, c := idOn(e, tc.parentShard, &n), idOn(e, tc.childShard, &n)
			ft := TierFile
			ctx := context.Background()
			g1, err := e.Submit(ctx, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &ft, RunID: p})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.Submit(ctx, SubmitRequest{Plan: "child-wait", Tenant: "t", Tier: &ft, RunID: c, Parent: p, ParentGen: g1.Generation, KeepOutput: true}); err != nil {
				t.Fatal(err)
			}
			e.Cancel(p, "unguarded") // the parent's run ends; its child goes on
			wait(t, e, p)
			if tc.done {
				// Finished later than its parent's run: its marker outlives
				// the parent's.
				st.skew.Store(int64(2 * time.Hour))
				e.Signal(c, "go", json.RawMessage("1"))
				wait(t, e, c)
				waitFor(t, func() bool { _, ok := e.marker(c); return ok })
			}
			e.Close()
			st.skew.Store(int64(25 * time.Hour)) // the parent's marker expires
			e = start()
			if _, err := e.Submit(ctx, SubmitRequest{Plan: "kairo.workflow", Tenant: "t", Tier: &ft, RunID: p}); err != nil {
				t.Fatal(err)
			}
			check := func(e *Engine, when string) {
				t.Helper()
				if kids, err := e.Children(ctx, p); err != nil || len(kids) != 0 {
					t.Fatalf("%s: the next run's children: %+v %v", when, kids, err)
				}
				if ri, err := e.Get(ctx, c); err != nil || (ri.Status == "completed") != tc.done {
					t.Fatalf("%s: the child itself: %+v %v", when, ri, err)
				}
			}
			check(e, "before the restart")
			e.Close()
			e = start()
			defer e.Close()
			check(e, "after the restart")
			if err := e.FinishWorkflow(ctx, p, json.RawMessage(`{"ok":true}`)); err != nil {
				t.Fatalf("the next run waited for the earlier run's child: %v", err)
			}
		})
	}
}

// A parent and its call, both finished, made again with the same ids once
// their markers expired: the earlier child's cleanup (its marker forgotten
// as the new child starts) leaves the new tree as it is, in whatever
// shards the two are, then and after a restart. The new child, still
// running, is listed and holds the parent's finish.
func TestRecreatedTreeKeepsItsNewChild(t *testing.T) {
	for _, place := range [][2]int{{0, 0}, {0, 1}, {1, 0}} {
		t.Run(fmt.Sprintf("parent%d-child%d", place[0], place[1]), func(t *testing.T) {
			st := newSharedStorage()
			start := func() *Engine {
				cfg := st.config()
				cfg.Shards = 2
				cfg.RecentRuns = 1
				e := newEngine(t, cfg)
				mustPlan(t, e, workflowPlan)
				mustPlan(t, e, sdkCallPlan)
				mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
				if err := e.Start(); err != nil {
					t.Fatal(err)
				}
				return e
			}
			e := start()
			n := 0
			p, c := idOn(e, place[0], &n), idOn(e, place[1], &n)
			ctx := context.Background()
			tree := func() {
				g := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: p, Input: startRecord("parent", false)}).Generation
				if res := mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, ParentGen: g, Input: json.RawMessage(`{"in":1}`)}); res.Existing {
					t.Fatal("the call was not made again")
				}
			}
			tree()
			e.Signal(c, "go", json.RawMessage("1"))
			wait(t, e, c)
			if err := e.FinishWorkflow(ctx, p, json.RawMessage("1")); err != nil {
				t.Fatal(err)
			}
			wait(t, e, p)
			for i := range 2 { // p and c are no longer among the recent runs of their shards
				x := idOn(e, i, &n)
				mustSubmit(t, e, SubmitRequest{Plan: "gate", RunID: x})
				e.Signal(x, "go", json.RawMessage("1"))
				wait(t, e, x)
			}
			waitFor(t, func() bool { _, ok := e.marker(p); _, ok2 := e.marker(c); return ok && ok2 })
			st.skew.Store(int64(25 * time.Hour)) // both markers expire
			tree()
			check := func(e *Engine, when string) {
				t.Helper()
				if kids, err := e.Children(ctx, p); err != nil || len(kids) != 1 || kids[0].RunID != c {
					t.Fatalf("%s: the new run's children: %+v %v", when, kids, err)
				}
				if err := e.FinishWorkflow(ctx, p, json.RawMessage("1")); !errors.Is(err, ErrChildrenUnsettled) {
					t.Fatalf("%s: finished with its child running: %v", when, err)
				}
			}
			check(e, "made again")
			e.Close()
			e = start()
			defer e.Close()
			check(e, "after a restart")
		})
	}
}

// A child that outlived the run of its parent it was attached to does not,
// when it finishes, wake the parent's next run; a child of that run does.
func TestChildOutlivingItsParentRunDoesNotWakeTheNextRun(t *testing.T) {
	var skew atomic.Int64
	e, _, g2 := outlivedTree(t, Config{Shards: 2, DataDir: t.TempDir(), NoSync: true}, &skew)
	defer e.Close()
	ctx := context.Background()
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false), Drive: true})
	// claim takes the parent's drive if it is ready, and parks it again.
	claim := func() bool {
		t.Helper()
		cl, ok, err := e.ClaimWorkflow(ctx, "p", "driver", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			if _, err := e.ReleaseWorkflow(ctx, "p", "driver", cl.Token, false); err != nil {
				t.Fatal(err)
			}
		}
		return ok
	}
	if !claim() || claim() {
		t.Fatal("the parent's next run was not parked")
	}
	e.Signal("c", "go", json.RawMessage("1"))
	wait(t, e, "c")
	if _, err := e.Children(ctx, "p"); err != nil { // after the child's notice, on the parent's shard
		t.Fatal(err)
	}
	if claim() {
		t.Fatal("the earlier run's child woke the parent's next run")
	}
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: "c2", Parent: "p", ParentGen: g2, Input: json.RawMessage(`{"in":2}`)})
	e.Signal("c2", "go", json.RawMessage("1"))
	wait(t, e, "c2")
	waitFor(t, claim) // its own child does
}

// A run of the parent's id that goes on past its call's marker makes the
// call again with the same id: the earlier call's cleanup leaves the new
// one its child, listed and holding the parent's finish. Outside ADR
// 0105's guarantee: the call made again keeps no marker (the memory tier),
// so it is made though the parent is past its retention (one that keeps
// markers is not, decision 3); the index's handling of it is checked here.
func TestCallMadeAgainUnderTheSameParentRunIsItsChild(t *testing.T) {
	for _, place := range [][2]int{{0, 0}, {0, 1}, {1, 0}} {
		t.Run(fmt.Sprintf("parent%d-child%d", place[0], place[1]), func(t *testing.T) {
			st := newSharedStorage()
			cfg := st.config()
			file := cfg.Sinks
			cfg.Sinks = func(tier Tier, shard int) (wal.Sink, error) {
				if tier == TierMemory {
					return st.sink(fmt.Sprintf("mem-%d", shard)), nil
				}
				return file(tier, shard)
			}
			cfg.Shards = 2
			cfg.RecentRuns = 1
			e := newEngine(t, cfg)
			mustPlan(t, e, workflowPlan)
			mustPlan(t, e, sdkCallPlan)
			if err := e.Start(); err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			n := 0
			p, c := idOn(e, place[0], &n), idOn(e, place[1], &n)
			ctx := context.Background()
			g := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: p, Input: startRecord("parent", false)}).Generation
			req := SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, ParentGen: g, Input: json.RawMessage(`{"in":1}`)}
			first := mustSubmit(t, e, req)
			e.Signal(c, "go", json.RawMessage("1"))
			wait(t, e, c)
			x := idOn(e, place[1], &n) // c is no longer among the recent runs
			mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: x, Input: json.RawMessage(`{"in":1}`)})
			e.Signal(x, "go", json.RawMessage("1"))
			wait(t, e, x)
			waitFor(t, func() bool { _, ok := e.marker(x); return ok })
			st.skew.Store(int64(25 * time.Hour)) // c's marker expires
			memory := TierMemory
			req.Tier, req.Tenant = &memory, "t"
			if res, err := e.Submit(ctx, req); err != nil || res.Existing || res.Generation == first.Generation {
				t.Fatalf("the call made again: %+v %v", res, err)
			}
			if kids, err := e.Children(ctx, p); err != nil || len(kids) != 1 || kids[0].RunID != c {
				t.Fatalf("the parent's children: %+v %v", kids, err)
			}
			if err := e.FinishWorkflow(ctx, p, json.RawMessage("1")); !errors.Is(err, ErrChildrenUnsettled) {
				t.Fatalf("finished with its call running: %v", err)
			}
		})
	}
}

// After a restart, a child that outlived the parent's earlier run is
// recovered into the parent's index under that run; the parent's next run
// makes a child of the same id once its marker expired (not yet dropped):
// the new child is the next run's, listed and holding its finish, and the
// earlier one's cleanup does not take it away. Within ADR 0105's
// guarantee: the next run started after the earlier child finished, and
// is within its retention when it makes the call.
//
//	0h  the earlier run of the parent ends; its child goes on
//	2h  the earlier child finishes
//	25h the parent's next run starts; a restart (the child's marker kept)
//	27h the earlier child's marker expired: the next run makes the call
func TestChildMadeAgainAfterARestartIsTheNextRuns(t *testing.T) {
	st := newSharedStorage()
	cfg := st.config()
	var skew atomic.Int64
	cfg.RecentRuns = 1
	cfg.Now = func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
	start := func() *Engine {
		e := newEngine(t, cfg)
		mustPlan(t, e, workflowPlan)
		mustPlan(t, e, sdkCallPlan)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := start()
	p := SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}
	g1 := mustSubmit(t, e, p).Generation
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: g1, Input: json.RawMessage(`{"in":1}`)})
	e.Cancel("p", "unguarded")
	wait(t, e, "p")
	waitFor(t, func() bool { _, ok := e.marker("p"); return ok })
	skew.Store(int64(2 * time.Hour))
	e.Signal("c", "go", json.RawMessage("1"))
	wait(t, e, "c")
	waitFor(t, func() bool { _, ok := e.marker("c"); return ok })
	skew.Store(int64(25 * time.Hour))
	g2 := mustSubmit(t, e, p).Generation
	if g2 == g1 {
		t.Fatal("the parent's id was not made again")
	}
	e.Close()
	e = start()
	defer e.Close()
	skew.Store(int64(27 * time.Hour)) // c's marker expires, not yet dropped: nothing finished since
	if res := mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: g2, Input: json.RawMessage(`{"in":1}`)}); res.Existing {
		t.Fatal("the call was not made again")
	}
	ctx := context.Background()
	if kids, err := e.Children(ctx, "p"); err != nil || len(kids) != 1 || kids[0].RunID != "c" {
		t.Fatalf("the next run's children: %+v %v", kids, err)
	}
	if err := e.FinishWorkflow(ctx, "p", json.RawMessage("1")); !errors.Is(err, ErrChildrenUnsettled) {
		t.Fatalf("finished with its call running: %v", err)
	}
}

// A submission of a call that finishes meanwhile (after the submission
// looked for a finished run of its id, before its attach), answered from
// the call's marker, does not wake its parent: the call's finish did,
// once. Refused (another request) or taken, the parent's place for the
// call is the finished call's, and the parent parked since stays parked.
func TestCallSubmittedAsItFinishesDoesNotWakeItsParent(t *testing.T) {
	for _, refused := range []bool{true, false} {
		t.Run(fmt.Sprintf("refused%v", refused), func(t *testing.T) {
			cfg := newSharedStorage().config()
			cfg.Shards = 2
			e := newEngine(t, cfg)
			mustPlan(t, e, workflowPlan)
			mustPlan(t, e, sdkCallPlan)
			if err := e.Start(); err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			n := 0
			p, c := idOn(e, 0, &n), idOn(e, 1, &n)
			g := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: p, Input: startRecord("parent", false)}).Generation
			req := SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, ParentGen: g, Input: json.RawMessage(`{"in":1}`)}
			mustSubmit(t, e, req)
			looked, resume := make(chan struct{}), make(chan struct{})
			testBeforeAttach = func(id string) {
				if id == c {
					testBeforeAttach = nil
					close(looked)
					<-resume
				}
			}
			defer func() { testBeforeAttach = nil }()
			if refused {
				req.Input = json.RawMessage(`{"in":2}`)
			}
			again := make(chan error, 1)
			go func() { _, err := trySubmit(e, req); again <- err }()
			<-looked // it found no finished run of c
			e.Signal(c, "go", json.RawMessage("1"))
			wait(t, e, c)
			waitFor(t, func() bool { _, ok := e.marker(c); return ok })
			ctx := context.Background()
			if _, err := e.Children(ctx, p); err != nil { // after c's notice, on the parent's shard
				t.Fatal(err)
			}
			// claim takes the parent's drive if it is ready, and parks it again.
			claim := func() bool {
				t.Helper()
				cl, ok, err := e.ClaimWorkflow(ctx, p, "driver", time.Hour)
				if err != nil {
					t.Fatal(err)
				}
				if ok {
					if _, err := e.ReleaseWorkflow(ctx, p, "driver", cl.Token, false); err != nil {
						t.Fatal(err)
					}
				}
				return ok
			}
			if !claim() || claim() {
				close(resume)
				t.Fatal("the parent was not parked")
			}
			close(resume)
			err := <-again
			if refused != errors.Is(err, ErrRequestMismatch) || !refused && err != nil {
				t.Fatalf("submitted again: %v", err)
			}
			if _, err := e.Children(ctx, p); err != nil { // after what the submission sent the parent's shard
				t.Fatal(err)
			}
			if claim() {
				t.Fatal("the submission woke the parked parent")
			}
			if kids, err := e.Children(ctx, p); err != nil || len(kids) != 1 || kids[0].RunID != c {
				t.Fatalf("the parent's children: %+v %v", kids, err)
			}
			if err := e.FinishWorkflow(ctx, p, json.RawMessage("1")); err != nil {
				t.Fatalf("held by its finished call: %v", err)
			}
		})
	}
}

// A call that outlived the parent's earlier run finishes as the parent's
// next run submits a call of its id (after the submission looked for a
// finished run of it, before its attach): refused, as of the earlier run,
// it leaves no place among the next run's children, which neither lists
// it nor waits for it.
func TestOutlivingCallFinishingAsTheNextRunSubmitsItIsNotItsChild(t *testing.T) {
	var skew atomic.Int64
	e, _, g2 := outlivedTree(t, Config{Shards: 2, DataDir: t.TempDir(), NoSync: true}, &skew)
	defer e.Close()
	looked, resume := make(chan struct{}), make(chan struct{})
	testBeforeAttach = func(id string) {
		if id == "c" {
			testBeforeAttach = nil
			close(looked)
			<-resume
		}
	}
	defer func() { testBeforeAttach = nil }()
	again := make(chan error, 1)
	go func() {
		_, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: g2, Input: json.RawMessage(`{"in":1}`)})
		again <- err
	}()
	<-looked
	e.Signal("c", "go", json.RawMessage("1"))
	wait(t, e, "c")
	waitFor(t, func() bool { _, ok := e.marker("c"); return ok })
	close(resume)
	if err := <-again; !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("from the parent's next run: %v", err)
	}
	ctx := context.Background()
	if kids, err := e.Children(ctx, "p"); err != nil || len(kids) != 0 {
		t.Fatalf("the next run's children: %+v %v", kids, err)
	}
	if err := e.FinishWorkflow(ctx, "p", json.RawMessage("1")); err != nil {
		t.Fatalf("the next run waited for the earlier run's call: %v", err)
	}
}

// A run without a parent, submitted again naming one, that finishes
// meanwhile (after the submission looked for a finished run of its id,
// before its attach): the submission is refused (another parent), and the
// place its attach took is given back. The parent does not list the run.
func TestRunFinishingAsItIsSubmittedUnderAParentIsNotItsChild(t *testing.T) {
	cfg := newSharedStorage().config()
	cfg.Shards = 2
	e := newEngine(t, cfg)
	mustPlan(t, e, workflowPlan)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	n := 0
	p, c := idOn(e, 0, &n), idOn(e, 1, &n)
	g := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: p, Input: startRecord("parent", false)}).Generation
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: c, Input: startRecord("echo", false)})
	looked, resume := make(chan struct{}), make(chan struct{})
	testBeforeAttach = func(id string) {
		if id == c {
			testBeforeAttach = nil
			close(looked)
			<-resume
		}
	}
	defer func() { testBeforeAttach = nil }()
	again := make(chan error, 1)
	go func() {
		_, err := trySubmit(e, SubmitRequest{Plan: "kairo.workflow", RunID: c, Input: startRecord("echo", true), Parent: p, ParentGen: g})
		again <- err
	}()
	<-looked // it found no finished run of c
	ctx := context.Background()
	if err := e.FinishWorkflow(ctx, c, json.RawMessage("1")); err != nil {
		close(resume)
		t.Fatal(err)
	}
	wait(t, e, c)
	waitFor(t, func() bool { _, ok := e.marker(c); return ok })
	close(resume)
	if err := <-again; !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("under another parent: %v", err)
	}
	if kids, err := e.Children(ctx, p); err != nil || len(kids) != 0 {
		t.Fatalf("the parent's children: %+v %v", kids, err)
	}
}
