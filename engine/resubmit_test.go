package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/wal"
)

// An SDK's call: a wait, so that nothing of it goes on but a reach.
const sdkCallPlan = `{"name":"kairo.call/act","root":{"kind":"wait","id":"hold","signal":"go"}}`

func resubmitEngine(t *testing.T, dir string) *Engine {
	t.Helper()
	e := newEngine(t, Config{Shards: 4, DataDir: dir, NoSync: true})
	mustPlan(t, e, workflowPlan)
	mustPlan(t, e, sdkCallPlan)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	return e
}

// otherShard is an id of prefix whose shard is not id's.
func otherShard(e *Engine, id, prefix string) string {
	for i := 0; ; i++ {
		c := prefix + strconv.Itoa(i)
		if e.shardFor(c) != e.shardFor(id) {
			return c
		}
	}
}

func startRecord(workflow string, external bool) json.RawMessage {
	if external {
		return json.RawMessage(`{"workflow":"` + workflow + `","input":null,"external_parent":true}`)
	}
	return json.RawMessage(`{"workflow":"` + workflow + `","input":null}`)
}

func mustSubmit(t *testing.T, e *Engine, req SubmitRequest) SubmitResult {
	t.Helper()
	ft := TierFile
	req.Tier, req.Tenant = &ft, "t"
	res, err := e.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("submit %s: %v", req.RunID, err)
	}
	return res
}

func trySubmit(e *Engine, req SubmitRequest) (SubmitResult, error) {
	ft := TierFile
	req.Tier, req.Tenant = &ft, "t"
	return e.Submit(context.Background(), req)
}

func unreached(t *testing.T, e *Engine, id string) bool {
	t.Helper()
	ri, err := e.Get(context.Background(), id)
	if err != nil {
		t.Fatalf("get %s: %v", id, err)
	}
	return ri.unreached
}

// A parent workflow p and its call c on another shard, both running when
// kairod restarts: c is unreached after it.
func restartedTree(t *testing.T) (e *Engine, p, c, pgen string) {
	t.Helper()
	dir := t.TempDir()
	e1 := resubmitEngine(t, dir)
	p = "p"
	c = otherShard(e1, p, "c")
	pgen = mustSubmit(t, e1, SubmitRequest{Plan: "kairo.workflow", RunID: p, Input: startRecord("parent", false)}).Generation
	mustSubmit(t, e1, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)})
	e1.Close()
	e = resubmitEngine(t, dir)
	t.Cleanup(e.Close)
	if !unreached(t, e, c) {
		t.Fatal("the call is reached by the restart")
	}
	return e, p, c, pgen
}

// ADR 0103, decisions 1 and 3: an unreached call is reached only by a
// submission of its request naming its parent run; one refused, or one
// that may not reach it, changes nothing.
func TestResubmissionReachesOnlyWhenItMatches(t *testing.T) {
	e, p, c, pgen := restartedTree(t)
	other, _ := newRunGen()

	_, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, ParentGen: pgen, Input: json.RawMessage(`{"in":2}`)})
	var mismatch *RequestMismatchError
	if !errors.As(err, &mismatch) || !slices.Equal(mismatch.Differs, []string{"input"}) {
		t.Fatalf("another input: %v, want its input differs", err)
	}
	if !unreached(t, e, c) {
		t.Fatal("a refused submission reached the call")
	}
	if res := mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Input: json.RawMessage(`{"in":1}`)}); !res.Existing {
		t.Fatalf("without its parent: %+v", res)
	}
	if !unreached(t, e, c) {
		t.Fatal("a submission without the parent reached a call its replay made")
	}
	if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, ParentGen: other.public(), Input: json.RawMessage(`{"in":1}`)}); !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("another run of the parent: %v, want ErrParentUnavailable", err)
	}
	if !unreached(t, e, c) {
		t.Fatal("a submission naming another run of the parent reached the call")
	}
	res := mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)})
	if ri, _ := e.Get(context.Background(), c); !res.Existing || res.Generation != ri.Generation {
		t.Fatalf("the parent's replay: %+v, want the call's generation %s", res, ri.Generation)
	}
	if unreached(t, e, c) {
		t.Fatal("the parent's replay did not reach the call")
	}
}

// ADR 0103, decision 3: a submission without the parent's generation (an
// SDK before it) compares the parent by its id, as before.
func TestSubmissionWithoutTheParentGenerationReachesByTheParentID(t *testing.T) {
	e, p, c, _ := restartedTree(t)
	if res := mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, Input: json.RawMessage(`{"in":1}`)}); !res.Existing {
		t.Fatalf("%+v", res)
	}
	if unreached(t, e, c) {
		t.Fatal("not reached by its parent's id")
	}
}

// ADR 0103, decision 3: a child is made only under the parent run named.
func TestChildIsMadeOnlyUnderTheParentRunNamed(t *testing.T) {
	e := resubmitEngine(t, t.TempDir())
	defer e.Close()
	pgen := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	other, _ := newRunGen()
	c := otherShard(e, "p", "c")
	if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: "p", ParentGen: other.public(), Input: json.RawMessage(`{"in":1}`)}); !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("under another run of the parent: %v", err)
	}
	if _, err := e.Get(context.Background(), c); !errors.Is(err, ErrUnknownRun) {
		t.Fatalf("made under another run of its parent: %v", err)
	}
	if res := mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: "p", ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)}); res.Existing {
		t.Fatalf("%+v", res)
	}
	if children, err := e.Children(context.Background(), "p"); err != nil || len(children) != 1 || children[0].RunID != c {
		t.Fatalf("children: %+v %v", children, err)
	}
}

// ADR 0103, decision 3: a child attached from outside is reached by an
// outside submission naming its parent run, or naming none (ADR 0065); one
// its parent's replay made only by that replay.
func TestChildIsReachedByWhoMadeIt(t *testing.T) {
	dir := t.TempDir()
	e1 := resubmitEngine(t, dir)
	pgen := mustSubmit(t, e1, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	ext := otherShard(e1, "p", "ext")
	made := otherShard(e1, "p", "made")
	mustSubmit(t, e1, SubmitRequest{Plan: "kairo.workflow", RunID: ext, Parent: "p", ParentGen: pgen, Input: startRecord("x", true)})
	mustSubmit(t, e1, SubmitRequest{Plan: "kairo.workflow", RunID: made, Parent: "p", ParentGen: pgen, Input: startRecord("m", false)})
	e1.Close()
	e := resubmitEngine(t, dir)
	defer e.Close()

	// Outside submissions do not reach a child the replay made.
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: made, Input: startRecord("m", false)})
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: made, Parent: "p", ParentGen: pgen, Input: startRecord("m", true)})
	if !unreached(t, e, made) {
		t.Fatal("an outside submission reached a child the replay made")
	}
	// The replay does not reach a child attached from outside.
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: ext, Parent: "p", ParentGen: pgen, Input: startRecord("x", false)})
	if !unreached(t, e, ext) {
		t.Fatal("the replay reached a child attached from outside")
	}
	// An outside submission without its parent reaches it.
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: ext, Input: startRecord("x", false)})
	if unreached(t, e, ext) {
		t.Fatal("an outside submission without its parent did not reach a child attached from outside")
	}
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: made, Parent: "p", ParentGen: pgen, Input: startRecord("m", false)})
	if unreached(t, e, made) {
		t.Fatal("the replay did not reach its child")
	}
}

// ADR 0103, decision 3: a child made before the update keeps no parent
// generation; one sent is compared with the parent's run there now.
func TestChildWithoutAParentGenerationIsComparedWithTheParentRunThere(t *testing.T) {
	st := newSharedStorage()
	start := func() *Engine {
		e := newEngine(t, st.config())
		mustPlan(t, e, workflowPlan)
		mustPlan(t, e, sdkCallPlan)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e1 := start()
	pgen := mustSubmit(t, e1, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	call, _ := e1.planForSubmit("kairo.call/act")
	e1.Close()
	// The child, as a kairod before ADR 0103 wrote it.
	g, _ := newRunGen()
	m := &startMeta{RunID: "c", Gen: g, Parent: "p", Plan: call.Name, PlanHash: call.Hash, Tenant: "t", Tier: TierFile}
	rec := encodeStart(nil, m)
	if rec[0] != recStartV2 {
		t.Fatalf("a child without a parent generation is written as before ADR 0103: %d", rec[0])
	}
	ev := encodeEvent(nil, "c", &core.Event{Kind: core.EvStart, At: time.Now().UnixMilli(), Data: json.RawMessage(`{"in":1}`)})
	for _, r := range [][]byte{rec, ev} {
		if err := st.sink("file-0").Append(wal.Frame(nil, r)); err != nil {
			t.Fatal(err)
		}
	}
	e := start()
	defer e.Close()
	if !unreached(t, e, "c") {
		t.Fatal("the child is reached by the restart")
	}
	other, _ := newRunGen()
	if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: other.public(), Input: json.RawMessage(`{"in":1}`)}); !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("another run of the parent: %v", err)
	}
	if !unreached(t, e, "c") {
		t.Fatal("reached by a submission naming another run of the parent")
	}
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)})
	if unreached(t, e, "c") {
		t.Fatal("not reached by the replay of the parent run there")
	}
}

// ADR 0103, decision 3: a child is reached only from the parent run its
// record names, though another run of the parent's id is there now.
func TestChildIsReachedOnlyFromTheParentRunItsRecordNames(t *testing.T) {
	st := newSharedStorage()
	start := func() *Engine {
		e := newEngine(t, st.config())
		mustPlan(t, e, workflowPlan)
		mustPlan(t, e, sdkCallPlan)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e1 := start()
	pgen := mustSubmit(t, e1, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	call, _ := e1.planForSubmit("kairo.call/act")
	e1.Close()
	g, _ := newRunGen()
	earlier, _ := newRunGen()
	m := &startMeta{RunID: "c", Gen: g, Parent: "p", ParentGen: earlier, Plan: call.Name, PlanHash: call.Hash, Tenant: "t", Tier: TierFile}
	ev := encodeEvent(nil, "c", &core.Event{Kind: core.EvStart, At: time.Now().UnixMilli(), Data: json.RawMessage(`{"in":1}`)})
	for _, r := range [][]byte{encodeStart(nil, m), ev} {
		if err := st.sink("file-0").Append(wal.Frame(nil, r)); err != nil {
			t.Fatal(err)
		}
	}
	e := start()
	defer e.Close()
	if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)}); !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("from a run of the parent its record does not name: %v", err)
	}
	if !unreached(t, e, "c") {
		t.Fatal("reached from a run of the parent its record does not name")
	}
}

// ADR 0103, decision 1: a finished run is checked by the digest it keeps.
func TestFinishedRunIsCheckedByItsDigest(t *testing.T) {
	dir := t.TempDir()
	e1 := resubmitEngine(t, dir)
	mustSubmit(t, e1, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Input: json.RawMessage(`{"in":1}`)})
	e1.Signal("c", "go", json.RawMessage(`1`))
	wait(t, e1, "c")
	check := func(e *Engine, when string) {
		t.Helper()
		if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Input: json.RawMessage(`{"in":2}`)}); !errors.Is(err, ErrRequestMismatch) {
			t.Fatalf("%s: another input: %v", when, err)
		}
		if res, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Input: json.RawMessage(`{"in":1.0}`)}); err != nil || !res.Existing {
			t.Fatalf("%s: its input: %+v %v", when, res, err)
		}
	}
	check(e1, "finished here")
	e1.Close()
	e2 := resubmitEngine(t, dir)
	defer e2.Close()
	check(e2, "by its marker")
}

// ADR 0103, decision 2: an evicted run is loaded to be checked.
func TestEvictedRunIsCheckedWhenLoaded(t *testing.T) {
	e := newEngine(t, Config{Shards: 1, DataDir: t.TempDir(), NoSync: true, EvictAfter: time.Millisecond})
	defer e.Close()
	mustPlan(t, e, sdkCallPlan)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Input: json.RawMessage(`{"in":1}`)})
	waitFor(t, func() bool { ri, err := e.Get(context.Background(), "c"); return err == nil && ri.Evicted })
	if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Input: json.RawMessage(`{"in":2}`)}); !errors.Is(err, ErrRequestMismatch) {
		t.Fatalf("another input: %v", err)
	}
	if res, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Input: json.RawMessage(`{"in":1}`)}); err != nil || !res.Existing {
		t.Fatalf("its input: %+v %v", res, err)
	}
}

// ADR 0103, decision 3: the parent's run cannot change between the check
// of a submission and the reach it makes, the parent and the child on
// other shards: the parent's run does not end while the child is not
// finished. The order is set: the parent is asked to finish after the
// check, before the reach.
func TestParentRunDoesNotChangeBetweenTheCheckAndTheReach(t *testing.T) {
	e, p, c, pgen := restartedTree(t)
	finished := make(chan error, 1)
	testBeforeResume = func(id string) {
		if id == c {
			finished <- e.FinishWorkflow(context.Background(), p, json.RawMessage(`{}`))
		}
	}
	defer func() { testBeforeResume = nil }()
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)})
	if err := <-finished; !errors.Is(err, ErrChildrenUnsettled) {
		t.Fatalf("the parent finished between the check and the reach: %v", err)
	}
	if unreached(t, e, c) {
		t.Fatal("not reached")
	}
}

// ADR 0103, decision 2: a match changes only the generation checked: the
// change for another generation of the id changes nothing.
func TestResumeIsOfTheGenerationChecked(t *testing.T) {
	e, _, c, _ := restartedTree(t)
	other, _ := newRunGen()
	reply := make(chan error, 1)
	e.shardFor(c).inbox.Push(msg{kind: mResume, runID: c, gen: other, reach: true, drive: true, errReply: reply})
	if err := <-reply; !errors.Is(err, errGenerationGone) {
		t.Fatalf("another generation: %v", err)
	}
	if !unreached(t, e, c) {
		t.Fatal("reached for another generation")
	}
}

// A run ended between the check and the change: it stays ended.
func TestRunEndedBetweenTheCheckAndTheReachStaysEnded(t *testing.T) {
	e, p, c, pgen := restartedTree(t)
	testBeforeResume = func(id string) {
		if id != c {
			return
		}
		if err := e.CancelTree(context.Background(), c, "ended"); err != nil {
			t.Error(err)
		}
		wait(t, e, c)
	}
	defer func() { testBeforeResume = nil }()
	if res, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: p, ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)}); err != nil || !res.Existing {
		t.Fatalf("%+v %v", res, err)
	}
	if ri, _ := e.Get(context.Background(), c); ri.Status != "cancelled" {
		t.Fatalf("the cancelled call went on: %+v", ri)
	}
}

// The parent generation is kept in the start and checkpoint records, and
// read back; one without a parent is not read (ADR 0103).
func TestParentGenerationRecords(t *testing.T) {
	g, _ := newRunGen()
	pg, _ := newRunGen()
	m := &startMeta{RunID: "c", Gen: g, Parent: "p", ParentGen: pg, Plan: "kairo.call/act", Tenant: "t", Tier: TierFile}
	for _, rec := range [][]byte{encodeStart(nil, m), encodeCheckpoint(nil, m, 7)} {
		got, err := decodeRecord(rec)
		if err != nil || got.meta.ParentGen != pg || got.meta.Gen != g || got.meta.Parent != "p" {
			t.Fatalf("record %d: %+v %v", rec[0], got.meta, err)
		}
	}
	bad := encodeStart(nil, &startMeta{RunID: "c", Gen: g, Plan: "x", Tenant: "t", Tier: TierFile})
	bad[0] = recStartV3
	bad = append(bad, pg[:]...)
	if _, err := decodeRecord(bad); err == nil {
		t.Fatal("a parent generation without a parent is read")
	}
}

// ADR 0103: a submission of an SDK's plan that finds a run of another plan
// is checked too, before anything changes: the graph run's child is not
// reached.
func TestSubmissionOfAnotherPlanChangesNothing(t *testing.T) {
	dir := t.TempDir()
	e1 := newEngine(t, Config{Shards: 4, DataDir: dir, NoSync: true})
	mustPlan(t, e1, workflowPlan)
	mustPlan(t, e1, sdkCallPlan)
	mustPlan(t, e1, childWaitPlan)
	if err := e1.Start(); err != nil {
		t.Fatal(err)
	}
	pgen := mustSubmit(t, e1, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	c := otherShard(e1, "p", "g")
	mustSubmit(t, e1, SubmitRequest{Plan: "child-wait", RunID: c, Parent: "p"})
	e1.Close()
	e := newEngine(t, Config{Shards: 4, DataDir: dir, NoSync: true})
	mustPlan(t, e, workflowPlan)
	mustPlan(t, e, sdkCallPlan)
	mustPlan(t, e, childWaitPlan)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: c, Parent: "p", ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)}); !errors.Is(err, ErrRequestUnverifiable) {
		t.Fatalf("an SDK's call on a graph run: %v", err)
	}
	if !unreached(t, e, c) {
		t.Fatal("a refused submission reached the graph run's child")
	}
}

// ADR 0103 on a stopped lane (ADR 0093): a submission that finds a run of
// its id on a lane that goes on, while another lane stopped, is checked as
// any other.
func TestSubmissionWhileALaneIsStoppedIsChecked(t *testing.T) {
	var broken atomic.Bool
	e := newEngine(t, Config{Shards: 1, DataDir: t.TempDir(), NoSync: true, Sinks: func(tier Tier, shard int) (wal.Sink, error) {
		switch tier {
		case TierMemory:
			return breakableSink{&wal.MemSink{}, &broken}, nil
		case TierFile:
			return &wal.MemSink{}, nil
		}
		return nil, nil
	}})
	mustPlan(t, e, workflowPlan)
	mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("work", false)})
	mt := TierMemory
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", RunID: "g", Tenant: "t", Tier: &mt}); err != nil {
		t.Fatal(err)
	}
	broken.Store(true)
	if _, err := e.ApplySignal(context.Background(), "g", SignalRequest{Name: "go", ID: "s", Payload: json.RawMessage("1")}); !errors.Is(err, ErrLaneFailed) {
		t.Fatalf("the memory lane: %v", err)
	}
	if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("other", false)}); !errors.Is(err, ErrRequestMismatch) {
		t.Fatalf("another workflow: %v", err)
	}
	if res, err := trySubmit(e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("work", false)}); err != nil || !res.Existing {
		t.Fatalf("its request: %+v %v", res, err)
	}
}

// ADR 0103, decision 3: a finished child is answered only to a submission
// naming its parent run, just after it finished and from its marker after a
// restart.
func TestFinishedChildIsAnsweredOnlyUnderItsParentRun(t *testing.T) {
	st := newSharedStorage()
	start := func() *Engine {
		e := newEngine(t, st.config())
		mustPlan(t, e, workflowPlan)
		mustPlan(t, e, sdkCallPlan)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := start()
	earlier := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	if err := e.CancelTree(context.Background(), "p", "ended"); err != nil {
		t.Fatal(err)
	}
	wait(t, e, "p")
	e.Close()
	st.skew.Store(int64(25 * time.Hour)) // its marker expires: the id is made again
	e = start()
	pgen := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	if pgen == earlier {
		t.Fatal("the parent's id was not made again")
	}
	call := SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)}
	mustSubmit(t, e, call)
	e.Signal("c", "go", json.RawMessage("1"))
	wait(t, e, "c")
	check := func(e *Engine, when string) {
		t.Helper()
		stale := call
		stale.ParentGen = earlier
		if _, err := trySubmit(e, stale); !errors.Is(err, ErrParentUnavailable) {
			t.Fatalf("%s: from the earlier run of the parent: %v", when, err)
		}
		if res, err := trySubmit(e, call); err != nil || !res.Existing {
			t.Fatalf("%s: from its parent run: %+v %v", when, res, err)
		}
	}
	check(e, "finished")
	e.Close()
	e = start()
	defer e.Close()
	check(e, "from its marker")
}

// markerTree is a parent workflow p running, and its call c finished with
// marker m (written as version writes it), as a kairod of that version
// left them.
func markerTree(t *testing.T, version byte, digest runDigest) (*Engine, string) {
	t.Helper()
	st := newSharedStorage()
	start := func() *Engine {
		e := newEngine(t, st.config())
		mustPlan(t, e, workflowPlan)
		mustPlan(t, e, sdkCallPlan)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e1 := start()
	pgen := mustSubmit(t, e1, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	e1.Close()
	g, _ := newRunGen()
	m := marker{runID: "c", at: time.Now().UnixMilli(), status: "completed", parent: "p", run: g, known: true, digest: digest}
	if err := st.sink("done-0").Append(wal.Frame(nil, encodeMarkerVersion(nil, m, version))); err != nil {
		t.Fatal(err)
	}
	e := start()
	t.Cleanup(e.Close)
	return e, pgen
}

// ADR 0099 decision 6, ADR 0102 decision 3: a call finished before input
// digests keeps none in its marker: the replay of its parent run takes its
// result as recorded; another submission is refused as unverifiable.
func TestMarkerBeforeDigestsIsTakenOnlyByTheParentReplay(t *testing.T) {
	e, pgen := markerTree(t, markerVersionAbandoned, runDigest{})
	call := SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)}
	if res, err := trySubmit(e, call); err != nil || !res.Existing {
		t.Fatalf("the parent's replay: %+v %v", res, err)
	}
	other, _ := newRunGen()
	stale := call
	stale.ParentGen = other.public()
	if _, err := trySubmit(e, stale); !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("from another run of the parent: %v", err)
	}
	outside := call
	outside.Parent, outside.ParentGen = "", ""
	if _, err := trySubmit(e, outside); !errors.Is(err, ErrRequestUnverifiable) {
		t.Fatalf("from outside: %v", err)
	}
}

// ADR 0099 decision 6: the exception is the earlier format's only: a marker
// of the format with the digest, without it, is unverifiable to every
// submission, the parent's replay too.
func TestMarkerWithoutItsDigestIsUnverifiable(t *testing.T) {
	e, pgen := markerTree(t, markerVersion, runDigest{form: inputDigestForm})
	call := SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)}
	if _, err := trySubmit(e, call); !errors.Is(err, ErrRequestUnverifiable) {
		t.Fatalf("the parent's replay: %v", err)
	}
}

// outlivedTree: parent p (run g1) and its call c, the parent's run ended
// without its child (an unguarded cancel) and made again (run g2) once its
// marker expired, while c goes on. The clock is skew's.
func outlivedTree(t *testing.T, cfg Config, skew *atomic.Int64) (e *Engine, g1, g2 string) {
	t.Helper()
	cfg.RecentRuns = 1
	cfg.Now = func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
	e = newEngine(t, cfg)
	mustPlan(t, e, workflowPlan)
	mustPlan(t, e, sdkCallPlan)
	mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	g1 = mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: g1, Input: json.RawMessage(`{"in":1}`)})
	e.Cancel("p", "unguarded") // the parent's run ends; its child goes on
	wait(t, e, "p")
	mustSubmit(t, e, SubmitRequest{Plan: "gate", RunID: "x"})
	e.Signal("x", "go", json.RawMessage("1"))
	wait(t, e, "x") // p is no longer among the recent runs
	skew.Add(int64(25 * time.Hour))
	g2 = mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	if g2 == g1 {
		t.Fatal("the parent's id was not made again")
	}
	return e, g1, g2
}

// ADR 0103, decision 3: a child the run of its parent it was attached to
// ended without is answered only to that run, not to the parent's run made
// again: while it goes on, also on the path of a stopped lane (ADR 0093).
func TestChildOutlivingItsParentRunIsNotTakenByTheNextRun(t *testing.T) {
	for _, stop := range []bool{false, true} {
		var broken atomic.Bool
		var skew atomic.Int64
		e, _, g2 := outlivedTree(t, Config{Shards: 1, DataDir: t.TempDir(), NoSync: true, Sinks: func(tier Tier, shard int) (wal.Sink, error) {
			switch tier {
			case TierMemory:
				return breakableSink{&wal.MemSink{}, &broken}, nil
			case TierFile:
				return &wal.MemSink{}, nil
			}
			return nil, nil
		}}, &skew)
		if stop {
			mt := TierMemory
			if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", RunID: "g", Tenant: "t", Tier: &mt}); err != nil {
				t.Fatal(err)
			}
			broken.Store(true)
			if _, err := e.ApplySignal(context.Background(), "g", SignalRequest{Name: "go", ID: "s", Payload: json.RawMessage("1")}); !errors.Is(err, ErrLaneFailed) {
				t.Fatalf("the memory lane: %v", err)
			}
		}
		if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: g2, Input: json.RawMessage(`{"in":1}`)}); !errors.Is(err, ErrParentUnavailable) {
			t.Fatalf("lane stopped %v: from the parent's next run: %v", stop, err)
		}
		if kids, err := e.Children(context.Background(), "p"); err != nil || len(kids) != 0 {
			t.Fatalf("lane stopped %v: attached to the parent's next run: %+v %v", stop, kids, err)
		}
		e.Close()
	}
}

// ADR 0103, decision 3: so too once it finished: by the parent run its
// record keeps, just after and from its marker after a restart.
func TestFinishedChildOutlivingItsParentRunIsNotTakenByTheNextRun(t *testing.T) {
	st := newSharedStorage()
	cfg := st.config()
	var skew atomic.Int64
	e, g1, g2 := outlivedTree(t, cfg, &skew)
	e.Signal("c", "go", json.RawMessage("1"))
	wait(t, e, "c")
	check := func(e *Engine, when string) {
		t.Helper()
		if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: g2, Input: json.RawMessage(`{"in":1}`)}); !errors.Is(err, ErrParentUnavailable) {
			t.Fatalf("%s: from the parent's next run: %v", when, err)
		}
		if res, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: g1, Input: json.RawMessage(`{"in":1}`)}); err != nil || !res.Existing {
			t.Fatalf("%s: from the parent run it was attached to: %+v %v", when, res, err)
		}
	}
	check(e, "finished")
	e.Close()
	cfg.Now = func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
	e2 := newEngine(t, cfg)
	mustPlan(t, e2, workflowPlan)
	mustPlan(t, e2, sdkCallPlan)
	if err := e2.Start(); err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	check(e2, "from its marker")
}

// ADR 0104: a graph run made as a child of an SDK workflow, finished, is
// not taken for an SDK run's record: the parent's replay with an SDK
// call's request of its id is refused as unverifiable, just after it
// finished and from its marker after a restart, the same both times.
func TestFinishedGraphChildIsNotTakenForAnSDKRun(t *testing.T) {
	st := newSharedStorage()
	start := func() *Engine {
		e := newEngine(t, st.config())
		mustPlan(t, e, workflowPlan)
		mustPlan(t, e, sdkCallPlan)
		mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := start()
	pgen := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	mustSubmit(t, e, SubmitRequest{Plan: "gate", RunID: "c", Parent: "p", ParentGen: pgen, KeepOutput: true})
	e.Signal("c", "go", json.RawMessage("1"))
	wait(t, e, "c")
	waitFor(t, func() bool { _, ok := e.marker("c"); return ok })
	check := func(e *Engine, when string) {
		t.Helper()
		if _, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: pgen, Input: json.RawMessage(`{"in":1}`)}); !errors.Is(err, ErrRequestUnverifiable) {
			t.Fatalf("%s: the parent's replay as an SDK call: %v", when, err)
		}
		if res, err := trySubmit(e, SubmitRequest{Plan: "gate", RunID: "c", Parent: "p", ParentGen: pgen}); err != nil || !res.Existing {
			t.Fatalf("%s: the graph run's own submission: %+v %v", when, res, err)
		}
	}
	// A graph run without a parent: its marker keeps the earlier version,
	// and is read after a restart as before (ADR 0104, decision 1).
	mustSubmit(t, e, SubmitRequest{Plan: "gate", RunID: "solo", KeepOutput: true})
	e.Signal("solo", "go", json.RawMessage("1"))
	wait(t, e, "solo")
	waitFor(t, func() bool { _, ok := e.marker("solo"); return ok })
	check(e, "finished")
	e.Close()
	versions := map[string]byte{}
	if err := st.sink("done-0").ReadAll(func(_ uint64, rec []byte) error {
		if m, err := decodeMarker(rec); err == nil {
			versions[m.runID] = rec[0]
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if versions["c"] != markerVersion || versions["solo"] != markerVersionGen {
		t.Fatalf("marker versions: %v, want c %d and solo %d", versions, markerVersion, markerVersionGen)
	}
	e = start()
	defer e.Close()
	check(e, "from its marker")
	if res, err := trySubmit(e, SubmitRequest{Plan: "gate", RunID: "solo"}); err != nil || !res.Existing {
		t.Fatalf("the graph run without a parent, from its marker: %+v %v", res, err)
	}
}

// ADR 0104: only a graph run with a parent is recorded as one, in the
// marker of version 9; one without keeps the earlier version. A marker
// that says a graph run without a parent is not read.
func TestGraphChildMarkerFormat(t *testing.T) {
	g, _ := newRunGen()
	base := marker{runID: "c", at: 1, status: "completed", run: g, known: true}
	if rec := encodeMarker(nil, base); rec[0] != markerVersionGen {
		t.Fatalf("a graph run without a parent: version %d, want %d", rec[0], markerVersionGen)
	}
	child := base
	child.parent, child.graph = "p", true
	rec := encodeMarker(nil, child)
	if rec[0] != markerVersion {
		t.Fatalf("a graph run with a parent: version %d, want %d", rec[0], markerVersion)
	}
	m, err := decodeMarker(rec)
	if err != nil || !m.graph || m.digest.form != 0 || m.parent != "p" {
		t.Fatalf("read back: %+v %v", m, err)
	}
	if en := doneFromMarker(m, 1); en.digest != nil || !en.graph || foundOfMarker(en).legacy {
		t.Fatalf("as its index keeps it: %+v", en)
	}
	orphan := child
	orphan.parent = ""
	if _, err := decodeMarker(encodeMarkerVersion(nil, orphan, markerVersion)); err == nil {
		t.Fatal("a graph run's marker without a parent is read")
	}
}

// ADR 0103: a child that keeps no parent generation (made before it) is a
// child of whatever run of its parent's id there is, after a restart as
// before: listed and waited for. Its generation is not guessed.
func TestChildWithoutAParentGenerationIsOfTheParentRunThere(t *testing.T) {
	st := newSharedStorage()
	start := func() *Engine {
		e := newEngine(t, st.config())
		mustPlan(t, e, workflowPlan)
		mustPlan(t, e, sdkCallPlan)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e1 := start()
	mustSubmit(t, e1, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)})
	call, _ := e1.planForSubmit("kairo.call/act")
	e1.Close()
	g, _ := newRunGen()
	m := &startMeta{RunID: "c", Gen: g, Parent: "p", Plan: call.Name, PlanHash: call.Hash, Tenant: "t", Tier: TierFile}
	ev := encodeEvent(nil, "c", &core.Event{Kind: core.EvStart, At: time.Now().UnixMilli(), Data: json.RawMessage(`{"in":1}`)})
	for _, r := range [][]byte{encodeStart(nil, m), ev} {
		if err := st.sink("file-0").Append(wal.Frame(nil, r)); err != nil {
			t.Fatal(err)
		}
	}
	e := start()
	defer e.Close()
	if kids, err := e.Children(context.Background(), "p"); err != nil || len(kids) != 1 {
		t.Fatalf("children: %+v %v", kids, err)
	}
	if err := e.FinishWorkflow(context.Background(), "p", json.RawMessage(`{}`)); !errors.Is(err, ErrChildrenUnsettled) {
		t.Fatalf("the parent finished with its child going on: %v", err)
	}
}
