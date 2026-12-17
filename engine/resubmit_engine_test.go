//go:build qualification

package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/internal/inputdigest"
	"github.com/r-hashi01/kairo/wal"
)

// The model's operations on kairod's engine (resubmit_model_test.go says
// what is checked).
//
// W (id "w") is a kairo.workflow run; its child C (id "c") is a
// kairo.workflow run too, as only a workflow's start record carries the
// external mark (ADR 0065). Their start records are {"workflow","input"}:
// W's input "x" or "y", C's "a" or "b", C's with "external_parent": true
// when an outside submitter names its parent. One engine on one shard, on
// storage that outlives it (newSharedStorage), with Config.RecentRuns 2;
// every run submitted with KeepOutput, so that its result is read after a
// restart too. The model's operations are applied as these:
//
//	init d cs        W submitted (Drive); C, if cs is not none, submitted as
//	                 the replay of W's run makes it (Parent, ParentGen, no
//	                 mark), and finished if done; W parked (claimed and
//	                 released without retry) if d is. LegacyChild: W's
//	                 first run cancelled and removed, a second made; C's
//	                 start record written without a parent generation, as a
//	                 kairod before ADR 0103 wrote it; the engine opened again
//	                 and C reached by its replay of the second run
//	submit-w i       Submit of W's id with request i (Drive)
//	submit-e x m i   Submit of C's id with request i by outside submitter x:
//	                 named, Parent "w", ParentGen W's generation there now
//	                 (none sent with OldOutside) and the external mark;
//	                 omitted, neither
//	reach g          Submit of C's id with request "a" by the drive of W's
//	                 run g: Parent "w", ParentGen that run's generation (none
//	                 sent if g is in OldGens), no mark
//	return x         the run x made or joined, read (Get): lost if another
//	                 generation (or none) is there, its result if finished
//	claim g          ClaimWorkflow of W by run g's drive
//	park g, stop g   ReleaseWorkflow without retry (refused once its lease
//	                 is gone)
//	after g          C read: done, of the generation g's reach made or
//	                 joined, and g's lease held (RenewWorkflow): W finished
//	                 with C's result read (FinishWorkflow, rsWOut); else
//	                 released, as park
//	call-done        C finished with its generation's result
//	                 (FinishWorkflow, rsCOut)
//	restart          the engine closed and opened again
//	cancel           the tree cancelled: C (CancelTree) if running, then W
//	remove           the clock moved past IdempotencyTTL, and two other
//	                 runs finished, so that W and C are not among the recent
//	                 runs: their ids are free
//	new-gen          Submit of W's id with "x": its second run
const (
	rsWID = "w"
	rsCID = "c"
)

const rsGatePlan = `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`

// ---- the engine ----

type rsWorld struct {
	t      *testing.T
	st     *sharedStorage
	e      *Engine
	m      *rsModel  // the reference
	v      rsView    // what the engine did
	wGens  [3]string // W's generations, by the model's
	cGens  [3]string // C's, by the model's k
	cInfo  [3]rsCRun // each C's request, mark and parent run, read when made
	tokens [3]string // each drive's claim
	lastK  int
	nextR  int
	others int    // runs finished to make W and C no longer recent
	prefix string // what came before, for the messages
	last   string // the step being checked
	stats  map[string]int
}

func rsWorkflowInput(in string) json.RawMessage {
	return json.RawMessage(`{"workflow":"wf","input":"` + in + `"}`)
}

func rsChildInput(in string, ext bool) json.RawMessage {
	if ext {
		return json.RawMessage(`{"workflow":"child","input":"` + in + `","external_parent":true}`)
	}
	return json.RawMessage(`{"workflow":"child","input":"` + in + `"}`)
}

func (w *rsWorld) open() {
	cfg := w.st.config()
	cfg.RecentRuns = 2
	e := newEngine(w.t, cfg)
	mustPlan(w.t, e, workflowPlan)
	mustPlan(w.t, e, rsGatePlan)
	if err := e.Start(); err != nil {
		w.t.Fatal(err)
	}
	w.e = e
}

func (w *rsWorld) submit(id string, input json.RawMessage, parent, parentGen string, drive bool) (SubmitResult, error) {
	ft := TierFile
	// Its output kept (ADR 0050): read after a restart, or once it is no
	// longer among the recent runs.
	return w.e.Submit(context.Background(), SubmitRequest{Plan: "kairo.workflow", RunID: id, Input: input, Tenant: "t", Tier: &ft,
		Parent: parent, ParentGen: parentGen, Drive: drive, KeepOutput: true})
}

func (w *rsWorld) mustSubmit(id string, input json.RawMessage, parent, parentGen string, drive bool) SubmitResult {
	w.t.Helper()
	res, err := w.submit(id, input, parent, parentGen, drive)
	if err != nil {
		w.t.Fatalf("submit %s: %v", id, err)
	}
	return res
}

func (w *rsWorld) finish(id, out string) {
	w.t.Helper()
	if err := w.e.FinishWorkflow(context.Background(), id, json.RawMessage(out)); err != nil {
		w.t.Fatalf("finish %s: %v", id, err)
	}
	wait(w.t, w.e, id)
}

func (w *rsWorld) cancelTree(id string) {
	w.t.Helper()
	if err := w.e.CancelTree(context.Background(), id, "cancelled"); err != nil {
		w.t.Fatalf("cancel %s: %v", id, err)
	}
	wait(w.t, w.e, id)
}

// forget moves the clock past IdempotencyTTL and finishes two other runs:
// W and C are no longer among the recent runs, and their markers expired.
func (w *rsWorld) forget() {
	w.t.Helper()
	// Their markers first: a kept output's marker is written after its
	// waiters are woken (issue 159), at the clock then; written after the
	// clock moves, it would not expire.
	waitFor(w.t, func() bool {
		for _, id := range []string{rsWID, rsCID} {
			if ri, err := w.e.Get(context.Background(), id); err == nil && finishedStatus(ri.Status) {
				if _, ok := w.e.marker(id); !ok {
					return false
				}
			}
		}
		return true
	})
	w.st.skew.Add(int64(25 * time.Hour))
	ft := TierFile
	for range 2 {
		id := "other-" + strconv.Itoa(w.others)
		w.others++
		if _, err := w.e.Submit(context.Background(), SubmitRequest{Plan: "gate", RunID: id, Tenant: "t", Tier: &ft}); err != nil {
			w.t.Fatal(err)
		}
		w.e.Signal(id, "go", json.RawMessage("1"))
		wait(w.t, w.e, id)
	}
}

func (w *rsWorld) claim(g int, owner string) (string, error) {
	c, ok, err := w.e.ClaimWorkflow(context.Background(), rsWID, owner, 1000*time.Hour)
	switch {
	case err != nil:
		return "", err
	case !ok:
		return "", errors.New("W could not be claimed")
	case c.Run.Generation != w.wGens[g]:
		return "", fmt.Errorf("claimed W's generation %s, not run %d's", c.Run.Generation, g)
	}
	return c.Token, nil
}

func rsOwner(g int) string { return "drive-" + strconv.Itoa(g) }

// newRSWorld sets the model's initial state up on an engine.
func newRSWorld(t *testing.T, rule rsRule, d, cs string) *rsWorld {
	t.Helper()
	m, ok := newRSModel(rule, d, cs)
	if !ok {
		t.Fatalf("no initial state %s %s", d, cs)
	}
	w := &rsWorld{t: t, st: newSharedStorage(), m: m, v: newRSView(), nextR: 4, stats: map[string]int{}}
	w.open()
	t.Cleanup(func() { w.e.Close() })
	if !rule.legacyChild {
		w.wGens[1] = w.mustSubmit(rsWID, rsWorkflowInput("x"), "", "", true).Generation
		if cs != "none" {
			res := w.mustSubmit(rsCID, rsChildInput("a", false), rsWID, w.wGens[1], false)
			w.cGens[1], w.lastK = res.Generation, 1
			w.cInfo[1] = rsCRun{sin: "a", pg: 1}
		}
	} else {
		w.wGens[1] = w.mustSubmit(rsWID, rsWorkflowInput("x"), "", "", true).Generation
		w.cancelTree(rsWID)
		w.forget()
		w.wGens[2] = w.mustSubmit(rsWID, rsWorkflowInput("x"), "", "", true).Generation
		p, err := w.e.planForSubmit(inputdigest.PlanWorkflow)
		if err != nil {
			t.Fatal(err)
		}
		w.e.Close()
		// C, as a kairod before ADR 0103 wrote it: no parent generation.
		g, err := newRunGen()
		if err != nil {
			t.Fatal(err)
		}
		rec := encodeStart(nil, &startMeta{RunID: rsCID, Gen: g, Parent: rsWID, Plan: p.Name, PlanHash: p.Hash, Tenant: "t", Tier: TierFile, Keep: true})
		if rec[0] != recStartV2 {
			t.Fatalf("a child without a parent generation is written as before ADR 0103: %d", rec[0])
		}
		ev := encodeEvent(nil, rsCID, &core.Event{Kind: core.EvStart, At: w.st.config().Now().UnixMilli(), Data: rsChildInput("a", false)})
		for _, r := range [][]byte{rec, ev} {
			if err := w.st.sink("file-0").Append(wal.Frame(nil, r)); err != nil {
				t.Fatal(err)
			}
		}
		w.open()
		w.cGens[1], w.lastK = g.public(), 1
		w.cInfo[1] = rsCRun{sin: "a"}
		if !unreached(t, w.e, rsCID) {
			t.Fatal("C is reached by the restart")
		}
		w.mustSubmit(rsCID, rsChildInput("a", false), rsWID, w.wGens[2], false)
		if unreached(t, w.e, rsCID) {
			t.Fatal("C is not reached by its replay of W's run there")
		}
	}
	if cs == "done" {
		w.finish(rsCID, rsCOut(1))
	}
	if d == "parked" {
		g := m.w.gen
		token, err := w.claim(g, "setup")
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := w.e.ReleaseWorkflow(context.Background(), rsWID, "setup", token, false); err != nil || !ok {
			t.Fatalf("W not parked: %v %v", ok, err)
		}
	}
	if cs != "none" {
		w.v.startC[1], w.v.originC[1], w.v.madeUnder[1] = "a", "replay", m.w.gen
	}
	if rule.legacyChild {
		w.v.drv[1] = rsDrive{pc: "begin"}
	}
	w.last = fmt.Sprintf("init %s %s", d, cs)
	w.observe()
	w.compare()
	return w
}

func (w *rsWorld) gen(gens [3]string, g, what string) int {
	for i := 1; i < len(gens); i++ {
		if gens[i] != "" && gens[i] == g {
			return i
		}
	}
	w.t.Fatalf("%s: %s's generation %q is none of %q", w.last, what, g, gens)
	return 0
}

func (w *rsWorld) parentGen(g runGen) int {
	if g.legacy() {
		return 0
	}
	return w.gen(w.wGens, g.public(), "C's parent run")
}

func rsStatus(s string) string {
	switch s {
	case "running":
		return "running"
	case "completed":
		return "done"
	case "cancelled":
		return "cancelled"
	}
	return "?" + s
}

// get reads run id; ok is false when there is none.
func (w *rsWorld) get(id string) (RunInfo, bool) {
	ri, err := w.e.Get(context.Background(), id)
	if errors.Is(err, ErrUnknownRun) {
		return RunInfo{}, false
	}
	if err != nil {
		w.t.Fatalf("%s: get %s: %v", w.last, id, err)
	}
	return ri, true
}

// rsResult is the result a workflow run finished with: the payload of its
// done signal (its wait's output), in the form rsCOut and rsWOut write it
// ("": none).
func rsResult(t *testing.T, out json.RawMessage) string {
	t.Helper()
	if len(out) == 0 || string(out) == "null" {
		return ""
	}
	var done struct {
		Payload  any  `json:"payload"`
		TimedOut bool `json:"timed_out"`
	}
	if err := json.Unmarshal(out, &done); err != nil || done.Payload == nil || done.TimedOut {
		t.Fatalf("not the output of a done signal: %s", out)
	}
	b, err := json.Marshal(done.Payload)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// startInput reads a running run's request and mark.
func (w *rsWorld) startInput(id string) (string, bool) {
	ri, err := w.e.GetInput(context.Background(), id)
	if err != nil {
		w.t.Fatalf("%s: the input of %s: %v", w.last, id, err)
	}
	r, ok := inputdigest.ReadStartRecord(ri.Input)
	var in string
	if !ok || json.Unmarshal(r.Input, &in) != nil {
		w.t.Fatalf("%s: the start record of %s: %s", w.last, id, ri.Input)
	}
	return in, r.ExternalParent
}

// observe reads W, its drive and C from the engine into w.v.
func (w *rsWorld) observe() {
	w.t.Helper()
	ctx := context.Background()
	w.v.w = rsNoW
	if ri, ok := w.get(rsWID); ok {
		w.v.w.gen = w.gen(w.wGens, ri.Generation, "W")
		w.v.w.status, w.v.w.sin = rsStatus(ri.Status), "x"
		if w.v.w.status == "done" {
			w.v.w.out = rsResult(w.t, ri.Output)
		}
		if w.v.w.status == "running" {
			w.v.w.sin, _ = w.startInput(rsWID)
			cands, err := w.e.DriveCandidates(ctx)
			if err != nil {
				w.t.Fatal(err)
			}
			w.v.w.drive = "?"
			for _, cd := range cands {
				if cd.Run.RunID != rsWID {
					continue
				}
				switch {
				case cd.Until > 0:
					w.v.w.drive = "claimed"
				case cd.Ready:
					w.v.w.drive = "ready"
				default:
					w.v.w.drive = "parked"
				}
			}
		}
	}
	w.v.c = rsNoC
	if ri, ok := w.get(rsCID); ok {
		k := w.gen(w.cGens, ri.Generation, "C")
		w.v.c = w.cInfo[k]
		w.v.c.k, w.v.c.status = k, rsStatus(ri.Status)
		if w.v.c.status == "done" {
			w.v.c.out = rsResult(w.t, ri.Output)
		}
		if w.v.c.status == "running" {
			w.v.c.sin, w.v.c.ext = w.startInput(rsCID)
			w.v.c.pg = w.parentGen(ri.parentGen)
			w.v.c.unreached, w.v.c.inflight = ri.unreached, !ri.unreached
		}
	}
}

// compare checks what the engine did against the reference, and the
// invariants on what it did.
func (w *rsWorld) compare() {
	w.t.Helper()
	want := w.m.observable()
	if !reflect.DeepEqual(want, w.v) {
		w.t.Fatalf("after %s the engine is not the model:\n engine %+v\n  model %+v", w.last, w.v, want)
	}
	// W's children: C while it runs, none without C. A finished child is
	// not compared: after a restart, Children leaves it out once an earlier
	// run of the parent's id finished (issue #246, not ADR 0103's; compare
	// it again once its fix, #248, is in).
	if w.v.w.status == "running" && (w.v.c.status == "running" || w.v.c.status == "none") {
		kids, err := w.e.Children(context.Background(), rsWID)
		if err != nil {
			w.t.Fatal(err)
		}
		var ids []string
		for _, k := range kids {
			ids = append(ids, k.RunID)
		}
		want := ""
		if w.v.c.status != "none" {
			want = rsCID
		}
		if got := strings.Join(ids, ","); got != want {
			w.t.Fatalf("after %s W's children are %q; C is %s", w.last, got, w.v.c.status)
		}
	}
	for _, inv := range rsSafety(w.m.rule) {
		if !w.v.holds(inv) {
			w.t.Fatalf("after %s the engine breaks %s: %+v", w.last, inv, w.v)
		}
	}
}

// release hands g's claim back without retry. The engine takes it only
// while g's run is there and its lease held, as the model's Release.
func (w *rsWorld) release(g int) {
	w.t.Helper()
	want := w.v.w.gen == g && w.v.w.status == "running" && w.tokens[g] != ""
	ok := false
	if w.tokens[g] != "" {
		var err error
		ok, err = w.e.ReleaseWorkflow(context.Background(), rsWID, rsOwner(g), w.tokens[g], false)
		if err != nil {
			w.t.Fatal(err)
		}
	}
	if ok != want {
		w.t.Fatalf("%s: the release of run %d's claim taken %v, want %v", w.last, g, ok, want)
	}
	w.tokens[g] = ""
	w.v.drv[g] = rsNoDrive
}

// submitC submits C's id as x with q, and records what the engine did.
func (w *rsWorld) submitC(x int, q rsSub) {
	w.t.Helper()
	pre := w.v
	parent, parentGen := "", ""
	if q.par == "w" {
		parent = rsWID
		if q.pgen != 0 {
			parentGen = w.wGens[q.pgen]
		}
	}
	res, err := w.submit(rsCID, rsChildInput(q.in, q.ext), parent, parentGen, false)
	switch {
	case err == nil && !res.Existing:
		k := w.lastK + 1
		w.lastK, w.cGens[k] = k, res.Generation
		ri, ok := w.get(rsCID)
		if !ok || ri.Generation != res.Generation {
			w.t.Fatalf("%s: C made, not there: %+v", w.last, ri)
		}
		pg := w.parentGen(ri.parentGen)
		w.cInfo[k] = rsCRun{sin: q.in, ext: q.ext, pg: pg}
		w.v.startC[k], w.v.originC[k], w.v.madeUnder[k] = q.in, "external", q.tgen
		if q.who == "drive" {
			w.v.originC[k] = "replay"
		}
		w.v.made[rsMade{k, q.tgen, pg, q.pgen != 0}] = true
		w.v.effects[rsEffect{k, 0}] = true
		q.st, q.seen = "created", k
		w.stats["created"]++
	case err == nil:
		q.st, q.seen = "joined", w.gen(w.cGens, res.Generation, "C joined")
		w.v.verdicts[rsVerdict{x, "match", q.seen, false}] = true
		w.stats["joined"]++
	case errors.Is(err, ErrParentUnavailable):
		q.st = "refused"
		if pre.c.status == "none" {
			w.v.verdicts[rsVerdict{x, "parent", 0, pre.w.gen == q.tgen && pre.w.status == "running"}] = true
		} else {
			q.seen = pre.c.k
			w.v.verdicts[rsVerdict{x, "parent", pre.c.k, false}] = true
		}
		w.stats["refused: parent"]++
	case errors.Is(err, ErrRequestMismatch):
		q.st, q.seen = "refused", pre.c.k
		w.v.verdicts[rsVerdict{x, "request", pre.c.k, false}] = true
		w.stats["refused: request"]++
	default:
		w.t.Fatalf("%s: %+v %v", w.last, res, err)
	}
	w.v.subs[x] = q
	w.observe()
	if pre.c.status == "running" && pre.c.unreached && w.v.c.k == pre.c.k && w.v.c.status == "running" && !w.v.c.unreached {
		w.v.changes[rsChange{x, "C", pre.c.k, "reach"}] = true
		w.v.effects[rsEffect{pre.c.k, x}] = true
		w.stats["reached"]++
	} else if pre.c.status == "running" && pre.c.unreached && q.st == "joined" {
		w.stats["joined, left unreached"]++
	}
}

// submitW submits W's id with request in. inner, if any, is applied
// between the check of the submission and the change it makes.
func (w *rsWorld) submitW(in string, inner [][]any) {
	w.t.Helper()
	pre := w.v.w
	fired := false
	if inner != nil {
		testBeforeResume = func(id string) {
			if id != rsWID || fired {
				return
			}
			fired = true
			for _, op := range inner {
				if !w.apply(op) {
					w.t.Fatalf("across: %v not enabled", op)
				}
			}
			pre = w.v.w
		}
		defer func() { testBeforeResume = nil }()
	}
	res, err := w.submit(rsWID, rsWorkflowInput(in), "", "", true)
	if inner != nil && !fired {
		w.t.Fatalf("across: W's submission was not checked before it changed W: %+v %v", res, err)
	}
	sb := rsNoSub
	sb.t, sb.in, sb.who = "W", in, "out"
	switch {
	case err == nil && res.Existing:
		sb.st, sb.seen = "joined", w.gen(w.wGens, res.Generation, "W joined")
		w.v.verdicts[rsVerdict{1, "match", sb.seen, false}] = true
	case errors.Is(err, ErrRequestMismatch):
		sb.st, sb.seen = "refused", pre.gen
		w.v.verdicts[rsVerdict{1, "request", pre.gen, false}] = true
	default:
		w.t.Fatalf("%s: %+v %v", w.last, res, err)
	}
	w.v.subs[1] = sb
	w.observe()
	if pre.drive == "parked" && w.v.w.drive == "ready" {
		w.v.changes[rsChange{1, "W", w.v.w.gen, "unpark"}] = true
		w.stats["unparked"]++
	}
}

// exec applies op to the engine, recording what it did in w.v.
func (w *rsWorld) exec(op []any) {
	w.t.Helper()
	ctx := context.Background()
	switch op[0].(string) {
	case "submit-w":
		w.submitW(op[1].(string), nil)
	case "submit-e":
		x, named, in := rsInt(op[1]), op[2].(string) == "named", op[3].(string)
		q := rsNoSub
		q.t, q.in, q.ext, q.who = "C", in, named, "out"
		if named {
			q.par, q.tgen = "w", w.v.w.gen
			if !w.m.rule.oldOutside {
				q.pgen = w.v.w.gen
			}
		}
		w.submitC(x, q)
	case "reach":
		g := rsInt(op[1])
		x := w.nextR
		w.nextR++
		q := rsNoSub
		q.t, q.in, q.par, q.tgen, q.who = "C", "a", "w", g, "drive"
		if !w.m.rule.oldGens[g] {
			q.pgen = g
		}
		w.submitC(x, q)
		w.v.drv[g].pc, w.v.drv[g].k = "stop", w.v.subs[x].seen
		if st := w.v.subs[x].st; st == "joined" || st == "created" {
			w.v.drv[g].pc = "at"
		}
	case "return":
		x := rsInt(op[1])
		sb := w.v.subs[x]
		id, gens := rsCID, w.cGens
		if sb.t == "W" {
			id, gens = rsWID, w.wGens
		}
		cur, fin, out := 0, false, ""
		if ri, ok := w.get(id); ok {
			cur = w.gen(gens, ri.Generation, id)
			fin = ri.Status == "completed" || ri.Status == "cancelled"
			out = rsResult(w.t, ri.Output)
		}
		switch {
		case cur != sb.seen:
			w.v.subs[x].st = "lost"
		case fin:
			w.v.subs[x].st = "returned"
			w.v.returns[rsReturn{x, sb.seen, cur, out}] = true
			if out != "" {
				w.stats["returned a result"]++
			}
		default:
			w.t.Fatalf("%s: run %d not finished", w.last, sb.seen)
		}
	case "claim":
		g := rsInt(op[1])
		token, err := w.claim(g, rsOwner(g))
		if err != nil {
			w.t.Fatalf("%s: %v", w.last, err)
		}
		w.tokens[g] = token
		w.v.drv[g] = rsDrive{pc: "begin", lease: true}
	case "park", "stop":
		w.release(rsInt(op[1]))
	case "after":
		g := rsInt(op[1])
		d := w.v.drv[g]
		lease := false
		if w.tokens[g] != "" {
			_, ok, err := w.e.RenewWorkflow(ctx, rsWID, rsOwner(g), w.tokens[g], 1000*time.Hour)
			if err != nil {
				w.t.Fatal(err)
			}
			lease = ok
		}
		ri, there := w.get(rsCID)
		done := there && ri.Status == "completed" && ri.Generation == w.cGens[d.k]
		if lease && w.v.w.gen == g && w.v.w.status == "running" && done {
			// W completes with the result C gave back.
			took := rsResult(w.t, ri.Output)
			w.finish(rsWID, rsWOut(g, took))
			w.tokens[g] = ""
			w.v.drv[g] = rsNoDrive
			w.v.taken[rsTaken{g, d.k, w.gen(w.cGens, ri.Generation, "C taken"), took}] = true
			w.stats["W completed"]++
		} else {
			w.release(g)
		}
	case "call-done":
		w.finish(rsCID, rsCOut(w.v.c.k))
	case "restart":
		w.e.Close()
		w.open()
		for g := range w.tokens {
			w.tokens[g] = ""
			w.v.drv[g].lease = false
		}
	case "cancel":
		if w.v.c.status == "running" {
			w.cancelTree(rsCID)
		}
		w.cancelTree(rsWID)
	case "remove":
		w.forget()
	case "new-gen":
		res := w.mustSubmit(rsWID, rsWorkflowInput("x"), "", "", true)
		if res.Existing {
			w.t.Fatalf("%s: W's id not made again: %+v", w.last, res)
		}
		w.wGens[2] = res.Generation
	default:
		w.t.Fatalf("unknown operation %v", op)
	}
	if op[0] != "submit-w" && op[0] != "submit-e" && op[0] != "reach" {
		w.observe()
	}
}

// rsAcross is the operations "across" applies between the check of W's
// submission and its change: W's run cancelled, removed and made again,
// and then claimed and parked as many as n says.
func rsAcross(n int) [][]any {
	ops := [][]any{{"cancel"}, {"remove"}, {"new-gen"}}
	if n > 0 {
		ops = append(ops, []any{"claim", 2})
	}
	if n > 1 {
		ops = append(ops, []any{"park", 2})
	}
	return ops
}

// apply applies op if the reference enables it, and checks the engine
// against it: ok, it ran.
func (w *rsWorld) apply(op []any) bool {
	w.t.Helper()
	if op[0] == "across" {
		inner := rsAcross(rsInt(op[1]))
		ref := w.m.clone()
		for _, o := range append(inner, []any{"submit-w", "x"}) {
			if !ref.step(o) {
				return false
			}
		}
		last := w.prefix + fmt.Sprint(op...)
		w.last = last
		w.submitW("x", inner)
		if !w.m.step([]any{"submit-w", "x"}) {
			w.t.Fatal("across: the submission is not enabled after the operations")
		}
		w.last = last
		w.stats["across"]++
		w.compare()
		return true
	}
	ref := w.m.clone()
	if !ref.step(op) {
		return false
	}
	w.last = w.prefix + fmt.Sprint(op...)
	w.exec(op)
	w.m = ref
	w.compare()
	return true
}
