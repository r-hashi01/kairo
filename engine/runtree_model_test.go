package engine

// kairod's run tree (scripts/qualification/tla/RunTree.tla,
// docs/verification-model.ja.md stage 1), on the engine: the traces TLC
// writes (sdk/testdata/models/runtree) and operation sequences drawn at
// random from the same operations are run against a real engine, and what
// it does is judged with KairoDomain's properties.
//
// The test does not decide for the engine. It keeps the truth itself (what
// it started, for which request, under which run of the parent, and what
// the domain allows as an answer then), from the operations it sent, never
// from the engine's answers or state; it observes the engine only through
// its API (answers, Children, FinishWorkflow, DriveCandidates); and it holds
// a submission only where the engine has a point to hold it
// (testBeforeAttach).
//
// It runs with every test (the traces and KAIRO_MODEL_SEEDS random
// sequences, 300 by default); scripts/qualification/runtree-mutations.sh
// puts the faults back to show it finds them.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/wal"
)

const rtGatePlan = `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`

// rtRun is a run of c's id as it truly is.
type rtRun struct {
	gen               int
	kind, parent, req string
	pgen              int
	st                string // running, finished
	exp, swept        bool
}

// rtSub is a submission of c's id.
type rtSub struct {
	pc          string // idle, held, done
	parent      string
	pgen        int
	req, kind   string
	held        chan struct{}
	result      chan rtAnswer
	release     chan struct{}
	answeredNow bool
}

type rtAnswer struct {
	res SubmitResult
	err error
}

// rtTruth is the model's truth and the guards of its operations.
type rtTruth struct {
	pGen       int
	pRunning   bool
	pexp       bool
	lastP      int
	lastC      int
	lane       bool
	restarted  bool
	cancelled  bool // P's run now was cancelled
	pOld       bool // P's run now started before the retention passed (ADR 0105)
	elapses    int
	t          *rtRun
	shadow     string // P's drive had no refused operation acted
	subs       [3]*rtSub
	parentPrev bool            // the recovery order: P's shard first
	judged     map[string]bool // judge done before ("before") and after ("after") the restart
	verdicts   []rtVerdict
}

// rtVerdict: a finished run of c judged for a request (KairoDomain's
// Verdict): its record (the model's generation), the conditions, the answer.
type rtVerdict struct {
	record    int
	cond      string
	verdict   rtAns
	restarted bool
}

func (t *rtTruth) found() bool { return t.t != nil && !(t.t.st == "finished" && t.t.exp) }

type rtAns struct{ kind, reason string }

var (
	rtMade       = rtAns{"ok", "made"}
	rtExisting   = rtAns{"ok", "existing"}
	rtParent     = rtAns{"refused", "parent"}
	rtRequest    = rtAns{"refused", "request"}
	rtUnverif    = rtAns{"refused", "unverifiable"}
	rtLane       = rtAns{"error", "lane"}
	rtFinishOK   = rtAns{"ok", ""}
	rtUnsettled  = rtAns{"refused", "unsettled"}
	rtUnreadable = rtAns{"error", "other"}
	rtExpired    = rtAns{"refused", "expired"}
)

// subAllowed is RunTree's SubAllowed: the answers the truth allows to q.
func (t *rtTruth) subAllowed(q *rtSub) map[rtAns]bool {
	gone := q.parent == "p" && !(t.pRunning && t.pGen == q.pgen)
	if !t.found() {
		switch {
		case t.lane:
			return map[rtAns]bool{rtLane: true}
		case gone:
			return map[rtAns]bool{rtParent: true}
		case q.parent == "p" && t.pOld:
			// made for P past its retention: it may be a call P made
			// before, its record gone (ADR 0105)
			return map[rtAns]bool{rtExpired: true}
		}
		return map[rtAns]bool{rtMade: true}
	}
	if gone && t.t.st == "running" {
		return map[rtAns]bool{rtParent: true}
	}
	var a rtAns
	switch r := t.t; {
	case r.parent != q.parent, r.pgen != q.pgen:
		a = rtParent
	case q.kind != r.kind: // an SDK run and a graph run's request cannot be checked against each other
		a = rtUnverif
	case q.kind == "sdk" && r.req != q.req:
		a = rtRequest
	default:
		a = rtExisting
	}
	out := map[rtAns]bool{a: true}
	if gone {
		out[rtParent] = true
	}
	return out
}

// finishAllowed is RunTree's FinishAllowed.
func (t *rtTruth) finishAllowed() map[rtAns]bool {
	if r := t.t; r != nil && r.st == "running" && r.parent == "p" && r.pgen == t.pGen {
		return map[rtAns]bool{rtUnsettled: true}
	}
	return map[rtAns]bool{rtFinishOK: true}
}

// rtWorld is the engine under test, with the truth kept beside it.
type rtWorld struct {
	t       *testing.T
	st      *sharedStorage
	broken  atomic.Bool
	e       *Engine
	p, c    string
	fillers [3]int // the next filler run id per shard
	truth   rtTruth
	pGens   map[int]string // P's runs: model generation -> engine generation
	cGens   map[string]int // c's runs: engine generation -> model generation
	queue   []*rtSub       // submissions waiting to be held at testBeforeAttach
	mu      sync.Mutex
	last    string // the operation done last, for the reports
	broke   []string
}

func (w *rtWorld) violate(format string, args ...any) {
	v := fmt.Sprintf(format, args...)
	for _, b := range w.broke {
		if strings.HasSuffix(b, v) {
			return // once, at the operation that broke it first
		}
	}
	w.broke = append(w.broke, fmt.Sprintf("%s: ", w.last)+v)
}

func (w *rtWorld) config() Config {
	cfg := w.st.config()
	cfg.Shards = 3
	cfg.RecentRuns = 1
	sinks := cfg.Sinks
	cfg.Sinks = func(tier Tier, shard int) (wal.Sink, error) {
		s, err := sinks(tier, shard)
		if err != nil || s == nil || tier != TierFile || shard != w.cShard() {
			return s, err
		}
		// c's lane: it stops for good once broken (stop-lane).
		return breakableSink{s.(*wal.MemSink), &w.broken}, nil
	}
	return cfg
}

func (w *rtWorld) cShard() int {
	if w.truth.parentPrev {
		return 1
	}
	return 0
}

func (w *rtWorld) pShard() int { return 1 - w.cShard() }

func (w *rtWorld) start() {
	w.t.Helper()
	e := newEngine(w.t, w.config())
	mustPlan(w.t, e, workflowPlan)
	mustPlan(w.t, e, sdkCallPlan)
	mustPlan(w.t, e, rtGatePlan)
	if err := e.Start(); err != nil {
		w.t.Fatal(err)
	}
	w.e = e
}

// newRTWorld: P on shard pShard, c on cShard (the recovery goes shard by
// shard, from 0), shard 2 for runs that only make the recent runs move on.
func newRTWorld(t *testing.T, parentFirst bool) *rtWorld {
	w := &rtWorld{t: t, st: newSharedStorage(), pGens: map[int]string{}, cGens: map[string]int{}}
	w.truth = rtTruth{lastP: 1, shadow: "ready", parentPrev: parentFirst, judged: map[string]bool{}}
	w.start()
	n := 0
	w.p, w.c = idOn(w.e, w.pShard(), &n), idOn(w.e, w.cShard(), &n)
	testBeforeAttach = func(id string) {
		if id != w.c {
			return
		}
		w.mu.Lock()
		q := w.queue[0]
		w.queue = w.queue[1:]
		w.mu.Unlock()
		close(q.held)
		<-q.release
	}
	t.Cleanup(func() { testBeforeAttach = nil; w.e.Close() })
	res := mustSubmit(t, w.e, SubmitRequest{Plan: "kairo.workflow", RunID: w.p, Input: startRecord("parent", false)})
	w.pGens[1] = res.Generation
	w.truth.pGen, w.truth.pRunning = 1, true
	return w
}

// filler finishes a run on shard: the engine's recent runs move on, and the
// shard sweeps its expired markers.
func (w *rtWorld) filler(shard int) {
	w.t.Helper()
	id := ""
	for n := w.fillers[shard]; ; n++ {
		id = "f" + strconv.Itoa(shard) + "-" + strconv.Itoa(n)
		if w.e.shardFor(id) == w.e.shards[shard] {
			w.fillers[shard] = n + 1
			break
		}
	}
	mustSubmit(w.t, w.e, SubmitRequest{Plan: "gate", RunID: id})
	w.e.Signal(id, "go", json.RawMessage("1"))
	wait(w.t, w.e, id)
}

func rtAnswerOf(r rtAnswer) rtAns {
	switch {
	case r.err == nil && r.res.Existing:
		return rtExisting
	case r.err == nil:
		return rtMade
	case errors.Is(r.err, ErrParentUnavailable):
		return rtParent
	case errors.Is(r.err, ErrRequestMismatch):
		return rtRequest
	case errors.Is(r.err, ErrRequestUnverifiable):
		return rtUnverif
	case errors.Is(r.err, ErrResumeExpired):
		return rtExpired
	case errors.Is(r.err, ErrLaneFailed), errors.Is(r.err, ErrUnconfirmed), errors.Is(r.err, errLaneRefused):
		return rtLane
	}
	return rtUnreadable
}

func (w *rtWorld) cInput(req, kind string) (string, json.RawMessage) {
	if kind == "graph" {
		return "gate", json.RawMessage(`{"in":"` + req + `"}`)
	}
	return "kairo.call/act", json.RawMessage(`{"in":"` + req + `"}`)
}

// answered judges the answer to q (allowed: what the truth allowed when it
// was answered) and applies the truth of what a submission makes.
func (w *rtWorld) answered(q *rtSub, a rtAnswer, allowed map[rtAns]bool, makes bool) {
	got := rtAnswerOf(a)
	if !allowed[got] {
		w.violate("answered %v (%v), the truth allows %v", got, a.err, allowed)
	}
	if got == rtMade {
		w.cGens[a.res.Generation] = w.truth.lastC + 1
	}
	if makes {
		pg := 0
		if q.parent == "p" {
			pg = q.pgen
		}
		w.truth.lastC++
		w.truth.t = &rtRun{gen: w.truth.lastC, kind: q.kind, parent: q.parent, req: q.req, pgen: pg, st: "running"}
	}
}

// makes: whether the truth makes a new run of c for q now.
func (w *rtWorld) makes(q *rtSub) bool {
	return w.truth.subAllowed(q)[rtMade] && len(w.truth.subAllowed(q)) == 1
}

func (w *rtWorld) submit(s int, par, req, kind string) {
	plan, in := w.cInput(req, kind)
	q := &rtSub{pc: "held", parent: par, req: req, kind: kind,
		held: make(chan struct{}), result: make(chan rtAnswer, 1), release: make(chan struct{})}
	req0 := SubmitRequest{Plan: plan, RunID: w.c, Input: in}
	if par == "p" {
		q.pgen = w.truth.pGen
		req0.Parent, req0.ParentGen = w.p, w.pGens[q.pgen]
	}
	w.truth.subs[s] = q
	allowedNow := w.truth.subAllowed(q)
	if par == "" {
		// A run of its own: made at once, never held (RunTree's SubmitRoot).
		res, err := trySubmit(w.e, req0)
		q.pc = "done"
		w.answered(q, rtAnswer{res, err}, allowedNow, w.makes(q))
		return
	}
	w.mu.Lock()
	w.queue = append(w.queue, q)
	w.mu.Unlock()
	go func() {
		res, err := trySubmit(w.e, req0)
		q.result <- rtAnswer{res, err}
	}()
	select {
	case <-q.held:
	case a := <-q.result:
		// Answered by its look (a finished run of its id).
		w.mu.Lock()
		for i, x := range w.queue {
			if x == q {
				w.queue = append(w.queue[:i], w.queue[i+1:]...)
				break
			}
		}
		w.mu.Unlock()
		q.pc, q.answeredNow = "done", true
		w.answered(q, a, allowedNow, false)
		w.judgedNow(q, a)
	}
}

// judgedNow records the judgment of c's finished run for q, answered by it
// at q's look (KairoDomain's Verdict).
func (w *rtWorld) judgedNow(q *rtSub, a rtAnswer) {
	tr := &w.truth
	if tr.t == nil || tr.t.st != "finished" {
		return
	}
	tr.verdicts = append(tr.verdicts, rtVerdict{record: tr.t.gen,
		cond:    fmt.Sprintf("%s/%s/%d/%s", q.req, q.parent, q.pgen, q.kind),
		verdict: rtAnswerOf(a), restarted: tr.restarted})
}

func (w *rtWorld) rest(s int) {
	q := w.truth.subs[s]
	if q == nil || q.pc != "held" {
		return
	}
	allowed := w.truth.subAllowed(q)
	makes := w.makes(q)
	close(q.release)
	a := <-q.result
	q.pc = "done"
	w.answered(q, a, allowed, makes)
}

// drive is P's drive as the engine reports it: ready, parked or none.
func (w *rtWorld) drive() string {
	cs, err := w.e.DriveCandidates(context.Background())
	if err != nil {
		w.t.Fatal(err)
	}
	for _, c := range cs {
		if c.Run.RunID == w.p {
			if c.Ready {
				return "ready"
			}
			return "parked"
		}
	}
	return "none"
}

// children: P's children as the engine lists them, by model generation.
func (w *rtWorld) children() []int {
	kids, err := w.e.Children(context.Background(), w.p)
	if err != nil {
		w.t.Fatal(err)
	}
	var out []int
	for _, k := range kids {
		if k.RunID == w.c {
			out = append(out, w.cGens[k.Generation])
		}
	}
	sort.Ints(out)
	return out
}

func (w *rtWorld) quiet() bool {
	for _, q := range w.truth.subs {
		if q != nil && q.pc == "held" {
			return false
		}
	}
	return true
}

// check judges the properties on what the engine shows now. cleanup: the
// operation done removes what an expired run left.
func (w *rtWorld) check(cleanup bool) {
	tr := &w.truth
	// Refusal without effect, run identity: P's drive is what its own
	// children's finishes and its driver made it.
	// Past its retention, P's drive is handed to no driver (ADR 0105,
	// decision 2): none shows.
	wantDrive := tr.shadow
	if tr.pOld && tr.pRunning {
		wantDrive = "none"
	}
	if got := w.drive(); got != wantDrive {
		w.violate("P's drive is %s, the operations not refused make it %s", got, wantDrive)
	}
	// The same record judged for the same conditions alike before and
	// after a restart.
	for i, v1 := range tr.verdicts {
		for _, v2 := range tr.verdicts[i+1:] {
			if v1.record == v2.record && v1.cond == v2.cond && v1.verdict != v2.verdict {
				w.violate("c's run %d judged %v, then %v, for %s (restarted: %v, %v)",
					v1.record, v1.verdict, v2.verdict, v1.cond, v1.restarted, v2.restarted)
			}
		}
	}
	if !w.quiet() || !tr.pRunning {
		return
	}
	// Parent-child consistency: P's run now lists its children by their
	// records, and no other.
	var want []int
	if tr.found() && tr.t.parent == "p" && tr.t.pgen == tr.pGen {
		want = []int{tr.t.gen}
	}
	got := w.children()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		w.violate("P's run %d lists children %v, its children are %v", tr.pGen, got, want)
		if cleanup {
			w.violate("a cleanup of an expired run changed P's children (local cleanup)")
		}
	}
}

// do runs one operation of the model. It returns false when the operation
// is not enabled (a random sequence skips it).
func (w *rtWorld) do(op []any) bool {
	if !w.enabled(op) {
		return false
	}
	tr := &w.truth
	name := op[0].(string)
	w.last = fmt.Sprint(op)
	ctx := context.Background()
	cleanup := false
	switch name {
	case "init":
		return true
	case "submit":
		s, par, req, kind := rtInt(op[1]), op[2].(string), op[3].(string), op[4].(string)
		w.submit(s, par, req, kind)
	case "submit-root":
		s, req := rtInt(op[1]), op[2].(string)
		cleanup = tr.t != nil && !tr.t.swept
		w.submit(s, "", req, "sdk")
	case "rest":
		s := rtInt(op[1])
		cleanup = tr.t != nil && tr.t.st == "finished" && tr.t.exp && !tr.t.swept
		w.rest(s)
	case "judge":
		// An SDK submission naming P, answered at its look by c's
		// finished run (held nowhere: it reaches no point to be held).
		req, kind := op[1].(string), op[2].(string)
		tag := "before"
		if tr.restarted {
			tag = "after"
		}
		tr.judged[tag] = true
		plan, in := w.cInput(req, kind)
		q := &rtSub{parent: "p", pgen: tr.pGen, req: req, kind: kind}
		allowed := tr.subAllowed(q)
		through := &rtSub{held: make(chan struct{}), release: make(chan struct{})}
		close(through.release) // should it reach the point, it goes on
		w.mu.Lock()
		w.queue = append(w.queue, through)
		w.mu.Unlock()
		res, err := trySubmit(w.e, SubmitRequest{Plan: plan, RunID: w.c, Input: in, Parent: w.p, ParentGen: w.pGens[tr.pGen]})
		w.mu.Lock()
		for i, x := range w.queue {
			if x == through {
				w.queue = append(w.queue[:i], w.queue[i+1:]...)
				break
			}
		}
		w.mu.Unlock()
		w.answered(q, rtAnswer{res, err}, allowed, false)
		w.judgedNow(q, rtAnswer{res, err})
	case "finish-c":
		w.e.Signal(w.c, "go", json.RawMessage("1"))
		wait(w.t, w.e, w.c)
		waitFor(w.t, func() bool { _, ok := w.e.marker(w.c); return ok })
		r := tr.t
		r.st = "finished"
		if r.parent == "p" && tr.pRunning && r.pgen == tr.pGen && tr.shadow == "parked" {
			tr.shadow = "ready"
		}
		w.children() // after the finish's notice, on P's shard
		w.filler(2)
	case "finish-p":
		allowed := tr.finishAllowed()
		err := w.e.FinishWorkflow(ctx, w.p, json.RawMessage("1"))
		got := rtFinishOK
		if errors.Is(err, ErrChildrenUnsettled) {
			got = rtUnsettled
		} else if err != nil {
			got = rtUnreadable
		}
		if !allowed[got] {
			w.violate("P's finish answered %v (%v), the truth allows %v", got, err, allowed)
		}
		if got == rtFinishOK {
			wait(w.t, w.e, w.p)
			tr.pRunning, tr.shadow = false, "none"
			w.filler(2)
		}
	case "cancel-p":
		w.e.Cancel(w.p, "unguarded")
		wait(w.t, w.e, w.p)
		tr.pRunning, tr.shadow, tr.cancelled = false, "none", true
		w.filler(2)
	case "elapse":
		w.st.skew.Add(int64(25 * time.Hour))
		tr.elapses++
		tr.pexp = tr.pexp || !tr.pRunning
		tr.pOld = tr.pOld || tr.pRunning // P, running, is past its retention from now on
		if tr.t != nil && tr.t.st == "finished" {
			tr.t.exp = true
		}
	case "sweep-c":
		w.filler(w.cShard())
		tr.t.swept = true
		cleanup = true
	case "new-p":
		res := mustSubmit(w.t, w.e, SubmitRequest{Plan: "kairo.workflow", RunID: w.p, Input: startRecord("parent", false)})
		if res.Existing {
			w.violate("P's next run was not made")
		}
		tr.lastP++
		tr.pGen, tr.pRunning, tr.pexp, tr.cancelled, tr.pOld = tr.lastP, true, false, false, false
		w.pGens[tr.pGen] = res.Generation
		tr.shadow = "ready"
	case "park":
		cl, ok, err := w.e.ClaimWorkflow(ctx, w.p, "driver", time.Hour)
		if tr.pOld {
			// Past its retention: no driver takes it (ADR 0105, decision 2).
			if ok {
				w.violate("P's drive was handed past its retention")
				_, _ = w.e.ReleaseWorkflow(ctx, w.p, "driver", cl.Token, false)
				tr.shadow = "parked"
			} else if !errors.Is(err, ErrResumeExpired) {
				w.violate("P's drive past its retention refused with %v, not as expired", err)
			}
			break
		}
		if err != nil || !ok {
			w.violate("P's drive could not be taken to park: %v %v", ok, err)
			break
		}
		if _, err := w.e.ReleaseWorkflow(ctx, w.p, "driver", cl.Token, false); err != nil {
			w.t.Fatal(err)
		}
		tr.shadow = "parked"
	case "restart":
		w.e.Close()
		w.start()
		tr.restarted = true
		if tr.pRunning {
			tr.shadow = "ready"
		}
	case "stop-lane":
		w.broken.Store(true)
		if _, err := w.e.ApplySignal(ctx, w.c, SignalRequest{Name: "go", ID: "stop", Payload: json.RawMessage("1")}); err == nil {
			w.t.Fatalf("c's lane did not stop")
		}
		tr.lane = true
	default:
		w.t.Fatalf("no operation %q", name)
	}
	w.check(cleanup)
	return true
}

// enabled: RunTree's guard of op, on the truth.
func (w *rtWorld) enabled(op []any) bool {
	tr := &w.truth
	switch op[0].(string) {
	case "init":
		return true
	case "submit":
		s, kind := rtInt(op[1]), op[4].(string)
		return tr.subs[s] == nil && tr.pRunning && !(kind == "graph" && tr.found()) && tr.lastC < 2
	case "submit-root":
		s := rtInt(op[1])
		return tr.subs[s] == nil && !tr.found() && !tr.lane && tr.lastC < 2
	case "rest":
		s := rtInt(op[1])
		return tr.subs[s] != nil && tr.subs[s].pc == "held"
	case "judge":
		tag := "before"
		if tr.restarted {
			tag = "after"
		}
		return !tr.judged[tag] && tr.pRunning && tr.t != nil && tr.t.st == "finished" && !tr.t.exp && !tr.t.swept
	case "finish-c":
		return tr.t != nil && tr.t.st == "running" && !tr.lane
	case "finish-p":
		return tr.pRunning
	case "cancel-p":
		return tr.pRunning && !tr.cancelled
	case "elapse":
		markerLeft := tr.t != nil && tr.t.st == "finished" && !tr.t.exp && !tr.t.swept
		return (!tr.pRunning && !tr.pexp || markerLeft) && tr.elapses < 2
	case "sweep-c":
		return tr.t != nil && tr.t.st == "finished" && tr.t.exp && !tr.t.swept && !tr.lane
	case "new-p":
		return !tr.pRunning && tr.pexp && tr.lastP < 2
	case "park":
		// tried past its retention too: not handed then (ADR 0105)
		return tr.pRunning && tr.shadow == "ready"
	case "restart":
		return !tr.restarted && !tr.lane && w.quiet()
	case "stop-lane":
		return !tr.lane && tr.t != nil && tr.t.st == "running"
	}
	w.t.Fatalf("no operation %v", op)
	return false
}

// settle runs what the progress assumes (held submissions taken up, c's work
// returning, P's finish tried again) and judges that P's run ends, or waits
// for what only outside can give (c's lane stopped).
func (w *rtWorld) settle() {
	tr := &w.truth
	w.last = "settle"
	for s := 1; s <= 2; s++ {
		if q := tr.subs[s]; q != nil && q.pc == "held" {
			w.do([]any{"rest", float64(s)})
		}
	}
	// P's finish, tried first as it is (judged by what the truth allows),
	// then again as its children finish.
	w.do([]any{"finish-p"})
	for tries := 0; tr.pRunning && tries < 3; tries++ {
		if tr.t != nil && tr.t.st == "running" && !tr.lane {
			w.do([]any{"finish-c"})
		}
		w.do([]any{"finish-p"})
	}
	if tr.pRunning && !tr.lane {
		w.violate("P's run did not end once its children finished and its finish was tried again")
	}
}

func rtInt(v any) int {
	switch x := v.(type) {
	case float64:
		return int(x)
	case int:
		return x
	}
	panic(fmt.Sprint(v))
}

// rtOps: every operation of the model, with its arguments.
func rtOps() [][]any {
	var ops [][]any
	for s := 1; s <= 2; s++ {
		for _, req := range []string{"a", "b"} {
			for _, kind := range []string{"sdk", "graph"} {
				ops = append(ops, []any{"submit", float64(s), "p", req, kind})
			}
			ops = append(ops, []any{"submit-root", float64(s), req})
		}
		ops = append(ops, []any{"rest", float64(s)})
	}
	for _, req := range []string{"a", "b"} {
		for _, kind := range []string{"sdk", "graph"} {
			ops = append(ops, []any{"judge", req, kind})
		}
	}
	for _, name := range []string{"finish-c", "finish-p", "cancel-p", "elapse", "sweep-c", "new-p", "park", "restart", "stop-lane"} {
		ops = append(ops, []any{name})
	}
	return ops
}

func TestRunTreeModel(t *testing.T) {
	dir := filepath.Join("..", "sdk", "testdata", "models", "runtree")
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no traces in %s: %v", dir, err)
	}
	if os.Getenv("KAIRO_MODEL_TRACES") == "0" {
		files = nil // the random sequences alone (their own detection power)
	}
	for _, f := range files {
		t.Run("trace/"+filepath.Base(f), func(t *testing.T) {
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			var trace [][]any
			if err := json.Unmarshal(b, &trace); err != nil {
				t.Fatal(err)
			}
			w := newRTWorld(t, trace[0][1].(bool))
			for _, op := range trace[1:] {
				if !w.do(op) {
					t.Fatalf("%v is not enabled", op)
				}
			}
			w.settle()
			for _, v := range w.broke {
				t.Error(v)
			}
			if len(w.broke) > 0 {
				t.Logf("violated: %s", t.Name()) // a property broken, not the test failing
			}
		})
	}
	seeds := 300
	if s := os.Getenv("KAIRO_MODEL_SEEDS"); s != "" {
		seeds, _ = strconv.Atoi(s)
	}
	steps, completed := 0, 0 // completed: the seeds run to their end (settled)
	for seed := 0; seed < seeds; seed++ {
		t.Run("seed/"+strconv.Itoa(seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(uint64(seed), 0x0525))
			w := newRTWorld(t, r.IntN(2) == 0)
			// Swarm: each seed draws from some kinds of operation only
			// (each other kind kept with odds 1/2), so that what one kind
			// would cut short (a cancel, a restart) leaves some sequences
			// for the others.
			var ops [][]any
			for _, op := range rtOps() {
				switch op[0].(string) {
				case "submit", "rest", "finish-c":
					ops = append(ops, op)
				}
			}
			for _, kind := range []string{"submit-root", "judge", "finish-p", "cancel-p", "elapse", "sweep-c", "new-p", "park", "restart", "stop-lane"} {
				if r.IntN(2) == 0 {
					for _, op := range rtOps() {
						if op[0] == kind {
							ops = append(ops, op)
						}
					}
				}
			}
			var did [][]any
			// An enabled kind of operation drawn at random, then its
			// arguments among those enabled.
			for len(did) < 14 {
				byKind := map[string][][]any{}
				var kinds []string
				for _, op := range ops {
					if w.enabled(op) {
						k := op[0].(string)
						if byKind[k] == nil {
							kinds = append(kinds, k)
						}
						byKind[k] = append(byKind[k], op)
					}
				}
				if len(kinds) == 0 {
					break
				}
				choice := byKind[kinds[r.IntN(len(kinds))]]
				op := choice[r.IntN(len(choice))]
				w.do(op)
				did = append(did, op)
			}
			w.settle()
			steps += len(did)
			completed++
			for _, v := range w.broke {
				t.Errorf("%v (ops %v)", v, did)
			}
			if len(w.broke) > 0 {
				t.Logf("violated: %s", t.Name()) // a property broken, not the test failing
			}
		})
	}
	t.Logf("%d seeds, %d steps", completed, steps)
}
