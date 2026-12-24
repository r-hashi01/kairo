package conformance

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// SdkResult plays SdkResult.tla's traces (sdk/testdata/models/sdkresult)
// and random sequences of its operations on the SDK newDriver gives, and
// judges what the SDK gave back with KairoDomain's properties: run identity
// (a result is of the run kairod made or checked the submission with),
// justified answers (an error or a "lost" only when the truth allows it),
// reuse of a confirmed result (a finished child reached by its parent's
// replay gives its kept result, its function not run again), and progress
// (the parent ends, or stops for an operator on a result lost).
//
// The truth (which run each submission was answered with, the result kept
// for each run) is the runner's, from the operations it sent; never read
// off the SDK's answers.
func SdkResult(t *testing.T, root string, newDriver func(t *testing.T) Driver) {
	dir := filepath.Join(root, "sdk", "testdata", "models", "sdkresult")
	if d := os.Getenv("KAIRO_SDKRESULT_TRACES"); d != "" {
		dir = d // other traces (an investigation)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no traces in %s: %v", dir, err)
	}
	if os.Getenv("KAIRO_MODEL_TRACES") == "0" {
		files = nil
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
			w := newSRWorld(t, newDriver, trace[0][1].(string))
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
				t.Logf("violated: %s", t.Name()) // a property broken, not the runner failing
			}
		})
	}
	seeds := 100
	if s := os.Getenv("KAIRO_MODEL_SEEDS"); s != "" {
		seeds, _ = strconv.Atoi(s)
	}
	steps, completed := 0, 0
	for seed := 0; seed < seeds; seed++ {
		t.Run("seed/"+strconv.Itoa(seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(uint64(seed), 0x0103))
			scenario := "run"
			if r.IntN(2) == 0 {
				scenario = "child"
			}
			w := newSRWorld(t, newDriver, scenario)
			var did [][]any
			for len(did) < 8 {
				var enabled [][]any
				for _, op := range srOps() {
					if w.enabled(op) {
						enabled = append(enabled, op)
					}
				}
				if len(enabled) == 0 {
					break
				}
				op := enabled[r.IntN(len(enabled))]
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
				t.Logf("violated: %s", t.Name()) // a property broken, not the runner failing
			}
		})
	}
	t.Logf("%d seeds, %d steps", completed, steps)
}

// srRun is a run of an id as it truly is.
type srRun struct {
	gen     int
	st      string // waiting, done
	in      string
	exp     bool
	present bool
	raw     bool // made by others, not driven: any worker may drive it
}

// srWorld: the SDK under test, kairod, and the truth.
type srWorld struct {
	t         *testing.T
	d         Driver
	newDriver func(*testing.T) Driver
	k         *kairod
	scenario  string
	ctx       context.Context

	w, c         srRun
	keptW, keptC map[int]string
	lastW, lastC int
	p            string // none, held, waiting, done, stuck
	subs         [3]*srSub
	env          map[string]bool
	fillers      int
	childID      string
	pOld         bool // P started before the retention passed (ADR 0049, 0105)
	replay       *srReplay
	broke        []string
	last         string
}

// srReplay: P's replay, its submission of C held before kairod saw it.
type srReplay struct {
	release func()
	result  chan Outcome
}

type srSub struct {
	gen     int
	refused bool // the run there was made for another request
	held    <-chan struct{}
	release func()
	result  chan Outcome
}

func newSRWorld(t *testing.T, newDriver func(*testing.T) Driver, scenario string) *srWorld {
	d := newDriver(t)
	k := startKairod(t)
	ctx := context.Background()
	if err := d.Start(ctx, k.proxy.URL, k.sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return &srWorld{t: t, d: d, newDriver: newDriver, k: k, scenario: scenario, ctx: ctx, keptW: map[int]string{}, keptC: map[int]string{},
		p: "none", env: map[string]bool{}}
}

func (w *srWorld) violate(format string, args ...any) {
	v := fmt.Sprintf(format, args...)
	for _, b := range w.broke {
		if strings.HasSuffix(b, v) {
			return
		}
	}
	w.broke = append(w.broke, w.last+": "+v)
}

func found(r srRun) bool { return r.present && !r.exp }

// filler finishes a run of its own: kairod's recent runs move on (the
// finished runs are answered from their markers, as after a while).
func (w *srWorld) filler() {
	w.fillers++
	if o := w.d.Run(w.ctx, "echo", "filler-"+strconv.Itoa(w.fillers), "filler"); o.Kind != "ok" {
		w.t.Fatalf("a filler run: %+v", o)
	}
}

// judge: what the SDK gave back (o) against what the truth allows (a
// value as "ok:<value>", a result lost as "lost:<reason>").
func (w *srWorld) judge(what string, o Outcome, allowed map[string]bool) {
	if !allowed[answer(o)] {
		w.violate("%s gave %s (%s), the truth allows %v", what, answer(o), o.Detail, allowed)
	}
}

func answer(o Outcome) string {
	switch o.Kind {
	case "ok":
		return "ok:" + o.Value
	case "lost":
		return "lost:" + o.Reason
	}
	return o.Kind
}

// lostReason: why, by the truth, the result of the run of r's id answered
// with generation gen is lost: another run of the id in its place, or none
// (its retention ended).
func lostReason(r srRun, gen int) string {
	if r.gen != gen {
		return "replaced"
	}
	return "not-kept"
}

// ran: how many times each fixture function ran, by input (the fillers'
// aside), as the driver counted them.
func (w *srWorld) ran() map[string]int {
	out := w.d.Effects()
	delete(out, "filler")
	return out
}

// expectRan: the functions run since before (ran) are want, by the truth:
// a finished run's function is not run again, a refused submission runs
// none.
func (w *srWorld) expectRan(before, want map[string]int) {
	now := w.ran()
	// A run made by others and not driven is ready work for any worker: the
	// SDK may drive it while doing anything else, once. Which operation it
	// ran in is the only thing observed of it.
	for _, r := range []*srRun{&w.w, &w.c} {
		if r.raw && r.st == "waiting" && now[r.in]-before[r.in] == want[r.in]+1 {
			r.st = "done"
			want = maps.Clone(want)
			if want == nil {
				want = map[string]int{}
			}
			want[r.in]++
		}
	}
	for _, m := range []map[string]int{now, want} {
		for in := range m {
			if d := now[in] - before[in]; d != want[in] {
				w.violate("the function of the run with input %q ran %d times, the truth expects %d", in, d, want[in])
				return
			}
		}
	}
}

// marked waits until run id's marker is in kairod's index, moving its
// recent runs on meanwhile (a run leaves them once marked).
func (w *srWorld) marked(id string) {
	deadline := time.Now().Add(30 * time.Second)
	for !w.k.marked(w.t, id) {
		if time.Now().After(deadline) {
			w.t.Fatalf("%s: run %s's marker is not made", w.last, id)
		}
		w.filler()
		time.Sleep(time.Millisecond)
	}
}

// probeChild: the id of parent's child, in a run of parent under id
// "probe", as the SDK makes it: run with another driver on another kairod.
func (w *srWorld) probeChild() string {
	k := startKairod(w.t)
	d := w.newDriver(w.t)
	if err := d.Start(w.ctx, k.proxy.URL, k.sock); err != nil {
		w.t.Fatal(err)
	}
	defer d.Close()
	if o := d.Run(w.ctx, "parent", "probe", ""); o.Kind != "suspended" {
		w.t.Fatalf("%s: the probe gave %+v", w.last, o)
	}
	id, _ := k.proxy.last(func(b map[string]any) bool { return b["parent"] == "probe" && b["plan"] == "kairo.workflow" })["run_id"].(string)
	if !strings.HasPrefix(id, "probe/") {
		w.t.Fatalf("%s: the probe's child is %q", w.last, id)
	}
	return id
}

// gone waits until kairod keeps no run of id (its retention ended), moving
// its recent runs on meanwhile: the truth's run gone is then so.
func (w *srWorld) gone(id string) {
	deadline := time.Now().Add(30 * time.Second)
	for w.k.status(w.t, id) != "none" {
		if time.Now().After(deadline) {
			w.t.Fatalf("%s: run %s is still kept once its retention ended", w.last, id)
		}
		w.filler()
		time.Sleep(time.Millisecond)
	}
}

// observeP: the parent's state as kairod keeps it, against the truth's
// (SdkResult.tla's PStatus): completed once it ended; else running, waiting
// for its signal or stopped for an operator on a result lost (ADR 0101: a
// call's result lost does not fail the workflow).
func (w *srWorld) observeP() {
	want := "running"
	if w.p == "done" {
		want = "completed"
	}
	if got := w.k.status(w.t, "p"); got != want {
		w.violate("the parent is %s as kairod keeps it, the truth expects %s (%s)", got, want, w.p)
	}
}

// expectExpired: P not resumed, past kairod's retention (ADR 0105): its Run
// tells both that it stopped and why, naming no call.
func (w *srWorld) expectExpired(o Outcome) {
	w.judge("the parent's resume", o, map[string]bool{"resume-expired": true})
	if o.Kind == "resume-expired" && !o.Suspended {
		w.violate("the parent's resume gave %s (%s), not as a stop", answer(o), o.Detail)
	}
}

// replayed: P's replay's submission of C reaches kairod (run gives what
// P's Run gave). C there answers as any child: its kept result to its own
// replay (its function not run again), or refused when it is a run of its
// own made by others. None there, P past its retention: it may be a call
// P made before, its record gone: refused, nothing made (ADR 0105,
// decision 3), and P stops. (P within its retention finds C: whatever P
// made finished after P started, and is kept.)
func (w *srWorld) replayed(before map[string]int, seen int, run func() Outcome) {
	if !found(w.c) {
		if !w.pOld {
			w.violate("P, within its retention, finds no C")
		}
		o := run()
		w.expectRan(before, nil)
		took := Outcome{Kind: "none"}
		if cs := w.d.ChildSeen(); len(cs) > seen {
			took = cs[len(cs)-1]
		} else {
			w.violate("the replay gave the parent's function no child answer (the parent gave %+v)", o)
		}
		w.judge("the call of C, to the replay past the retention", took, map[string]bool{"resume-expired": true})
		w.expectExpired(o)
		w.p = "stuck"
		w.observeP()
		return
	}
	g := w.c.gen
	own := g == w.subs[1].gen && w.c.in == "x" // the child P made, the same request
	allowed := map[string]bool{"ok:" + w.keptC[g]: true}
	if w.c.in != "x" {
		allowed = map[string]bool{"refused:parent": true} // a run of its own there, made by others
	}
	o := run()
	// Reused (its kept result, its function not run again), or refused.
	w.expectRan(before, nil)
	took := Outcome{Kind: "none"}
	if cs := w.d.ChildSeen(); len(cs) > seen {
		took = cs[len(cs)-1]
	} else {
		w.violate("the replay gave the parent's function no child result (the parent gave %+v)", o)
	}
	w.judge("the finished child, to the replay", took, allowed)
	if took.Kind == "ok" && !own {
		w.violate("the replay took a child that is not its own")
	}
	if w.c.in != "x" {
		w.p = "stuck"
		w.expectStop(o, took)
	} else {
		w.p = "done"
		w.judge("the parent", o, map[string]bool{"ok:" + w.keptC[g]: true})
	}
	w.observeP()
}

// expectStop: the parent's drive stopped on the child's answer took (a
// result lost, a refusal): its Run tells both that it stopped and why (o),
// of the child's call.
func (w *srWorld) expectStop(o, took Outcome) {
	allowed := map[string]bool{answer(took): true}
	if w.pOld {
		// P past its retention: a resume after the stop is refused before
		// it reaches anything (ADR 0105, decision 2)
		allowed["resume-expired"] = true
	}
	w.judge("the parent's run", o, allowed)
	if !o.Suspended {
		w.violate("the parent's run gave %s (%s), not as a stop", answer(o), o.Detail)
	}
	if took.Kind == "lost" {
		if took.Call != w.childID || o.Call != w.childID {
			w.violate("the result lost is of call %q (to the function), %q (the run), not of the child %s", took.Call, o.Call, w.childID)
		}
	}
}

func (w *srWorld) enabled(op []any) bool {
	switch op[0].(string) {
	case "run":
		s, hold := srInt(op[1]), op[4].(bool)
		return w.scenario == "run" && w.subs[s] == nil && (found(w.w) || w.lastW < 2) && !(hold && w.held())
	case "release":
		s := srInt(op[1])
		return w.subs[s] != nil && w.subs[s].release != nil && (w.scenario == "run" || w.p == "held")
	case "start-p":
		hold := op[1].(bool)
		return w.scenario == "child" && w.p == "none" && w.subs[1] == nil && (found(w.c) || w.lastC < 2) && !(hold && w.held())
	case "squat":
		return w.scenario == "child" && w.p == "none" && !w.c.present && !w.env["other"]
	case "signal":
		hold := op[1].(bool)
		return w.scenario == "child" && w.p == "waiting" && (w.pOld || found(w.c)) && !(hold && w.held())
	case "release-replay":
		return w.scenario == "child" && w.p == "replaying"
	case "elapse":
		return !w.env["elapse"] && (w.w.st == "done" && !w.w.exp || w.c.st == "done" && !w.c.exp)
	case "other", "raw":
		r, last := w.w, w.lastW
		if op[1] == "c" {
			r, last = w.c, w.lastC
		}
		return !w.env["other"] && r.present && r.exp && last < 2 && (op[1] == "w") == (w.scenario == "run")
	case "drive":
		r := w.w
		if op[1] == "c" {
			r = w.c
		}
		return !w.env["drive"] && r.present && r.st == "waiting" && (op[1] == "w") == (w.scenario == "run")
	}
	w.t.Fatalf("no operation %v", op)
	return false
}

func (w *srWorld) held() bool {
	for _, s := range w.subs {
		if s != nil && s.release != nil {
			return true
		}
	}
	return false
}

func srOps() [][]any {
	var ops [][]any
	for s := 1; s <= 2; s++ {
		for _, hold := range []bool{false, true} {
			ops = append(ops, []any{"run", float64(s), "w", "first", hold})
		}
		ops = append(ops, []any{"release", float64(s)})
	}
	for _, hold := range []bool{false, true} {
		ops = append(ops, []any{"start-p", hold})
	}
	ops = append(ops, []any{"signal", false}, []any{"signal", true}, []any{"release-replay"}, []any{"elapse"}, []any{"squat"})
	for _, id := range []string{"w", "c"} {
		ops = append(ops, []any{"other", id}, []any{"raw", id}, []any{"drive", id})
	}
	return ops
}

// isChild: the submission of P's child workflow C (not of its other calls,
// such as the wait for "go").
func isChild(b map[string]any) bool { return b["parent"] == "p" && b["plan"] == "kairo.workflow" }

func srInt(v any) int {
	switch x := v.(type) {
	case float64:
		return int(x)
	case int:
		return x
	}
	panic(fmt.Sprint(v))
}

func (w *srWorld) do(op []any) bool {
	if !w.enabled(op) {
		return false
	}
	w.last = fmt.Sprint(op)
	switch op[0].(string) {
	case "run":
		s, in, hold := srInt(op[1]), op[3].(string), op[4].(bool)
		made := !found(w.w)
		g := w.w.gen
		refused := !made && w.w.in != in
		if made {
			w.lastW++
			g = w.lastW
			st := "done"
			if hold {
				st = "waiting" // driven by its submitter once the answer reaches it
			}
			w.w = srRun{gen: g, st: st, in: in, present: true}
			w.keptW[g] = in
		}
		q := &srSub{gen: g, refused: refused, result: make(chan Outcome, 1)}
		w.subs[s] = q
		if hold {
			q.held, q.release = w.k.proxy.hold(func(b map[string]any) bool { return b["run_id"] == "w" })
		}
		before := w.ran()
		go func() { q.result <- w.d.Run(w.ctx, "echo", "w", in) }()
		if hold {
			select {
			case <-q.held:
			case o := <-q.result:
				w.t.Fatalf("%s: not held: %+v", w.last, o)
			}
			return true
		}
		allowed := map[string]bool{"ok:" + in: true}
		want := map[string]int{in: 1} // made, or waiting: driven by this submitter
		if refused {
			allowed, want = map[string]bool{"refused:request": true}, nil
		} else if !made && w.w.st == "done" {
			want = nil // its kept result
		}
		if !refused {
			w.w.st = "done"
		}
		w.judge("the run", <-q.result, allowed)
		w.expectRan(before, want)
		q.release = nil
		w.filler()
	case "release":
		s := srInt(op[1])
		q := w.subs[s]
		rel := q.release
		q.release = nil
		if w.scenario == "run" {
			allowed := map[string]bool{"ok:" + w.keptW[q.gen]: true}
			if q.refused {
				allowed = map[string]bool{"refused:request": true}
			} else if w.w.gen != q.gen || w.w.exp {
				allowed["lost:"+lostReason(w.w, q.gen)] = true // replaced, or its retention ended
			}
			// The run answered with, not finished: driven by this submitter.
			drives := !q.refused && w.w.gen == q.gen && w.w.st == "waiting"
			var want map[string]int
			if drives {
				want = map[string]int{w.keptW[q.gen]: 1}
				w.w.st = "done"
			}
			before := w.ran()
			rel()
			w.judge("the run", <-q.result, allowed)
			w.expectRan(before, want)
			w.filler()
			break
		}
		// The parent's drive takes the child answered with q.gen.
		allowed := map[string]bool{"ok:" + w.keptC[q.gen]: true}
		if q.refused {
			allowed = map[string]bool{"refused:parent": true} // a run of its own there
		} else if w.c.gen != q.gen || w.c.exp {
			allowed["lost:"+lostReason(w.c, q.gen)] = true // replaced, or its retention ended
		}
		// The child answered with, not finished: driven by its parent's drive.
		drives := !q.refused && w.c.gen == q.gen && w.c.st == "waiting"
		var want map[string]int
		if drives {
			want = map[string]int{"x": 1}
			w.c.st = "done"
		}
		before, seen := w.ran(), len(w.d.ChildSeen())
		rel()
		o := <-q.result // the parent's Run
		w.expectRan(before, want)
		took := Outcome{Kind: "none"}
		if cs := w.d.ChildSeen(); len(cs) > seen {
			took = cs[len(cs)-1]
		} else {
			w.violate("the parent's drive gave its function no child result (the run gave %+v)", o)
		}
		w.judge("the child, to the parent", took, allowed)
		// The truth's answer: refused; lost, where the truth allows it and
		// the SDK gave it; else the child's result.
		switch {
		case q.refused || took.Kind == "lost" && allowed[answer(took)]:
			w.p = "stuck"
			w.expectStop(o, took)
		default:
			w.p = "waiting"
			w.judge("the parent's run", o, map[string]bool{"suspended": true})
		}
		w.observeP()
	case "start-p":
		hold := op[1].(bool)
		made := !found(w.c)
		g := w.c.gen
		if made {
			w.lastC++
			g = w.lastC
			w.c = srRun{gen: g, st: "waiting", in: "x", present: true}
			w.keptC[g] = "x"
		}
		q := &srSub{gen: g, refused: !made && w.c.in != "x", result: make(chan Outcome, 1)}
		w.subs[1] = q
		if hold {
			q.held, q.release = w.k.proxy.hold(isChild)
			w.p = "held"
		}
		before, seen := w.ran(), len(w.d.ChildSeen())
		go func() { q.result <- w.d.Run(w.ctx, "parent", "p", "") }()
		if hold {
			select {
			case <-q.held:
			case o := <-q.result:
				w.t.Fatalf("%s: not held: %+v", w.last, o)
			}
			w.childID = w.k.proxy.last(isChild)["run_id"].(string)
			return true
		}
		o := <-q.result
		q.release = nil
		w.childID = w.k.proxy.last(isChild)["run_id"].(string)
		if q.refused {
			// A run of its own at C's id (squat): refused for its parent at
			// the first call; P's drive stops, nothing run.
			w.expectRan(before, nil)
			w.p = "stuck"
			took := Outcome{Kind: "none"}
			if cs := w.d.ChildSeen(); len(cs) > seen {
				took = cs[len(cs)-1]
			} else {
				w.violate("the parent's drive gave its function no child result (the run gave %+v)", o)
			}
			w.judge("the child, to the parent", took, map[string]bool{"refused:parent": true})
			w.expectStop(o, took)
			w.observeP()
			w.filler()
			break
		}
		w.expectRan(before, map[string]int{"x": 1}) // the child made, driven by its parent's drive
		w.c.st = "done"
		w.p = "waiting"
		if cs := w.d.ChildSeen(); len(cs) == seen {
			w.violate("the parent's drive gave its function no child result (the run gave %+v)", o)
		} else {
			w.judge("the child, to the parent", cs[len(cs)-1], map[string]bool{"ok:x": true})
		}
		w.judge("the parent's run", o, map[string]bool{"suspended": true})
		w.observeP()
		w.filler()
	case "signal":
		hold := op[1].(bool)
		if w.pOld {
			// P started more than the retention ago: its drive is not
			// handed (ADR 0105, decision 2). Nothing of it runs again, its
			// function included, and it stops, running; Run tells both.
			before, seen := w.ran(), len(w.d.ChildSeen())
			o := w.d.Signal(w.ctx, "p", "go", "s")
			w.expectRan(before, nil)
			if cs := w.d.ChildSeen(); len(cs) > seen {
				w.violate("the refused resume ran the parent's function again (it was given %+v)", cs[len(cs)-1])
			}
			w.expectExpired(o)
			w.p = "stuck"
			w.observeP()
			break
		}
		if hold {
			// The drive is taken; its replay's submission of C held before
			// it reaches kairod (the retention may pass meanwhile).
			rp := &srReplay{result: make(chan Outcome, 1)}
			id := w.childID
			held, release := w.k.proxy.holdBefore(func(b map[string]any) bool { return b["run_id"] == id && b["parent"] == "p" })
			rp.release = release
			go func() { rp.result <- w.d.Signal(w.ctx, "p", "go", "s") }()
			select {
			case <-held:
			case o := <-rp.result:
				// The replay gave back without submitting C again: what the
				// truth expects of P waiting, within its retention, it did
				// not do.
				w.k.proxy.drop()
				release()
				w.violate("the parent's replay gave %s (%s) without submitting C again", answer(o), o.Detail)
				w.p = "stuck"
				break
			}
			if w.p == "stuck" {
				break
			}
			w.replay, w.p = rp, "replaying"
			break
		}
		w.replayed(w.ran(), len(w.d.ChildSeen()), func() Outcome { return w.d.Signal(w.ctx, "p", "go", "s") })
	case "release-replay":
		rp := w.replay
		w.replay = nil
		// Nothing of the replay ran C while its submission was held: what
		// it does is counted from now.
		w.replayed(w.ran(), len(w.d.ChildSeen()), func() Outcome {
			rp.release()
			return <-rp.result
		})
	case "squat":
		// Before P ever calls C, another submitter makes a run of its own at
		// C's id. The id is learnt as the SDK makes it, from a probe: a run
		// of parent under another id, whose child's id differs only in its
		// parent's part, made with another driver of the same SDK on a
		// kairod of its own (nothing of it left where the test runs).
		w.env["other"] = true
		before := w.ran()
		w.childID = "p/" + strings.TrimPrefix(w.probeChild(), "probe/")
		o := w.d.Run(w.ctx, "echo", w.childID, "other")
		w.lastC++
		w.c = srRun{gen: w.lastC, st: "done", in: "other", present: true}
		w.keptC[w.lastC] = "other"
		w.judge("another submitter's run", o, map[string]bool{"ok:other": true})
		w.expectRan(before, map[string]int{"other": 1}) // the run made
		w.filler()
	case "elapse":
		w.env["elapse"] = true
		w.pOld = w.p != "none" // P, started, is older than the retention from now on
		// The finished runs' markers first: their retention runs from their
		// end, as their markers keep it.
		if w.w.st == "done" {
			w.marked("w")
		}
		if w.c.st == "done" {
			w.marked(w.childID)
		}
		w.k.skew.Add(int64(25 * time.Hour))
		w.filler()
		// Retention ended: the finished runs go, as kairod moves its recent
		// runs on and retires their records (not at once: waited for).
		if w.w.st == "done" {
			w.w.exp = true
			w.gone("w")
		}
		if w.c.st == "done" {
			w.c.exp = true
			w.gone(w.childID)
		}
	case "other":
		w.env["other"] = true
		id := "w"
		name := "echo"
		if op[1] == "c" {
			id = w.childID
		}
		before := w.ran()
		o := w.d.Run(w.ctx, name, id, "other")
		w.expectRan(before, map[string]int{"other": 1})
		if op[1] == "w" {
			w.lastW++
			w.w = srRun{gen: w.lastW, st: "done", in: "other", present: true}
			w.keptW[w.lastW] = "other"
		} else {
			w.lastC++
			w.c = srRun{gen: w.lastC, st: "done", in: "other", present: true}
			w.keptC[w.lastC] = "other"
		}
		w.judge("another submitter's run", o, map[string]bool{"ok:other": true})
		w.filler()
	case "raw":
		w.env["other"] = true
		id := "w"
		if op[1] == "c" {
			id = w.childID
		}
		// A run of its own of the id (a root echo), as a submitter would
		// make it: a filler's submission, under the id.
		body := w.k.proxy.last(func(b map[string]any) bool {
			r, _ := b["run_id"].(string)
			return strings.HasPrefix(r, "filler-")
		})
		raw := map[string]any{"run_id": id}
		for key, v := range body {
			if key != "parent" && key != "parent_gen" && key != "drive" && key != "run_id" {
				raw[key] = v
			}
		}
		in, _ := json.Marshal(body["input"])
		var wi map[string]any
		_ = json.Unmarshal(in, &wi)
		wi["input"] = "other"
		raw["input"] = wi
		w.k.submitRaw(w.t, raw)
		if op[1] == "w" {
			w.lastW++
			w.w = srRun{gen: w.lastW, st: "waiting", in: "other", present: true, raw: true}
			w.keptW[w.lastW] = "other"
		} else {
			w.lastC++
			w.c = srRun{gen: w.lastC, st: "waiting", in: "other", present: true, raw: true}
			w.keptC[w.lastC] = "other"
		}
	case "drive":
		w.env["drive"] = true
		id, in := "w", w.w.in
		if op[1] == "c" {
			id, in = w.childID, w.c.in
		}
		before := w.ran()
		o := w.d.Run(w.ctx, "echo", id, in)
		w.judge("another process's drive", o, map[string]bool{"ok:" + in: true})
		w.expectRan(before, map[string]int{in: 1})
		if op[1] == "w" {
			w.w.st = "done"
		} else {
			w.c.st = "done"
		}
		w.filler()
	default:
		w.t.Fatalf("no operation %v", op)
	}
	return true
}

// settle runs what the progress assumes (a held answer reaches the SDK, the
// signal comes) and judges that the parent ends, or stops on a result lost.
func (w *srWorld) settle() {
	w.last = "settle"
	for s := 1; s <= 2; s++ {
		if w.subs[s] != nil && w.subs[s].release != nil {
			w.do([]any{"release", float64(s)})
		}
	}
	if w.scenario == "child" && w.p == "replaying" {
		w.do([]any{"release-replay"})
	}
	if w.scenario == "child" && w.p == "waiting" && (w.pOld || found(w.c)) {
		w.do([]any{"signal", false})
	}
	if w.scenario == "child" && w.p != "done" && w.p != "stuck" && w.p != "none" && w.p != "waiting" {
		w.violate("the parent neither ended nor stopped on a result lost (%s)", w.p)
	}
	if w.scenario == "child" && w.p != "none" && w.p != "done" {
		// Not ended: kept as it is. An ended one was observed as it ended
		// (its record goes once later runs move kairod's recent runs on).
		w.observeP()
	}
}
