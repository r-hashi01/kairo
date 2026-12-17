//go:build qualification

package engine

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// Which submissions of a child's id reach it
// (scripts/qualification/tla/SdkResubmitReach.tla, ADR 0103), on kairod's
// engine: the traces of scripts/qualification/tlc-sdk-resubmit-reach.sh
// (sdk/testdata/models/resubmit) replayed, and the model's operations drawn
// at random with fixed seeds (KAIRO_MODEL_SEEDS, default 30).
//
// The files: resubmit_reference_test.go (the model's rules in Go, and its
// invariants), resubmit_engine_test.go (the model's operations on the
// engine, and what is read of it), and this one (the traces and the
// seeds).
//
// Every step is checked against a reference: the model's rules in Go
// (rsModel), test-only, with the rule ADR 0103 adopts (Draft65:
// ParentCheck "gen", MakeChecksGen, ByOrigin, OmittedReachesExternal,
// ReturnChecksGen, Genless "id", Legacy "current"). After each step the
// state read from the engine (W and C: generation, status, request, mark,
// recorded parent run, unreached, result; W's drive; W's children while C
// runs or is none) and the facts observed at its edges (each submission's
// verdict and the generation it found, the children made and the parent
// run each was recorded under, the reaches: C unreached before a
// submission and not after, W unparked by one, the results given back and
// taken, with their outputs) must be the reference's, and
// the invariants of the configuration (ChildGoesOnOnlyWhenReached65,
// ChildMadeUnderItsParent, GenerationsApart; their InScope forms with
// OldGens) must hold on what the engine did.
//
// The engine refines the model in two places:
//
//   - A submission's parent is checked before its request (attach,
//     startRun, answerFinished); the model checks the request first. Both
//     refuse, changing nothing, and both verdicts are true; the reference
//     says the engine's (rsRule.parentFirst).
//   - A run's check and the change it makes are not one step: what is
//     changed is the generation checked, else the submission is checked
//     again (resume, ADR 0103 decision 2). The seeds draw "across": W's
//     submission whose check is followed, before its change, by the
//     cancel, removal and remaking of W (testBeforeResume). The reference
//     applies them first: the submission must find, and change, the run
//     made again.
//
// Not compared: the model's "pend" (a wake of a claimed W; the engine does
// not show it until the claim is released, which the state check then
// sees). Not drawn: "nogen" (Genless "refuse" was not adopted), and a
// child outliving its parent's run (the model's cancel ends the tree), so
// startRun's and laneStart's parentGenRefused are not reached here; the
// unit tests of resubmit_test.go cover them.
//
// Each generation of W and C finishes with a result of its own (rsCOut,
// rsWOut; W's holds the result of C it took), kept (KeepOutput): a result
// of another generation, or changed, given back or taken is seen.

// ---- the traces ----

// The traces of scripts/qualification/tlc-sdk-resubmit-reach.sh: the
// rule TLC found each under, the invariant it breaks (a witness's: what it
// names happened), and, for a rule turned down, the step (its index in the
// trace, init 0) where the adopted rule first answers otherwise.
var rsTraces = []struct {
	file      string
	rule      rsRule
	invariant string
	diverge   int // 0: a witness of the adopted rule
}{
	{"sdk-resubmit-draft65-wakes.json", rsDraft65(), "NotWokenAndCompleted", 0},
	{"sdk-resubmit-draft65-reaches.json", rsDraft65(), "NotReachedAndCompleted", 0},
	{"sdk-resubmit-draft65-external.json", rsDraft65(), "NotExternalReachedAndCompleted", 0},
	{"sdk-resubmit-draft65-omitted.json", rsDraft65(), "NotOmittedReachedExternal", 0},
	{"sdk-resubmit-draft65-old-reaches.json", rsWith(rsDraft65(), func(r *rsRule) { r.oldGens[1], r.oldOutside = true, true }), "NotOldReachedAndCompleted", 0},
	{"sdk-resubmit-draft65-legacy-reaches.json", rsWith(rsDraft65(), func(r *rsRule) { r.legacyChild = true }), "NotReachedAndCompleted", 0},
	// Today: an omitted parent passes; named, by its id.
	{"sdk-resubmit-no-today-reach.json", rsRule{parentCheck: "none", makeChecksGen: true, byOrigin: true, legacy: "current"}, "ChildGoesOnOnlyWhenReached65", 2},
	{"sdk-resubmit-no-today-made.json", rsRule{parentCheck: "none", legacy: "current"}, "ChildMadeUnderItsParent", 5},
	// By the parent's id only.
	{"sdk-resubmit-no-id-reach.json", rsRule{parentCheck: "id", byOrigin: true, legacy: "current"}, "ChildGoesOnOnlyWhenReached65", 5},
	{"sdk-resubmit-no-id-made.json", rsRule{parentCheck: "id", byOrigin: true, legacy: "current"}, "ChildMadeUnderItsParent", 5},
	// The origin not told apart.
	{"sdk-resubmit-no-no-origin-reach.json", rsRule{parentCheck: "gen", makeChecksGen: true, legacy: "current"}, "ChildGoesOnOnlyWhenReached65", 2},
	// A child without a parent generation, by the parent's id (Legacy "id").
	{"sdk-resubmit-no-legacy-id-reach.json", rsWith(rsDraft65(), func(r *rsRule) { r.legacyChild, r.legacy = true, "id" }), "ChildGoesOnOnlyWhenReached65", 2},
}

func rsWith(r rsRule, f func(*rsRule)) rsRule {
	f(&r)
	return r
}

// rsAdopted is the rule kairod implements, in the configuration of r (its
// old SDKs and legacy child).
func rsAdopted(r rsRule) rsRule {
	a := rsDraft65()
	a.oldGens, a.oldOutside, a.legacyChild = r.oldGens, r.oldOutside, r.legacyChild
	a.parentFirst = true
	return a
}

func TestResubmitReachQualificationModel(t *testing.T) {
	dir := filepath.Join("..", "sdk", "testdata", "models", "resubmit")
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(rsTraces) {
		t.Fatalf("%d traces in %s, %d replayed here", len(files), dir, len(rsTraces))
	}
	for _, tr := range rsTraces {
		t.Run(tr.file, func(t *testing.T) {
			b, err := os.ReadFile(filepath.Join(dir, tr.file))
			if err != nil {
				t.Fatalf("the TLC trace %s is required: %v", tr.file, err)
			}
			var ops [][]any
			if err := json.Unmarshal(b, &ops); err != nil || len(ops) < 2 || ops[0][0] != "init" {
				t.Fatalf("the TLC trace %s: %v %v", tr.file, ops, err)
			}
			d, cs := ops[0][1].(string), ops[0][2].(string)
			last := len(ops) - 1
			// The Go reference is the TLA one: under the trace's own rule
			// every step is enabled, and its invariant breaks at the last.
			theirs, ok := newRSModel(tr.rule, d, cs)
			if !ok {
				t.Fatalf("init %s %s", d, cs)
			}
			for i, op := range ops[1:] {
				if !theirs.step(op) {
					t.Fatalf("step %d %v is not enabled under the trace's rule: the Go reference is not the model", i+1, op)
				}
				if theirs.holds(tr.invariant) != (i+1 < last) {
					t.Fatalf("step %d %v: %s holds %v under the trace's rule", i+1, op, tr.invariant, theirs.holds(tr.invariant))
				}
			}
			// The engine, by the adopted rule, step by step.
			theirs, _ = newRSModel(tr.rule, d, cs)
			w := newRSWorld(t, rsAdopted(tr.rule), d, cs)
			diverge := 0
			for i, op := range ops[1:] {
				theirs.step(op)
				if !w.apply(op) {
					t.Fatalf("step %d %v is not enabled by the adopted rule", i+1, op)
				}
				if diverge == 0 && !reflect.DeepEqual(theirs.observable(), w.v) {
					diverge = i + 1
					t.Logf("step %d %v: the engine answers otherwise than %s's rule: engine %v; that rule %v",
						diverge, op, tr.file, rsFacts(&w.v), rsFacts(&theirs.rsView))
				}
			}
			if tr.diverge == 0 {
				// A witness: what it names happened on the engine.
				if diverge != 0 || w.v.holds(tr.invariant) {
					t.Fatalf("the witness %s did not happen on the engine (diverged at step %d): %+v", tr.invariant, diverge, w.v)
				}
				return
			}
			// A counterexample: the engine holds what the rule turned down
			// breaks, having answered otherwise where the adopted rule does.
			if diverge != tr.diverge {
				t.Fatalf("the engine answered otherwise from step %d, want %d", diverge, tr.diverge)
			}
			if !w.v.holds(tr.invariant) {
				t.Fatalf("the engine breaks %s: %+v", tr.invariant, w.v)
			}
			t.Logf("last step %v: engine %v", ops[last], rsFacts(&w.v))
		})
	}
	t.Run("seeds", func(t *testing.T) {
		n := 30
		if v, err := strconv.Atoi(os.Getenv("KAIRO_MODEL_SEEDS")); err == nil {
			n = v
		}
		var ops [][]any
		for _, in := range []string{"x", "y"} {
			ops = append(ops, []any{"submit-w", in})
		}
		for _, x := range []int{2, 3} {
			for _, mode := range []string{"named", "omitted"} {
				for _, in := range []string{"a", "b"} {
					ops = append(ops, []any{"submit-e", x, mode, in})
				}
			}
		}
		for _, x := range []int{1, 2, 3} {
			ops = append(ops, []any{"return", x})
		}
		for _, g := range []int{1, 2} {
			for _, o := range []string{"claim", "park", "reach", "after", "stop"} {
				ops = append(ops, []any{o, g})
			}
		}
		ops = append(ops, []any{"call-done"}, []any{"call-done"}, []any{"cancel"}, []any{"remove"}, []any{"new-gen"},
			[]any{"across", 0}, []any{"across", 1}, []any{"across", 2})
		// Weighted toward reaches: a restart (C unreached after it), then
		// submissions of C's request.
		for range 4 {
			ops = append(ops, []any{"restart"}, []any{"reach", 1}, []any{"reach", 2})
		}
		for _, x := range []int{2, 3} {
			for _, mode := range []string{"named", "omitted"} {
				ops = append(ops, []any{"submit-e", x, mode, "a"})
			}
		}
		steps := 0
		stats := map[string]int{}
		for seed := range n {
			rng := rand.New(rand.NewPCG(uint64(seed), 0x103))
			rule := rsDraft65()
			switch seed % 4 {
			case 2:
				rule.oldGens[1], rule.oldOutside = true, true
			case 3:
				rule.legacyChild = true
			}
			rule.parentFirst = true
			d := []string{"ready", "parked"}[rng.IntN(2)]
			css := []string{"none", "running", "done"}
			if rule.legacyChild {
				css = css[1:]
			}
			cs := css[rng.IntN(len(css))]
			w := newRSWorld(t, rule, d, cs)
			done := []string{fmt.Sprintf("init %s %s", d, cs)}
			for tries := 0; tries < 300 && len(done) < 16; tries++ {
				op := ops[rng.IntN(len(ops))]
				// Operations the model does not enable are skipped, as a
				// generator over enabled steps would.
				w.prefix = fmt.Sprintf("seed %d (%s), then ", seed, strings.Join(done, ", "))
				if w.apply(op) {
					done = append(done, fmt.Sprint(op...))
					steps++
				}
			}
			w.e.Close()
			for k, v := range w.stats {
				stats[k] += v
			}
		}
		t.Logf("%d seeds, %d steps: %v", n, steps, stats)
		if n >= 30 {
			// What the seeds are for happened: made, joined, reached, refused
			// for either reason, and checked across W's run made again.
			for _, k := range []string{"created", "joined", "reached", "joined, left unreached", "refused: parent", "refused: request", "unparked", "W completed", "returned a result", "across"} {
				if stats[k] == 0 {
					t.Errorf("the seeds never %s", k)
				}
			}
		}
	})
}

// rsFacts says what a view's submissions did, in order of their ids.
func rsFacts(v *rsView) string {
	var b strings.Builder
	for x := 1; x < len(v.subs); x++ {
		s := v.subs[x]
		if s.st == "idle" {
			continue
		}
		fmt.Fprintf(&b, "[%d %s by %s, parent %s gen %d: %s, seen %d", x, s.in, s.who, s.par, s.pgen, s.st, s.seen)
		for e := range v.effects {
			if e.by == x {
				fmt.Fprintf(&b, ", reached C %d", e.k)
			}
		}
		b.WriteString("] ")
	}
	for m := range v.made {
		fmt.Fprintf(&b, "[C %d made for W %d under W %d] ", m.k, m.meant, m.under)
	}
	return strings.TrimSpace(b.String())
}
