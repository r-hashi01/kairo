//go:build qualification

package kairo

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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The SDK generation model (scripts/qualification/tla/SdkGeneration.tla) on
// the Go runtime, in suspend mode, with an unprotected action. Its
// environment operations are applied:
//
//	cancel           the application cancels w (run 1)
//	remove           kept long enough, run 1's finished tree is removed
//	submit B         B runs w again (run 2) under a version A has not; its
//	                 handler runs the call's attempt
//	stop B           B closes, its handler with it
//	late-outcome A   A's handler of run 1 returns, late
//	sweep A          the leases B left expire; A's sweep runs
//	resume-drive A   A's drive of run 1 goes on: a drive of w of run 1's
//	                 generation, holding its drive lease's token
//	complete B       B's handler returns
//
// Each step waits with synctest.Wait (#199). After each of A's operations
// (what A holds of run 1), the model's invariants hold, as observed in the
// store:
//
//	LateWorkChangesNoOtherRun   no row of another run of the id (its status,
//	AdvanceOnlyReached          its events, its leases and timers) changes:
//	                            A cannot replay run 2, so a change of it in
//	                            A is either late work of run 1 or a step of
//	                            run 2 no replay of run 2 reached
//	NoRunMadeByAnEarlierDrive   no run is made: an id without a run stays
//	                            without one

type genWorld struct {
	t     *testing.T
	ctx   context.Context
	mem   *MemStore
	a, b  *Kairo
	gateA chan struct{} // A's handler of run 1 returns when closed
	gateB chan struct{} // B's handler returns when closed
	gen1  string        // run 1's generation
	// closedB: gateB closed
	closedB bool
	// run1: the generations of run 1's tree (its workflow's and its call's)
	run1 map[string]bool
	in   json.RawMessage
	// the model's state, for what is enabled
	wGen, wStatus  string // "", "1", "2"
	handlerA, upB  bool
	handlerB, cOut bool
	driveA         bool // A's drive of run 1 waits
	leaseB         bool // the call's step lease is B's
	submittedB     bool // B has run the id again (once: two runs of the id)
}

func newGenWorld(t *testing.T) *genWorld {
	w := &genWorld{t: t, ctx: context.Background(), mem: NewMemStore(), gateA: make(chan struct{}), gateB: make(chan struct{})}
	w.in, _ = json.Marshal("x")
	open := func(owner, version string, gate chan struct{}, stops bool) *Kairo {
		k, err := Open(w.ctx, Options{Store: w.mem, Owner: owner, Mode: Suspend, KeepFinished: time.Minute, Lease: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		Action(k, "act", Unprotected, func(tc *TaskContext, in string) (string, error) {
			if !stops {
				<-gate // A's, of run 1: goes on past its run
				return "from a", nil
			}
			select { // B's: until the test lets it, or B stops
			case <-gate:
				return "from b", nil
			case <-tc.Done():
				return "", tc.Err()
			}
		})
		Workflow(k, "w", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "act", in) }, WorkflowVersion(version))
		if err := k.Start(w.ctx); err != nil {
			t.Fatal(err)
		}
		return k
	}
	w.a = open("a", "v1", w.gateA, false)
	w.b = open("b", "v2", w.gateB, true)
	return w
}

// begin: A runs w (run 1): its handler runs the call's attempt, and its
// drive waits at the call.
func (w *genWorld) begin() {
	go func() { _, _ = Run[string](w.ctx, w.a, "w", "x", WithID("w")) }()
	synctest.Wait()
	row, err := w.mem.Get(w.ctx, "w")
	if err != nil || row == nil || row.Generation == "" {
		w.t.Fatalf("run 1: %+v, %v", row, err)
	}
	w.gen1 = row.Generation
	w.run1 = map[string]bool{}
	for _, r := range w.snapshot() {
		w.run1[r.gen] = true
	}
	w.wGen, w.wStatus, w.handlerA, w.upB, w.cOut, w.driveA = "1", "running", true, true, true, true
}

func (w *genWorld) end() {
	if w.handlerA {
		close(w.gateA)
	}
	if !w.closedB {
		close(w.gateB)
	}
	synctest.Wait()
	w.a.Close()
	w.b.Close()
}

// rowState is what is kept of a run: its generation, status, events, and
// its leases and timers.
type rowState struct {
	gen, status string
	events      int
	leases      map[uint32]LeaseRow
	timers      map[uint32]TimerRow
}

func (w *genWorld) snapshot() map[string]rowState {
	w.mem.mu.Lock()
	defer w.mem.mu.Unlock()
	out := map[string]rowState{}
	for id, r := range w.mem.runs {
		out[id] = rowState{gen: r.Generation, status: r.Status, events: len(w.mem.events[id]),
			leases: maps.Clone(w.mem.leases[id]), timers: maps.Clone(w.mem.timers[id])}
	}
	return out
}

// generationsApart: an operation of A (what it holds of run 1) changed no
// run but run 1's, removed none, and made none.
func (w *genWorld) generationsApart(op string, before, after map[string]rowState) error {
	for id, b := range before {
		if _, ok := after[id]; !ok && !w.run1[b.gen] {
			return fmt.Errorf("LateWorkChangesNoOtherRun/AdvanceOnlyReached: %s removed run %s (generation %s)", op, id, b.gen)
		}
	}
	for id, a := range after {
		b, ok := before[id]
		if !ok {
			return fmt.Errorf("NoRunMadeByAnEarlierDrive: %s made run %s (generation %s)", op, id, a.gen)
		}
		if w.run1[b.gen] {
			continue // of run 1's tree
		}
		if a.gen != b.gen || a.status != b.status || a.events != b.events || !maps.Equal(a.leases, b.leases) || !maps.Equal(a.timers, b.timers) {
			return fmt.Errorf("LateWorkChangesNoOtherRun/AdvanceOnlyReached: %s changed run %s: %+v, was %+v", op, id, a, b)
		}
	}
	return nil
}

// step applies op if the model enables it; ok: it did.
func (w *genWorld) step(op []any) (ok bool, err error) {
	name := fmt.Sprint(op...)
	before := w.snapshot()
	byA := false
	switch {
	case name == "cancel":
		if w.wGen != "1" || w.wStatus != "running" {
			return false, nil
		}
		if err := w.b.Cancel(w.ctx, "w"); err != nil {
			return true, err
		}
		w.wStatus, w.cOut = "cancelled", false
	case name == "remove":
		if w.wGen == "" || w.wStatus == "running" {
			return false, nil
		}
		// The store's removal of finished trees (ADR 0054), as a sweep of a
		// third process would do it: no sweep of A or B with it.
		time.Sleep(2 * time.Minute)
		if _, err := w.mem.RemoveFinished(w.ctx, time.Now().UnixMilli()-time.Minute.Milliseconds(), 100); err != nil {
			return true, err
		}
		if row, err := w.mem.Get(w.ctx, "w"); err != nil || row != nil {
			return true, fmt.Errorf("run 1 was not removed: %+v, %v", row, err)
		}
		w.wGen, w.wStatus, w.cOut, w.leaseB = "", "", false, false
	case name == "submitB":
		if w.wGen != "" || !w.upB || w.handlerB || w.submittedB {
			return false, nil
		}
		go func() { _, _ = Run[string](w.ctx, w.b, "w", "x", WithID("w")) }()
		w.wGen, w.wStatus, w.handlerB, w.cOut, w.leaseB, w.submittedB = "2", "running", true, true, true, true
	case name == "stopB":
		if !w.upB {
			return false, nil
		}
		w.b.Close() // its handler returns as B closes: its outcome is not applied
		w.upB, w.handlerB = false, false
	case name == "late-outcomeA":
		if !w.handlerA {
			return false, nil
		}
		byA = true
		close(w.gateA)
		w.handlerA = false
		if w.cOut && w.wGen == "1" {
			// Of run 1's call: A's drive of run 1 goes on, and run 1 completes.
			w.cOut, w.wStatus, w.driveA = false, "done", false
		}
	case name == "sweepA":
		if !w.leaseB || w.upB || !w.cOut {
			return false, nil
		}
		byA = true
		time.Sleep(2 * time.Minute)
		if err := w.a.rt.tick(w.ctx); err != nil {
			return true, err
		}
	case name == "resume-driveA":
		if !w.driveA || w.handlerA {
			return false, nil
		}
		byA = true
		// A drive of run 1 is of run 1 only: it ends with run 1's outcome,
		// or as stale, or finding nothing to do. What it changes, the
		// invariants check; what it returns is run 1's.
		_, _ = w.a.drive(w.ctx, "w", w.gen1, "w", w.in, "", 1)
		w.driveA = false
	case name == "completeB":
		if !w.handlerB || !w.upB || w.wGen != "2" || !w.cOut {
			return false, nil
		}
		close(w.gateB)
		w.closedB = true
		w.handlerB, w.cOut, w.leaseB, w.wStatus = false, false, false, "done"
	default:
		return false, fmt.Errorf("unknown operation %v", op)
	}
	synctest.Wait()
	if byA {
		if err := w.generationsApart(name, before, w.snapshot()); err != nil {
			return true, err
		}
	}
	return true, nil
}

func runGenerationModel(t *testing.T, ops [][]any) {
	synctest.Test(t, func(t *testing.T) {
		w := newGenWorld(t)
		defer w.end()
		w.begin()
		for _, op := range ops {
			ok, err := w.step(op)
			if err != nil {
				t.Fatalf("%v: %v", op, err)
			}
			if !ok {
				t.Fatalf("%v: not enabled", op)
			}
		}
		if w.wGen == "2" && w.wStatus == "done" {
			row, err := w.mem.Get(w.ctx, "w")
			if err != nil || row == nil || row.Status != "completed" || row.Generation == w.gen1 {
				t.Fatalf("run 2 did not complete: %+v, %v", row, err)
			}
		}
	})
}

func TestSDKGenerationQualificationModel(t *testing.T) {
	// The four traces of scripts/qualification/tlc-sdk-generation.sh, each
	// required: #204, the two defects found in its review, and run 2
	// completing.
	for _, name := range []string{"sdk-generation-old204.json", "sdk-generation-oldreach.json", "sdk-generation-oldmake.json", "sdk-generation-completes.json"} {
		file := filepath.Join("..", "testdata", "models", "generation", name)
		t.Run(name, func(t *testing.T) {
			b, err := os.ReadFile(file)
			if err != nil {
				t.Fatalf("the TLC trace %s is required: %v", file, err)
			}
			var ops [][]any
			if err := json.Unmarshal(b, &ops); err != nil || len(ops) == 0 {
				t.Fatalf("the TLC trace %s: %d operations, %v", file, len(ops), err)
			}
			runGenerationModel(t, ops)
		})
	}
	t.Run("seeds", func(t *testing.T) {
		n := 30
		if v, err := strconv.Atoi(os.Getenv("KAIRO_MODEL_SEEDS")); err == nil {
			n = v
		}
		env := [][]any{{"cancel"}, {"remove"}, {"submit", "B"}, {"stop", "B"}, {"late-outcome", "A"}, {"sweep", "A"},
			{"resume-drive", "A"}, {"complete", "B"}}
		var steps atomic.Int64
		for seed := range n {
			rng := rand.New(rand.NewPCG(uint64(seed), 0x204))
			synctest.Test(t, func(t *testing.T) {
				w := newGenWorld(t)
				defer w.end()
				w.begin()
				var done []string
				for tries := 0; tries < 40 && len(done) < 8; tries++ {
					op := env[rng.IntN(len(env))]
					// Operations the model does not enable are skipped, as a
					// generator over enabled steps would.
					ok, err := w.step(op)
					if err != nil {
						t.Fatalf("seed %d after %s: %v: %v", seed, strings.Join(done, ", "), op, err)
					}
					if ok {
						done = append(done, fmt.Sprint(op...))
						steps.Add(1)
					}
				}
			})
		}
		t.Logf("%d seeds, %d steps", n, steps.Load())
	})
}
