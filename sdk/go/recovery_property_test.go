//go:build qualification

package kairo

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/wasmcore"
)

// The operations of scripts/qualification/tla/StaleRecovery.tla, on two
// runtimes (processes p1 and p2) that share a store and a clock. Each
// operation is one of the model's actions:
//
//	start p        p starts the run: attempt 1 out, leased to p
//	crash p        p stops: it does nothing more, its leases expire
//	observe q      q finds an expired lease of a stopped process (Recoverable)
//	recover q a    q applies that attempt's unknown outcome (unknownOutcome)
//	fire p         p fires the due retry timer: the next attempt, leased to p
//	complete p a   p's attempt a succeeds (step_ok)
//
// After each one, the core and the store agree: an attempt out has its
// lease, and a lease is that of an attempt out (StaleRecoveryKeepsCurrentLease
// in the model, and its converse).
type recoveryWorld struct {
	t       *testing.T
	ctx     context.Context
	store   *MemStore
	now     int64
	rts     map[string]*runtime
	plan    string
	crashed map[string]bool
	runs    map[string]int32 // the attempt each process runs
	pending []LeaseRow       // recoveries found, not yet applied
	act     uint32
}

var recoveryProcs = []string{"p1", "p2"}

const recoveryMaxAttempt = 2 // the model's bound

func newRecoveryWorld(t *testing.T) *recoveryWorld {
	w := &recoveryWorld{t: t, ctx: context.Background(), store: NewMemStore(), now: 1,
		rts: map[string]*runtime{}, crashed: map[string]bool{}, runs: map[string]int32{}}
	for _, p := range recoveryProcs {
		w.rts[p], w.plan = recoveryRuntimeAs(t, w.store, &w.now, Unprotected, p)
	}
	return w
}

func (w *recoveryWorld) stepLeases() []LeaseRow {
	leases, _, err := w.store.Recoverable(w.ctx, "run", math.MaxInt64)
	if err != nil {
		w.t.Fatal(err)
	}
	return slices.DeleteFunc(leases, func(l LeaseRow) bool { return l.Act == 0 })
}

// out: the core's step attempt out (0: none), and the run's status.
func (w *recoveryWorld) out() (int32, string) {
	row, err := w.store.Get(w.ctx, "run")
	if err != nil {
		w.t.Fatal(err)
	}
	if row == nil {
		return 0, ""
	}
	s, err := core.DecodeState(row.State)
	if err != nil {
		w.t.Fatal(err)
	}
	for id, a := range s.Acts {
		if core.Dispatched(s, id, a.Attempt) {
			return a.Attempt, row.Status
		}
	}
	return 0, row.Status
}

func (w *recoveryWorld) live(p string) bool {
	return slices.Contains(recoveryProcs, p) && !w.crashed[p]
}

// apply runs op if the model enables it here; it reports whether it did.
// Both runtimes are idle after it (their background ticks read the clock).
func (w *recoveryWorld) apply(op []any) (bool, error) {
	defer func() {
		for _, r := range w.rts {
			r.idle()
		}
	}()
	name, p := op[0].(string), op[1].(string)
	if !w.live(p) {
		return false, nil
	}
	switch name {
	case "start":
		if row, _ := w.store.Get(w.ctx, "run"); row != nil {
			return false, nil
		}
		if _, err := w.rts[p].run(w.ctx, w.plan, nil, "run", runSpec{}); err != nil {
			return true, err
		}
		for _, r := range w.rts {
			r.idle()
		}
		leases := w.stepLeases()
		if len(leases) != 1 {
			return true, fmt.Errorf("the start leased %+v", leases)
		}
		w.act, w.runs[p] = leases[0].Act, 1
	case "crash":
		if slices.IndexFunc(recoveryProcs, func(q string) bool { return q != p && w.live(q) }) < 0 {
			return false, nil
		}
		w.crashed[p] = true
		delete(w.runs, p)
		w.now += w.rts[p].leaseMs + 1
	case "observe":
		i := slices.IndexFunc(w.stepLeases(), func(l LeaseRow) bool { return w.crashed[l.Owner] })
		if i < 0 {
			return false, nil
		}
		l := w.stepLeases()[i]
		if found := len(slices.DeleteFunc(slices.Clone(w.pending), func(x LeaseRow) bool { return x.Attempt != l.Attempt })); found >= 2 {
			return false, nil
		}
		w.pending = append(w.pending, l)
	case "recover":
		a := int32(op[2].(float64))
		i := slices.IndexFunc(w.pending, func(l LeaseRow) bool { return l.Attempt == a })
		if i < 0 {
			return false, nil
		}
		l := w.pending[i]
		w.pending = slices.Delete(w.pending, i, i+1)
		return true, w.rts[p].unknownOutcome(w.ctx, l)
	case "fire":
		attempt, status := w.out()
		_, timers, err := w.store.Recoverable(w.ctx, "run", math.MaxInt64)
		if err != nil {
			return true, err
		}
		if len(timers) == 0 || attempt != 0 || status != "running" {
			return false, nil
		}
		row, _ := w.store.Get(w.ctx, "run")
		s, _ := core.DecodeState(row.State)
		if s.Acts[w.act].Attempt >= recoveryMaxAttempt {
			return false, nil
		}
		w.now = max(w.now, timers[0].At)
		if err := w.rts[p].fire(w.ctx, timers[0]); err != nil {
			return true, err
		}
		w.runs[p] = s.Acts[w.act].Attempt + 1
	case "complete":
		a, ok := w.runs[p]
		if !ok || (len(op) > 2 && int32(op[2].(float64)) != a) {
			return false, nil
		}
		delete(w.runs, p)
		_, err := w.rts[p].process(w.ctx, "run", []wasmcore.Event{{Kind: "step_ok", At: w.now, Act: w.act, Attempt: a, Data: json.RawMessage(`"ok"`)}}, nil)
		return true, err
	default:
		return false, fmt.Errorf("unknown operation %v", op)
	}
	return true, nil
}

// agree reports how the core and the store disagree, if they do.
func (w *recoveryWorld) agree() error {
	attempt, _ := w.out()
	leases := w.stepLeases()
	switch {
	case attempt != 0 && (len(leases) != 1 || leases[0].Attempt != attempt):
		return fmt.Errorf("attempt %d is out in the core, but the store's leases are %+v", attempt, leases)
	case attempt == 0 && len(leases) != 0:
		return fmt.Errorf("no attempt is out in the core, but the store's leases are %+v", leases)
	}
	return nil
}

// The model's counterexamples (scripts/qualification/tlc-stale-recovery.sh)
// replayed on the runtime, then the attempt they leave out completes; and
// random sequences of the same operations.
func TestSDKRecoveryQualificationLeaseFollowsCore(t *testing.T) {
	traces, err := filepath.Glob(filepath.Join("testdata", "recovery", "*-tlc.json"))
	if err != nil || len(traces) == 0 {
		t.Fatalf("no TLC traces: %v", err)
	}
	for _, file := range traces {
		t.Run(filepath.Base(file), func(t *testing.T) {
			b, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var ops [][]any
			if err := json.Unmarshal(b, &ops); err != nil {
				t.Fatal(err)
			}
			w := newRecoveryWorld(t)
			for i, op := range ops {
				ok, err := w.apply(op)
				if err != nil {
					t.Fatalf("step %d %v: %v", i+1, op, err)
				}
				if !ok {
					t.Fatalf("step %d %v: not enabled on the runtime as in the model", i+1, op)
				}
				if err := w.agree(); err != nil {
					t.Fatalf("step %d %v: %v", i+1, op, err)
				}
			}
			// The trace leaves the next attempt out; it runs and succeeds.
			attempt, _ := w.out()
			if attempt != 2 {
				t.Fatalf("after the trace, attempt %d is out; want the second", attempt)
			}
			var runner string
			for p, a := range w.runs {
				if a == attempt {
					runner = p
				}
			}
			if ok, err := w.apply([]any{"complete", runner, float64(attempt)}); !ok || err != nil {
				t.Fatalf("completing attempt %d in %q: %v %v", attempt, runner, ok, err)
			}
			if err := w.agree(); err != nil {
				t.Fatal(err)
			}
			if _, status := w.out(); status != "completed" {
				t.Fatalf("the run is %s after its second attempt succeeded", status)
			}
		})
	}
	t.Run("random", func(t *testing.T) {
		n := 300
		if v, err := strconv.Atoi(os.Getenv("KAIRO_RECOVERY_RUNS")); err == nil {
			n = v
		}
		ops := [][]any{}
		for _, p := range recoveryProcs {
			ops = append(ops, []any{"start", p}, []any{"crash", p}, []any{"observe", p}, []any{"fire", p}, []any{"complete", p})
			for a := 1; a <= recoveryMaxAttempt; a++ {
				ops = append(ops, []any{"recover", p, float64(a)})
			}
		}
		for seed := range n {
			rng := rand.New(rand.NewPCG(uint64(seed), 192))
			w := newRecoveryWorld(t)
			var done [][]any
			for len(done) < 12 {
				op := ops[rng.IntN(len(ops))]
				if len(done) == 0 {
					op = []any{"start", recoveryProcs[rng.IntN(len(recoveryProcs))]}
				}
				ok, err := w.apply(op)
				if err != nil {
					t.Fatalf("seed %d, after %v, %v: %v", seed, done, op, err)
				}
				if !ok {
					if _, status := w.out(); status != "running" {
						break
					}
					continue
				}
				done = append(done, op)
				if err := w.agree(); err != nil {
					t.Fatalf("seed %d: %v\noperations: %v", seed, err, done)
				}
			}
		}
	})
}
