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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/core"
)

// The operations of scripts/qualification/tla/StaleRecovery.tla, on two
// runtimes (processes p1 and p2) that share a store and a clock. Each
// operation is one of the model's actions:
//
//	start p        p starts the run: attempt 1 is dispatched to p's handler
//	crash p        p's runtime closes: its handler is cancelled and its
//	               outcome not applied; its lease expires
//	observe q      q finds an expired lease of a stopped process (Recoverable)
//	recover q a    q applies that attempt's unknown outcome (unknownOutcome)
//	fire p         p fires the due retry timer: the next attempt is
//	               dispatched to p's handler
//	complete p a   p's handler returns a success for attempt a, and p's
//	               runtime applies it
//
// After each one, the core and the store agree: an attempt out has its
// lease, of its step and attempt, and a lease is that of an attempt out
// (StaleRecoveryKeepsCurrentLease in the model, and its converse); and a
// lease row that was there before, for the same step and attempt, is the
// same row.
type recoveryWorld struct {
	t       *testing.T
	ctx     context.Context
	store   *MemStore
	clock   atomic.Int64
	rts     map[string]*runtime
	plan    string
	crashed map[string]bool
	runs    map[string]int32 // the attempt each live process runs
	pending []LeaseRow       // recoveries found, not yet applied
	act     uint32

	delivered chan recoveryDelivery
	mu        sync.Mutex
	gates     map[recoveryDelivery]chan struct{}
}

type recoveryDelivery struct {
	proc    string
	attempt int32
}

var recoveryProcs = []string{"p1", "p2"}

const (
	recoveryMaxAttempt = 2 // the model's bound
	// Long enough that no lease is renewed while a test runs: a renewal
	// would rightly change a lease row, which agree takes as a fault.
	recoveryLeaseMs = 10 * 60 * 1000
)

func newRecoveryWorld(t *testing.T) *recoveryWorld {
	w := &recoveryWorld{t: t, ctx: context.Background(), store: NewMemStore(), rts: map[string]*runtime{},
		crashed: map[string]bool{}, runs: map[string]int32{}, delivered: make(chan recoveryDelivery, 16),
		gates: map[recoveryDelivery]chan struct{}{}}
	w.clock.Store(1)
	specs := `[{"action":"hold","effect":"unprotected","max_attempts":5,"backoff":"500ms"}]`
	def := `{"name":"` + planCall + `hold","root":{"kind":"step","id":"call","action":"hold"}}`
	for _, p := range recoveryProcs {
		r := newRuntime(w.store, w.clock.Load, p, recoveryLeaseMs, 0, nil)
		r.manualTimers = true
		if err := r.registerActions([]byte(specs), w.handler(p)); err != nil {
			t.Fatal(err)
		}
		plan, err := r.registerPlan([]byte(def))
		if err != nil {
			t.Fatal(err)
		}
		w.rts[p], w.plan = r, plan.Name
	}
	w.setNow(1)
	t.Cleanup(func() {
		for p, r := range w.rts {
			if !w.crashed[p] {
				r.close() // cancels the handlers still waiting
			}
		}
	})
	return w
}

// setNow moves the clock, and each runtime's last sweep with it: the
// model's recoveries are its operations, not a runtime's own sweep.
func (w *recoveryWorld) setNow(at int64) {
	w.clock.Store(at)
	for _, r := range w.rts {
		r.lastSweep.Store(at)
	}
}

func (w *recoveryWorld) gate(d recoveryDelivery) chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.gates[d] == nil {
		w.gates[d] = make(chan struct{})
	}
	return w.gates[d]
}

// handler is process p's action: it reports each attempt it is given, and
// succeeds once complete opens its gate, or stops with its process.
func (w *recoveryWorld) handler(p string) handlerFunc {
	return func(ctx context.Context, t task, _ func([]byte)) result {
		d := recoveryDelivery{p, t.Attempt}
		w.delivered <- d
		select {
		case <-w.gate(d):
			return result{Output: json.RawMessage(`"ok"`)}
		case <-ctx.Done():
			return result{Err: "the process stopped", Retryable: true, ErrType: "cancelled"}
		}
	}
}

// dispatched waits for the attempt to reach p's handler.
func (w *recoveryWorld) dispatched(p string, attempt int32) error {
	select {
	case d := <-w.delivered:
		if d != (recoveryDelivery{p, attempt}) {
			return fmt.Errorf("attempt %d of %s reached a handler; want attempt %d of %s", d.attempt, d.proc, attempt, p)
		}
		return nil
	case <-time.After(10 * time.Second):
		return fmt.Errorf("attempt %d never reached %s's handler", attempt, p)
	}
}

func (w *recoveryWorld) stepLeases() []LeaseRow {
	leases, _, err := w.store.Recoverable(w.ctx, "run", math.MaxInt64)
	if err != nil {
		w.t.Fatal(err)
	}
	return slices.DeleteFunc(leases, func(l LeaseRow) bool { return l.Act == 0 })
}

// state: the core's step attempt (0: none yet), whether it is out, and the
// run's status.
func (w *recoveryWorld) state() (attempt int32, out bool, status string) {
	row, err := w.store.Get(w.ctx, "run")
	if err != nil {
		w.t.Fatal(err)
	}
	if row == nil {
		return 0, false, ""
	}
	s, err := core.DecodeState(row.State)
	if err != nil {
		w.t.Fatal(err)
	}
	if a := s.Acts[w.act]; a != nil {
		return a.Attempt, core.Dispatched(s, w.act, a.Attempt), row.Status
	}
	return 0, false, row.Status
}

func (w *recoveryWorld) live(p string) bool {
	return slices.Contains(recoveryProcs, p) && !w.crashed[p]
}

// apply runs op if the model enables it here; it reports whether it did.
func (w *recoveryWorld) apply(op []any) (bool, error) {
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
		if err := w.dispatched(p, 1); err != nil {
			return true, err
		}
		// The step is the activation the core dispatched, not the lease's.
		row, err := w.store.Get(w.ctx, "run")
		if err != nil || row == nil {
			return true, fmt.Errorf("the started run %+v: %v", row, err)
		}
		s, err := core.DecodeState(row.State)
		if err != nil {
			return true, err
		}
		for id, a := range s.Acts {
			if core.Dispatched(s, id, a.Attempt) {
				w.act = id
			}
		}
		if w.act == 0 {
			return true, fmt.Errorf("the start dispatched no step")
		}
		w.runs[p] = 1
	case "crash":
		if slices.IndexFunc(recoveryProcs, func(q string) bool { return q != p && w.live(q) }) < 0 {
			return false, nil
		}
		w.crashed[p] = true
		delete(w.runs, p)
		if err := w.rts[p].close(); err != nil {
			return true, err
		}
		w.setNow(w.clock.Load() + recoveryLeaseMs + 1)
	case "observe":
		leases := w.stepLeases()
		i := slices.IndexFunc(leases, func(l LeaseRow) bool { return w.crashed[l.Owner] })
		if i < 0 {
			return false, nil
		}
		other := func(x LeaseRow) bool { return x.Attempt != leases[i].Attempt }
		if len(slices.DeleteFunc(slices.Clone(w.pending), other)) >= 2 {
			return false, nil
		}
		w.pending = append(w.pending, leases[i])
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
		attempt, out, status := w.state()
		_, timers, err := w.store.Recoverable(w.ctx, "run", math.MaxInt64)
		if err != nil {
			return true, err
		}
		if len(timers) == 0 || out || status != "running" || attempt >= recoveryMaxAttempt {
			return false, nil
		}
		w.setNow(max(w.clock.Load(), timers[0].At))
		if err := w.rts[p].fire(w.ctx, timers[0]); err != nil {
			return true, err
		}
		if err := w.dispatched(p, attempt+1); err != nil {
			return true, err
		}
		w.runs[p] = attempt + 1
	case "complete":
		a, ok := w.runs[p]
		if !ok || (len(op) > 2 && int32(op[2].(float64)) != a) {
			return false, nil
		}
		delete(w.runs, p)
		close(w.gate(recoveryDelivery{p, a}))
		w.rts[p].idle() // its runtime applies the handler's outcome
	default:
		return false, fmt.Errorf("unknown operation %v", op)
	}
	return true, nil
}

// agree reports how the core and the store disagree after an operation, if
// they do; before is the store's step leases before it.
func (w *recoveryWorld) agree(before []LeaseRow) error {
	attempt, out, _ := w.state()
	leases := w.stepLeases()
	switch {
	case out && (len(leases) != 1 || leases[0].Act != w.act || leases[0].Attempt != attempt):
		return fmt.Errorf("attempt %d of step %d is out in the core, but the store's leases are %+v", attempt, w.act, leases)
	case !out && len(leases) != 0:
		return fmt.Errorf("no attempt is out in the core, but the store's leases are %+v", leases)
	}
	for _, b := range before {
		for _, l := range leases {
			if l.Act == b.Act && l.Attempt == b.Attempt && l != b {
				return fmt.Errorf("the lease of attempt %d changed: before %+v, after %+v", l.Attempt, b, l)
			}
		}
	}
	return nil
}

// The model's counterexamples (scripts/qualification/tlc-stale-recovery.sh)
// replayed on the runtime, then the attempt they leave out runs in its
// handler and succeeds; and random sequences of the same operations.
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
				before := w.stepLeases()
				ok, err := w.apply(op)
				if err != nil {
					t.Fatalf("step %d %v: %v", i+1, op, err)
				}
				if !ok {
					t.Fatalf("step %d %v: not enabled on the runtime as in the model", i+1, op)
				}
				if err := w.agree(before); err != nil {
					t.Fatalf("step %d %v: %v", i+1, op, err)
				}
			}
			// The trace leaves the second attempt out, in a handler (fire
			// waited for it there): its success completes the run.
			attempt, out, _ := w.state()
			if attempt != 2 || !out {
				t.Fatalf("after the trace, attempt %d (out: %v); want the second out", attempt, out)
			}
			var runner string
			for p, a := range w.runs {
				if a == attempt {
					runner = p
				}
			}
			before := w.stepLeases()
			if ok, err := w.apply([]any{"complete", runner, float64(attempt)}); !ok || err != nil {
				t.Fatalf("completing attempt %d in %q: %v %v", attempt, runner, ok, err)
			}
			if err := w.agree(before); err != nil {
				t.Fatal(err)
			}
			if _, _, status := w.state(); status != "completed" {
				t.Fatalf("the run is %s after its second attempt's handler succeeded", status)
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
			ops = append(ops, []any{"crash", p}, []any{"observe", p}, []any{"fire", p}, []any{"complete", p})
			for a := 1; a <= recoveryMaxAttempt; a++ {
				ops = append(ops, []any{"recover", p, float64(a)})
			}
		}
		for seed := range n {
			rng := rand.New(rand.NewPCG(uint64(seed), 192))
			w := newRecoveryWorld(t)
			done := [][]any{{"start", recoveryProcs[rng.IntN(len(recoveryProcs))]}}
			if _, err := w.apply(done[0]); err != nil {
				t.Fatalf("seed %d, %v: %v", seed, done[0], err)
			}
			for len(done) < 12 {
				if _, _, status := w.state(); status != "running" {
					break
				}
				// The first operation enabled, of all in a random order.
				order := slices.Clone(ops)
				rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
				before := w.stepLeases()
				var applied []any
				for _, op := range order {
					ok, err := w.apply(op)
					if err != nil {
						t.Fatalf("seed %d, after %v, %v: %v", seed, done, op, err)
					}
					if ok {
						applied = op
						break
					}
				}
				if applied == nil {
					attempt, out, status := w.state()
					t.Fatalf("seed %d: no operation can go on (attempt %d, out %v, %s, leases %+v)\noperations: %v",
						seed, attempt, out, status, w.stepLeases(), done)
				}
				done = append(done, applied)
				if err := w.agree(before); err != nil {
					t.Fatalf("seed %d: %v\noperations: %v", seed, err, done)
				}
			}
		}
	})
}
