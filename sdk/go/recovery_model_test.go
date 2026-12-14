//go:build qualification

package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/r-hashi01/kairo/core"
)

// The SDK recovery model (scripts/qualification/tla/SdkRecovery.tla) on the
// Go runtime, in wait mode, with an unprotected action. Its environment
// operations are applied; its runtime operations (replay, drive, fire,
// deliver) are what the implementation does, and are not:
//
//	crash p1        the first process closes while its handler runs attempt 1
//	start p2        the second process, same owner, opens and starts
//	sweep-find p2   a sweep of p2 has read the expired leases and waits, at
//	                the store, before acting on them (the first is the one
//	                Start runs; a later one is started by the test)
//	sweep-apply p2  that sweep goes on: it acts on what it read
//	guard v         Parent's guard (a signal its replay in p2 waits for) says v
//	elapse          the time for the retry's backoff passes
//	complete p2     p2's handler returns a success for the attempt it runs
//
// Each step waits with synctest.Wait (#199): every other goroutine of the
// bubble is durably blocked, so the runtime did what it could; time moves
// only when the test sleeps. What the runtime did is observed where it is
// settled: held's recovery when its store transaction commits, a delivery in
// the body of p2's handler. After each step the model's invariants hold:
//
//	LeaseOfAttemptOut   the attempt out in the core has its lease, of its
//	                    step and attempt, the row its dispatch wrote; no other
//	                    step lease is left (#192)
//	ResumeOnlyFromRoot  held is recovered or delivered in p2 only after a
//	                    replay from the root reached Child: Child entered with
//	                    the marks of root's call and Parent's on its context
//	                    (#193)

// sweepGate holds a sweep at the store once it read expired leases.
type sweepGate struct {
	rows    []LeaseRow
	release chan struct{}
}

type modelStore struct {
	*observedStore
	mu     sync.Mutex
	held   *sweepGate // a sweep waiting, if any
	heldID string     // held's call run
}

func (s *modelStore) ExpiredLeases(ctx context.Context, now int64, limit int) ([]LeaseRow, error) {
	rows, err := s.MemStore.ExpiredLeases(ctx, now, limit)
	if err != nil || len(rows) == 0 {
		return rows, err
	}
	g := &sweepGate{rows: rows, release: make(chan struct{})}
	s.mu.Lock()
	s.held = g
	s.mu.Unlock()
	<-g.release
	return rows, nil
}

func (s *modelStore) WithRun(ctx context.Context, id string, fn func(row *RunRow) (*Changes, error)) error {
	return s.observedStore.WithRun(ctx, id, func(row *RunRow) (*Changes, error) {
		if row != nil && row.Plan == planCall+"held" {
			s.mu.Lock()
			s.heldID = id
			s.mu.Unlock()
		}
		return fn(row)
	})
}

func (s *modelStore) heldSweep() *sweepGate {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.held
}

func (s *modelStore) releaseSweep() bool {
	s.mu.Lock()
	g := s.held
	s.held = nil
	s.mu.Unlock()
	if g == nil {
		return false
	}
	close(g.release)
	return true
}

type modelWorld struct {
	t      *testing.T
	ctx    context.Context
	log    *syncLog
	store  *modelStore
	k1, k2 *Kairo
	close1 func()

	running   chan struct{} // held's handler body ran in the first process
	guard     string        // closed, go, nogo
	parentID  string
	found     bool // the sweep held was found (sweep-find)
	sweeps    int  // sweeps found
	delivered []int32
	completed int
	gates     map[int32]chan struct{} // p2's handler waits for complete
	gmu       sync.Mutex
	before    []LeaseRow // held's step leases before the step
}

// fromRootMark and throughParentMark: see open.
type (
	fromRootMark      struct{}
	throughParentMark struct{}
)

func newModelWorld(t *testing.T, slow chan struct{}) *modelWorld {
	w := &modelWorld{t: t, ctx: context.Background(), log: &syncLog{}, running: make(chan struct{}),
		guard: "closed", gates: map[int32]chan struct{}{}}
	w.store = &modelStore{observedStore: &observedStore{MemStore: NewMemStore(), log: w.log, slow: slow}}
	return w
}

func (w *modelWorld) gate(a int32) chan struct{} {
	w.gmu.Lock()
	defer w.gmu.Unlock()
	if w.gates[a] == nil {
		w.gates[a] = make(chan struct{})
	}
	return w.gates[a]
}

func (w *modelWorld) open(proc int) *Kairo {
	k, err := Open(w.ctx, Options{Store: w.store, Owner: "sdk-recovery-model", Lease: time.Hour})
	if err != nil {
		w.t.Fatal(err)
	}
	Action(k, "held", Unprotected, func(tc *TaskContext, in string) (string, error) {
		if proc == 1 {
			close(w.running)
			<-tc.Done() // runs until the process closes
			return "", tc.Err()
		}
		a := tc.Attempt
		w.gmu.Lock()
		w.delivered = append(w.delivered, a)
		w.gmu.Unlock()
		w.log.add(fmt.Sprintf("held delivered %d", a))
		select {
		case <-w.gate(a):
			return "ok", nil
		case <-tc.Done():
			return "", tc.Err()
		}
	}, MaxAttempts(5), Backoff(time.Millisecond))
	// Marks that only the actual calls root -> Parent -> Child carry, on
	// their contexts (a child workflow's context derives from its caller's):
	// Child knows whether the replay that reached it came from the root. A
	// Child driven on its own starts from another context, without them.
	Workflow(k, "root", func(ctx *Context, in string) (string, error) {
		if proc == 2 {
			base := ctx.Context
			ctx.Context = context.WithValue(base, fromRootMark{}, true)
			defer func() { ctx.Context = base }()
		}
		return Child[string](ctx, "parent", in)
	})
	Workflow(k, "parent", func(ctx *Context, in string) (string, error) {
		ok, err := WaitFor[bool](ctx, fmt.Sprintf("guard-%d", proc))
		if err != nil {
			return "", err
		}
		if !ok {
			return "", errors.New("parent went another way") // never reaches child
		}
		if proc == 2 && ctx.Value(fromRootMark{}) != nil {
			base := ctx.Context
			ctx.Context = context.WithValue(base, throughParentMark{}, true)
			defer func() { ctx.Context = base }()
		}
		return Child[string](ctx, "child", in)
	})
	Workflow(k, "child", func(ctx *Context, in string) (string, error) {
		if proc == 2 {
			fromRoot := ctx.Value(fromRootMark{}) != nil && ctx.Value(throughParentMark{}) != nil
			w.log.add(fmt.Sprintf("child reached (from the root: %v)", fromRoot))
		}
		return Call[string](ctx, "held", in)
	})
	if err := k.Start(w.ctx); err != nil {
		w.t.Fatal(err)
	}
	return k
}

// begin is the model's initial state: the first process ran the tree; held's
// attempt 1 runs in its handler.
func (w *modelWorld) begin() error {
	w.k1 = w.open(1)
	w.close1 = sync.OnceFunc(func() { w.k1.Close() })
	if _, err := w.k1.Submit(w.ctx, "root", "x", WithID("root")); err != nil {
		return err
	}
	synctest.Wait()
	kids, err := w.k1.Children(w.ctx, "root")
	if err != nil || len(kids) != 1 {
		return fmt.Errorf("root's children %+v: %v", kids, err)
	}
	w.parentID = kids[0].RunID
	if err := w.k1.Signal(w.ctx, w.parentID, "guard-1", true); err != nil {
		return err
	}
	synctest.Wait()
	select {
	case <-w.running:
	default:
		return errors.New("held's attempt 1 never reached its handler in the first process")
	}
	return nil
}

// end lets everything go and closes, so that no goroutine outlives the bubble.
func (w *modelWorld) end() {
	for w.store.releaseSweep() {
		synctest.Wait()
	}
	w.gmu.Lock()
	for _, g := range w.gates {
		select {
		case <-g:
		default:
			close(g)
		}
	}
	w.gmu.Unlock()
	if w.close1 != nil {
		w.close1()
	}
	if w.k2 != nil {
		w.k2.Close()
	}
	synctest.Wait()
}

// apply runs an environment operation of the model; it reports whether the
// model's enabling condition held here. Runtime operations are not applied.
func (w *modelWorld) apply(op []any) (bool, error) {
	switch name := op[0].(string); name {
	case "crash":
		w.close1()
	case "start":
		w.k2 = w.open(2)
	case "sweep-find":
		if w.k2 == nil || w.sweeps >= 2 {
			return false, nil
		}
		if w.store.heldSweep() == nil {
			go w.k2.rt.tick(w.ctx) // a later sweep; the first is Start's
			synctest.Wait()
		}
		if w.store.heldSweep() == nil || w.found {
			return false, nil
		}
		w.found = true
		w.sweeps++
	case "sweep-apply":
		if !w.found {
			return false, nil
		}
		w.found = false
		w.store.releaseSweep()
	case "guard":
		v := op[1].(string)
		if w.guard != "closed" || w.k2 == nil {
			return false, nil
		}
		w.guard = v
		w.log.add("guard " + v)
		if err := w.k2.Signal(w.ctx, w.parentID, "guard-2", v == "go"); err != nil {
			return true, err
		}
	case "elapse":
		time.Sleep(10 * time.Millisecond) // held's backoff is a millisecond
	case "complete":
		w.gmu.Lock()
		pending := w.completed < len(w.delivered)
		var a int32
		if pending {
			a = w.delivered[w.completed]
			w.completed++
		}
		w.gmu.Unlock()
		if !pending {
			return false, nil
		}
		close(w.gate(a))
	case "replay", "drive", "fire", "deliver":
		return true, nil // the runtime's own: what the model says the implementation does
	default:
		return false, fmt.Errorf("unknown operation %v", op)
	}
	synctest.Wait()
	return true, nil
}

func (w *modelWorld) heldState() (attempt int32, out bool, act uint32, err error) {
	w.store.mu.Lock()
	id := w.store.heldID
	w.store.mu.Unlock()
	if id == "" {
		return 0, false, 0, nil
	}
	row, err := w.store.MemStore.Get(w.ctx, id)
	if err != nil || row == nil {
		return 0, false, 0, err
	}
	s, err := core.DecodeState(row.State)
	if err != nil {
		return 0, false, 0, err
	}
	for i, a := range s.Acts {
		if p := a.Attempt; p > 0 {
			return p, core.Dispatched(s, i, p), i, nil
		}
	}
	return 0, false, 0, nil
}

func (w *modelWorld) heldLeases() []LeaseRow {
	w.store.mu.Lock()
	id := w.store.heldID
	w.store.mu.Unlock()
	if id == "" {
		return nil
	}
	leases, _, err := w.store.MemStore.Recoverable(w.ctx, id, math.MaxInt64)
	if err != nil {
		w.t.Fatal(err)
	}
	return slices.DeleteFunc(leases, func(l LeaseRow) bool { return l.Act == 0 })
}

// check reports the first of the model's invariants that does not hold.
func (w *modelWorld) check() error {
	attempt, out, act, err := w.heldState()
	if err != nil {
		return err
	}
	leases := w.heldLeases()
	switch {
	case out && (len(leases) != 1 || leases[0].Act != act || leases[0].Attempt != attempt):
		return fmt.Errorf("LeaseOfAttemptOut: attempt %d of step %d is out, but held's leases are %+v", attempt, act, leases)
	case !out && len(leases) != 0:
		return fmt.Errorf("LeaseOfAttemptOut: no attempt is out, but held's leases are %+v", leases)
	}
	for _, b := range w.before {
		for _, l := range leases {
			if l.Act == b.Act && l.Attempt == b.Attempt && l != b {
				return fmt.Errorf("LeaseOfAttemptOut: the lease of attempt %d changed: before %+v, after %+v", l.Attempt, b, l)
			}
		}
	}
	// Held is resumed only after a replay from the root reached Child: not
	// after the guard's answer alone, nor after Child replayed on its own.
	for _, e := range w.log.snapshot() {
		if e == "child reached (from the root: true)" {
			break
		}
		if e == "held recovered" || strings.HasPrefix(e, "held delivered") {
			return fmt.Errorf("ResumeOnlyFromRoot: %q before a replay from the root reached Child; in order: %v", e, w.log.snapshot())
		}
	}
	return nil
}

// step applies op and checks the invariants after it.
func (w *modelWorld) step(op []any) (bool, error) {
	w.before = w.heldLeases()
	ok, err := w.apply(op)
	if err != nil || !ok {
		return ok, err
	}
	return true, w.check()
}

// finish lets the run end: it answers the guard if still closed (go), and
// then lets the backoff pass and the handler complete until root ends. Then:
// with the guard's go, one attempt reached p2's handler and root gave "ok";
// with its no, none did and root failed.
func (w *modelWorld) finish() error {
	// A sweep still held (Start's, if the operations never found it) acts
	// on what it read first: as SweepFind then SweepApply.
	if w.store.heldSweep() != nil {
		w.found = true
		if _, err := w.step([]any{"sweep-apply", "p2"}); err != nil {
			return fmt.Errorf("finishing, sweep-apply: %w", err)
		}
	}
	steps := [][]any{{"guard", "go"}}
	for i := 0; i < 20; i++ {
		steps = append(steps, []any{"elapse"}, []any{"complete", "p2"})
	}
	for _, op := range steps {
		if ri, err := w.k2.Get(w.ctx, "root"); err == nil && ri.Finished() {
			break
		}
		if _, err := w.step(op); err != nil {
			return fmt.Errorf("finishing, %v: %w", op, err)
		}
	}
	ctx, cancel := context.WithTimeout(w.ctx, time.Minute)
	defer cancel()
	out, err := Await[string](ctx, w.k2, "root")
	w.gmu.Lock()
	delivered := slices.Clone(w.delivered)
	w.gmu.Unlock()
	if w.guard == "go" {
		if len(delivered) != 1 || err != nil || out != "ok" {
			return fmt.Errorf("guard go: p2's handler got attempts %v, root gave %q, %v; want one, \"ok\"", delivered, out, err)
		}
		return nil
	}
	var werr *WorkflowError
	if len(delivered) != 0 || !errors.As(err, &werr) {
		return fmt.Errorf("guard nogo: p2's handler got attempts %v, root gave %q, %v; want none, its failure", delivered, out, err)
	}
	return nil
}

// run applies a sequence of operations in a bubble; it reports the first step
// that broke an invariant, or how the run ended wrong.
func runModel(t *testing.T, label string, ops [][]any, slow chan struct{}) {
	synctest.Test(t, func(t *testing.T) {
		w := newModelWorld(t, slow)
		defer w.end()
		if err := w.begin(); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		for i, op := range ops {
			ok, err := w.step(op)
			if err != nil {
				t.Fatalf("%s, operations %v: step %d %v broke %v", label, ops, i+1, op, err)
			}
			if !ok {
				t.Fatalf("%s, operations %v: step %d %v is not enabled on the runtime as in the model", label, ops, i+1, op)
			}
		}
		if err := w.finish(); err != nil {
			t.Fatalf("%s, operations %v: %v", label, ops, err)
		}
	})
}

func TestSDKRecoveryQualificationModel(t *testing.T) {
	// The three traces of scripts/qualification/tlc-sdk-recovery.sh: each is
	// required (the fixed seeds do not find #192's old rule; its trace does).
	for _, name := range []string{"sdk-recovery-old192.json", "sdk-recovery-old193.json", "sdk-recovery-completes.json"} {
		file := filepath.Join("..", "testdata", "models", "recovery", name)
		t.Run(filepath.Base(file), func(t *testing.T) {
			b, err := os.ReadFile(file)
			if err != nil {
				t.Fatalf("the TLC trace %s is required: %v", file, err)
			}
			var ops [][]any
			if err := json.Unmarshal(b, &ops); err != nil || len(ops) == 0 {
				t.Fatalf("the TLC trace %s: %d operations, %v", file, len(ops), err)
			}
			runModel(t, "trace "+filepath.Base(file), ops, slowTickets(t, childDelay(t)))
		})
	}
	t.Run("seeds", func(t *testing.T) {
		n := 30
		if v, err := strconv.Atoi(os.Getenv("KAIRO_MODEL_SEEDS")); err == nil {
			n = v
		}
		env := [][]any{{"sweep-find", "p2"}, {"sweep-apply", "p2"}, {"guard", "go"}, {"guard", "nogo"}, {"elapse"}, {"complete", "p2"}}
		for seed := range n {
			rng := rand.New(rand.NewPCG(uint64(seed), 0x5d6))
			ops := [][]any{{"crash", "p1"}, {"start", "p2"}}
			for len(ops) < 10 {
				ops = append(ops, env[rng.IntN(len(env))])
			}
			// Operations the model does not enable are skipped here, as
			// a generator over enabled steps would.
			synctest.Test(t, func(t *testing.T) {
				w := newModelWorld(t, nil)
				defer w.end()
				if err := w.begin(); err != nil {
					t.Fatalf("seed %d: %v", seed, err)
				}
				var done [][]any
				for _, op := range ops {
					ok, err := w.step(op)
					if ok {
						done = append(done, op)
					}
					if err != nil {
						t.Fatalf("seed %d, operations %v: %v broke %v", seed, done, op, err)
					}
				}
				if err := w.finish(); err != nil {
					t.Fatalf("seed %d, operations %v: %v", seed, done, err)
				}
			})
		}
	})
}
