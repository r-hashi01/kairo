//go:build qualification

package kairo

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/wasmcore"
)

// Exercise the storage transition without a worker or wall-clock timers.
// Callers control the clock and deliver each recovery notification in order.
func recoveryRuntime(t *testing.T, store *MemStore, now *int64, effect Effect) (*runtime, string) {
	t.Helper()
	r := newRuntime(store, func() int64 { return *now }, "owner", 1000, 0, nil)
	r.manualTimers = true
	r.lastSweep.Store(*now)
	specs := fmt.Sprintf(`[{"action":"hold","effect":%q,"max_attempts":5,"backoff":"500ms"}]`, effect)
	if err := r.registerActions([]byte(specs), nil); err != nil {
		t.Fatal(err)
	}
	def := `{"name":"` + planCall + `hold","root":{"kind":"step","id":"call","action":"hold"}}`
	plan, err := r.registerPlan([]byte(def))
	if err != nil {
		t.Fatal(err)
	}
	return r, plan.Name
}

func lostUnprotectedAttempt(t *testing.T, store *MemStore, now *int64) (*runtime, LeaseRow) {
	t.Helper()
	ctx := context.Background()
	r, plan := recoveryRuntime(t, store, now, Unprotected)
	if _, err := r.run(ctx, plan, nil, "run", runSpec{}); err != nil {
		t.Fatal(err)
	}
	r.idle()
	*now += r.leaseMs + 1
	r.lastSweep.Store(*now)
	leases, _, err := store.Recoverable(ctx, "run", *now)
	if err != nil || len(leases) != 1 || leases[0].Attempt != 1 {
		t.Fatalf("want the lost first attempt, got %+v, err=%v", leases, err)
	}
	return r, leases[0]
}

func TestSDKRecoveryQualificationBackoff(t *testing.T) {
	ctx := context.Background()
	store := NewMemStore()
	now := int64(1)
	r, lost := lostUnprotectedAttempt(t, store, &now)
	if err := r.recover(ctx, lost); err != nil {
		t.Fatal(err)
	}
	r.idle()
	leases, timers, err := store.Recoverable(ctx, "run", math.MaxInt64)
	if err != nil || len(leases) != 0 || len(timers) != 1 || timers[0].At != now+500 {
		t.Fatalf("want a retry due at %d and no dispatch, got timers=%+v leases=%+v err=%v", now+500, timers, leases, err)
	}
}

func TestSDKRecoveryQualificationStaleAttemptKeepsNewLease(t *testing.T) {
	ctx := context.Background()
	store := NewMemStore()
	now := int64(1)
	r, lost := lostUnprotectedAttempt(t, store, &now)
	// Enter the ordinary backoff path so this test also isolates the lease
	// bug on versions that immediately redispatch in recover (#192).
	if err := r.unknownOutcome(ctx, lost); err != nil {
		t.Fatal(err)
	}
	now += 500
	_, timers, err := store.Recoverable(ctx, "run", now)
	if err != nil || len(timers) != 1 {
		t.Fatalf("want one due retry, got %+v, err=%v", timers, err)
	}
	if err := r.fire(ctx, timers[0]); err != nil {
		t.Fatal(err)
	}
	r.idle()
	before, _, err := store.Recoverable(ctx, "run", math.MaxInt64)
	if err != nil || len(before) != 1 || before[0].Attempt != 2 {
		t.Fatalf("want the lease for attempt 2, got %+v, err=%v", before, err)
	}
	if err := r.unknownOutcome(ctx, lost); err != nil {
		t.Fatal(err)
	}
	after, _, err := store.Recoverable(ctx, "run", math.MaxInt64)
	if err != nil || len(after) != 1 || after[0] != before[0] {
		t.Fatalf("stale outcome changed the new attempt's lease: before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestSDKRecoveryQualificationUsesEffectOfLostAttempt(t *testing.T) {
	ctx := context.Background()
	store := NewMemStore()
	now := int64(1)
	_, lost := lostUnprotectedAttempt(t, store, &now)
	r, _ := recoveryRuntime(t, store, &now, Real)
	if err := r.recover(ctx, lost); err != nil {
		t.Fatal(err)
	}
	r.idle()
	row, err := store.Get(ctx, "run")
	if err != nil || row == nil {
		t.Fatalf("want the saved run, got %+v, err=%v", row, err)
	}
	in, err := wasmcore.Inspect(row.State)
	if err != nil || len(in.Dispatched) != 0 {
		t.Fatalf("old attempt may have acted under its original effect; immediate dispatch=%v, err=%v", in.Dispatched, err)
	}
}

func seedUnreachedTree(t *testing.T, store Store, woke chan<- string) *Kairo {
	t.Helper()
	ctx := context.Background()
	k, err := Open(ctx, Options{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"root", "parent"} {
		Workflow(k, name, func(_ *Context, _ string) (string, error) {
			woke <- name
			return name, nil
		})
	}
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// These are saved runs whose driver is absent. The root's new replay
	// returns without reaching parent. Probe the same hook as step recovery.
	for _, run := range []struct{ id, parent string }{{"root", ""}, {"parent", "root"}, {"child", "parent"}} {
		input := workflowInput(run.id, "", []byte(`"x"`))
		spec := runSpec{vars: map[string]any{"started_at": k.rt.now()}, parent: run.parent, workflow: run.id}
		if _, err := k.rt.run(ctx, planWorkflow, input, run.id, spec); err != nil {
			t.Fatal(err)
		}
	}
	return k
}

func TestSDKRecoveryQualificationUnreachedChildWakesRoot(t *testing.T) {
	woke := make(chan string, 2)
	k := seedUnreachedTree(t, NewMemStore(), woke)
	t.Cleanup(func() { k.Close() })
	if allowed, err := k.rt.mayAdvance(context.Background(), "child"); allowed {
		t.Fatalf("unreached child advanced, err=%v", err)
	}
	select {
	case name := <-woke:
		if name != "root" {
			t.Fatalf("recovery woke %s, want the root", name)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("recovery never woke a workflow")
	}
}

type recoveryProbeContext struct{}

type recoveryWakeGate struct {
	*MemStore
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (s *recoveryWakeGate) Get(ctx context.Context, id string) (*RunRow, error) {
	if (id == "root" || id == "parent") && ctx.Value(recoveryProbeContext{}) == nil && s.armed.CompareAndSwap(true, false) {
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.MemStore.Get(ctx, id)
}

func TestSDKRecoveryQualificationWakeStopsAtClose(t *testing.T) {
	gate := &recoveryWakeGate{MemStore: NewMemStore(), entered: make(chan struct{}), release: make(chan struct{})}
	woke := make(chan string, 2)
	k := seedUnreachedTree(t, gate, woke)
	gate.armed.Store(true)
	ctx := context.WithValue(context.Background(), recoveryProbeContext{}, true)
	if allowed, err := k.rt.mayAdvance(ctx, "child"); allowed {
		close(gate.release)
		k.Close()
		t.Fatalf("unreached child advanced, err=%v", err)
	}
	select {
	case <-gate.entered:
	case <-time.After(5 * time.Second):
		close(gate.release)
		k.Close()
		t.Fatal("the wake never reached the store")
	}
	closed := make(chan error, 1)
	go func() { closed <- k.Close() }()
	select {
	case err := <-closed:
		close(gate.release)
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		close(gate.release)
		t.Fatal("Close could not stop the pending wake")
	}
	k.settle()
	select {
	case name := <-woke:
		t.Fatalf("%s ran after Close had started", name)
	default:
	}
}
