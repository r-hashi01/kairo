package kairo

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A recovery of an attempt that comes late, after the next attempt started,
// is stale: it leaves the next attempt's lease (issue #192 review). Without
// it, a process that stopped during the next attempt would leave nothing for
// a recovery to take up, and the run would stay running.
func TestStaleRecoveryKeepsTheNextAttemptsLease(t *testing.T) {
	ctx := context.Background()
	store := NewMemStore()
	k, err := Open(ctx, Options{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var attempts atomic.Int32
	second, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	defer free() // before Close, which waits for the attempt
	Action(k, "flaky", Unprotected, func(tc *TaskContext, in string) (string, error) {
		if attempts.Add(1) == 1 {
			return "", Retryable(errors.New("the first attempt fails"))
		}
		close(second)
		<-release
		return "ok", nil
	}, MaxAttempts(3), Backoff(time.Millisecond))
	Workflow(k, "w", func(ctx *Context, _ any) (string, error) { return Call[string](ctx, "flaky", "x") })
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Submit(ctx, "w", nil, WithID("stale-recovery")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-second:
	case <-time.After(10 * time.Second):
		t.Fatal("the second attempt never started")
	}
	steps := func() []LeaseRow {
		all, err := store.ExpiredLeases(ctx, math.MaxInt64, 100)
		if err != nil {
			t.Fatal(err)
		}
		var out []LeaseRow
		for _, l := range all {
			if l.Act != 0 {
				out = append(out, l)
			}
		}
		return out
	}
	held := steps()
	if len(held) != 1 || held[0].Attempt != 2 {
		t.Fatalf("leases %+v", held)
	}
	// The first attempt's recovery, late.
	if err := k.rt.unknownOutcome(ctx, LeaseRow{Run: held[0].Run, Act: held[0].Act, Attempt: 1, Generation: held[0].Generation}); err != nil {
		t.Fatal(err)
	}
	if after := steps(); len(after) != 1 || after[0].Attempt != 2 {
		t.Fatalf("the second attempt's lease after a stale recovery: %+v", after)
	}
	free()
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if out, err := Await[string](wctx, k, "stale-recovery"); err != nil || out != "ok" {
		t.Fatalf("%q %v", out, err)
	}
}
