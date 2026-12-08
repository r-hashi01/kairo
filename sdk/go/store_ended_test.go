package kairo

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// errDriverTimeout is what a driver such as pgx returns for an operation
// whose context ended mid-write: it does not wrap the context's error.
var errDriverTimeout = errors.New("write failed: write tcp 127.0.0.1:1->127.0.0.1:5432: i/o timeout")

func TestStoreRetryAfterTheContextEnds(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancel2 := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel2()
	semantic := RetryWorkflow(errors.New("an application's transient error"))
	for _, c := range []struct {
		name  string
		ctx   context.Context
		err   error
		check func(error) bool
	}{
		{"success", cancelled, nil, func(err error) bool { return err == nil }},
		{"cancelled", cancelled, errDriverTimeout, func(err error) bool {
			return err == context.Canceled && !retryWorkflow(err)
		}},
		{"deadline", expired, errDriverTimeout, func(err error) bool {
			return err == context.DeadlineExceeded && !retryWorkflow(err)
		}},
		{"live", context.Background(), errDriverTimeout, func(err error) bool {
			return retryWorkflow(err) && errors.Is(err, errDriverTimeout)
		}},
		{"parent unavailable", cancelled, ErrParentUnavailable, func(err error) bool { return err == ErrParentUnavailable }},
		{"children unsettled", cancelled, errChildrenUnsettled, func(err error) bool { return err == errChildrenUnsettled }},
		{"marked for replay", cancelled, semantic, func(err error) bool { return err == semantic }},
	} {
		if got := storeRetry(c.ctx, c.err); !c.check(got) {
			t.Errorf("%s: storeRetry(%v) = %v", c.name, c.err, got)
		}
	}
}

// endedLikeADriver fails an operation whose context has ended as pgx does
// mid-write: with an error that does not wrap the context's.
type endedLikeADriver struct{ Store }

func (s endedLikeADriver) WithRun(ctx context.Context, id string, fn func(*RunRow) (*Changes, error)) error {
	if ctx.Err() != nil {
		return errDriverTimeout
	}
	return s.Store.WithRun(ctx, id, fn)
}

func (s endedLikeADriver) Get(ctx context.Context, id string) (*RunRow, error) {
	if ctx.Err() != nil {
		return nil, errDriverTimeout
	}
	return s.Store.Get(ctx, id)
}

func (s endedLikeADriver) Children(ctx context.Context, parent string) ([]RunRow, error) {
	if ctx.Err() != nil {
		return nil, errDriverTimeout
	}
	return s.Store.Children(ctx, parent)
}

// A workflow whose drive ended with the process, while the store failed as
// a driver does when its context ends, is not handed over for a lease
// period: the process of the same name, opened again, takes it up on its
// next Tick, with the clock not moved (issue #178). The workflow no longer
// reaches its call, so the call is cancelled as the workflow completes.
func TestReopenedProcessTakesUpAWorkflowStoppedMidWrite(t *testing.T) {
	mem := NewMemStore()
	at := time.UnixMilli(1_700_000_000_000)
	var calls atomic.Int32
	var skip atomic.Bool
	started := make(chan struct{}, 1)
	const id = "stopped-mid-write"
	start := func() *Kairo {
		k, err := Open(context.Background(), Options{
			Store: endedLikeADriver{mem}, Mode: Suspend, Owner: "stopped-mid-write",
			Now: func() time.Time { return at },
		})
		if err != nil {
			t.Fatal(err)
		}
		Action(k, "old", Unprotected, func(tc *TaskContext, _ any) (string, error) {
			calls.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			<-tc.Done()
			return "", tc.Err()
		})
		Workflow(k, "parent", func(ctx *Context, _ any) (string, error) {
			if skip.Load() {
				return "new path", nil
			}
			return Call[string](ctx, "old", nil)
		})
		if err := k.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		return k
	}

	k := start()
	stopped := make(chan error, 1)
	go func() {
		_, err := Run[string](context.Background(), k, "parent", nil, WithID(id))
		stopped <- err
	}()
	waitTestChannel(t, started, "the call to start")
	if err := k.Close(); err != nil {
		t.Fatal(err)
	}
	<-stopped

	skip.Store(true)
	k = start()
	defer k.Close()
	if _, _, err := k.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	parent, err := k.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	children, err := k.Children(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if parent.Status != "completed" || len(children) != 1 || children[0].Status != "cancelled" {
		t.Fatalf("parent %s, children %s", parent.Status, fmt.Sprint(children))
	}
	if calls.Load() != 1 {
		t.Fatalf("the call ran %d times", calls.Load())
	}
}
