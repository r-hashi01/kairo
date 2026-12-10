package kairo

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// blockingGet blocks, once armed, the reads of run id until released or
// its context ends, and then reads it anyway: a store that answers late.
type blockingGet struct {
	Store
	id      string
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (s *blockingGet) Get(ctx context.Context, id string) (*RunRow, error) {
	if s.armed.Load() && id == s.id {
		s.once.Do(func() { close(s.entered) })
		select {
		case <-s.release:
		case <-ctx.Done():
		}
		return s.Store.Get(context.Background(), id)
	}
	return s.Store.Get(ctx, id)
}

// In wait mode, the root a child's lost step wakes is driven as a
// background drive is: a process closed while it read the root drives
// nothing after Close returns (issue #193 review).
func TestWokenRootStopsWithClose(t *testing.T) {
	ctx := context.Background()
	mem := NewMemStore()
	// A root workflow suspended elsewhere: no process drives it.
	k0, err := Open(ctx, Options{Store: mem, Mode: Suspend, Owner: "k0"})
	if err != nil {
		t.Fatal(err)
	}
	Workflow(k0, "root", func(ctx *Context, _ any) (string, error) { return WaitFor[string](ctx, "go") })
	if err := k0.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := Run[string](ctx, k0, "root", nil, WithID("woken-root")); !errors.Is(err, ErrSuspended) {
		t.Fatalf("root: %v", err)
	}
	k0.Close()

	store := &blockingGet{Store: mem, id: "woken-root", entered: make(chan struct{}), release: make(chan struct{})}
	k, err := Open(ctx, Options{Store: store, Owner: "k1"})
	if err != nil {
		t.Fatal(err)
	}
	var runs atomic.Int32
	Workflow(k, "root", func(ctx *Context, _ any) (string, error) {
		runs.Add(1)
		return "driven", nil
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	store.armed.Store(true)
	k.wakeTree("woken-root", "woken-root")
	select {
	case <-store.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the root was never read")
	}
	if err := k.Close(); err != nil {
		t.Fatal(err)
	}
	close(store.release)
	// A drive that Close did not stop would go on now: wait for it.
	k.redriveMu.Lock()
	for k.redrivesN > 0 {
		k.redriveCond.Wait()
	}
	k.redriveMu.Unlock()
	if n := runs.Load(); n != 0 {
		t.Fatalf("the root's function ran %d times after Close returned", n)
	}
}
