package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/task"
	"github.com/r-hashi01/kairo/wal"
)

// takenSink and takenStore refuse every change once the storage was taken
// over by another engine, as the SQL storage does (ADR 0091).
type takenSink struct {
	*wal.MemSink
	taken *atomic.Bool
}

func (s takenSink) Append(b []byte) error {
	if s.taken.Load() {
		return fmt.Errorf("log: %w", wal.ErrFenced)
	}
	return s.MemSink.Append(b)
}

type takenStore struct {
	blob.Store
	taken   *atomic.Bool
	refused *atomic.Int64
}

func (s takenStore) Put(k string, b []byte) error {
	if s.taken.Load() {
		s.refused.Add(1)
		return fmt.Errorf("store: %w", wal.ErrFenced)
	}
	return s.Store.Put(k, b)
}

func (s takenStore) Delete(k string) error {
	if s.taken.Load() {
		s.refused.Add(1)
		return fmt.Errorf("store: %w", wal.ErrFenced)
	}
	return s.Store.Delete(k)
}

// An engine whose storage was taken over stops (ADR 0091): it hands out no
// new command and cancels what it handed out, releases whoever waits with
// ErrFenced (outcome unknown, never "not accepted"), accepts nothing more,
// and does not open its storage again.
func TestTakenOverEngineStops(t *testing.T) {
	var taken atomic.Bool
	var refused atomic.Int64
	var opened atomic.Int64
	store := takenStore{Store: blob.NewMem(), taken: &taken, refused: &refused}
	e := newEngine(t, Config{Shards: 1, Snapshots: store, Blobs: store,
		Sinks: func(tier Tier, _ int) (wal.Sink, error) {
			if tier != TierMemory {
				return nil, nil
			}
			opened.Add(1)
			return takenSink{&wal.MemSink{}, &taken}, nil
		}})
	defer e.Close()
	mustPlan(t, e, `{"name":"hold","root":{"kind":"step","id":"h","action":"hold"}}`)
	mustPlan(t, e, `{"name":"gate","root":{"kind":"seq","nodes":[
	  {"kind":"wait","id":"w","signal":"go"},
	  {"kind":"step","id":"a","action":"llm","input":{"by":"w.payload"}}]}}`)
	held := make(chan struct{})
	cancelled := make(chan struct{})
	e.RegisterExecutor([]string{"hold"}, 1, ExecutorFunc(func(ctx context.Context, _ *task.Task, _ func([]byte)) task.Result {
		close(held)
		<-ctx.Done()
		close(cancelled)
		return task.Result{Err: ctx.Err().Error()}
	}))
	var mu sync.Mutex
	ran := map[string]int{}
	e.RegisterExecutor([]string{"llm"}, 4, ExecutorFunc(func(_ context.Context, tk *task.Task, _ func([]byte)) task.Result {
		mu.Lock()
		ran[tk.RunID]++
		mu.Unlock()
		return task.Result{Output: json.RawMessage(`{}`)}
	}))
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	mt := TierMemory
	waiting, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt})
	if err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() {
		_, err := e.Wait(context.Background(), waiting) // no deadline
		waited <- err
	}()
	if _, err := submit(e, SubmitRequest{Plan: "hold", Tenant: "t", Tier: &mt}); err != nil {
		t.Fatal(err)
	}
	<-held
	openedBefore := opened.Load()

	taken.Store(true)
	// This start cannot become durable: its outcome is unknown, and the
	// engine learns it lost the storage.
	// A deadline only so that a regression fails instead of hanging: without
	// the takeover being noticed, the start waits for durability forever.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = e.Submit(ctx, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: "in-flight"})
	if !errors.Is(err, ErrFenced) || !errors.Is(err, ErrUnconfirmed) || errors.Is(err, ErrNotAccepted) {
		t.Fatalf("a start in flight when the storage was taken over: %v, want ErrUnconfirmed and ErrFenced", err)
	}
	select {
	case err := <-waited:
		if !errors.Is(err, ErrFenced) {
			t.Fatalf("Wait: %v, want ErrFenced", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Wait was left waiting after the storage was taken over")
	}
	select {
	case <-cancelled:
	case <-time.After(30 * time.Second):
		t.Fatal("a command handed out before the takeover was not cancelled")
	}
	for i := 0; i < 2; i++ {
		_, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt})
		if !errors.Is(err, ErrFenced) || errors.Is(err, ErrNotAccepted) || errors.Is(err, ErrClosed) {
			t.Fatalf("Submit after the takeover: %v, want ErrFenced", err)
		}
	}
	if _, err := e.Get(context.Background(), waiting); err != nil && !errors.Is(err, ErrFenced) {
		t.Fatalf("Get after the takeover: %v", err)
	}
	e.Signal(waiting, "go", json.RawMessage(`"bob"`))
	e.Close()
	mu.Lock()
	defer mu.Unlock()
	if ran[waiting] != 0 {
		t.Fatalf("a step was handed out after the takeover (%d times)", ran[waiting])
	}
	if n := opened.Load(); n != openedBefore {
		t.Fatalf("the engine opened its logs again after the takeover (%d more)", n-openedBefore)
	}
}

// A store change refused as taken over stops the engine too, not only a
// log append.
func TestTakenOverStoreStopsEngine(t *testing.T) {
	var taken atomic.Bool
	var refused atomic.Int64
	store := takenStore{Store: blob.NewMem(), taken: &taken, refused: &refused}
	e := newEngine(t, Config{Shards: 1, Snapshots: store, Blobs: store})
	defer e.Close()
	mustPlan(t, e, fiveNodes)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	taken.Store(true)
	if err := e.snaps.Put("snap/x", []byte("x")); !errors.Is(err, wal.ErrFenced) {
		t.Fatalf("Put: %v", err)
	}
	mt := TierMemory
	_, err := e.Submit(context.Background(), SubmitRequest{Plan: "five", Tenant: "t", Tier: &mt})
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("Submit after a refused snapshot: %v, want ErrFenced", err)
	}
}

// A takeover noticed before or while starting: Start reports it, and the
// engine stops only after Start is done with its shards.
func TestStartAfterTakeover(t *testing.T) {
	var taken atomic.Bool
	var refused atomic.Int64
	store := takenStore{Store: blob.NewMem(), taken: &taken, refused: &refused}
	e := newEngine(t, Config{Shards: 2, Snapshots: store, Blobs: store})
	defer e.Close()
	taken.Store(true)
	if err := e.snaps.Put("snap/x", []byte("x")); !errors.Is(err, wal.ErrFenced) {
		t.Fatalf("Put: %v", err)
	}
	if err := e.Start(); !errors.Is(err, ErrFenced) {
		t.Fatalf("Start after the takeover: %v, want ErrFenced", err)
	}
	e.Signal("any", "go", nil) // dropped, not queued for a stopped shard
	e.Close()
}

// retireTakenSink appends as usual but refuses to retire once taken over:
// a retire is the first change the storage refuses.
type retireTakenSink struct {
	*wal.MemSink
	taken *atomic.Bool
}

func (s retireTakenSink) Retire(lsn uint64) error {
	if s.taken.Load() {
		return fmt.Errorf("retire: %w", wal.ErrFenced)
	}
	return s.MemSink.Retire(lsn)
}

// A retire refused as taken over stops the engine, even while appends
// still go through: the log is not used again (ADR 0091).
func TestRefusedRetireStopsEngine(t *testing.T) {
	var taken atomic.Bool
	e := newEngine(t, Config{Shards: 2, CompactEvery: 4, Sinks: func(tier Tier, shard int) (wal.Sink, error) {
		if tier != TierMemory {
			return nil, nil
		}
		if shard == 0 {
			return retireTakenSink{&wal.MemSink{}, &taken}, nil
		}
		return &wal.MemSink{}, nil
	}})
	defer e.Close()
	mustPlan(t, e, fiveNodes)
	mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	e.RegisterExecutor([]string{"llm"}, 4, echoExec())
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	idOn := func(shard, from int) (string, int) {
		for i := from; ; i++ {
			id := fmt.Sprintf("run-%d", i)
			if e.shardFor(id) == e.shards[shard] {
				return id, i + 1
			}
		}
	}
	mt := TierMemory
	// The waiting run is on the other shard: it does not pin shard 0's log.
	waiting, next := idOn(1, 0)
	if _, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: waiting}); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() {
		_, err := e.Wait(context.Background(), waiting)
		waited <- err
	}()
	taken.Store(true)
	// Runs that finish on shard 0 grow its log until it is compacted.
	for i := 0; e.Fenced() == nil; i++ {
		if i == 1000 {
			t.Fatal("the engine did not stop although its retires were refused")
		}
		var id string
		id, next = idOn(0, next)
		if _, err := submit(e, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &mt, RunID: id}); err != nil {
			if errors.Is(err, ErrFenced) {
				break
			}
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := e.Wait(ctx, id)
		cancel()
		if err != nil && !errors.Is(err, ErrFenced) {
			t.Fatal(err)
		}
	}
	select {
	case err := <-waited:
		if !errors.Is(err, ErrFenced) {
			t.Fatalf("Wait: %v, want ErrFenced", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Wait was left waiting after a refused retire")
	}
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt}); !errors.Is(err, ErrFenced) {
		t.Fatalf("Submit after a refused retire: %v, want ErrFenced", err)
	}
}
