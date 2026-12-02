package engine

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/wal"
)

// Issue 159: once a run's end is durable and its output can be read, Wait
// answers, with its output inlined, whatever its cleanup still waits for
// (the marker, the kept output, the feed). Its blobs stay until that
// cleanup goes, and Get answers the same output meanwhile.

// waitInlined waits for run id with a deadline that only keeps a
// regression from hanging the test, and checks that the output came
// inlined, as keptBigExec made it.
func waitInlined(t *testing.T, e *Engine, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ri, err := e.Wait(ctx, id)
	if err != nil {
		t.Fatalf("Wait while its cleanup waits: %v", err)
	}
	inlined := func(out string) bool {
		return !strings.Contains(out, `"$blob"`) && strings.Contains(out, strings.Repeat("x", 300))
	}
	if !inlined(string(ri.Output)) {
		t.Fatalf("Wait's output %s, want it inlined", ri.Output)
	}
	got, err := e.Get(context.Background(), id)
	if err != nil || !inlined(string(got.Output)) {
		t.Fatalf("Get after Wait: %s %v, want the inlined output", got.Output, err)
	}
}

// The done log failed for good: the marker is never durable, and the
// cleanup never starts.
func TestWaitDoesNotWaitForTheMarker(t *testing.T) {
	blobs := blob.NewMem()
	e := newEngine(t, Config{Shards: 1, BlobThreshold: 32, Snapshots: blob.NewMem(), Blobs: blobs,
		Sinks: func(tier Tier, _ int) (wal.Sink, error) {
			if tier != TierFile {
				return nil, nil
			}
			return &wal.MemSink{}, nil
		},
		DoneLogs: func(int) (wal.Sink, error) { return failingSink{&wal.MemSink{}}, nil }})
	defer e.Close()
	mustPlan(t, e, oneStep)
	e.RegisterExecutor([]string{"llm"}, 1, keptBigExec())
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	id, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &ft})
	if err != nil {
		t.Fatal(err)
	}
	waitInlined(t, e, id)
	if blobs.Len() == 0 {
		t.Fatal("the run's blobs were deleted before its marker was durable")
	}
}

// The feed has not acknowledged the run's traces: the cleanup waits for
// it, Wait does not.
func TestWaitDoesNotWaitForTheFeed(t *testing.T) {
	blobs := blob.NewMem()
	e := newEngine(t, Config{Shards: 1, DataDir: t.TempDir(), NoSync: true, BlobThreshold: 32, Blobs: blobs, Feeds: []string{"dify"}})
	defer e.Close()
	mustPlan(t, e, oneStep)
	e.RegisterExecutor([]string{"llm"}, 1, keptBigExec())
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	f, err := e.Subscribe("dify")
	if err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	id, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &ft})
	if err != nil {
		t.Fatal(err)
	}
	waitInlined(t, e, id)
	if blobs.Len() == 0 {
		t.Fatal("the run's blobs were deleted before the feed acknowledged its traces")
	}
	got := readUntil(t, f, isRunEnd)
	if err := f.Ack(got[len(got)-1].Cursor); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return blobs.Len() == 0 }) // the cleanup goes once acknowledged
}

// keptGate holds the store of a kept output until release.
type keptGate struct {
	*blob.Mem
	once    *sync.Once
	entered chan struct{}
	release chan struct{}
}

func (s keptGate) Put(key string, data []byte) error {
	if strings.HasPrefix(key, "kept/") {
		s.once.Do(func() {
			close(s.entered)
			<-s.release
		})
	}
	return s.Mem.Put(key, data)
}

// The run's output is being kept (ADR 0050): the cleanup waits for it,
// Wait does not.
func TestWaitDoesNotWaitForTheKeptOutput(t *testing.T) {
	blobs := keptGate{blob.NewMem(), &sync.Once{}, make(chan struct{}), make(chan struct{})}
	e := newEngine(t, Config{Shards: 1, DataDir: t.TempDir(), NoSync: true, BlobThreshold: 32, Blobs: blobs})
	released := false
	defer func() {
		if !released {
			close(blobs.release)
		}
		e.Close()
	}()
	mustPlan(t, e, oneStep)
	e.RegisterExecutor([]string{"llm"}, 1, keptBigExec())
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	id, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &ft, KeepOutput: true})
	if err != nil {
		t.Fatal(err)
	}
	<-blobs.entered // its output is being kept
	waitInlined(t, e, id)
	released = true
	close(blobs.release)
	// The cleanup goes once kept: only the kept output stays.
	waitFor(t, func() bool { return blobs.Len() == 1 })
}

// A run of the file tier whose output cannot be inlined: its waiters get
// the reference (issue #96), and its cleanup does not start, so the blobs
// it refers to stay. Its other conditions (here none: no done log) are
// met, so only the failed inlining keeps them.
func TestFileRunWhoseInliningFailsKeepsItsBlobs(t *testing.T) {
	mem := blob.NewMem()
	group := blob.RunGroup("bad") + "#"
	sink := &wal.MemSink{}
	e := newEngine(t, Config{Shards: 1, BlobThreshold: 64, Snapshots: blob.NewMem(), Blobs: failingBlobs{Store: mem, group: group},
		Sinks: func(tier Tier, _ int) (wal.Sink, error) {
			if tier != TierFile {
				return nil, nil
			}
			return sink, nil
		}})
	mustPlan(t, e, oneStep)
	e.RegisterExecutor([]string{"llm"}, 1, keptBigExec())
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	if _, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &ft, RunID: "bad"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ri, err := e.Wait(ctx, "bad")
	if err != nil || !strings.Contains(string(ri.Output), `"$blob"`) {
		t.Fatalf("Wait: %s %v, want the reference", ri.Output, err)
	}
	e.Close() // what was started has run
	if mem.Len() == 0 {
		t.Fatal("the blobs its waiters refer to were deleted")
	}
	cleanups := 0
	if err := sink.ReadAll(func(_ uint64, rec []byte) error {
		if r, err := decodeRecord(rec); err == nil && r.kind == recCleanup {
			cleanups++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if cleanups != 0 {
		t.Fatalf("%d cleanup records, want none", cleanups)
	}
}
