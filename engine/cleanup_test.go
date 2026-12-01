package engine

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/task"
	"github.com/r-hashi01/kairo/wal"
)

const (
	approveStepPlan = `{"name":"approve","root":{"kind":"seq","nodes":[{"kind":"wait","id":"w","signal":"go"},{"kind":"step","id":"a","action":"llm","input":{"by":"w.payload"}}]}}`
	oneInputPlan    = `{"name":"one-q","root":{"kind":"step","id":"s","action":"llm","input":{"q":"$input.q"}}}`
	holdStepPlan    = `{"name":"approve-hold","root":{"kind":"seq","nodes":[{"kind":"wait","id":"w","signal":"go"},{"kind":"step","id":"a","action":"hold","input":{"by":"w.payload"}}]}}`
)

func compactingConfig(dir string, ttl time.Duration) func() Config {
	return func() Config {
		return Config{Shards: 1, DataDir: dir, NoSync: true, SegmentSize: 1 << 10, CompactEvery: 8,
			EvictAfter: time.Millisecond, IdempotencyTTL: ttl}
	}
}

func registerCleanupPlans(t *testing.T, e *Engine) {
	t.Helper()
	mustPlan(t, e, approveStepPlan)
	mustPlan(t, e, oneInputPlan)
	mustPlan(t, e, holdStepPlan)
}

// retiredStartEngine starts an engine with a waiting run whose start record
// has been retired (ADR 0016): the run lives on in its snapshot and its
// checkpoint record alone. The run has a blob in its group. It returns the
// engine, the run's id, its generation and the blob's key.
func retiredStartEngine(t *testing.T, cfg Config, plan string, setup func(*Engine)) (*Engine, string, runGen, string) {
	t.Helper()
	e := newEngine(t, cfg)
	registerCleanupPlans(t, e)
	e.RegisterExecutor([]string{"llm"}, 4, echoExec())
	if setup != nil {
		setup(e)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	id, err := submit(e, SubmitRequest{Plan: plan, Tenant: "t", Tier: &ft})
	if err != nil {
		t.Fatal(err)
	}
	g, _ := e.runGenOf(id)
	key := runGroup(id, g) + "/sha256:a-blob"
	if err := e.blobs.Put(key, []byte("a blob of the waiting run")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { ri, _ := e.Get(context.Background(), id); return ri.Evicted })
	// Other runs grow the log until compaction has moved the waiting run's
	// checkpoint forward and retired the segment holding its start record.
	retired := func() bool {
		segs := walSegments(t, cfg.DataDir)
		return len(segs) > 0 && !strings.HasSuffix(filepath.Base(segs[0]), ".L00000000000000000001.wal")
	}
	for i := 0; !retired(); i++ {
		if i == 2000 {
			t.Fatalf("the start record was not retired after %d runs: %v", i, walSegments(t, cfg.DataDir))
		}
		rid, err := submit(e, SubmitRequest{Plan: "one-q", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &ft})
		if err != nil {
			t.Fatal(err)
		}
		if ri := wait(t, e, rid); ri.Status != "completed" {
			t.Fatalf("%+v", ri)
		}
	}
	return e, id, g, key
}

func dirStores(t *testing.T, dir string) (snaps, blobs *blob.Dir) {
	t.Helper()
	var err error
	if snaps, err = blob.NewDir(filepath.Join(dir, "snapshots"), true); err != nil {
		t.Fatal(err)
	}
	if blobs, err = blob.NewDir(filepath.Join(dir, "blobs"), true); err != nil {
		t.Fatal(err)
	}
	return snaps, blobs
}

func startOn(t *testing.T, cfg Config) (*Engine, error) {
	t.Helper()
	e := newEngine(t, cfg)
	registerCleanupPlans(t, e)
	e.RegisterExecutor([]string{"llm"}, 4, echoExec())
	return e, e.Start()
}

// A waiting run whose start record was retired lives on in its snapshot.
// If the snapshot is gone or unreadable, and no cleanup record says the run
// is done with, recovery refuses to start and leaves its blobs. With the
// snapshot back, the run recovers (ADR 0090).
func TestLostSnapshotWithoutCleanupRecordRefusesToStart(t *testing.T) {
	for _, damage := range []string{"removed", "unreadable"} {
		t.Run(damage, func(t *testing.T) {
			dir := t.TempDir()
			cfg := compactingConfig(dir, 0)
			e1, id, g, key := retiredStartEngine(t, cfg(), "approve", nil)
			e1.Close()
			snaps, blobs := dirStores(t, dir)
			snap, err := snaps.Get(snapKey(id, g))
			if err != nil {
				t.Fatalf("the waiting run's snapshot: %v", err)
			}
			if damage == "removed" {
				err = snaps.Delete(snapKey(id, g))
			} else {
				err = snaps.Put(snapKey(id, g), []byte("not a snapshot"))
			}
			if err != nil {
				t.Fatal(err)
			}
			e2, err := startOn(t, cfg())
			e2.Close()
			if !errors.Is(err, errRunStateLost) || !strings.Contains(err.Error(), id) {
				t.Fatalf("Start with the snapshot %s: %v, want errRunStateLost naming run %s", damage, err, id)
			}
			if _, err := blobs.Get(key); err != nil {
				t.Fatalf("the run's blob after the refused start: %v", err)
			}
			if err := snaps.Put(snapKey(id, g), snap); err != nil {
				t.Fatal(err)
			}
			e3, err := startOn(t, cfg())
			defer e3.Close()
			if err != nil {
				t.Fatal(err)
			}
			e3.Signal(id, "go", json.RawMessage(`"bob"`))
			if ri := wait(t, e3, id); ri.Status != "completed" || !strings.Contains(string(ri.Output), `"by":"bob"`) {
				t.Fatalf("restored run: %+v", ri)
			}
		})
	}
}

// A run that finished after its start record was retired logs its cleanup
// record before its snapshot goes: the restart goes on, the run stays
// finished and its blobs are gone, with or without markers (ADR 0090).
func TestCleanedUpRunWithRetiredStartRecovers(t *testing.T) {
	for _, ttl := range []time.Duration{0, -1} {
		t.Run(map[bool]string{true: "markers", false: "no markers"}[ttl >= 0], func(t *testing.T) {
			dir := t.TempDir()
			cfg := compactingConfig(dir, ttl)
			e1, id, g, key := retiredStartEngine(t, cfg(), "approve", nil)
			e1.Signal(id, "go", json.RawMessage(`"bob"`))
			if ri := wait(t, e1, id); ri.Status != "completed" {
				t.Fatalf("%+v", ri)
			}
			snaps, blobs := dirStores(t, dir)
			waitFor(t, func() bool { _, err := snaps.Get(snapKey(id, g)); return errors.Is(err, blob.ErrNotFound) })
			e1.Close()
			e2, err := startOn(t, cfg())
			defer e2.Close()
			if err != nil {
				t.Fatal(err)
			}
			if st := e2.Stats(); st.Active != 0 {
				t.Fatalf("recovered %d active runs, want 0", st.Active)
			}
			if _, err := blobs.Get(key); !errors.Is(err, blob.ErrNotFound) {
				t.Fatalf("the finished run's blob: %v, want it deleted", err)
			}
		})
	}
}

// A running run with records after its last checkpoint is no finished run:
// with its snapshot gone, recovery refuses to start (ADR 0090).
func TestLostSnapshotOfRunningRunRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	cfg := compactingConfig(dir, 0)
	started := make(chan struct{}, 1)
	hold := func(e *Engine) {
		e.RegisterExecutor([]string{"hold"}, 1, ExecutorFunc(func(ctx context.Context, _ *task.Task, _ func([]byte)) task.Result {
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return task.Result{Err: ctx.Err().Error()}
		}))
	}
	e1, id, g, key := retiredStartEngine(t, cfg(), "approve-hold", hold)
	e1.Signal(id, "go", json.RawMessage(`"bob"`))
	<-started
	e1.Close()
	snaps, blobs := dirStores(t, dir)
	if err := snaps.Delete(snapKey(id, g)); err != nil {
		t.Fatal(err)
	}
	e2 := newEngine(t, cfg())
	registerCleanupPlans(t, e2)
	hold(e2)
	err := e2.Start()
	e2.Close()
	if !errors.Is(err, errRunStateLost) || !strings.Contains(err.Error(), id) {
		t.Fatalf("Start without the running run's snapshot: %v, want errRunStateLost naming run %s", err, id)
	}
	if _, err := blobs.Get(key); err != nil {
		t.Fatalf("the run's blob after the refused start: %v", err)
	}
}

// A run that finished while the feed has not acknowledged its traces has
// no cleanup record yet: its state is still needed to produce them again.
// Its snapshot lost then, recovery refuses to start rather than skip it
// (ADR 0090, ADR 0034).
func TestLostSnapshotWhileTheFeedWaitsRefusesToStart(t *testing.T) {
	dir := t.TempDir()
	cfg := compactingConfig(dir, 0)
	e1, id, g, key := retiredStartEngine(t, cfg(), "approve", nil)
	e1.Close()
	withFeed := cfg()
	withFeed.Feeds = []string{"dify"}
	e2, err := startOn(t, withFeed)
	if err != nil {
		t.Fatal(err)
	}
	e2.Signal(id, "go", json.RawMessage(`"bob"`))
	if ri := wait(t, e2, id); ri.Status != "completed" {
		t.Fatalf("%+v", ri)
	}
	e2.Close() // the feed acknowledged nothing: no cleanup record
	snaps, blobs := dirStores(t, dir)
	if err := snaps.Delete(snapKey(id, g)); err != nil {
		t.Fatalf("the finished run's snapshot, kept for the feed: %v", err)
	}
	e3, err := startOn(t, withFeed)
	e3.Close()
	if !errors.Is(err, errRunStateLost) || !strings.Contains(err.Error(), id) {
		t.Fatalf("Start: %v, want errRunStateLost naming run %s", err, id)
	}
	if _, err := blobs.Get(key); err != nil {
		t.Fatalf("the run's blob after the refused start: %v", err)
	}
}

// encodeOldCheckpoint writes a checkpoint record as versions before ADR
// 0090 did: kind 3 for a legacy run, kind 7 with its generation.
func encodeOldCheckpoint(m *startMeta, snapLSN uint64) []byte {
	kind := recCheckpoint
	if !m.Gen.legacy() {
		kind = recCheckpointV2
	}
	b := []byte{kind}
	b = appendStr(b, m.RunID)
	b = appendStr(b, m.Plan)
	b = appendStr(b, m.PlanHash)
	b = appendStr(b, m.Tenant)
	b = append(b, tierByte(m))
	b = appendMeta(b, m)
	b = binary.AppendUvarint(b, snapLSN)
	if kind == recCheckpointV2 {
		b = append(b, m.Gen[:]...)
	}
	return b
}

// A run whose last checkpoint record predates cleanup records, with no
// start record and no snapshot, cannot be told cleaned up from lost: it is
// not restored and recovery goes on, as before, but its blobs are kept. An
// unreadable snapshot is damage whatever wrote the log: recovery refuses
// (ADR 0090, decision 3).
func TestPreCleanupCheckpointWithoutSnapshot(t *testing.T) {
	for _, g := range []runGen{{}, {7}} {
		for _, unreadable := range []bool{false, true} {
			t.Run(fmt.Sprintf("gen=%s/unreadable=%v", g, unreadable), func(t *testing.T) {
				st := newSharedStorage()
				e := newEngine(t, st.config())
				defer e.Close()
				p := mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
				m := &startMeta{RunID: "old", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierFile, Gen: g}
				if err := st.sink("file-0").Append(wal.Frame(nil, encodeOldCheckpoint(m, 1))); err != nil {
					t.Fatal(err)
				}
				key := runGroup("old", g) + "/b"
				if err := st.blobs.Put(key, []byte("kept")); err != nil {
					t.Fatal(err)
				}
				if unreadable {
					if err := st.snaps.Put(snapKey("old", g), []byte("not a snapshot")); err != nil {
						t.Fatal(err)
					}
				}
				err := e.Start()
				if unreadable {
					if !errors.Is(err, errRunStateLost) {
						t.Fatalf("Start with an unreadable snapshot: %v, want errRunStateLost", err)
					}
				} else if err != nil {
					t.Fatalf("Start: %v", err)
				} else if st := e.Stats(); st.Active != 0 {
					t.Fatalf("restored %d runs, want none", st.Active)
				}
				if _, err := st.blobs.Get(key); err != nil {
					t.Fatalf("the run's blob: %v, want it kept", err)
				}
			})
		}
	}
}

// Two finished generations of an id, in two tiers, neither with a cleanup
// record (from before ADR 0090, or a crash before it was logged): both are
// cleaned up, one after the other, and the engine starts.
func TestTwoFinishedGenerationsWithoutCleanupRecords(t *testing.T) {
	st := newSharedStorage()
	e := newEngine(t, st.config())
	defer e.Close()
	p := mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	at := time.Now().UnixMilli()
	gens := map[Tier]runGen{TierFile: {}, TierReplicated: {7}}
	for tier, g := range gens {
		m := &startMeta{RunID: "twice", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: tier, Gen: g}
		var b []byte
		b = wal.Frame(b, encodeStart(nil, m))
		b = wal.Frame(b, encodeEvent(nil, "twice", &core.Event{Kind: core.EvStart, At: at, Data: json.RawMessage(`{}`)}))
		b = wal.Frame(b, encodeEvent(nil, "twice", &core.Event{Kind: core.EvSignal, At: at, Name: "go"}))
		if err := st.sink(fmt.Sprintf("%s-0", tier)).Append(b); err != nil {
			t.Fatal(err)
		}
		if err := st.snaps.Put(snapKey("twice", g), []byte("left behind")); err != nil {
			t.Fatal(err)
		}
		if err := st.blobs.Put(runGroup("twice", g)+"/b", []byte("left behind")); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	for _, g := range gens {
		waitFor(t, func() bool {
			_, snapErr := st.snaps.Get(snapKey("twice", g))
			_, blobErr := st.blobs.Get(runGroup("twice", g) + "/b")
			return errors.Is(snapErr, blob.ErrNotFound) && errors.Is(blobErr, blob.ErrNotFound)
		})
	}
	// Each generation logged its cleanup record before its deletion.
	for tier, g := range gens {
		found := false
		err := st.sink(fmt.Sprintf("%s-0", tier)).ReadAll(func(_ uint64, rec []byte) error {
			if r, err := decodeRecord(rec); err == nil && r.kind == recCleanup && r.runID == "twice" && r.gen == g {
				found = true
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			t.Fatalf("%s: no cleanup record for generation %s", tier, g)
		}
	}
}

// cleanupGate holds the first append that carries a cleanup record (of run
// id, or of any run if id is empty) until release.
type cleanupGate struct {
	*wal.MemSink
	id      string
	once    *sync.Once
	entered chan struct{}
	release chan struct{}
}

func newCleanupGate(s *wal.MemSink, id string) cleanupGate {
	return cleanupGate{s, id, &sync.Once{}, make(chan struct{}), make(chan struct{})}
}

func (s cleanupGate) Append(b []byte) error {
	var batch wal.MemSink
	if err := batch.Append(b); err != nil {
		return err
	}
	has := false
	if err := batch.ReadAll(func(_ uint64, rec []byte) error {
		if r, err := decodeRecord(rec); err == nil && r.kind == recCleanup && (s.id == "" || r.runID == s.id) {
			has = true
		}
		return nil
	}); err != nil {
		return err
	}
	if has {
		s.once.Do(func() {
			close(s.entered)
			<-s.release
		})
	}
	return s.MemSink.Append(b)
}

// Waiters are woken with the inlined output of a finished run before its
// cleanup record is durable: only the deletion waits for that record
// (ADR 0090).
func TestFinishedRunIsAnsweredBeforeItsCleanupRecord(t *testing.T) {
	gate := newCleanupGate(&wal.MemSink{}, "")
	snaps, blobs := blob.NewMem(), blob.NewMem()
	e := newEngine(t, Config{Shards: 1, BlobThreshold: 32, Snapshots: snaps, Blobs: blobs,
		Sinks: func(tier Tier, _ int) (wal.Sink, error) {
			if tier != TierFile {
				return nil, nil
			}
			return gate, nil
		}})
	released := false
	defer func() {
		if !released {
			close(gate.release)
		}
		e.Close()
	}()
	mustPlan(t, e, oneStep)
	e.RegisterExecutor([]string{"llm"}, 1, keptBigExec())
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	tier := TierFile
	id, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &tier})
	if err != nil {
		t.Fatal(err)
	}
	// The deadline only keeps a regression from hanging the test, as
	// waitFor's does.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ri, err := e.Wait(ctx, id)
	if err != nil {
		t.Fatalf("Wait while its cleanup record is not durable: %v", err)
	}
	if strings.Contains(string(ri.Output), `"$blob"`) || !strings.Contains(string(ri.Output), strings.Repeat("x", 300)) {
		t.Fatalf("output %s, want it inlined", ri.Output)
	}
	<-gate.entered // its cleanup record is logged, not yet durable
	if blobs.Len() == 0 {
		t.Fatal("blobs deleted before the cleanup record is durable")
	}
	released = true
	close(gate.release)
	waitFor(t, func() bool { return blobs.Len() == 0 })
}

// The generation waiting behind another for its cleanup keeps its records
// while it waits (ADR 0016), and a new run with the id starts only once
// both generations are gone.
func TestQueuedGenerationKeepsRecordsAndHoldsNewRuns(t *testing.T) {
	st := newSharedStorage()
	cfg := st.config()
	cfg.CompactEvery = 2
	cfg.IdempotencyTTL = -1 // no markers: the id may be submitted again at once
	gates := map[Tier]cleanupGate{TierFile: newCleanupGate(st.sink("file-0"), "twice"), TierReplicated: newCleanupGate(st.sink("replicated-0"), "twice")}
	cfg.Sinks = func(tier Tier, shard int) (wal.Sink, error) {
		if g, ok := gates[tier]; ok && shard == 0 {
			return g, nil
		}
		return nil, nil
	}
	e := newEngine(t, cfg)
	released := map[Tier]bool{}
	defer func() {
		for tier, g := range gates {
			if !released[tier] {
				close(g.release)
			}
		}
		e.Close()
	}()
	release := func(tier Tier) {
		released[tier] = true
		close(gates[tier].release)
	}
	p := mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	mustPlan(t, e, oneStep)
	e.RegisterExecutor([]string{"llm"}, 4, echoExec())
	at := time.Now().UnixMilli()
	finished := func(id string, tier Tier, g runGen) []byte {
		m := &startMeta{RunID: id, Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: tier, Gen: g}
		b := wal.Frame(nil, encodeStart(nil, m))
		b = wal.Frame(b, encodeEvent(nil, id, &core.Event{Kind: core.EvStart, At: at, Data: json.RawMessage(`{}`)}))
		return wal.Frame(b, encodeEvent(nil, id, &core.Event{Kind: core.EvSignal, At: at, Name: "go"}))
	}
	// Records that may retire come first: a run cleaned up already.
	for tier := range gates {
		if err := st.sink(fmt.Sprintf("%s-0", tier)).Append(wal.Frame(finished("early", tier, runGen{9}), encodeCleanup(nil, "early", runGen{9}))); err != nil {
			t.Fatal(err)
		}
	}
	gens := map[Tier]runGen{TierFile: {}, TierReplicated: {7}}
	for tier, g := range gens {
		if err := st.sink(fmt.Sprintf("%s-0", tier)).Append(finished("twice", tier, g)); err != nil {
			t.Fatal(err)
		}
		if err := st.snaps.Put(snapKey("twice", g), []byte("left behind")); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	var head, queued Tier
	select {
	case <-gates[TierFile].entered:
		head, queued = TierFile, TierReplicated
	case <-gates[TierReplicated].entered:
		head, queued = TierReplicated, TierFile
	}
	hasStart := func(tier Tier, id string) bool {
		found := false
		if err := st.sink(fmt.Sprintf("%s-0", tier)).ReadAll(func(_ uint64, rec []byte) error {
			if r, err := decodeRecord(rec); err == nil && r.meta != nil && r.meta.RunID == id {
				found = true
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return found
	}
	// Grow the queued generation's log until its compaction retires the
	// records before that generation's own.
	for i := 0; hasStart(queued, "early"); i++ {
		if i == 50 {
			t.Fatal("the queued generation's log never retired anything")
		}
		id, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &queued})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.Wait(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	if !hasStart(queued, "twice") {
		t.Fatal("the queued generation's records retired while it waits for its cleanup")
	}
	runs := func() int { st := e.Stats(); return st.InMemory + st.Evicted }
	if n := runs(); n != 0 {
		t.Fatalf("%d runs before the resubmission", n)
	}
	submitted := make(chan error, 1)
	go func() {
		_, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &head, RunID: "twice"})
		submitted <- err
	}()
	waitFor(t, func() bool { return e.Stats().Active == 1 }) // admitted, waiting for the cleanups
	release(head)
	<-gates[queued].entered // the queued generation's cleanup started after the head's
	if _, err := st.snaps.Get(snapKey("twice", gens[head])); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("the head's snapshot: %v, want it deleted", err)
	}
	if runs() != 0 {
		t.Fatal("the new run started before the queued generation was cleaned up")
	}
	release(queued)
	if err := <-submitted; err != nil {
		t.Fatalf("Submit: %v", err)
	}
	for _, g := range gens {
		if _, err := st.snaps.Get(snapKey("twice", g)); !errors.Is(err, blob.ErrNotFound) {
			t.Fatalf("generation %s's snapshot: %v, want it deleted before the new run", g, err)
		}
	}
}
