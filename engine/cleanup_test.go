package engine

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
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
