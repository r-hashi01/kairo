package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/ir"
	"github.com/r-hashi01/kairo/seal"
	"github.com/r-hashi01/kairo/wal"
)

// ADR 0094: a run whose state cannot be restored stops Start until an
// operator names it to abandon; it then answers as failed, for that reason,
// across restarts, without touching another generation of its id, and the
// feed gets a notice until it acknowledges it.

const gatePlan = `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`

// abandonEngine starts an engine on st with the gate plan, naming abandon.
func abandonEngine(t *testing.T, st *sharedStorage, feeds []string, abandon ...AbandonRun) (*Engine, error) {
	t.Helper()
	c := st.config()
	c.Feeds, c.Abandon = feeds, abandon
	e := newEngine(t, c)
	mustPlan(t, e, gatePlan)
	if err := e.Start(); err != nil {
		e.Close()
		return nil, err
	}
	return e, nil
}

// plantLost writes, to tier's log, a run of the gate plan whose start
// record is retired and whose snapshot is gone: its state is lost.
func plantLost(t *testing.T, st *sharedStorage, id, parent string, tier Tier, g runGen) {
	t.Helper()
	plantLostIn(t, st, 0, id, parent, tier, g)
}

func plantLostIn(t *testing.T, st *sharedStorage, shard int, id, parent string, tier Tier, g runGen) {
	t.Helper()
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: id, Parent: parent, Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: tier, Gen: g}
	if err := st.sink(fmt.Sprintf("%s-%d", tier, shard)).Append(wal.Frame(nil, encodeCheckpoint(nil, m, 1))); err != nil {
		t.Fatal(err)
	}
	if err := st.blobs.Put(runGroup(id, g)+"/b", []byte("kept")); err != nil {
		t.Fatal(err)
	}
}

// plantWaiting writes, to tier's log, a run of the gate plan that started
// and waits for its signal.
func plantWaiting(t *testing.T, st *sharedStorage, id string, tier Tier, g runGen) {
	t.Helper()
	plantWaitingIn(t, st, 0, id, tier, g)
}

func plantWaitingIn(t *testing.T, st *sharedStorage, shard int, id string, tier Tier, g runGen) {
	t.Helper()
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: id, Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: tier, Gen: g}
	b := wal.Frame(nil, encodeStart(nil, m))
	b = wal.Frame(b, encodeEvent(nil, id, &core.Event{Kind: core.EvStart, At: 1, Data: json.RawMessage(`{}`)}))
	if err := st.sink(fmt.Sprintf("%s-%d", tier, shard)).Append(b); err != nil {
		t.Fatal(err)
	}
}

func planOf(t *testing.T, def string) *ir.Plan {
	t.Helper()
	e := newEngine(t, Config{Shards: 1})
	defer e.Close()
	return mustPlan(t, e, def)
}

// abandonRecords counts the abandonment records of id in a log.
func abandonRecords(t *testing.T, l wal.Sink, id string) int {
	t.Helper()
	n := 0
	if err := l.ReadAll(func(_ uint64, rec []byte) error {
		if r, err := decodeRecord(rec); err == nil && r.kind == recAbandon && r.runID == id {
			n++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func checkAbandoned(t *testing.T, e *Engine, id string) {
	t.Helper()
	ri, err := e.Get(context.Background(), id)
	if err != nil || ri.Status != "failed" || ri.ErrorCode != ErrorCodeRunAbandoned || !ri.Trimmed || ri.Output != nil {
		t.Fatalf("Get %s: %+v %v, want failed with %s and no output", id, ri, err, ErrorCodeRunAbandoned)
	}
	if wr, err := e.Wait(context.Background(), id); err != nil || wr.ErrorCode != ErrorCodeRunAbandoned {
		t.Fatalf("Wait %s: %+v %v", id, wr, err)
	}
	ft := TierFile
	r, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &ft, RunID: id})
	if err != nil || !r.Existing || r.ErrorCode != ErrorCodeRunAbandoned {
		t.Fatalf("Submit %s again: %+v %v, want the existing run with %s", id, r, err, ErrorCodeRunAbandoned)
	}
}

func TestAbandonedRunAnswersFailedAcrossRestarts(t *testing.T) {
	st := newSharedStorage()
	e1, err := abandonEngine(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e1, SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "ok"}); err != nil {
		t.Fatal(err)
	}
	e1.Close()
	g := runGen{1}
	plantLost(t, st, "x", "", TierFile, g)
	name := AbandonRun{RunID: "x", Tier: TierFile, Generation: g.String()}

	// Not named: Start stops, naming the run as Config.Abandon takes it.
	if _, err := abandonEngine(t, st, nil); !errors.Is(err, errRunStateLost) || !strings.Contains(err.Error(), name.String()) {
		t.Fatalf("Start: %v, want errRunStateLost naming %s", err, name)
	}
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 0 {
		t.Fatalf("%d abandonment records before it was named", n)
	}

	e2, err := abandonEngine(t, st, nil, name)
	if err != nil {
		t.Fatalf("Start naming %s: %v", name, err)
	}
	checkAbandoned(t, e2, "x")
	e2.Signal("ok", "go", json.RawMessage(`1`))
	if ri := wait(t, e2, "ok"); ri.Status != "completed" || ri.ErrorCode != "" {
		t.Fatalf("the other run: %+v", ri)
	}
	e2.Close()
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 1 {
		t.Fatalf("%d abandonment records, want 1", n)
	}
	if _, err := st.blobs.Get(runGroup("x", g) + "/b"); err != nil {
		t.Fatalf("the abandoned run's blob: %v, want it kept", err)
	}

	// Restarted without the name, and with it still there: the same answer,
	// and no second record.
	for _, names := range [][]AbandonRun{nil, {name}} {
		e, err := abandonEngine(t, st, nil, names...)
		if err != nil {
			t.Fatalf("Start after the abandonment (named: %v): %v", names, err)
		}
		checkAbandoned(t, e, "x")
		e.Close()
	}
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 1 {
		t.Fatalf("%d abandonment records after restarts, want 1", n)
	}
}

// A named run that recovery restores is not abandoned: Start stops, and
// nothing is logged.
func TestAbandonOnlyARunThatStopsStart(t *testing.T) {
	st := newSharedStorage()
	e1, err := abandonEngine(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e1, SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "ok"}); err != nil {
		t.Fatal(err)
	}
	g, ok := e1.runGenOf("ok")
	if !ok {
		t.Fatal("no generation")
	}
	e1.Close()
	name := AbandonRun{RunID: "ok", Tier: TierFile, Generation: g.String()}
	if _, err := abandonEngine(t, st, nil, name); !errors.Is(err, errAbandonNotStuck) {
		t.Fatalf("Start naming a run it restores: %v, want errAbandonNotStuck", err)
	}
	if n := abandonRecords(t, st.sink("file-0"), "ok"); n != 0 {
		t.Fatalf("%d abandonment records", n)
	}
	e2, err := abandonEngine(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	e2.Signal("ok", "go", json.RawMessage(`1`))
	if ri := wait(t, e2, "ok"); ri.Status != "completed" {
		t.Fatalf("%+v", ri)
	}
}

// A name no run in the logs has is logged, and Start goes on; a name of the
// wrong tier or generation does not abandon the run that stops Start.
func TestAbandonNameThatMisses(t *testing.T) {
	st := newSharedStorage()
	g := runGen{1}
	plantLost(t, st, "x", "", TierFile, g)
	for _, miss := range []AbandonRun{
		{RunID: "x", Tier: TierReplicated, Generation: g.String()},
		{RunID: "x", Tier: TierFile, Generation: runGen{2}.String()},
	} {
		if _, err := abandonEngine(t, st, nil, miss); !errors.Is(err, errRunStateLost) {
			t.Fatalf("Start naming %s: %v, want errRunStateLost", miss, err)
		}
	}
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 0 {
		t.Fatalf("%d abandonment records", n)
	}
	e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "y", Tier: TierFile, Generation: "legacy"},
		AbandonRun{RunID: "x", Tier: TierFile, Generation: g.String()})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	e.Close()
}

// Two unfinished generations of an id stop Start. The operator abandons
// the one not to save; the other is recovered and answers for the id, then
// and after a restart (ADR 0094, decisions 2 and 4).
func TestAbandoningAGenerationLeavesTheOther(t *testing.T) {
	st := newSharedStorage()
	keep, drop := runGen{1}, runGen{2}
	plantWaiting(t, st, "x", TierReplicated, keep)
	plantWaiting(t, st, "x", TierFile, drop)
	if _, err := abandonEngine(t, st, nil); !errors.Is(err, errGenerationAmbiguous) {
		t.Fatalf("Start: %v, want errGenerationAmbiguous", err)
	}
	e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: drop.String()})
	if err != nil {
		t.Fatal(err)
	}
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "running" || len(ri.Waits) != 1 || ri.ErrorCode != "" || ri.Generation != keep.String() {
		t.Fatalf("Get: %+v %v, want the kept generation waiting", ri, err)
	}
	e.Signal("x", "go", json.RawMessage(`1`))
	if ri := wait(t, e, "x"); ri.Status != "completed" || ri.ErrorCode != "" {
		t.Fatalf("the kept generation: %+v", ri)
	}
	waitFor(t, func() bool { en, ok := e.marker("x"); return ok && en.run == keep })
	e.Close()
	e, err = abandonEngine(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "completed" || ri.ErrorCode != "" {
		t.Fatalf("after a restart: %+v %v, want the kept generation's result", ri, err)
	}
	if r, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "x"}); err != nil || !r.Existing || r.ErrorCode != "" {
		t.Fatalf("Submit again: %+v %v", r, err)
	}
}

// A snapshot put back (older than the log's checkpoint) stops Start too,
// and its run may be abandoned; the snapshot is kept.
func TestAbandonARunWhoseSnapshotWasPutBack(t *testing.T) {
	st := newSharedStorage()
	p := planOf(t, gatePlan)
	g := runGen{1}
	m := &startMeta{RunID: "x", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierFile, Gen: g}
	if err := st.sink("file-0").Append(wal.Frame(nil, encodeCheckpoint(nil, m, 5))); err != nil {
		t.Fatal(err)
	}
	old := encodeSnapshot(1, core.NewState("x"))
	if err := st.snaps.Put(snapKey("x", g), old); err != nil {
		t.Fatal(err)
	}
	if _, err := abandonEngine(t, st, nil); !errors.Is(err, seal.ErrTampered) {
		t.Fatalf("Start: %v, want seal.ErrTampered", err)
	}
	e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: g.String()})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	checkAbandoned(t, e, "x")
	if b, err := st.snaps.Get(snapKey("x", g)); err != nil || string(b) != string(old) {
		t.Fatalf("the snapshot: %v, want it kept", err)
	}
}

// plantFinished writes, to tier's log, a run of the gate plan that
// finished just now, without a marker.
func plantFinished(t *testing.T, st *sharedStorage, id string, tier Tier, g runGen) {
	t.Helper()
	plantFinishedAt(t, st, id, tier, g, time.Now())
}

func plantFinishedAt(t *testing.T, st *sharedStorage, id string, tier Tier, g runGen, at time.Time) {
	t.Helper()
	plantWaiting(t, st, id, tier, g)
	b := wal.Frame(nil, encodeEvent(nil, id, &core.Event{Kind: core.EvSignal, At: at.UnixMilli(), Name: "go", Data: json.RawMessage(`1`)}))
	if err := st.sink(fmt.Sprintf("%s-0", tier)).Append(b); err != nil {
		t.Fatal(err)
	}
}

// The current generation abandoned, an earlier finished one without a
// marker is left as it is: it does not take the id's answer (decision 4).
func TestAbandoningTheCurrentGenerationLeavesEarlierOnes(t *testing.T) {
	st := newSharedStorage()
	earlier, current := runGen{1}, runGen{2}
	plantFinished(t, st, "x", TierReplicated, earlier)
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: "x", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierFile, Gen: current}
	if err := st.sink("file-0").Append(wal.Frame(nil, encodeCheckpoint(nil, m, 5))); err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(snapKey("x", current), encodeSnapshot(1, core.NewState("x"))); err != nil {
		t.Fatal(err)
	}
	if _, err := abandonEngine(t, st, nil); !errors.Is(err, seal.ErrTampered) {
		t.Fatalf("Start: %v, want seal.ErrTampered", err)
	}
	for range 2 { // and again after a restart
		e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: current.String()})
		if err != nil {
			t.Fatal(err)
		}
		checkAbandoned(t, e, "x")
		if en, ok := e.marker("x"); !ok || en.run != current || !en.abandoned {
			t.Fatalf("the marker: %+v %v, want the abandoned generation's", en, ok)
		}
		e.Close()
	}
}

// Several finished generations without a marker stop Start: which answers
// cannot be told. The operator abandons all but the one to answer.
func TestAbandonOneOfSeveralUnmarkedFinishedGenerations(t *testing.T) {
	st := newSharedStorage()
	keep, drop := runGen{1}, runGen{2}
	plantFinished(t, st, "x", TierReplicated, keep)
	plantFinished(t, st, "x", TierFile, drop)
	name := AbandonRun{RunID: "x", Tier: TierFile, Generation: drop.String()}
	if _, err := abandonEngine(t, st, nil); !errors.Is(err, errGenerationAmbiguous) || !strings.Contains(err.Error(), name.String()) {
		t.Fatalf("Start: %v, want errGenerationAmbiguous naming %s", err, name)
	}
	e, err := abandonEngine(t, st, nil, name)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "completed" || ri.ErrorCode != "" {
		t.Fatalf("Get: %+v %v, want the kept generation's result", ri, err)
	}
	if en, ok := e.marker("x"); !ok || en.run != keep || en.abandoned {
		t.Fatalf("the marker: %+v %v", en, ok)
	}
}

// Every name is checked before any abandonment is logged: a Start that
// stops on a wrong name leaves the logs as they were.
func TestAbandonChecksEveryNameFirst(t *testing.T) {
	st := newSharedStorage()
	plantLost(t, st, "a", "", TierFile, runGen{1})
	plantWaiting(t, st, "b", TierFile, runGen{2})
	_, err := abandonEngine(t, st, nil, AbandonRun{RunID: "a", Tier: TierFile, Generation: runGen{1}.String()},
		AbandonRun{RunID: "b", Tier: TierFile, Generation: runGen{2}.String()})
	if !errors.Is(err, errAbandonNotStuck) {
		t.Fatalf("Start: %v, want errAbandonNotStuck", err)
	}
	if n := abandonRecords(t, st.sink("file-0"), "a"); n != 0 {
		t.Fatalf("%d abandonment records of a after the refused start", n)
	}
}

// Every shard's names are checked before any shard logs an abandonment.
func TestAbandonChecksEveryShardFirst(t *testing.T) {
	st := newSharedStorage()
	probe := newEngine(t, Config{Shards: 2})
	ids := map[int]string{}
	for i := 0; len(ids) < 2; i++ {
		id := fmt.Sprintf("r%d", i)
		if _, ok := ids[probe.shardFor(id).id]; !ok {
			ids[probe.shardFor(id).id] = id
		}
	}
	probe.Close()
	lost, ok := ids[0], ids[1]
	plantLostIn(t, st, 0, lost, "", TierFile, runGen{1})
	plantWaitingIn(t, st, 1, ok, TierFile, runGen{2})
	c := st.config()
	c.Shards = 2
	c.Abandon = []AbandonRun{{RunID: lost, Tier: TierFile, Generation: runGen{1}.String()}, {RunID: ok, Tier: TierFile, Generation: runGen{2}.String()}}
	e := newEngine(t, c)
	mustPlan(t, e, gatePlan)
	err := e.Start()
	e.Close()
	if !errors.Is(err, errAbandonNotStuck) {
		t.Fatalf("Start: %v, want errAbandonNotStuck", err)
	}
	if n := abandonRecords(t, st.sink("file-0"), lost); n != 0 {
		t.Fatalf("%d abandonment records in shard 0 after shard 1 refused its name", n)
	}
}

// Finished generations whose markers would have expired do not stop
// Start: neither may be abandoned.
func TestAbandonNotExpiredFinishedGenerations(t *testing.T) {
	st := newSharedStorage()
	old := time.Now().Add(-48 * time.Hour)
	plantFinishedAt(t, st, "x", TierReplicated, runGen{1}, old)
	plantFinishedAt(t, st, "x", TierFile, runGen{2}, old)
	e, err := abandonEngine(t, st, nil)
	if err != nil {
		t.Fatalf("Start without a name: %v", err)
	}
	e.Close()
	if _, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: runGen{2}.String()}); !errors.Is(err, errAbandonNotStuck) {
		t.Fatalf("Start naming one: %v, want errAbandonNotStuck", err)
	}
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 0 {
		t.Fatalf("%d abandonment records", n)
	}
}

// Once its preservation record is durable (and nothing else needs them),
// an abandoned run's records are retired like any other's: the record says
// which data is kept, and the data stays (ADR 0095). It holds back no other
// run of its id: once its answer expired, the id starts a new run, which
// answers after a restart.
func TestAbandonedRecordsRetireOncePreserved(t *testing.T) {
	st := newSharedStorage()
	plantLost(t, st, "x", "", TierFile, runGen{1})
	name := AbandonRun{RunID: "x", Tier: TierFile, Generation: runGen{1}.String()}
	start := func(abandon ...AbandonRun) *Engine {
		c := st.config()
		c.CompactEvery, c.Abandon = 8, abandon
		e := newEngine(t, c)
		mustPlan(t, e, gatePlan)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := start(name)
	ft := TierFile
	run := func(id string) {
		t.Helper()
		if _, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &ft, RunID: id}); err != nil {
			t.Fatal(err)
		}
		e.Signal(id, "go", json.RawMessage(`1`))
		if ri := wait(t, e, id); ri.Status != "completed" {
			t.Fatalf("%s: %+v", id, ri)
		}
	}
	for i := 0; recordsOf(t, st.sink("file-0"), "x") > 0; i++ {
		if i == 500 {
			t.Fatal("the abandoned run's records were not retired")
		}
		run(fmt.Sprintf("o%d", i))
	}
	data, err := st.snaps.Get(preservedKey(name))
	if err != nil {
		t.Fatalf("its preservation record: %v", err)
	}
	var p preservation
	if err := json.Unmarshal(data, &p); err != nil || p.RunID != "x" || p.Generation != name.Generation || !p.Provable || p.Blobs != runGroup("x", runGen{1}) {
		t.Fatalf("its preservation record: %s %v", data, err)
	}
	if _, err := st.blobs.Get(runGroup("x", runGen{1}) + "/b"); err != nil {
		t.Fatalf("its blob: %v, want it kept", err)
	}
	checkAbandoned(t, e, "x") // its marker answers, records or not
	e.Close()

	st.skew.Store(int64(25 * time.Hour)) // past its answer's TTL
	e = start()
	r, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &ft, RunID: "x"})
	if err != nil || r.Existing {
		t.Fatalf("the id after its TTL: %+v %v", r, err)
	}
	e.Signal("x", "go", json.RawMessage(`1`))
	later := wait(t, e, "x")
	if later.Status != "completed" || later.ErrorCode != "" {
		t.Fatalf("the later run: %+v", later)
	}
	waitFor(t, func() bool { en, ok := e.marker("x"); return ok && en.run == later.gen })
	e.Close()
	e = start()
	defer e.Close()
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "completed" || ri.ErrorCode != "" || ri.Generation != later.Generation {
		t.Fatalf("after a restart: %+v %v, want the later run", ri, err)
	}
}

// Where generations cannot be told apart, a name that leaves one that
// still stops Start is refused, before anything is logged; naming the one
// not to save recovers the other.
func TestAbandonRefusesANameThatSavesTheWrongGeneration(t *testing.T) {
	st := newSharedStorage()
	lost, fin := runGen{2}, runGen{1}
	plantLost(t, st, "x", "", TierFile, lost)
	plantFinished(t, st, "x", TierReplicated, fin)
	if _, err := abandonEngine(t, st, nil); !errors.Is(err, errGenerationAmbiguous) {
		t.Fatalf("Start: %v, want errGenerationAmbiguous", err)
	}
	if _, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierReplicated, Generation: fin.String()}); !errors.Is(err, errAbandonNotStuck) || !errors.Is(err, errRunStateLost) {
		t.Fatalf("naming the finished one: %v, want errAbandonNotStuck and the lost one's errRunStateLost", err)
	}
	if n := abandonRecords(t, st.sink("replicated-0"), "x"); n != 0 {
		t.Fatalf("%d abandonment records after the refused start", n)
	}
	e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: lost.String()})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "completed" || ri.ErrorCode != "" || ri.Generation != fin.String() {
		t.Fatalf("Get: %+v %v, want the finished generation", ri, err)
	}
}

// A run without a generation predates every run with one (ADR 0092):
// abandoning it, unfinished, leaves the later finished one to answer.
func TestAbandonedLegacyRunIsNeverTheCurrentOne(t *testing.T) {
	st := newSharedStorage()
	g := runGen{1}
	plantWaiting(t, st, "x", TierFile, runGen{})
	plantFinished(t, st, "x", TierReplicated, g)
	if _, err := abandonEngine(t, st, nil); !errors.Is(err, errGenerationAmbiguous) {
		t.Fatalf("Start: %v, want errGenerationAmbiguous", err)
	}
	e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: "legacy"})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "completed" || ri.ErrorCode != "" || ri.Generation != g.String() {
		t.Fatalf("Get: %+v %v, want the later generation's result", ri, err)
	}
}

// Once the abandoned run's answer expired, the id may have been reused in
// another tier: a later run found finished without its marker (a crash)
// gets it, and answers (ADR 0094, decision 4).
func TestAbandonedRunDoesNotHideALaterRun(t *testing.T) {
	st := newSharedStorage()
	p := planOf(t, gatePlan)
	a, b := runGen{1}, runGen{2}
	m := &startMeta{RunID: "x", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierFile, Gen: a}
	if err := st.sink("file-0").Append(wal.Frame(nil, encodeCheckpoint(nil, m, 5))); err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(snapKey("x", a), encodeSnapshot(1, core.NewState("x"))); err != nil {
		t.Fatal(err)
	}
	e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: a.String()})
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	st.skew.Store(int64(25 * time.Hour))
	plantFinishedAt(t, st, "x", TierReplicated, b, time.Now().Add(25*time.Hour))
	e, err = abandonEngine(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "completed" || ri.Generation != b.String() {
		t.Fatalf("Get: %+v %v, want the later run", ri, err)
	}
}

// Finished runs of the memory tier get no marker: they do not make the
// file tier's finished run ambiguous.
func TestAbandonNotForAMemoryTierRun(t *testing.T) {
	st := newSharedStorage()
	plantFinished(t, st, "x", TierMemory, runGen{1})
	plantFinished(t, st, "x", TierFile, runGen{2})
	c := st.config()
	c.Sinks = func(tt Tier, shard int) (wal.Sink, error) { return st.sink(fmt.Sprintf("%s-%d", tt, shard)), nil }
	c.Abandon = []AbandonRun{{RunID: "x", Tier: TierFile, Generation: runGen{2}.String()}}
	e := newEngine(t, c)
	mustPlan(t, e, gatePlan)
	err := e.Start()
	e.Close()
	if !errors.Is(err, errAbandonNotStuck) {
		t.Fatalf("Start: %v, want errAbandonNotStuck", err)
	}
}

// The notice comes after the traces produced again for other runs: a
// subscriber acknowledging each entry as it reads it skips none of them.
func TestAbandonNoticeComesAfterOtherRunsTraces(t *testing.T) {
	st := newSharedStorage()
	feeds := []string{"f"}
	e1, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	f, err := e1.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e1, SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "before"}); err != nil {
		t.Fatal(err)
	}
	ackAll(t, f, "before", 1)
	e1.Close()
	plantLost(t, st, "x", "", TierFile, runGen{1}) // x before y in the order recovery finds them
	plantWaiting(t, st, "y", TierFile, runGen{2})
	e2, err := abandonEngine(t, st, feeds, AbandonRun{RunID: "x", Tier: TierFile, Generation: runGen{1}.String()})
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	f2, err := e2.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	var ys int
	for {
		es, err := f2.Next(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		en := es[0]
		if err := f2.Ack(en.Cursor); err != nil {
			t.Fatal(err)
		}
		if en.RunID == "y" {
			ys++
		}
		if en.RunID == "x" {
			break
		}
	}
	if ys == 0 {
		t.Fatal("y's traces produced again were skipped behind the notice")
	}
}

// A run abandoned with a marker of its own keeps its result: Get and the
// feed's notice say it, not failed (ADR 0094, decision 4).
func TestAbandonedRunWithItsMarkerKeepsItsResult(t *testing.T) {
	st := newSharedStorage()
	feeds := []string{"f"}
	e1, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	f, err := e1.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e1, SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "before"}); err != nil {
		t.Fatal(err)
	}
	ackAll(t, f, "before", 1)
	e1.Close()
	g := runGen{1}
	plantLost(t, st, "x", "", TierFile, g)
	m := marker{runID: "x", at: time.Now().UnixMilli(), status: "completed", run: g, known: true, creationOrder: 1}
	if err := st.sink("done-0").Append(wal.Frame(nil, encodeMarker(nil, m))); err != nil {
		t.Fatal(err)
	}
	e2, err := abandonEngine(t, st, feeds, AbandonRun{RunID: "x", Tier: TierFile, Generation: g.String()})
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if ri, err := e2.Get(context.Background(), "x"); err != nil || ri.Status != "completed" || ri.ErrorCode != "" {
		t.Fatalf("Get: %+v %v, want its marker's result", ri, err)
	}
	f2, err := e2.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	for {
		es, err := f2.Next(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, en := range es {
			if en.RunID == "x" {
				if en.Trace.Kind != core.TrRunAbandoned || en.Trace.Status != "completed" {
					t.Fatalf("the notice: %+v", en.Trace)
				}
				return
			}
		}
	}
}

// An abandoned run's records stay while the feed has not acknowledged its
// notice, even once a later run of its id, in the same log, replaced it as
// the id's run: its notice is produced again until then (ADR 0094,
// decision 5).
func TestAbandonNoticeOfASupersededRunUntilAcknowledged(t *testing.T) {
	st := newSharedStorage()
	feeds := []string{"f"}
	e1, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	f, err := e1.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e1, SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "before"}); err != nil {
		t.Fatal(err)
	}
	ackAll(t, f, "before", 1)
	e1.Close()
	old := runGen{1}
	plantLost(t, st, "x", "", TierFile, old)
	e2, err := abandonEngine(t, st, feeds, AbandonRun{RunID: "x", Tier: TierFile, Generation: old.String()})
	if err != nil {
		t.Fatal(err)
	}
	e2.Close() // the notice not acknowledged
	st.skew.Store(int64(25 * time.Hour))
	e3, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := e3.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "x"}); err != nil || r.Existing {
		t.Fatalf("the id after its TTL: %+v %v", r, err)
	}
	e3.Close()
	e4, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	defer e4.Close()
	f4, err := e4.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) // bounds a skipped entry, measures nothing
	defer cancel()
	for {
		es, err := f4.Next(ctx, 0)
		if err != nil {
			t.Fatalf("the earlier run's notice did not come again: %v", err)
		}
		for _, en := range es {
			if en.RunID == "x" && en.Trace != nil && en.Trace.Kind == core.TrRunAbandoned {
				if en.Generation != old.String() {
					t.Fatalf("the notice: %+v", en)
				}
				return
			}
		}
	}
}

// What a run without a generation abandoned left is kept: its keys are
// those of every run of its id without one, so cleaning up another of them
// does not delete it (ADR 0095, decision 3).
func TestAbandonedLegacyDataIsNotCleanedUpByAnother(t *testing.T) {
	st := newSharedStorage()
	p := planOf(t, gatePlan)
	plantLost(t, st, "x", "", TierFile, runGen{}) // abandoned below
	// Another run of x without a generation, in the other tier, cleaned up.
	m := &startMeta{RunID: "x", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierReplicated}
	b := wal.Frame(nil, encodeCheckpoint(nil, m, 1))
	b = wal.Frame(b, encodeCleanup(nil, "x", runGen{}))
	if err := st.sink("replicated-0").Append(b); err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(snapKey("x", runGen{}), encodeSnapshot(1, core.NewState("x"))); err != nil {
		t.Fatal(err)
	}
	e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: "legacy"})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err := st.blobs.Get(runGroup("x", runGen{}) + "/b"); err != nil {
		t.Fatalf("the blob: %v, want it kept", err)
	}
	if _, err := st.snaps.Get(snapKey("x", runGen{})); err != nil {
		t.Fatalf("the snapshot: %v, want it kept", err)
	}
	data, _ := st.snaps.Get(preservedKey(AbandonRun{RunID: "x", Tier: TierFile, Generation: "legacy"}))
	var pr preservation
	if err := json.Unmarshal(data, &pr); err != nil || pr.Provable {
		t.Fatalf("its preservation record: %s %v, want its data not provable", data, err)
	}
}

// Without finished-run markers, an abandoned run could not answer: naming
// one is refused before anything is logged.
func TestAbandonNeedsMarkers(t *testing.T) {
	if _, err := New(Config{Shards: 1, IdempotencyTTL: -1, Abandon: []AbandonRun{{RunID: "x", Tier: TierFile, Generation: "legacy"}}}); err == nil {
		t.Fatal("New accepted Abandon without markers")
	}
}

// An unacknowledged notice from before a restart is not skipped behind
// another run's later traces: recovery produces both again in the order of
// their positions (issue 173).
func TestAbandonNoticeNotSkippedBehindLaterTraces(t *testing.T) {
	st := newSharedStorage()
	feeds := []string{"f"}
	e1, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	f, err := e1.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e1, SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "before"}); err != nil {
		t.Fatal(err)
	}
	ackAll(t, f, "before", 1)
	e1.Close()
	plantLost(t, st, "x", "", TierFile, runGen{1})
	e2, err := abandonEngine(t, st, feeds, AbandonRun{RunID: "x", Tier: TierFile, Generation: runGen{1}.String()})
	if err != nil {
		t.Fatal(err)
	}
	// After the notice: a run whose traces have later positions.
	if _, err := submit(e2, SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "a"}); err != nil {
		t.Fatal(err)
	}
	e2.Signal("a", "go", json.RawMessage(`1`))
	wait(t, e2, "a")
	e2.Close() // nothing acknowledged
	e3, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	defer e3.Close()
	f3, err := e3.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) // bounds a skipped entry, measures nothing
	defer cancel()
	for {
		es, err := f3.Next(ctx, 1)
		if err != nil {
			t.Fatalf("the notice was skipped: %v", err)
		}
		if err := f3.Ack(es[0].Cursor); err != nil {
			t.Fatal(err)
		}
		if es[0].RunID == "x" {
			return
		}
	}
}

// An earlier generation that recovery leaves as it is does not stop Start:
// it is not abandoned.
func TestAbandonNotAnEarlierGeneration(t *testing.T) {
	st := newSharedStorage()
	plantWaiting(t, st, "x", TierReplicated, runGen{1})
	plantLost(t, st, "x", "", TierFile, runGen{2})
	if _, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: runGen{2}.String()}); !errors.Is(err, errAbandonNotStuck) {
		t.Fatalf("Start: %v, want errAbandonNotStuck", err)
	}
}

// The feed gets a notice of the abandonment, produced again from its record
// until it is acknowledged (ADR 0094, decision 5).
func TestAbandonNoticeUntilAcknowledged(t *testing.T) {
	st := newSharedStorage()
	feeds := []string{"f"}
	e1, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	// An acknowledged position in the file tier's log: the subscription is
	// not new when the run is abandoned.
	f, err := e1.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e1, SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "before"}); err != nil {
		t.Fatal(err)
	}
	ackAll(t, f, "before", 1)
	e1.Close()
	plantLost(t, st, "x", "", TierFile, runGen{1})
	name := AbandonRun{RunID: "x", Tier: TierFile, Generation: runGen{1}.String()}

	notice := func(e *Engine) (*Feed, FeedEntry) {
		t.Helper()
		f, err := e.Subscribe("f")
		if err != nil {
			t.Fatal(err)
		}
		for {
			es, err := f.Next(context.Background(), 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, en := range es {
				if en.RunID == "x" {
					if tr := en.Trace; tr == nil || tr.Kind != core.TrRunAbandoned || tr.Status != "failed" || tr.ErrType != ErrorCodeRunAbandoned ||
						en.Generation != (runGen{1}).String() {
						t.Fatalf("the notice: %+v", en)
					}
					return f, en
				}
			}
		}
	}
	e2, err := abandonEngine(t, st, feeds, name)
	if err != nil {
		t.Fatal(err)
	}
	_, first := notice(e2)
	e2.Close() // not acknowledged

	e3, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	f3, again := notice(e3)
	if again.Cursor != first.Cursor {
		t.Fatalf("the notice again at %+v, first at %+v", again.Cursor, first.Cursor)
	}
	if err := f3.Ack(again.Cursor); err != nil {
		t.Fatal(err)
	}
	e3.Close()

	e4, err := abandonEngine(t, st, feeds)
	if err != nil {
		t.Fatal(err)
	}
	defer e4.Close()
	if from := e4.feed.regenerateFrom(0, TierFile); from <= first.Cursor.LSN {
		t.Fatalf("the feed produces again from LSN %d, the acknowledged notice is at %d", from, first.Cursor.LSN)
	}
	checkAbandoned(t, e4, "x")
	// What comes next is a later run's, not the notice again.
	f4, err := e4.Subscribe("f")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submit(e4, SubmitRequest{Plan: "gate", Tenant: "t", Tier: tierPtr(TierFile), RunID: "after"}); err != nil {
		t.Fatal(err)
	}
	es, err := f4.Next(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, en := range es {
		if en.RunID != "after" {
			t.Fatalf("after the acknowledgement: %+v", en)
		}
	}
}

// ackAll reads f until it has n entries of id, and acknowledges them.
func ackAll(t *testing.T, f *Feed, id string, n int) {
	t.Helper()
	var last Cursor
	for n > 0 {
		es, err := f.Next(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, en := range es {
			if en.RunID == id {
				n--
			}
			last = en.Cursor
		}
	}
	if err := f.Ack(last); err != nil {
		t.Fatal(err)
	}
}

// The parent of an abandoned run sees it done, failed for that reason.
func TestAbandonedChildIsDoneForItsParent(t *testing.T) {
	st := newSharedStorage()
	plantLost(t, st, "child", "parent", TierFile, runGen{1})
	e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "child", Tier: TierFile, Generation: runGen{1}.String()})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	cs, err := e.Children(context.Background(), "parent")
	if err != nil || len(cs) != 1 || cs[0].RunID != "child" || cs[0].ErrorCode != ErrorCodeRunAbandoned {
		t.Fatalf("Children: %+v %v", cs, err)
	}
}

// Only an abandoned run's marker is written in the version that has the
// flag: a done log without one is read by binaries predating it.
func TestAbandonedMarkerVersion(t *testing.T) {
	for _, m := range []marker{
		{runID: "a", at: 5, status: "completed", run: runGen{1}, known: true, creationOrder: 1},
		{runID: "b", at: 6, status: "failed", run: runGen{2}, known: true, creationOrder: 2, abandoned: true},
	} {
		b := encodeMarker(nil, m)
		want := byte(markerVersionGen)
		if m.abandoned {
			want = markerVersion
		}
		if b[0] != want {
			t.Fatalf("%s: version %d, want %d", m.runID, b[0], want)
		}
		got, err := decodeMarker(b)
		if err != nil || got.abandoned != m.abandoned || got.run != m.run || got.status != m.status {
			t.Fatalf("%s: %+v %v", m.runID, got, err)
		}
	}
}

func TestParseAbandonRun(t *testing.T) {
	g := runGen{1}.String()
	for in, want := range map[string]AbandonRun{
		"x@file:" + g:                   {RunID: "x", Tier: TierFile, Generation: g},
		"a@b@replicated:" + g:           {RunID: "a@b", Tier: TierReplicated, Generation: g},
		"old@file:legacy":               {RunID: "old", Tier: TierFile, Generation: "legacy"},
		"up@file:" + strings.ToUpper(g): {RunID: "up", Tier: TierFile, Generation: g},
	} {
		got, err := ParseAbandonRun(in)
		if err != nil || got != want || !strings.EqualFold(got.String(), in) {
			t.Fatalf("%q: %+v %v", in, got, err)
		}
	}
	for _, in := range []string{"x", "x@file", "@file:" + g, "x@memory:" + g, "x@file:zz", "x@file:" + strings.Repeat("0", 32), "x@disk:" + g} {
		if _, err := ParseAbandonRun(in); err == nil {
			t.Fatalf("%q was accepted", in)
		}
	}
}

// failingPreservation is a snapshot store whose writes of preservation
// records fail while fail is set.
type failingPreservation struct {
	blob.Store
	fail atomic.Bool
}

func (s *failingPreservation) Put(key string, data []byte) error {
	if s.fail.Load() && strings.HasPrefix(key, "abandoned/") {
		return errors.New("preservation record write failed")
	}
	return s.Store.Put(key, data)
}

// A preservation record that cannot be written stops Start before any run
// is cleaned up: the data it keeps would otherwise go with another run of
// the id. The next Start writes it from the abandonment record already in
// the log, with no name given (ADR 0095).
func TestAbandonedDataKeptWhenItsPreservationRecordFails(t *testing.T) {
	st := newSharedStorage()
	snaps := &failingPreservation{Store: st.snaps}
	st.snaps = snaps
	p := planOf(t, gatePlan)
	plantLost(t, st, "x", "", TierFile, runGen{}) // abandoned below
	// Another run of x without a generation, in the other tier, cleaned up.
	m := &startMeta{RunID: "x", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierReplicated}
	b := wal.Frame(nil, encodeCheckpoint(nil, m, 1))
	b = wal.Frame(b, encodeCleanup(nil, "x", runGen{}))
	if err := st.sink("replicated-0").Append(b); err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(snapKey("x", runGen{}), encodeSnapshot(1, core.NewState("x"))); err != nil {
		t.Fatal(err)
	}
	kept := func(when string) {
		t.Helper()
		if _, err := st.blobs.Get(runGroup("x", runGen{}) + "/b"); err != nil {
			t.Fatalf("%s: the blob: %v, want it kept", when, err)
		}
		if _, err := st.snaps.Get(snapKey("x", runGen{})); err != nil {
			t.Fatalf("%s: the snapshot: %v, want it kept", when, err)
		}
	}
	name := AbandonRun{RunID: "x", Tier: TierFile, Generation: "legacy"}

	snaps.fail.Store(true)
	if e, err := abandonEngine(t, st, nil, name); err == nil {
		e.Close()
		t.Fatal("Start succeeded without the preservation record")
	}
	kept("after the failed Start")
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 1 {
		t.Fatalf("%d abandonment records, want 1", n)
	}

	snaps.fail.Store(false)
	e, err := abandonEngine(t, st, nil)
	if err != nil {
		t.Fatalf("Start retrying the preservation record: %v", err)
	}
	defer e.Close()
	kept("after the retry")
	if _, err := st.snaps.Get(preservedKey(name)); err != nil {
		t.Fatalf("the preservation record: %v", err)
	}
	checkAbandoned(t, e, "x")
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 1 {
		t.Fatalf("%d abandonment records, want 1", n)
	}
}

// plantLegacyCheckpoint writes, to tier's log, a run of the gate plan
// without a generation whose start record is retired, and its snapshot
// (snap/<id>, the key every run of id without a generation has) holding
// state at lsn.
func plantLegacyCheckpoint(t *testing.T, st *sharedStorage, id string, tier Tier, lsn uint64, state *core.State) {
	t.Helper()
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: id, Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: tier}
	if err := st.sink(fmt.Sprintf("%s-0", tier)).Append(wal.Frame(nil, encodeCheckpoint(nil, m, lsn))); err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(snapKey(id, runGen{}), encodeSnapshot(lsn, state)); err != nil {
		t.Fatal(err)
	}
}

// gateState is the gate plan's state for id after start, and after its
// signal if signalled.
func gateState(t *testing.T, id string, signalled bool) *core.State {
	t.Helper()
	p := planOf(t, gatePlan)
	s := core.NewState(id)
	evs := []*core.Event{{Kind: core.EvStart, At: 1, Data: json.RawMessage(`{}`)}}
	if signalled {
		evs = append(evs, &core.Event{Kind: core.EvSignal, At: 2, Name: "go", Data: json.RawMessage(`1`)})
	}
	for _, ev := range evs {
		if _, err := core.Apply(p, s, ev, nil); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// Two runs of x without a generation share snap/x. The file one, abandoned,
// left a finished state there; the replicated one, kept, waits for its
// signal in its own log. It is restored from its log alone, not from the
// abandoned run's snapshot, and does not overwrite that snapshot
// afterwards (ADR 0095).
func TestKeptLegacyRunIsNotRestoredFromAnAbandonedOnesSnapshot(t *testing.T) {
	st := newSharedStorage()
	plantLegacyCheckpoint(t, st, "x", TierFile, 50, gateState(t, "x", true))
	plantWaiting(t, st, "x", TierReplicated, runGen{})
	preserved, err := st.snaps.Get(snapKey("x", runGen{}))
	if err != nil {
		t.Fatal(err)
	}
	c := st.config()
	c.EvictAfter = time.Millisecond
	c.Abandon = []AbandonRun{{RunID: "x", Tier: TierFile, Generation: "legacy"}}
	e := newEngine(t, c)
	mustPlan(t, e, gatePlan)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "running" || ri.ErrorCode != "" {
		t.Fatalf("Get x: %+v %v, want the kept run, still waiting", ri, err)
	}
	// Another run evicted: a run that may be evicted has been by then.
	rt := TierReplicated
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &rt, RunID: "y"}); err != nil {
		t.Fatal(err)
	}
	ry, err := e.Get(context.Background(), "y")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { _, err := st.snaps.Get("snap/y#" + ry.Generation); return err == nil })
	if data, err := st.snaps.Get(snapKey("x", runGen{})); err != nil || string(data) != string(preserved) {
		t.Fatalf("snap/x: %v, changed: %v; want the abandoned run's, as it was", err, string(data) != string(preserved))
	}
	// Restarted without the name: the same, whether the abandoned run's
	// records are still there or retired (its preservation record says it).
	e.Close()
	if e, err = abandonEngine(t, st, nil); err != nil {
		t.Fatalf("restart: %v", err)
	}
	defer e.Close()
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "running" {
		t.Fatalf("Get x after a restart: %+v %v, want the kept run, still waiting", ri, err)
	}
	e.Signal("x", "go", json.RawMessage(`1`))
	if ri := wait(t, e, "x"); ri.Status != "completed" {
		t.Fatalf("the kept run: %+v", ri)
	}
	if data, err := st.snaps.Get(snapKey("x", runGen{})); err != nil || string(data) != string(preserved) {
		t.Fatalf("snap/x after the kept run finished: %v, changed: %v", err, string(data) != string(preserved))
	}
}

// The kept run without a generation needs the snapshot it shares with the
// one named to be abandoned: whose state that is cannot be told. Start stops
// before the abandonment is logged; naming both abandons both.
func TestKeptLegacyRunNeedingTheSharedSnapshotStopsStart(t *testing.T) {
	st := newSharedStorage()
	plantLegacyCheckpoint(t, st, "x", TierReplicated, 50, gateState(t, "x", false))
	plantLost(t, st, "x", "", TierFile, runGen{})
	file := AbandonRun{RunID: "x", Tier: TierFile, Generation: "legacy"}
	repl := AbandonRun{RunID: "x", Tier: TierReplicated, Generation: "legacy"}
	if e, err := abandonEngine(t, st, nil, file); !errors.Is(err, errRunStateLost) || !strings.Contains(fmt.Sprint(err), repl.String()) {
		if e != nil {
			e.Close()
		}
		t.Fatalf("Start naming %s: %v, want errRunStateLost naming %s", file, err, repl)
	}
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 0 {
		t.Fatalf("%d abandonment records, want none", n)
	}
	e, err := abandonEngine(t, st, nil, file, repl)
	if err != nil {
		t.Fatalf("Start naming both: %v", err)
	}
	defer e.Close()
	checkAbandoned(t, e, "x")
	if _, err := st.snaps.Get(snapKey("x", runGen{})); err != nil {
		t.Fatalf("snap/x: %v, want it kept", err)
	}
}

// The kept run without a generation needs no snapshot: an old engine
// cleaned it up before cleanup records, and none is left to mistake for its
// state. Naming the other one is accepted, as without the shared key.
func TestKeptLegacyRunWithoutTheSharedSnapshotDoesNotStopStart(t *testing.T) {
	st := newSharedStorage()
	plantLost(t, st, "x", "", TierFile, runGen{})
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: "x", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierReplicated}
	b := encodeCheckpoint(nil, m, 1)
	b[0] = recCheckpoint // the checkpoint record from before cleanup records
	b = b[:len(b)-1]
	if err := st.sink("replicated-0").Append(wal.Frame(nil, b)); err != nil {
		t.Fatal(err)
	}
	e, err := abandonEngine(t, st, nil, AbandonRun{RunID: "x", Tier: TierFile, Generation: "legacy"})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	e.Close()
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 1 {
		t.Fatalf("%d abandonment records, want 1", n)
	}
}
