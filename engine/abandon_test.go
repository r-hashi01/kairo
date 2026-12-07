package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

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
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: id, Parent: parent, Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: tier, Gen: g}
	if err := st.sink(fmt.Sprintf("%s-0", tier)).Append(wal.Frame(nil, encodeCheckpoint(nil, m, 1))); err != nil {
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
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: id, Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: tier, Gen: g}
	b := wal.Frame(nil, encodeStart(nil, m))
	b = wal.Frame(b, encodeEvent(nil, id, &core.Event{Kind: core.EvStart, At: 1, Data: json.RawMessage(`{}`)}))
	if err := st.sink(fmt.Sprintf("%s-0", tier)).Append(b); err != nil {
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
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "running" || len(ri.Waits) != 1 || ri.ErrorCode != "" || ri.gen != keep {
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
	plantWaiting(t, st, id, tier, g)
	b := wal.Frame(nil, encodeEvent(nil, id, &core.Event{Kind: core.EvSignal, At: time.Now().UnixMilli(), Name: "go", Data: json.RawMessage(`1`)}))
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
					if tr := en.Trace; tr == nil || tr.Kind != core.TrRunAbandoned || tr.Status != "failed" || tr.ErrType != ErrorCodeRunAbandoned {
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
