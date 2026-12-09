package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/wal"
)

// ADR 0096: the data whose run is unknown is recorded in the catalog while
// Start can read why it is kept, before that can retire, and listed with
// its objects, each by an identifier and a fingerprint.

func fingerprint(data string) string {
	h := sha256.Sum256([]byte(data))
	return "sha256:" + hex.EncodeToString(h[:])
}

// plantUncleaned writes, to the file tier's log, a run without a
// generation whose checkpoint predates cleanup records, with no start
// record and no snapshot (ADR 0090, decision 3), and two blobs of it.
func plantUncleaned(t *testing.T, st *sharedStorage, id string) {
	t.Helper()
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: id, Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierFile}
	b := encodeCheckpoint(nil, m, 1)
	b[0] = recCheckpoint // the checkpoint record from before cleanup records
	b = b[:len(b)-1]
	if err := st.sink("file-0").Append(wal.Frame(nil, b)); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b"} {
		if err := st.blobs.Put(runGroup(id, runGen{})+"/"+name, []byte(id+name)); err != nil {
			t.Fatal(err)
		}
	}
}

// plantOldKept writes a finished-run marker from before generations that
// kept the run's output, finished at, and the output.
func plantOldKept(t *testing.T, st *sharedStorage, id string, gen uint64, at time.Time) {
	t.Helper()
	m := marker{runID: id, at: at.UnixMilli(), status: "completed", kept: true, gen: gen}
	if err := st.sink("done-0").Append(wal.Frame(nil, encodeMarkerVersion(nil, m, 4))); err != nil {
		t.Fatal(err)
	}
	if err := st.blobs.Put(keptKey(id, runGen{}, false, gen), []byte(`"`+id+`"`)); err != nil {
		t.Fatal(err)
	}
}

func unattributed(t *testing.T, e *Engine) map[string]UnattributedData {
	t.Helper()
	list, err := e.Unattributed()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]UnattributedData{}
	for _, d := range list {
		out[d.Store+":"+d.Key] = d
	}
	return out
}

func TestUnattributedRecordsAnUncleanedRunsBlobs(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	for i := 0; i < 2; i++ { // listed again from the catalog after a restart
		e, err := preservedStart(t, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		d, ok := unattributed(t, e)["blobs:"+runGroup("o", runGen{})]
		e.Close()
		if !ok || d.Reason != reasonCleanupUnverified || d.RunID != "o" || d.Tier != "file" || !d.Group || d.Unlisted {
			t.Fatalf("start %d: listed %+v %v", i, d, ok)
		}
		if len(d.Objects) != 2 || d.Objects[0].Fingerprint != fingerprint("oa") || d.Objects[1].Fingerprint != fingerprint("ob") ||
			d.Objects[0].Size != 2 || d.Objects[0].ID == d.Objects[1].ID {
			t.Fatalf("start %d: objects %+v", i, d.Objects)
		}
	}
}

// A marker from before generations is evidence while it is in the done
// log, expired or not.
func TestUnattributedRecordsOutputsKeptBeforeGenerations(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "expired", 3, time.Now().Add(-48*time.Hour))
	plantOldKept(t, st, "fresh", 4, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	got := unattributed(t, e)
	for id, gen := range map[string]uint64{"expired": 3, "fresh": 4} {
		key := keptKey(id, runGen{}, false, gen)
		d, ok := got["blobs:"+key]
		if !ok || d.Reason != reasonKeptOutputUnverified || d.RunID != id || d.Group {
			t.Fatalf("%s: listed %+v %v", id, d, ok)
		}
		if len(d.Objects) != 1 || d.Objects[0].ID != key || d.Objects[0].Fingerprint != fingerprint(`"`+id+`"`) {
			t.Fatalf("%s: objects %+v", id, d.Objects)
		}
	}
}

// A record that cannot be written stops Start before anything retires why
// the data is kept; the next Start records it.
func TestUnattributedRecordFailureKeepsTheEvidence(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	plantOldKept(t, st, "k", 7, time.Now().Add(-48*time.Hour))
	f := &failingStep{Store: st.snaps, what: func(op, key string) bool { return op == "put" && key == preservedCatalogKey }}
	st.snaps = f
	f.fail.Store(true)
	if e, err := preservedStart(t, st, nil); err == nil {
		e.Close()
		t.Fatal("Start succeeded without recording the data whose run is unknown")
	} else if !strings.Contains(err.Error(), "recording the data whose run is unknown") {
		t.Fatalf("Start: %v", err)
	}
	// The expired marker would retire at the end of the recovery: it is
	// kept. (The logs retire only once the shards run.)
	markers := 0
	if err := st.sink("done-0").ReadAll(func(uint64, []byte) error { markers++; return nil }); err != nil {
		t.Fatal(err)
	}
	if markers != 1 {
		t.Fatalf("%d markers in the done log, want the old one kept", markers)
	}
	f.fail.Store(false)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	got := unattributed(t, e)
	if _, ok := got["blobs:"+runGroup("o", runGen{})]; !ok {
		t.Fatalf("listed %v, want the uncleaned run's blobs", got)
	}
	if _, ok := got["blobs:"+keptKey("k", runGen{}, false, 7)]; !ok {
		t.Fatalf("listed %v, want the old kept output", got)
	}
}

// An abandoned run without a generation is listed by its snapshot and its
// blobs, from its preservation record.
func TestUnattributedListsAnAbandonedRunWithoutAGeneration(t *testing.T) {
	st := newSharedStorage()
	plantLost(t, st, "x", "", TierFile, runGen{})
	legacy := AbandonRun{RunID: "x", Tier: TierFile, Generation: "legacy"}
	e, err := preservedStart(t, st, func(c *Config) { c.Abandon = []AbandonRun{legacy} })
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := st.snaps.Put(snapKey("x", runGen{}), []byte("kept snapshot")); err != nil {
		t.Fatal(err)
	}
	got := unattributed(t, e)
	snap, ok := got["snapshots:"+snapKey("x", runGen{})]
	if !ok || snap.Reason != reasonAbandonedWithoutGeneration || len(snap.Objects) != 1 || snap.Objects[0].Fingerprint != fingerprint("kept snapshot") {
		t.Fatalf("its snapshot: %+v %v", snap, ok)
	}
	blobs, ok := got["blobs:"+runGroup("x", runGen{})]
	if !ok || !blobs.Group || len(blobs.Objects) != 1 || blobs.Objects[0].Fingerprint != fingerprint("kept") {
		t.Fatalf("its blobs: %+v %v", blobs, ok)
	}
}

// In an encrypted store, the objects of a group are listed by the store's
// names for them, which do not tell their keys.
func TestUnattributedObjectsOfAnEncryptedStore(t *testing.T) {
	c := Config{Shards: 1, Keys: testKeys(t, 21), Snapshots: blob.NewMem(), Blobs: blob.NewMem()}
	e := newEngine(t, c)
	defer e.Close()
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	key := runGroup("o", runGen{}) + "/secret-name"
	if err := e.blobs.Put(key, []byte("data")); err != nil {
		t.Fatal(err)
	}
	d, err := e.unattributedData(unattributedEntry{Store: storeBlobs, Key: runGroup("o", runGen{}), Group: true})
	if err != nil {
		t.Fatal(err)
	}
	if d.Unlisted || len(d.Objects) != 1 || strings.Contains(d.Objects[0].ID, "secret-name") || d.Objects[0].Fingerprint == "" {
		t.Fatalf("listed %+v", d)
	}
}

// A store that cannot list a group's objects says so: they are kept.
func TestUnattributedUnlistedWhereTheStoreCannotList(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	st.blobs = noGroups{st.blobs}
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	d, ok := unattributed(t, e)["blobs:"+runGroup("o", runGen{})]
	if !ok || !d.Unlisted || len(d.Objects) != 0 {
		t.Fatalf("listed %+v %v", d, ok)
	}
}

// A run from before cleanup records is recorded even when recovery drops
// it for another run of its id: a later run in the same log, or a running
// generation in another tier. Its checkpoint retires all the same.
func TestUnattributedRecordsAnUncleanedRunAnotherRunOfItsIDHides(t *testing.T) {
	for _, tier := range []Tier{TierFile, TierReplicated} {
		t.Run(tier.String(), func(t *testing.T) {
			st := newSharedStorage()
			plantUncleaned(t, st, "o")
			plantWaiting(t, st, "o", tier, runGen{9})
			e, err := preservedStart(t, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			d, ok := unattributed(t, e)["blobs:"+runGroup("o", runGen{})]
			if !ok || d.Reason != reasonCleanupUnverified || len(d.Objects) != 2 {
				t.Fatalf("listed %+v %v", d, ok)
			}
		})
	}
}

// seenDeletes notes the keys deleted from a store.
type seenDeletes struct {
	blob.Store
	mu   sync.Mutex
	keys map[string]bool
}

func (s *seenDeletes) Delete(key string) error {
	err := s.Store.Delete(key)
	s.mu.Lock()
	s.keys[key] = true
	s.mu.Unlock()
	return err
}

func (s *seenDeletes) seen(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keys[key]
}

// Data kept for a run without a generation is matched by its key, not its
// run: the run "x" of generation g has the same blob group as the run
// without a generation "x#<g>", and its cleanup does not delete the kept
// blobs.
func TestUnattributedBlobsNotDeletedByARunWithTheSameKey(t *testing.T) {
	st := newSharedStorage()
	g := runGen{7}
	legacyID := "x#" + g.String()
	plantUncleaned(t, st, legacyID)
	if runGroup(legacyID, runGen{}) != runGroup("x", g) {
		t.Fatal("the keys are not the same")
	}
	plantWaiting(t, st, "x", TierFile, g)
	snaps := &seenDeletes{Store: st.snaps, keys: map[string]bool{}}
	st.snaps = snaps
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	if d, ok := unattributed(t, e)["blobs:"+runGroup("x", g)]; !ok || len(d.Objects) != 2 {
		t.Fatalf("listed %+v %v", d, ok)
	}
	e.Signal("x", "go", json.RawMessage(`1`))
	if ri := wait(t, e, "x"); ri.Status != "completed" {
		t.Fatalf("x: %+v", ri)
	}
	// x's cleanup deletes its blobs, then its snapshot.
	waitFor(t, func() bool { return snaps.seen(snapKey("x", g)) })
	e.Close()
	for _, name := range []string{"a", "b"} {
		if _, err := st.blobs.Get(runGroup(legacyID, runGen{}) + "/" + name); err != nil {
			t.Fatalf("the kept blob %s: %v", name, err)
		}
	}
}

// A run from before cleanup records that a later start of its id replaced
// in the same log is recorded: the later run's records do not hide it.
func TestUnattributedRecordsAnUncleanedRunALaterStartReplaced(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	plantWaiting(t, st, "o", TierFile, runGen{}) // a later run of o, without a generation
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	d, ok := unattributed(t, e)["blobs:"+runGroup("o", runGen{})]
	if !ok || d.Reason != reasonCleanupUnverified || len(d.Objects) != 2 {
		t.Fatalf("listed %+v %v", d, ok)
	}
}

// The data of an abandoned run is matched by its keys too: the run "x" of
// generation g does not delete what is kept for the abandoned run without
// a generation "x#<g>", whose keys are the same.
func TestPreservedDataProtectedByItsKeys(t *testing.T) {
	st := newSharedStorage()
	g := runGen{7}
	legacyID := "x#" + g.String()
	plantLost(t, st, legacyID, "", TierFile, runGen{})
	e, err := preservedStart(t, st, func(c *Config) {
		c.Abandon = []AbandonRun{{RunID: legacyID, Tier: TierFile, Generation: "legacy"}}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if !e.protects(storeSnapshots, snapKey("x", g), false) || !e.protects(storeBlobs, runGroup("x", g), true) {
		t.Fatal("the abandoned run's keys are not kept from the run with the same keys")
	}
	if e.protects(storeBlobs, runGroup("x", runGen{8}), true) {
		t.Fatal("another generation's group is kept")
	}
}

// A run's group delete takes, in some stores, the groups under it: the run
// without a generation "parent" does not delete, with its group, the kept
// blobs of the run "parent/child" (run/parent/child is under run/parent).
func TestUnattributedChildGroupNotDeletedWithItsParent(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "parent/child")
	plantWaiting(t, st, "parent", TierFile, runGen{})
	snaps := &seenDeletes{Store: st.snaps, keys: map[string]bool{}}
	st.snaps = snaps
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := unattributed(t, e)["blobs:"+runGroup("parent/child", runGen{})]; !ok {
		t.Fatal("run/parent/child is not listed")
	}
	e.Signal("parent", "go", json.RawMessage(`1`))
	if ri := wait(t, e, "parent"); ri.Status != "completed" {
		t.Fatalf("parent: %+v", ri)
	}
	waitFor(t, func() bool { return snaps.seen(snapKey("parent", runGen{})) })
	e.Close()
	for _, name := range []string{"a", "b"} {
		if _, err := st.blobs.Get(runGroup("parent/child", runGen{}) + "/" + name); err != nil {
			t.Fatalf("the kept blob %s: %v", name, err)
		}
	}
}

// abandonLegacyWithSnapshot abandons the run without a generation id, and
// puts a snapshot at its key, kept for it.
func abandonLegacyWithSnapshot(t *testing.T, st *sharedStorage, id string) []byte {
	t.Helper()
	plantLost(t, st, id, "", TierFile, runGen{})
	e, err := preservedStart(t, st, func(c *Config) {
		c.Abandon = []AbandonRun{{RunID: id, Tier: TierFile, Generation: "legacy"}}
	})
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	kept := []byte("the abandoned run's snapshot")
	if err := st.snaps.Put(snapKey(id, runGen{}), kept); err != nil {
		t.Fatal(err)
	}
	return kept
}

// The run "x" of generation g, whose snapshot's key is that of the
// abandoned run without a generation "x#<g>", is restored from its own
// records, and never writes a snapshot over the kept one.
func TestRunWithAKeptKeyDoesNotWriteItsSnapshot(t *testing.T) {
	st := newSharedStorage()
	g := runGen{7}
	kept := abandonLegacyWithSnapshot(t, st, "x#"+g.String())
	plantWaiting(t, st, "x", TierFile, g)
	e, err := preservedStart(t, st, func(c *Config) { c.EvictAfter = time.Millisecond })
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "running" {
		t.Fatalf("Get x: %+v %v, want it waiting", ri, err)
	}
	// Another run evicted: a run that may be evicted has been by then.
	ft := TierFile
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &ft, RunID: "y"}); err != nil {
		t.Fatal(err)
	}
	ry, err := e.Get(context.Background(), "y")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { _, err := st.snaps.Get("snap/y#" + ry.Generation); return err == nil })
	if data, err := st.snaps.Get(snapKey("x", g)); err != nil || !bytes.Equal(data, kept) {
		t.Fatalf("snap/x#g: %q %v, want the abandoned run's", data, err)
	}
	e.Signal("x", "go", json.RawMessage(`1`))
	if ri := wait(t, e, "x"); ri.Status != "completed" {
		t.Fatalf("x: %+v", ri)
	}
	if data, err := st.snaps.Get(snapKey("x", g)); err != nil || !bytes.Equal(data, kept) {
		t.Fatalf("snap/x#g after x finished: %q %v", data, err)
	}
}

// Such a run that would need the snapshot at that key stops Start before
// any abandonment is logged: whose state it holds cannot be told. Naming
// it to be abandoned too lets Start go on.
func TestRunNeedingAKeptKeysSnapshotStopsStart(t *testing.T) {
	st := newSharedStorage()
	g := runGen{7}
	abandonLegacyWithSnapshot(t, st, "x#"+g.String())
	plantLost(t, st, "x", "", TierFile, g) // its start record retired
	plantLost(t, st, "z", "", TierFile, runGen{9})
	z := AbandonRun{RunID: "z", Tier: TierFile, Generation: runGen{9}.String()}
	_, err := preservedStart(t, st, func(c *Config) { c.Abandon = []AbandonRun{z} })
	if !errors.Is(err, errRunStateLost) || !strings.Contains(err.Error(), "data kept for run x#") {
		t.Fatalf("Start: %v, want x stopped for its snapshot's key", err)
	}
	if n := abandonRecords(t, st.sink("file-0"), "z"); n != 0 {
		t.Fatalf("%d abandonment records of z, want none", n)
	}
	x := AbandonRun{RunID: "x", Tier: TierFile, Generation: g.String()}
	e, err := preservedStart(t, st, func(c *Config) { c.Abandon = []AbandonRun{z, x} })
	if err != nil {
		t.Fatalf("Start naming x too: %v", err)
	}
	e.Close()
}

// The lookup a run's cleanup makes does not grow with the records (ADR
// 0041): an index by key, built once after they change.
func BenchmarkProtects(b *testing.B) {
	for _, c := range []struct {
		name   string
		n      int
		prefix string // records' ids: the id looked up, plus this and a number
	}{{"records=0", 0, ""}, {"records=10000", 10_000, "abandoned-"}, {"records=10000/shared-prefix", 10_000, "#"}} {
		b.Run(c.name, func(b *testing.B) {
			e := &Engine{}
			cat := &e.catalog
			cat.entries, cat.unattributed, cat.keep = map[string]preservation{}, map[string]unattributedEntry{}, map[string]map[string]bool{}
			for i := 0; i < c.n; i++ {
				id := fmt.Sprintf("finished%s%d", c.prefix, i)
				cat.entries[id] = preservation{RunID: id, Tier: TierFile, Generation: "legacy", Snapshot: snapKey(id, runGen{}), Blobs: runGroup(id, runGen{})}
			}
			cat.stale.Store(true)
			group, snap := runGroup("finished", runGen{}), snapKey("finished", runGen{})
			e.protects(storeBlobs, group, true) // the index, built
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if e.protects(storeBlobs, group, true) || e.protects(storeSnapshots, snap, false) {
					b.Fatal("kept")
				}
			}
		})
	}
}

// A group is kept if anything kept is in or under it, not if a key merely
// starts with its name.
func TestProtectsGroupsUnderIt(t *testing.T) {
	for _, c := range []struct {
		kept []string
		want bool
	}{
		{[]string{"run/a#x", "run/a-x"}, false},
		{[]string{"run/a#x", "run/a-x", "run/a/b"}, true},
		{[]string{"run/a"}, true},
		{[]string{"run/ab/c"}, false},
		{[]string{"run/a/b/c"}, true},
	} {
		e := &Engine{}
		cat := &e.catalog
		cat.entries, cat.unattributed, cat.keep = map[string]preservation{}, map[string]unattributedEntry{}, map[string]map[string]bool{}
		for _, k := range c.kept {
			cat.keep[storeBlobs+":"+k] = map[string]bool{"other@legacy": true}
		}
		cat.stale.Store(true)
		if got := e.protects(storeBlobs, "run/a", true); got != c.want {
			t.Errorf("kept %v: protects run/a = %v, want %v", c.kept, got, c.want)
		}
	}
}

// A name to abandon that matches no run in the logs keeps nothing: the run
// "x" of generation g, restorable from its snapshot (its start record
// retired), is not stopped by the name of a run without a generation
// "x#<g>" that is not there, and naming x as well does not abandon it.
func TestAbandonNameNotInTheLogsKeepsNothing(t *testing.T) {
	g := runGen{7}
	// x, its start record retired, restorable from its snapshot. Fresh for
	// each Start: one closed right after restoring x may leave a newer
	// checkpoint record than its snapshot.
	plant := func() *sharedStorage {
		st := newSharedStorage()
		p := planOf(t, gatePlan)
		m := &startMeta{RunID: "x", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierFile, Gen: g}
		if err := st.sink("file-0").Append(wal.Frame(nil, encodeCheckpoint(nil, m, 50))); err != nil {
			t.Fatal(err)
		}
		if err := st.snaps.Put(snapKey("x", g), encodeSnapshot(50, gateState(t, "x", false))); err != nil {
			t.Fatal(err)
		}
		return st
	}
	ghost := AbandonRun{RunID: "x#" + g.String(), Tier: TierFile, Generation: "legacy"}
	e, err := preservedStart(t, plant(), func(c *Config) { c.Abandon = []AbandonRun{ghost} })
	if err != nil {
		t.Fatalf("Start naming a run not in the logs: %v", err)
	}
	if ri, err := e.Get(context.Background(), "x"); err != nil || ri.Status != "running" {
		t.Fatalf("Get x: %+v %v, want it restored", ri, err)
	}
	e.Close()
	st := plant()
	x := AbandonRun{RunID: "x", Tier: TierFile, Generation: g.String()}
	if _, err := preservedStart(t, st, func(c *Config) { c.Abandon = []AbandonRun{ghost, x} }); !errors.Is(err, errAbandonNotStuck) {
		t.Fatalf("Start naming x too: %v, want errAbandonNotStuck", err)
	}
	if n := abandonRecords(t, st.sink("file-0"), "x"); n != 0 {
		t.Fatalf("%d abandonment records of x, want none", n)
	}
}

// A preserved run's data is not deleted by name if its group's delete
// would take data kept for another run: the blobs of the run without a
// generation "x#<g>/child" are under run/x#<g>, x's group.
func TestDeletePreservedRefusesWhatWouldTakeAnotherRunsData(t *testing.T) {
	st := newSharedStorage()
	abandonX(t, st)
	child := "x#" + preservedGen.String() + "/child"
	plantUncleaned(t, st, child)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := unattributed(t, e)["blobs:"+runGroup(child, runGen{})]; !ok {
		t.Fatal("the child's blobs are not listed")
	}
	retireX(t, st, e)
	e.Close()
	_, err = preservedStart(t, st, func(c *Config) { c.DeletePreserved = []AbandonRun{preservedName()} })
	if err == nil || !strings.Contains(err.Error(), "no preserved data is deleted") {
		t.Fatalf("Start: %v, want the delete refused", err)
	}
	for _, name := range []string{"a", "b"} {
		if _, err := st.blobs.Get(runGroup(child, runGen{}) + "/" + name); err != nil {
			t.Fatalf("the child's blob %s: %v", name, err)
		}
	}
	if snap, blobs, listed, _ := xData(t, st); !snap || !blobs || !listed {
		t.Fatalf("x: snapshot %v blob %v record %v, want all kept", snap, blobs, listed)
	}
}
