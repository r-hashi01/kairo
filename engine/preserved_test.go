package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/wal"
)

// ADR 0094, decision 6, and ADR 0095, decision 4: the data kept for
// abandoned runs is listed from the catalog of their preservation records,
// and the data of a named generation is deleted at Start once its records
// have retired, the record last, so that a Start stopped midway goes on
// at the next one and never brings a deleted entry back.

var preservedGen = runGen{1}

func preservedName() AbandonRun {
	return AbandonRun{RunID: "x", Tier: TierFile, Generation: preservedGen.String()}
}

// preservedStart starts an engine on st as c is changed by set.
func preservedStart(t *testing.T, st *sharedStorage, set func(*Config)) (*Engine, error) {
	t.Helper()
	c := st.config()
	c.CompactEvery = 8
	if set != nil {
		set(&c)
	}
	e := newEngine(t, c)
	mustPlan(t, e, gatePlan)
	if err := e.Start(); err != nil {
		e.Close()
		return nil, err
	}
	return e, nil
}

// abandonX plants x (generation preservedGen) whose state is lost, abandons
// it, and puts a snapshot at its key, as one kept for it.
func abandonX(t *testing.T, st *sharedStorage) {
	t.Helper()
	plantLost(t, st, "x", "", TierFile, preservedGen)
	e, err := preservedStart(t, st, func(c *Config) { c.Abandon = []AbandonRun{preservedName()} })
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	if err := st.snaps.Put(snapKey("x", preservedGen), []byte("kept snapshot")); err != nil {
		t.Fatal(err)
	}
}

// retireX runs work on e until x's records have retired from its log.
func retireX(t *testing.T, st *sharedStorage, e *Engine) {
	t.Helper()
	retireRun(t, st, e, "x")
}

// retireRun runs work on e until id's records have retired from its log.
func retireRun(t *testing.T, st *sharedStorage, e *Engine, run string) {
	t.Helper()
	retireRunIn(t, st, e, run, TierFile)
}

// retireRunIn runs work on e in tier until id's records have retired from
// the tier's log.
func retireRunIn(t *testing.T, st *sharedStorage, e *Engine, run string, tier Tier) {
	t.Helper()
	ft := tier
	for i := 0; recordsOf(t, st.sink(fmt.Sprintf("%s-0", tier)), run) > 0; i++ {
		if i == 500 {
			t.Fatalf("%s's records were not retired", run)
		}
		id := fmt.Sprintf("o%s%d", tier, i)
		if _, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &ft, RunID: id}); err != nil {
			t.Fatal(err)
		}
		e.Signal(id, "go", json.RawMessage(`1`))
		if ri := wait(t, e, id); ri.Status != "completed" {
			t.Fatalf("%s: %+v", id, ri)
		}
	}
}

// catalogEntry reads n's record from the catalog in st.
func catalogEntry(t *testing.T, st *sharedStorage, n AbandonRun) (preservation, bool) {
	t.Helper()
	data, err := st.snaps.Get(preservedCatalogKey)
	if errors.Is(err, blob.ErrNotFound) {
		return preservation{}, false
	}
	if err != nil {
		t.Fatal(err)
	}
	var f catalogFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	for _, p := range f.Entries {
		if p.name() == n {
			return p, true
		}
	}
	return preservation{}, false
}

// xData says which of x's kept snapshot and blob are there, whether its
// record is in the catalog, and whether a record of its own (as written
// before the catalog) is.
func xData(t *testing.T, st *sharedStorage) (snap, blobs, listed, old bool) {
	t.Helper()
	there := func(s blob.Store, key string) bool {
		_, err := s.Get(key)
		if err != nil && !errors.Is(err, blob.ErrNotFound) {
			t.Fatal(err)
		}
		return err == nil
	}
	_, listed = catalogEntry(t, st, preservedName())
	return there(st.snaps, snapKey("x", preservedGen)), there(st.blobs, runGroup("x", preservedGen)+"/b"),
		listed, there(st.snaps, preservedKey(preservedName()))
}

// asBeforeTheCatalog leaves x's record as an engine before the catalog
// wrote it: an object of its own, and no catalog.
func asBeforeTheCatalog(t *testing.T, st *sharedStorage) {
	t.Helper()
	p, ok := catalogEntry(t, st, preservedName())
	if !ok {
		t.Fatal("x is not in the catalog")
	}
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(preservedKey(preservedName()), data); err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Delete(preservedCatalogKey); err != nil {
		t.Fatal(err)
	}
}

func listed(e *Engine) []string {
	var out []string
	for _, p := range e.Preserved() {
		out = append(out, p.Run.String())
	}
	return out
}

func TestPreservedListsAnAbandonedRun(t *testing.T) {
	st := newSharedStorage()
	abandonX(t, st)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ps := e.Preserved()
	if len(ps) != 1 {
		t.Fatalf("listed %+v, want x", ps)
	}
	p := ps[0]
	if p.Run != preservedName() || !p.Provable || !p.RecordsInLog || p.Snapshot != snapKey("x", preservedGen) ||
		p.Blobs != runGroup("x", preservedGen) || p.AbandonedAt.IsZero() {
		t.Fatalf("listed %+v", p)
	}
	// The catalog is where the record is: none is written of its own.
	if _, _, listed, old := xData(t, st); !listed || old {
		t.Fatalf("in the catalog %v, of its own %v; want the catalog only", listed, old)
	}
}

// Its data is kept while its records are in its log: the next Start would
// write its preservation record again from them.
func TestDeletePreservedWaitsForTheRecordsToRetire(t *testing.T) {
	st := newSharedStorage()
	abandonX(t, st)
	e, err := preservedStart(t, st, func(c *Config) { c.DeletePreserved = []AbandonRun{preservedName()} })
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if snap, blobs, listed, _ := xData(t, st); !snap || !blobs || !listed {
		t.Fatalf("snapshot %v blob %v record %v, want all kept", snap, blobs, listed)
	}
	if got := listed(e); len(got) != 1 {
		t.Fatalf("listed %v, want x", got)
	}
}

func TestDeletePreservedAfterTheRecordsRetire(t *testing.T) {
	st := newSharedStorage()
	abandonX(t, st)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireX(t, st, e)
	if got := e.Preserved(); len(got) != 1 || !got[0].RecordsInLog {
		t.Fatalf("listed %+v: as Start found it", got)
	}
	e.Close()

	names := func(c *Config) {
		c.DeletePreserved, c.ImportPreserved = []AbandonRun{preservedName()}, []AbandonRun{preservedName()}
	}
	e, err = preservedStart(t, st, names)
	if err != nil {
		t.Fatal(err)
	}
	if snap, blobs, listed, old := xData(t, st); snap || blobs || listed || old {
		t.Fatalf("snapshot %v blob %v record %v (of its own %v), want all deleted", snap, blobs, listed, old)
	}
	if got := listed(e); len(got) != 0 {
		t.Fatalf("listed %v, want nothing", got)
	}
	checkAbandoned(t, e, "x") // its marker still answers
	e.Close()

	// Named again, to delete and to import: nothing comes back.
	e, err = preservedStart(t, st, names)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if got := listed(e); len(got) != 0 {
		t.Fatalf("listed %v after a restart, want nothing", got)
	}
}

// failingStep fails one step of a delete, or of an import, while fail is
// set.
type failingStep struct {
	blob.Store
	fail atomic.Bool
	what func(op, key string) bool
}

func (s *failingStep) Put(key string, data []byte) error {
	if s.fail.Load() && s.what("put", key) {
		return errors.New("injected failure")
	}
	return s.Store.Put(key, data)
}

func (s *failingStep) Delete(key string) error {
	if s.fail.Load() && s.what("delete", key) {
		return errors.New("injected failure")
	}
	return s.Store.Delete(key)
}

func (s *failingStep) DeleteIf(key string, match func([]byte) bool) error {
	if s.fail.Load() && s.what("deleteif", key) {
		return errors.New("injected failure")
	}
	return s.Store.(blob.ConditionalDeleter).DeleteIf(key, match)
}

func (s *failingStep) DeleteListed(group, name string, match func([]byte) bool) error {
	if s.fail.Load() && s.what("deletelisted", name) {
		return errors.New("injected failure")
	}
	return s.Store.(blob.ListedDeleter).DeleteListed(group, name, match)
}

func (s *failingStep) ListedNamesAreKeys() bool { return blob.ListedNamesAreKeys(s.Store) }

func (s *failingStep) ListGroup(group string, fn func(string, []byte) error) error {
	return s.Store.(blob.GroupLister).ListGroup(group, fn)
}

func (s *failingStep) DeleteGroup(group string) error {
	if s.fail.Load() && s.what("group", group) {
		return errors.New("injected failure")
	}
	return s.Store.(blob.Grouper).DeleteGroup(group)
}

// A delete that fails at any step stops Start, with what was deleted
// before that step deleted and the rest kept, x listed; the next Start
// with the same name finishes it, and a later one brings nothing back.
func TestDeletePreservedGoesOnAfterAFailure(t *testing.T) {
	for _, c := range []struct {
		name               string
		old                bool // x's record was written before the catalog
		snap               bool // the step is the snapshot store's
		what               func(op, key string) bool
		snapKept, blobKept bool // after the failure (the catalog keeps x)
	}{
		{"blobs", false, false, func(op, key string) bool { return op == "group" && key == runGroup("x", preservedGen) }, true, true},
		{"snapshot", false, true, func(op, key string) bool { return op == "delete" && key == snapKey("x", preservedGen) }, true, false},
		{"record of its own", true, true, func(op, key string) bool { return op == "delete" && key == preservedKey(preservedName()) }, false, false},
		{"catalog", false, true, func(op, key string) bool { return op == "put" && key == preservedCatalogKey }, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := newSharedStorage()
			abandonX(t, st)
			e, err := preservedStart(t, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			retireX(t, st, e)
			e.Close()
			names := func(c *Config) { c.DeletePreserved = []AbandonRun{preservedName()} }
			if c.old {
				asBeforeTheCatalog(t, st)
				names = func(c *Config) {
					c.DeletePreserved, c.ImportPreserved = []AbandonRun{preservedName()}, []AbandonRun{preservedName()}
				}
			}

			f := &failingStep{what: c.what}
			if c.snap {
				f.Store, st.snaps = st.snaps, f
			} else {
				f.Store, st.blobs = st.blobs, f
			}
			f.fail.Store(true)
			e, err = preservedStart(t, st, names)
			if err == nil {
				e.Close()
				t.Fatal("Start succeeded through the failure")
			}
			if !strings.Contains(err.Error(), "deleting its preserved data") {
				t.Fatalf("Start: %v, want it stopped deleting x's data", err)
			}
			snap, blobs, inCatalog, old := xData(t, st)
			if snap != c.snapKept || blobs != c.blobKept || !inCatalog || old != c.old {
				t.Fatalf("after the failure: snapshot %v blob %v in the catalog %v of its own %v", snap, blobs, inCatalog, old)
			}
			f.fail.Store(false)
			e, err = preservedStart(t, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := listed(e); len(got) != 1 {
				t.Fatalf("listed %v after the failure, want x", got)
			}
			e.Close()

			e, err = preservedStart(t, st, names)
			if err != nil {
				t.Fatal(err)
			}
			if snap, blobs, listed, old := xData(t, st); snap || blobs || listed || old {
				t.Fatalf("snapshot %v blob %v record %v (of its own %v), want all deleted", snap, blobs, listed, old)
			}
			e.Close()
			e, err = preservedStart(t, st, func(c *Config) { c.ImportPreserved = []AbandonRun{preservedName()} })
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			if got := listed(e); len(got) != 0 {
				t.Fatalf("listed %v, want nothing", got)
			}
		})
	}
}

// Every name is checked before anything is deleted: a record whose keys
// are not its generation's stops Start, and the data of the names before
// it is kept.
func TestDeletePreservedChecksEveryNameFirst(t *testing.T) {
	st := newSharedStorage()
	y := AbandonRun{RunID: "y", Tier: TierFile, Generation: runGen{2}.String()}
	plantLost(t, st, "x", "", TierFile, preservedGen)
	plantLost(t, st, "y", "", TierFile, runGen{2})
	e, err := preservedStart(t, st, func(c *Config) { c.Abandon = []AbandonRun{preservedName(), y} })
	if err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(snapKey("x", preservedGen), []byte("kept snapshot")); err != nil {
		t.Fatal(err)
	}
	retireX(t, st, e)
	for i := 0; recordsOf(t, st.sink("file-0"), "y") > 0; i++ {
		if i == 50 {
			t.Fatal("y's records were not retired")
		}
		retireX(t, st, e)
	}
	e.Close()
	// y's record names a snapshot of another generation.
	data, err := st.snaps.Get(preservedCatalogKey)
	if err != nil {
		t.Fatal(err)
	}
	var f catalogFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	for i := range f.Entries {
		if f.Entries[i].RunID == "y" {
			f.Entries[i].Snapshot = snapKey("y", runGen{3})
		}
	}
	if data, err = json.Marshal(f); err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(preservedCatalogKey, data); err != nil {
		t.Fatal(err)
	}

	e, err = preservedStart(t, st, func(c *Config) { c.DeletePreserved = []AbandonRun{preservedName(), y} })
	if err == nil {
		e.Close()
		t.Fatal("Start deleted with a record whose keys are not its generation's")
	}
	if !strings.Contains(err.Error(), "no preserved data is deleted") {
		t.Fatalf("Start: %v", err)
	}
	if snap, blobs, listed, _ := xData(t, st); !snap || !blobs || !listed {
		t.Fatalf("x: snapshot %v blob %v record %v, want all kept", snap, blobs, listed)
	}
}

// noGroups is a blob store that cannot delete groups.
type noGroups struct{ blob.Store }

// A blob store that cannot delete groups is found before anything is
// deleted: the data is kept whole, and Start goes on.
func TestDeletePreservedKeepsAllWhereBlobsCannotBeDeleted(t *testing.T) {
	st := newSharedStorage()
	abandonX(t, st)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireX(t, st, e)
	e.Close()
	st.blobs = noGroups{st.blobs}
	e, err = preservedStart(t, st, func(c *Config) { c.DeletePreserved = []AbandonRun{preservedName()} })
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if snap, blobs, listed, _ := xData(t, st); !snap || !blobs || !listed {
		t.Fatalf("snapshot %v blob %v record %v, want all kept", snap, blobs, listed)
	}
	if got := listed(e); len(got) != 1 {
		t.Fatalf("listed %v, want x", got)
	}
}

// A record written before the catalog was kept, whose run's log has
// retired, is not listed until an operator names it; a name with no
// record imports nothing. One that fails to be imported is imported by the
// next Start.
func TestImportPreservedRecordWhoseLogRetired(t *testing.T) {
	st := newSharedStorage()
	abandonX(t, st)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireX(t, st, e)
	e.Close()
	asBeforeTheCatalog(t, st)

	e, err = preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := listed(e); len(got) != 0 {
		t.Fatalf("listed %v with no name, want nothing (its log retired)", got)
	}
	e.Close()

	f := &failingStep{Store: st.snaps, what: func(op, key string) bool { return op == "put" && key == preservedCatalogKey }}
	st.snaps = f
	other := AbandonRun{RunID: "y", Tier: TierFile, Generation: runGen{2}.String()}
	names := func(c *Config) { c.ImportPreserved = []AbandonRun{other, preservedName()} }
	f.fail.Store(true)
	if e, err := preservedStart(t, st, names); err == nil {
		e.Close()
		t.Fatal("Start succeeded through the failed import")
	}
	f.fail.Store(false)
	e, err = preservedStart(t, st, names)
	if err != nil {
		t.Fatal(err)
	}
	if got := listed(e); len(got) != 1 || got[0] != preservedName().String() {
		t.Fatalf("listed %v, want x only", got)
	}
	if p := e.Preserved()[0]; p.RecordsInLog || !p.Provable {
		t.Fatalf("listed %+v", p)
	}
	e.Close()
	e, err = preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if got := listed(e); len(got) != 1 {
		t.Fatalf("listed %v with no name after the import, want x", got)
	}
}

// A record written before the catalog was kept is listed once Start reads
// its run's abandonment record from the log.
func TestPreservedRecordListedFromItsLog(t *testing.T) {
	st := newSharedStorage()
	abandonX(t, st)
	asBeforeTheCatalog(t, st)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if got := listed(e); len(got) != 1 {
		t.Fatalf("listed %v, want x", got)
	}
}

// A run without a generation is listed, as data whose run is unknown, and
// cannot be named to delete.
func TestDeletePreservedNotForARunWithoutAGeneration(t *testing.T) {
	st := newSharedStorage()
	plantLost(t, st, "x", "", TierFile, runGen{})
	legacy := AbandonRun{RunID: "x", Tier: TierFile, Generation: "legacy"}
	e, err := preservedStart(t, st, func(c *Config) { c.Abandon = []AbandonRun{legacy} })
	if err != nil {
		t.Fatal(err)
	}
	if ps := e.Preserved(); len(ps) != 1 || ps[0].Provable {
		t.Fatalf("listed %+v, want x, not provable", ps)
	}
	e.Close()
	c := st.config()
	c.DeletePreserved = []AbandonRun{legacy}
	if _, err := New(c); err == nil || !strings.Contains(err.Error(), "cannot be named to delete") {
		t.Fatalf("New: %v", err)
	}
}

// takenFor refuses changes to x's kept data, its record and the catalog
// once taken is set, as a store taken over by another engine does (ADR
// 0091); what the other runs' cleanup changes goes through.
type takenFor struct {
	blob.Store
	taken   *atomic.Bool
	refused *atomic.Int64
}

func (s takenFor) refuse(key string) bool {
	if s.taken.Load() && (key == snapKey("x", preservedGen) || key == preservedCatalogKey || key == runGroup("x", preservedGen)) {
		s.refused.Add(1)
		return true
	}
	return false
}

func (s takenFor) Put(key string, b []byte) error {
	if s.refuse(key) {
		return fmt.Errorf("store: %w", wal.ErrFenced)
	}
	return s.Store.Put(key, b)
}

func (s takenFor) Delete(key string) error {
	if s.refuse(key) {
		return fmt.Errorf("store: %w", wal.ErrFenced)
	}
	return s.Store.Delete(key)
}

func (s takenFor) DeleteGroup(group string) error {
	if s.refuse(group) {
		return fmt.Errorf("store: %w", wal.ErrFenced)
	}
	return s.Store.(blob.Grouper).DeleteGroup(group)
}

// Only the store's owner deletes: a store taken over by another engine
// refuses the delete, and Start stops with ErrFenced, the data kept.
func TestDeletePreservedOnlyByTheOwner(t *testing.T) {
	st := newSharedStorage()
	abandonX(t, st)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireX(t, st, e)
	e.Close()
	var taken atomic.Bool
	var refused atomic.Int64
	st.snaps = takenFor{Store: st.snaps, taken: &taken, refused: &refused}
	st.blobs = takenFor{Store: st.blobs, taken: &taken, refused: &refused}
	taken.Store(true)
	e, err = preservedStart(t, st, func(c *Config) { c.DeletePreserved = []AbandonRun{preservedName()} })
	if err == nil {
		e.Close()
		t.Fatal("Start deleted on a taken-over store")
	}
	if !errors.Is(err, ErrFenced) && !errors.Is(err, wal.ErrFenced) || !strings.Contains(err.Error(), "deleting its preserved data") {
		t.Fatalf("Start on a taken-over store: %v, want ErrFenced from deleting x's data", err)
	}
	if refused.Load() == 0 {
		t.Fatal("nothing was refused")
	}
	if snap, blobs, listed, _ := xData(t, st); !snap || !blobs || !listed {
		t.Fatalf("snapshot %v blob %v record %v, want all kept", snap, blobs, listed)
	}
}

// A record written before the catalog, not listed, still keeps the data of
// a run without a generation from another run's cleanup.
func TestRecordBeforeTheCatalogStillKeepsLegacyData(t *testing.T) {
	st := newSharedStorage()
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: "x", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierReplicated}
	b := wal.Frame(nil, encodeCheckpoint(nil, m, 1))
	b = wal.Frame(b, encodeCleanup(nil, "x", runGen{}))
	if err := st.sink("replicated-0").Append(b); err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(snapKey("x", runGen{}), []byte("kept snapshot")); err != nil {
		t.Fatal(err)
	}
	if err := st.blobs.Put(runGroup("x", runGen{})+"/b", []byte("kept")); err != nil {
		t.Fatal(err)
	}
	legacy := AbandonRun{RunID: "x", Tier: TierFile, Generation: "legacy"}
	data, err := json.Marshal(preservation{RunID: "x", Tier: TierFile, Generation: "legacy", AbandonedAt: 1,
		Snapshot: snapKey("x", runGen{}), Blobs: runGroup("x", runGen{})})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(preservedKey(legacy), data); err != nil {
		t.Fatal(err)
	}
	e, err := preservedStart(t, st, nil)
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
}
