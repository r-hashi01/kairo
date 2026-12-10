package engine

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/r-hashi01/kairo/blob"
)

// The catalog of preservation records (ADR 0095): the records, whole, in
// one object of the snapshot store at a known key, replaced atomically.
// The stores do not list their keys (a directory names its files by the
// keys' hashes; encryption hides the keys); Preserved lists the records
// from here. A record is written here only. Engines before the catalog
// wrote each record as its own object, at preservedKey: those are read to
// keep the data they keep, and to be added here.
//
// Only the store's owner changes it, during Start, under mu. A record is
// removed only once the run's data, and the object of a record written
// before the catalog, are deleted: a Start stopped midway leaves the entry
// to delete again, never an object that a later import would bring back
// after its data went.
//
// Records written before the catalog was kept are added when the run's
// abandonment record is read from its log, or when an operator names the
// run (Config.ImportPreserved). One whose log has retired and whose name
// is not known cannot be found.

// preservedCatalogKey is where the catalog is, in the snapshot store.
const preservedCatalogKey = "abandoned-catalog"

type preservedCatalog struct {
	mu      sync.Mutex
	loaded  bool
	entries map[string]preservation // by AbandonRun.String
	// inLog: runs whose abandonment records this Start read from their
	// logs. Their data is not deleted yet: the next Start would write
	// their preservation records again from those records.
	inLog map[string]bool
	// unattributed: the data whose run is unknown, by unattributedEntry.id
	// (ADR 0096); found: what this Start found, to be recorded.
	unattributed map[string]unattributedEntry
	found        []unattributedEntry
	// keep: objects and groups (by unattributedEntry.id) found this Start
	// to be kept, before their records are written, with the runs (owner)
	// they are kept for: data whose run is unknown, and the data of runs
	// to be abandoned. See protects.
	keep map[string]map[string]bool
	// index is what protects looks keys up in, built from the records and
	// keep when stale is set (they changed).
	index atomic.Pointer[protectIndex]
	stale atomic.Bool
	// legacyIDs: the ids of runs without a generation in the logs this
	// Start read; readSnaps: the snapshot keys of every run it read (ADR
	// 0096, decision 4). Kept only to check names to delete.
	legacyIDs  map[string]bool
	readSnaps  map[string]bool
	readGroups map[string]bool
}

// catalogVersion 2 adds the data whose run is unknown (ADR 0096), 3 the
// snapshots of abandoned runs without a generation deleted by name, 4 the
// objects of groups being deleted by name.
const catalogVersion = 4

type catalogFile struct {
	Version      int                 `json:"version"`
	Entries      []preservation      `json:"entries"`
	Unattributed []unattributedEntry `json:"unattributed,omitempty"`
}

func (p preservation) name() AbandonRun {
	return AbandonRun{RunID: p.RunID, Tier: p.Tier, Generation: p.Generation}
}

// PreservedData is the data kept for an abandoned run (ADR 0095), as its
// preservation record says.
type PreservedData struct {
	// Run names the abandoned run, in the form Config.Abandon takes.
	Run         AbandonRun `json:"run"`
	AbandonedAt time.Time  `json:"abandoned_at"`
	// Snapshot and Blobs are the keys of its snapshot, and of the group of
	// its blobs, in their stores.
	Snapshot string `json:"snapshot"`
	Blobs    string `json:"blobs"`
	// Provable: the keys name its generation, so the data is the run's,
	// and Config.DeletePreserved can delete it. Otherwise whose data it
	// is is unknown (a run without a generation, ADR 0095, decision 3).
	Provable bool `json:"provable"`
	// RecordsInLog: when this engine started, the run's records were still
	// in its log; its data is not deleted until a Start finds them retired.
	RecordsInLog bool `json:"records_in_log"`
}

// Preserved lists the data kept for abandoned runs, by name, as this
// engine's Start found it. It lists the records in the catalog: one written
// before the catalog was kept is listed once Start has read its run's
// abandonment record from the log, or imported it (Config.ImportPreserved).
// A record whose log has retired and that was not imported is not listed.
func (e *Engine) Preserved() []PreservedData {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]PreservedData, 0, len(c.entries))
	for _, name := range slices.Sorted(maps.Keys(c.entries)) {
		p := c.entries[name]
		out = append(out, PreservedData{Run: p.name(), AbandonedAt: time.UnixMilli(p.AbandonedAt).UTC(),
			Snapshot: p.Snapshot, Blobs: p.Blobs, Provable: p.Provable, RecordsInLog: c.inLog[name]})
	}
	return out
}

// loadCatalog reads the catalog, once.
func (e *Engine) loadCatalog() error {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.loaded {
		return nil
	}
	c.entries, c.inLog, c.unattributed, c.keep = map[string]preservation{}, map[string]bool{}, map[string]unattributedEntry{}, map[string]map[string]bool{}
	c.stale.Store(true)
	data, err := e.snaps.Get(preservedCatalogKey)
	if errors.Is(err, blob.ErrNotFound) {
		c.loaded = true
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading the catalog of preservation records: %w", err)
	}
	var f catalogFile
	if err := json.Unmarshal(data, &f); err != nil {
		return fmt.Errorf("reading the catalog of preservation records: %w", err)
	}
	if f.Version < 1 || f.Version > catalogVersion {
		return fmt.Errorf("reading the catalog of preservation records: version %d is not known to this engine", f.Version)
	}
	for _, p := range f.Entries {
		c.entries[p.name().String()] = p
	}
	for _, u := range f.Unattributed {
		c.unattributed[u.id()] = u
	}
	c.loaded = true
	return nil
}

// saveCatalog replaces the catalog with entries and unattributed (c.mu
// held).
func (e *Engine) saveCatalog(entries map[string]preservation, unattributed map[string]unattributedEntry) error {
	f := catalogFile{Version: catalogVersion, Entries: make([]preservation, 0, len(entries))}
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		f.Entries = append(f.Entries, entries[name])
	}
	for _, id := range slices.Sorted(maps.Keys(unattributed)) {
		f.Unattributed = append(f.Unattributed, unattributed[id])
	}
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	return e.snaps.Put(preservedCatalogKey, data)
}

// catalogAdd adds p to the catalog, if it is not there.
func (e *Engine) catalogAdd(p preservation) error {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	name := p.name().String()
	if _, ok := c.entries[name]; ok {
		return nil
	}
	next := maps.Clone(c.entries)
	next[name] = p
	if err := e.saveCatalog(next, c.unattributed); err != nil {
		return err
	}
	c.entries = next
	c.stale.Store(true)
	return nil
}

// catalogRemove removes the entry of name.
func (e *Engine) catalogRemove(name string) error {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[name]; !ok {
		return nil
	}
	next := maps.Clone(c.entries)
	delete(next, name)
	if err := e.saveCatalog(next, c.unattributed); err != nil {
		return err
	}
	c.entries = next
	c.stale.Store(true)
	return nil
}

func (e *Engine) markInLog(n AbandonRun) {
	c := &e.catalog
	c.mu.Lock()
	c.inLog[n.String()] = true
	c.mu.Unlock()
}

// listed says whether the catalog has n's record.
func (e *Engine) listed(n AbandonRun) bool {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.entries[n.String()]
	return ok
}

// hasPreservation says whether n has a preservation record: in the
// catalog, or, written before the catalog was kept, at preservedKey (read
// so that data such a record keeps is kept, listed or not).
func (e *Engine) hasPreservation(n AbandonRun) (bool, error) {
	if e.listed(n) {
		return true, nil
	}
	_, err := e.snaps.Get(preservedKey(n))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, blob.ErrNotFound) {
		return false, nil
	}
	return false, err
}

// keepsSnapshot says whether n has a preservation record that still keeps
// its snapshot: one in the catalog whose snapshot was not deleted by name
// (ADR 0096), or one written before the catalog (which says nothing of a
// deletion).
func (e *Engine) keepsSnapshot(n AbandonRun) (bool, error) {
	c := &e.catalog
	c.mu.Lock()
	p, listed := c.entries[n.String()]
	c.mu.Unlock()
	if listed {
		return !p.SnapshotDeleted, nil
	}
	return e.hasPreservation(n)
}

// readPreservation reads the preservation record of n written before the
// catalog was kept; ok is false if there is none.
func (e *Engine) readPreservation(n AbandonRun) (p preservation, ok bool, err error) {
	data, err := e.snaps.Get(preservedKey(n))
	if errors.Is(err, blob.ErrNotFound) {
		return p, false, nil
	}
	if err != nil {
		return p, false, err
	}
	if err := json.Unmarshal(data, &p); err != nil {
		return p, false, fmt.Errorf("preservation record of %s: %w", n, err)
	}
	if p.name() != n {
		return p, false, fmt.Errorf("preservation record of %s names %s", n, p.name())
	}
	return p, true, nil
}

// applyPreservedNames imports and deletes as Config.ImportPreserved and
// Config.DeletePreserved name, after every shard is recovered. Every name
// to delete is checked before anything is deleted: a record that does not
// prove whose data its keys hold stops Start with nothing deleted. A store
// error stops Start: what was done stays done, and the next Start with
// the same names goes on from there.
func (e *Engine) applyPreservedNames() error {
	for _, n := range slices.Concat(e.cfg.ImportPreserved, e.cfg.DeletePreserved) {
		if err := e.importPreserved(n); err != nil {
			return fmt.Errorf("run %s: importing its preservation record: %w", n, err)
		}
	}
	var todo []preservation
	for _, n := range e.cfg.DeletePreserved {
		p, del, err := e.checkDelete(n)
		if err != nil {
			return fmt.Errorf("run %s: no preserved data is deleted: %w", n, err)
		}
		if del {
			todo = append(todo, p)
		}
	}
	for _, p := range todo {
		kept, err := e.deletePreserved(p)
		if err != nil {
			return fmt.Errorf("run %s: deleting its preserved data: %w", p.name(), err)
		}
		if kept {
			// The blob store cannot delete groups: nothing is deleted.
			for _, p := range todo {
				log.Printf("kairo: run %s: its data is kept: the blob store cannot delete the group %s", p.name(), p.Blobs)
			}
			return nil
		}
	}
	return nil
}

// importPreserved adds the preservation record of n to the catalog, if it
// is there and not listed yet.
func (e *Engine) importPreserved(n AbandonRun) error {
	c := &e.catalog
	c.mu.Lock()
	_, listed := c.entries[n.String()]
	c.mu.Unlock()
	if listed {
		return nil
	}
	p, ok, err := e.readPreservation(n)
	if err != nil {
		return err
	}
	if !ok {
		log.Printf("kairo: run %s: no preservation record: nothing kept for it to list (never abandoned, or its data was deleted)", n)
		return nil
	}
	if err := e.catalogAdd(p); err != nil {
		return err
	}
	log.Printf("kairo: run %s: its preservation record is listed", n)
	return nil
}

// checkDelete says whether the data kept for n is to be deleted now, and
// returns its record. An error says the record does not prove whose data
// its keys hold.
func (e *Engine) checkDelete(n AbandonRun) (p preservation, del bool, err error) {
	name := n.String()
	c := &e.catalog
	c.mu.Lock()
	p, listed := c.entries[name]
	inLog := c.inLog[name]
	c.mu.Unlock()
	switch {
	case !listed:
		log.Printf("kairo: run %s: nothing kept for it to delete (never abandoned, or its data was deleted)", n)
		return p, false, nil
	case !p.Provable:
		return p, false, fmt.Errorf("its record does not prove whose data its keys hold: it is not deleted by name (ADR 0095, decision 3)")
	}
	gen, ok := genOf(p.Generation)
	if !ok || p.Snapshot != snapKey(p.RunID, gen) || p.Blobs != runGroup(p.RunID, gen) {
		return p, false, fmt.Errorf("its record names keys that are not its generation's (snapshot %q, blobs %q)", p.Snapshot, p.Blobs)
	}
	// Its snapshot and group delete only its own: nothing kept for another
	// run at those keys, or under its group (which a group delete takes in
	// some stores).
	owner := runOwner(p.RunID, p.Generation)
	if e.keptBesides(storeSnapshots, p.Snapshot, false, owner) || e.keptBesides(storeBlobs, p.Blobs, true, owner) {
		return p, false, fmt.Errorf("deleting its snapshot %q or its blob group %q would delete data kept for another run", p.Snapshot, p.Blobs)
	}
	if inLog {
		log.Printf("kairo: run %s: its data is kept: its records are still in its log; name it again at a Start after they retire", n)
		return p, false, nil
	}
	return p, true, nil
}

// deletePreserved deletes the blobs and the snapshot kept for the run of
// p, then the record written before the catalog was kept, if any, then
// its entry in the catalog: each step only after the one before it is
// durable (ADR 0095, decision 4). kept: the blob store cannot delete
// groups, and nothing was deleted (the blobs go first).
func (e *Engine) deletePreserved(p preservation) (kept bool, err error) {
	n := p.name()
	g, ok := e.blobs.(blob.Grouper)
	if !ok {
		return true, nil
	}
	if err := g.DeleteGroup(p.Blobs); err != nil {
		if errors.Is(err, blob.ErrNoGroups) {
			return true, nil
		}
		return false, err
	}
	if err := e.snaps.Delete(p.Snapshot); err != nil && !errors.Is(err, blob.ErrNotFound) {
		return false, err
	}
	if err := e.snaps.Delete(preservedKey(n)); err != nil && !errors.Is(err, blob.ErrNotFound) {
		return false, err
	}
	if err := e.catalogRemove(n.String()); err != nil {
		return false, err
	}
	log.Printf("kairo: run %s: its kept snapshot and blobs are deleted, and its preservation record with them", n)
	return false, nil
}

// genOf is the generation that text names; ok is false for "legacy" or
// text that is not one.
func genOf(text string) (g runGen, ok bool) {
	b, err := hex.DecodeString(text)
	if err != nil || len(b) != len(g) {
		return g, false
	}
	copy(g[:], b)
	return g, !g.legacy()
}
