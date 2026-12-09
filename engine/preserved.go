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
	"time"

	"github.com/r-hashi01/kairo/blob"
)

// The catalog of preservation records (ADR 0095). A preservation record is
// an object of the snapshot store, at preservedKey; the stores do not list
// their keys (a directory names its files by the keys' hashes; encryption
// hides the keys), so the records are also kept, whole, in one object at a
// known key, replaced atomically. Preserved lists them from there.
//
// Only the store's owner changes it, during Start, under mu. A record is
// added after the object is written, and removed only once the run's data
// and the object are deleted: a Start stopped midway leaves either the
// object to add again, or the entry to delete again, never an entry whose
// object a later import would bring back after its data went.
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
}

type catalogFile struct {
	Version int            `json:"version"`
	Entries []preservation `json:"entries"`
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
	c.entries, c.inLog = map[string]preservation{}, map[string]bool{}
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
	if f.Version != 1 {
		return fmt.Errorf("reading the catalog of preservation records: version %d is not known to this engine", f.Version)
	}
	for _, p := range f.Entries {
		c.entries[p.name().String()] = p
	}
	c.loaded = true
	return nil
}

// saveCatalog replaces the catalog with entries (c.mu held).
func (e *Engine) saveCatalog(entries map[string]preservation) error {
	f := catalogFile{Version: 1, Entries: make([]preservation, 0, len(entries))}
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		f.Entries = append(f.Entries, entries[name])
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
	if err := e.saveCatalog(next); err != nil {
		return err
	}
	c.entries = next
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
	if err := e.saveCatalog(next); err != nil {
		return err
	}
	c.entries = next
	return nil
}

func (e *Engine) markInLog(n AbandonRun) {
	c := &e.catalog
	c.mu.Lock()
	c.inLog[n.String()] = true
	c.mu.Unlock()
}

// readPreservation reads the preservation record of n; ok is false if
// there is none.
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
// Config.DeletePreserved name, after every shard is recovered. A store
// error stops Start: what was done stays done, and the next Start with the
// same names goes on from there.
func (e *Engine) applyPreservedNames() error {
	for _, n := range slices.Concat(e.cfg.ImportPreserved, e.cfg.DeletePreserved) {
		if err := e.importPreserved(n); err != nil {
			return fmt.Errorf("run %s: importing its preservation record: %w", n, err)
		}
	}
	for _, n := range e.cfg.DeletePreserved {
		if err := e.deletePreserved(n); err != nil {
			return fmt.Errorf("run %s: deleting its preserved data: %w", n, err)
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

// deletePreserved deletes the blobs and the snapshot kept for n, then its
// preservation record, then its entry in the catalog: each step only after
// the one before it is durable (ADR 0095, decision 4). The entry is the
// record's copy; the keys are checked to be those of its generation.
func (e *Engine) deletePreserved(n AbandonRun) error {
	name := n.String()
	c := &e.catalog
	c.mu.Lock()
	p, listed := c.entries[name]
	inLog := c.inLog[name]
	c.mu.Unlock()
	switch {
	case !listed:
		log.Printf("kairo: run %s: nothing kept for it to delete (never abandoned, or its data was deleted)", n)
		return nil
	case !p.Provable:
		return fmt.Errorf("its record does not prove whose data its keys hold: it is not deleted by name (ADR 0095, decision 3)")
	case inLog:
		log.Printf("kairo: run %s: its data is kept: its records are still in its log; name it again at a Start after they retire", n)
		return nil
	}
	gen, ok := genOf(p.Generation)
	if !ok || p.Snapshot != snapKey(p.RunID, gen) || p.Blobs != runGroup(p.RunID, gen) {
		return fmt.Errorf("its record names keys that are not its generation's (snapshot %q, blobs %q)", p.Snapshot, p.Blobs)
	}
	// The blobs first: a store that cannot delete groups is found before
	// anything is deleted, and the data is kept whole.
	g, ok := e.blobs.(blob.Grouper)
	if !ok {
		log.Printf("kairo: run %s: its data is kept: the blob store cannot delete the group %s", n, p.Blobs)
		return nil
	}
	if err := g.DeleteGroup(p.Blobs); err != nil {
		if errors.Is(err, blob.ErrNoGroups) {
			log.Printf("kairo: run %s: its data is kept: the blob store cannot delete the group %s", n, p.Blobs)
			return nil
		}
		return err
	}
	if err := e.snaps.Delete(p.Snapshot); err != nil && !errors.Is(err, blob.ErrNotFound) {
		return err
	}
	if err := e.snaps.Delete(preservedKey(n)); err != nil && !errors.Is(err, blob.ErrNotFound) {
		return err
	}
	if err := e.catalogRemove(name); err != nil {
		return err
	}
	log.Printf("kairo: run %s: its kept snapshot and blobs are deleted, and its preservation record with them", n)
	return nil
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
