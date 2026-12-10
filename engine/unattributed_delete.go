package engine

import (
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"

	"github.com/r-hashi01/kairo/blob"
)

// Deleting data whose run is unknown (ADR 0096, decisions 3 to 5): an
// operator names objects, each by its store, its identifier and its
// fingerprint as Unattributed listed them, and Start deletes them once
// every name is checked. Only what can be proven not referenced is deleted.
// For now: the outputs kept before generations (kept_output_unverified),
// at a Start that restores no run that goes on. The engine never puts
// their keys in a state (it refers to a run's blobs in its group), and the
// old marker of such an output answers without reading it; but a run that
// goes on can build a reference to any key from its data (an input
// {"$blob": "$input.key"}), which cannot be told before it runs. Each is
// deleted only while its content is the one named, by a store that can
// (blob.ConditionalDeleter): no other.

// UnattributedObjectName names one object of data whose run is unknown, as
// Unattributed lists it: "<store>:<id>=<fingerprint>".
type UnattributedObjectName struct {
	Store       string
	ID          string
	Fingerprint string
}

func (n UnattributedObjectName) String() string { return n.Store + ":" + n.ID + "=" + n.Fingerprint }

// ParseUnattributedObjectName reads the form UnattributedObjectName.String
// writes.
func ParseUnattributedObjectName(s string) (UnattributedObjectName, error) {
	store, rest, ok := strings.Cut(s, ":")
	i := strings.LastIndexByte(rest, '=')
	if !ok || i <= 0 || (store != storeSnapshots && store != storeBlobs) {
		return UnattributedObjectName{}, fmt.Errorf("engine: delete %q: want <snapshots|blobs>:<id>=<fingerprint>", s)
	}
	n := UnattributedObjectName{Store: store, ID: rest[:i], Fingerprint: rest[i+1:]}
	if !strings.HasPrefix(n.Fingerprint, "sha256:") {
		return UnattributedObjectName{}, fmt.Errorf("engine: delete %q: the fingerprint is sha256:<hex>, as listed", s)
	}
	return n, nil
}

// noteRead notes a run read from a log, to check names to delete: its id
// if it has no generation, and its snapshot's key.
func (e *Engine) noteRead(x *recovered) {
	if len(e.cfg.DeleteUnattributed) == 0 {
		return // needed only to check the names
	}
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.legacyIDs == nil {
		c.legacyIDs, c.readSnaps, c.readGroups = map[string]bool{}, map[string]bool{}, map[string]bool{}
	}
	if x.meta.Gen.legacy() {
		c.legacyIDs[x.meta.RunID] = true
	}
	c.readSnaps[snapKey(x.meta.RunID, x.meta.Gen)] = true
	c.readGroups[runGroup(x.meta.RunID, x.meta.Gen)] = true
}

// unattributedDelete is a named object checked to be deleted: the store it
// is in and its key, whether it is still there, and how its record is
// updated once it is durably gone.
type unattributedDelete struct {
	name  UnattributedObjectName
	what  string // how the log names it
	store blob.Store
	key   string
	there bool
	done  func() error
	// For an object of a group: deleted by the name the store listed it
	// by, once its record says it is being deleted (before).
	group  bool
	before func() error
}

// can says whether d's store deletes it only while its content is the one
// named.
func (d unattributedDelete) can() bool {
	if d.group {
		return blob.CanDeleteListed(d.store)
	}
	return blob.CanDeleteIf(d.store)
}

// remove deletes d's object if match takes its content.
func (d unattributedDelete) remove(match func([]byte) bool) error {
	if d.group {
		return d.store.(blob.ListedDeleter).DeleteListed(d.key, d.name.ID, match)
	}
	return d.store.(blob.ConditionalDeleter).DeleteIf(d.key, match)
}

// deleteUnattributed deletes the objects Config.DeleteUnattributed names,
// after every shard is recovered and before the shards run. Every name is
// checked before anything is deleted; one that does not hold stops Start
// with nothing deleted. A store error after that stops Start too: the
// object's record stays listed, and the next Start with the same names
// goes on (an object already gone is not deleted again).
func (e *Engine) deleteUnattributed() error {
	if len(e.cfg.DeleteUnattributed) == 0 {
		return nil
	}
	defer func() {
		c := &e.catalog
		c.mu.Lock()
		c.legacyIDs, c.readSnaps, c.readGroups = nil, nil, nil // needed only to check the names
		c.mu.Unlock()
	}()
	listed, err := e.Unattributed()
	if err != nil {
		return fmt.Errorf("no data whose run is unknown is deleted: listing it: %w", err)
	}
	var todo []unattributedDelete
	for _, n := range e.cfg.DeleteUnattributed {
		d, ok, err := e.checkUnattributedDelete(n, listed)
		if err != nil {
			return fmt.Errorf("%s: no data whose run is unknown is deleted: %w", n, err)
		}
		if ok {
			todo = append(todo, d)
		}
	}
	// What only updates records (objects already durably gone) needs
	// neither: the names of what was deleted before do not stop a later
	// Start.
	for _, d := range todo {
		if !d.there {
			continue
		}
		if running := e.runningRuns(); len(running) > 0 {
			return fmt.Errorf("no data whose run is unknown is deleted: runs restored at this Start go on (%s, of %d), and one could refer to it", running[0], len(running))
		}
		if !d.can() {
			return fmt.Errorf("%s: no data whose run is unknown is deleted: its store does not delete an object only while its content is the one named", d.name)
		}
	}
	for _, d := range todo {
		if d.there && d.before != nil {
			if err := d.before(); err != nil {
				return fmt.Errorf("%s: recording that it is being deleted: %w", d.name, err)
			}
		}
		if d.there {
			want := d.name.Fingerprint
			err := d.remove(func(content []byte) bool { return objectOf(d.key, content).Fingerprint == want })
			switch {
			case errors.Is(err, blob.ErrNotFound):
				d.there = false // durably gone meanwhile: its record goes
			case errors.Is(err, blob.ErrChanged):
				return fmt.Errorf("%s: not deleted: its content changed after it was checked", d.name)
			case err != nil:
				return fmt.Errorf("%s: deleting it: %w", d.name, err)
			}
		}
		if err := d.done(); err != nil {
			return fmt.Errorf("%s: updating its record: %w", d.name, err)
		}
		if d.there {
			log.Printf("kairo: %s: deleted as the operator named it", d.what)
		} else {
			log.Printf("kairo: %s: already gone; its record is updated", d.what)
		}
	}
	return nil
}

// checkUnattributedDelete checks name (ADR 0096, decisions 3 and 4); ok
// is false for a name whose record is gone (deleted before), or kept.
func (e *Engine) checkUnattributedDelete(name UnattributedObjectName, listed []UnattributedData) (d unattributedDelete, ok bool, err error) {
	c := &e.catalog
	c.mu.Lock()
	entry, recorded := c.unattributed[name.Store+":"+name.ID]
	var abandoned preservation
	snapshot := false
	if name.Store == storeSnapshots {
		for _, p := range c.entries {
			if !p.Provable && !p.SnapshotDeleted && p.Snapshot == name.ID {
				abandoned, snapshot = p, true
			}
		}
	}
	c.mu.Unlock()
	switch {
	case snapshot:
		return e.checkSnapshotDelete(name, abandoned)
	case recorded && !entry.Group && entry.Reason == reasonKeptOutputUnverified:
		return e.checkKeptDelete(name, entry)
	}
	if name.Store == storeBlobs {
		if g, ok := e.groupOfObject(name, listed); ok {
			return e.checkGroupObjectDelete(name, g)
		}
	}
	// Named as listed, but not an object that can be deleted: the key of a
	// group itself.
	for _, l := range listed {
		if l.Store != name.Store || l.Reason == reasonKeptOutputUnverified || (l.Store == storeSnapshots && l.Reason == reasonAbandonedWithoutGeneration) {
			continue
		}
		for _, o := range l.Objects {
			if o.ID == name.ID {
				return d, false, fmt.Errorf("data kept as %s (%s) is not deleted yet: that nothing refers to it cannot be proven yet", l.Reason, l.Key)
			}
		}
		if l.Key == name.ID {
			return d, false, fmt.Errorf("data kept as %s (%s) is not deleted yet: that nothing refers to it cannot be proven yet", l.Reason, l.Key)
		}
	}
	if recorded {
		return d, false, fmt.Errorf("data kept as %s is not deleted yet: that nothing refers to it cannot be proven yet", entry.Reason)
	}
	// Not listed, and not recorded: passed over only if the store has
	// nothing there, read by a name known to be a key. One is where the
	// store's listing gives keys (SQL, memory), or a key of what is deleted
	// by its key (an output kept before generations, a snapshot). A name a
	// listing gave elsewhere (an encrypted store's inner name, a
	// directory's hash of a key) is not read by Get where it is, and so
	// cannot be told gone.
	if !e.isKey(name) {
		return d, false, errors.New("not listed: whether the store holds an object by that name cannot be told")
	}
	switch _, err := e.storeOf(name.Store).Get(name.ID); {
	case errors.Is(err, blob.ErrNotFound):
		log.Printf("kairo: %s: not listed, and not in the store: nothing to delete", name)
		return d, false, nil
	case err != nil:
		return d, false, fmt.Errorf("not listed, and whether the store holds it cannot be told: %w", err)
	}
	return d, false, errors.New("not listed, but the store holds an object at that key: whose it is is not recorded")
}

// isKey says whether name's identifier is known to be a key of its store.
func (e *Engine) isKey(name UnattributedObjectName) bool {
	switch {
	case blob.ListedNamesAreKeys(e.storeOf(name.Store)):
		return true
	case name.Store == storeBlobs:
		return strings.HasPrefix(name.ID, "kept/")
	default:
		return strings.HasPrefix(name.ID, "snap/")
	}
}

func (e *Engine) storeOf(store string) blob.Store {
	if store == storeSnapshots {
		return e.snaps
	}
	return e.blobs
}

// checkKeptDelete checks a name of an output kept before generations.
func (e *Engine) checkKeptDelete(name UnattributedObjectName, entry unattributedEntry) (d unattributedDelete, ok bool, err error) {
	c := &e.catalog
	c.mu.Lock()
	legacy := c.legacyIDs[entry.RunID]
	c.mu.Unlock()
	d = unattributedDelete{name: name, what: fmt.Sprintf("%s %s (run %s, %s)", entry.Store, entry.Key, entry.RunID, entry.Reason),
		store: e.blobs, key: entry.Key, done: func() error { return e.catalogRemoveUnattributed(entry.id()) }}
	there, err := e.checkObject(name, e.blobs, entry.Key)
	if err != nil || there == nil {
		return d, false, err
	}
	if !*there {
		return d, true, nil
	}
	if legacy {
		return d, false, fmt.Errorf("a run %s without a generation is in a log: it may use the key", entry.RunID)
	}
	if e.keptBesides(entry.Store, entry.Key, false, entry.owner()) {
		return d, false, errors.New("it is also kept for another run")
	}
	d.there = true
	return d, true, nil
}

// checkSnapshotDelete checks a name of the snapshot of an abandoned run
// without a generation. Its key is that of every run of its id without a
// generation, and of the run "x" of generation g for an id "x#<g>": no run
// read from any log may have it, and no run of its id without one may be
// in a log. Only the snapshot is deleted: its preservation record, and the
// blobs it keeps, stay.
func (e *Engine) checkSnapshotDelete(name UnattributedObjectName, p preservation) (d unattributedDelete, ok bool, err error) {
	c := &e.catalog
	c.mu.Lock()
	legacy, read := c.legacyIDs[p.RunID], c.readSnaps[p.Snapshot]
	c.mu.Unlock()
	d = unattributedDelete{name: name, what: fmt.Sprintf("snapshots %s (abandoned run %s, %s)", p.Snapshot, p.name(), reasonAbandonedWithoutGeneration),
		store: e.snaps, key: p.Snapshot, done: func() error { return e.catalogSnapshotDeleted(p.Snapshot) }}
	there, err := e.checkObject(name, e.snaps, p.Snapshot)
	if err != nil || there == nil {
		return d, false, err
	}
	if !*there {
		return d, true, nil
	}
	if legacy {
		return d, false, fmt.Errorf("a run %s without a generation is in a log: it may use the key", p.RunID)
	}
	if read {
		return d, false, errors.New("a run read from a log has that snapshot key")
	}
	if e.keptBesides(storeSnapshots, p.Snapshot, false, runOwner(p.RunID, p.Generation)) {
		return d, false, errors.New("it is also kept for another run")
	}
	d.there = true
	return d, true, nil
}

// checkObject reads the object at key in store, recorded as data whose run
// is unknown: there (true) with the content named, durably gone (false), or
// nil if it is not seen and the store cannot confirm it is durably gone (a
// delete not yet durable could bring it back after a crash): its record is
// then kept.
func (e *Engine) checkObject(name UnattributedObjectName, store blob.Store, key string) (*bool, error) {
	if err := e.Fenced(); err != nil {
		return nil, err
	}
	data, err := store.Get(key)
	switch {
	case errors.Is(err, blob.ErrNotFound):
		gone, err := durablyGone(store, key)
		if err != nil {
			return nil, err
		}
		if !gone {
			log.Printf("kairo: %s: not seen in the store, but the store cannot confirm it is durably gone: its record is kept", name)
			return nil, nil
		}
		f := false
		return &f, nil
	case err != nil:
		return nil, fmt.Errorf("reading it: %w", err)
	}
	if got := objectOf(key, data).Fingerprint; got != name.Fingerprint {
		return nil, fmt.Errorf("its content is not the one named (fingerprint %s now)", got)
	}
	t := true
	return &t, nil
}

// catalogRemoveUnattributed removes the record of id.
func (e *Engine) catalogRemoveUnattributed(id string) error {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.unattributed[id]; !ok {
		return nil
	}
	next := make(map[string]unattributedEntry, len(c.unattributed))
	for k, v := range c.unattributed {
		if k != id {
			next[k] = v
		}
	}
	if err := e.saveCatalog(c.entries, next); err != nil {
		return err
	}
	c.unattributed = next
	delete(c.keep, id)
	c.stale.Store(true)
	return nil
}

// durablyGone says whether store confirms that key is durably not there: a
// store that deletes conditionally says so (blob.ConditionalDeleter returns
// ErrNotFound only then), asked to delete nothing. Another cannot confirm
// it. Content there now is an error: it was not checked.
func durablyGone(store blob.Store, key string) (bool, error) {
	cd, ok := store.(blob.ConditionalDeleter)
	if !ok || !blob.CanDeleteIf(store) {
		return false, nil
	}
	switch err := cd.DeleteIf(key, func([]byte) bool { return false }); {
	case errors.Is(err, blob.ErrNotFound):
		return true, nil
	case errors.Is(err, blob.ErrChanged):
		return false, errors.New("it is in the store again, with content not checked")
	default:
		return false, fmt.Errorf("confirming it is gone: %w", err)
	}
}

// runningRuns returns the runs restored at this Start that go on (not
// finished), by id.
func (e *Engine) runningRuns() []string {
	var out []string
	for _, s := range e.shards {
		for id, r := range s.runs {
			if !r.done {
				out = append(out, id)
			}
		}
	}
	slices.Sort(out)
	return out
}

// catalogSnapshotDeleted records that the snapshot at key was deleted, in
// every preservation record of a run without a generation that keeps it
// (one id's runs abandoned in two tiers share it), in one update: the
// records stay, for the blobs they keep.
func (e *Engine) catalogSnapshotDeleted(key string) error {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	next := maps.Clone(c.entries)
	changed := false
	for name, p := range next {
		if !p.Provable && !p.SnapshotDeleted && p.Snapshot == key {
			p.SnapshotDeleted = true
			next[name], changed = p, true
		}
	}
	if !changed {
		return nil
	}
	if err := e.saveCatalog(next, c.unattributed); err != nil {
		return err
	}
	c.entries = next
	c.stale.Store(true)
	return nil
}

// groupObject is where a named object of a group is: the group's record,
// its fingerprint as listed now ("" if it is not listed), and the one
// recorded when it was named before ("" if it was not).
type groupObject struct {
	group, runID, reason, owner string
	listed, named               string
}

// groupOfObject finds the group whose object name names: listed now, or
// recorded as being deleted.
func (e *Engine) groupOfObject(name UnattributedObjectName, listed []UnattributedData) (groupObject, bool) {
	var g groupObject
	found := false
	for _, l := range listed {
		if !l.Group || l.Store != storeBlobs {
			continue
		}
		for _, o := range l.Objects {
			if o.ID == name.ID {
				g.group, g.runID, g.reason, g.listed, found = l.Key, l.RunID, l.Reason, o.Fingerprint, true
			}
		}
	}
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, u := range c.unattributed {
		if fp, ok := u.Deleting[name.ID]; ok && u.Group && (!found || u.Key == g.group) {
			g.group, g.runID, g.reason, g.named, found = u.Key, u.RunID, u.Reason, fp, true
		}
	}
	for _, p := range c.entries {
		if fp, ok := p.BlobsDeleting[name.ID]; ok && !p.Provable && (!found || p.Blobs == g.group) {
			g.group, g.runID, g.reason, g.named, found = p.Blobs, p.RunID, reasonAbandonedWithoutGeneration, fp, true
		}
	}
	if !found {
		return g, false
	}
	// The run it is kept for: its records name it the same way.
	g.owner = runOwner(g.runID, "legacy")
	if u, ok := c.unattributed[storeBlobs+":"+g.group]; ok {
		g.owner = u.owner()
	}
	return g, true
}

// checkGroupObjectDelete checks a name of an object of a group of data
// whose run is unknown: the blobs of a run from before cleanup records, or
// of an abandoned run without a generation. The group's key is that of
// every run of its id without a generation, and of the run "x" of
// generation g for an id "x#<g>": no run read from any log may have it,
// and no run of its id without one may be in a log. The object is deleted
// by the name the store listed it by, once its record says it is being
// deleted: a Start that stops midway goes on from there, the same name
// found durably gone or deleted then.
func (e *Engine) checkGroupObjectDelete(name UnattributedObjectName, g groupObject) (d unattributedDelete, ok bool, err error) {
	c := &e.catalog
	c.mu.Lock()
	legacy, read := c.legacyIDs[g.runID], c.readGroups[g.group]
	c.mu.Unlock()
	d = unattributedDelete{name: name, what: fmt.Sprintf("blobs %s of %s (run %s, %s)", name.ID, g.group, g.runID, g.reason),
		store: e.blobs, key: g.group, group: true, done: func() error { return nil },
		before: func() error { return e.catalogDeleting(g.group, name.ID, name.Fingerprint) }}
	if err := e.Fenced(); err != nil {
		return d, false, err
	}
	if g.listed == "" {
		// Named before, not listed now: gone, if the store confirms it is
		// durably gone; its record is kept otherwise.
		if !blob.CanDeleteListed(e.blobs) {
			log.Printf("kairo: %s: not seen in the store, but the store cannot confirm it is durably gone: its record is kept", name)
			return d, false, nil
		}
		switch err := e.blobs.(blob.ListedDeleter).DeleteListed(g.group, name.ID, func([]byte) bool { return false }); {
		case errors.Is(err, blob.ErrNotFound):
			log.Printf("kairo: %s: already deleted", d.what)
			return d, false, nil
		case errors.Is(err, blob.ErrChanged):
			return d, false, errors.New("it is in the store, but was not listed")
		default:
			return d, false, fmt.Errorf("confirming it is gone: %w", err)
		}
	}
	if g.listed != name.Fingerprint {
		return d, false, fmt.Errorf("its content is not the one named (fingerprint %s now)", g.listed)
	}
	// Named before with another fingerprint (its content changed since): the
	// name checked against what is listed now records the new one (before).
	if legacy {
		return d, false, fmt.Errorf("a run %s without a generation is in a log: it may use the key", g.runID)
	}
	if read {
		return d, false, errors.New("a run read from a log has that blob group")
	}
	if e.keptBesides(storeBlobs, g.group, false, g.owner) {
		return d, false, errors.New("its group is also kept for another run")
	}
	d.there = true
	return d, true, nil
}

// catalogDeleting records, in every record of group, that its object name
// is being deleted with fingerprint, in one update.
func (e *Engine) catalogDeleting(group, name, fingerprint string) error {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	entries, unattributed := maps.Clone(c.entries), maps.Clone(c.unattributed)
	changed := false
	for k, p := range entries {
		if !p.Provable && p.Blobs == group && p.BlobsDeleting[name] != fingerprint {
			p.BlobsDeleting = maps.Clone(p.BlobsDeleting)
			if p.BlobsDeleting == nil {
				p.BlobsDeleting = map[string]string{}
			}
			p.BlobsDeleting[name] = fingerprint
			entries[k], changed = p, true
		}
	}
	for k, u := range unattributed {
		if u.Group && u.Store == storeBlobs && u.Key == group && u.Deleting[name] != fingerprint {
			u.Deleting = maps.Clone(u.Deleting)
			if u.Deleting == nil {
				u.Deleting = map[string]string{}
			}
			u.Deleting[name] = fingerprint
			unattributed[k], changed = u, true
		}
	}
	if !changed {
		return nil
	}
	if err := e.saveCatalog(entries, unattributed); err != nil {
		return err
	}
	c.entries, c.unattributed = entries, unattributed
	return nil
}
