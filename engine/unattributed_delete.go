package engine

import (
	"errors"
	"fmt"
	"log"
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

// noteLegacyID notes that a run of id without a generation is in a log.
func (e *Engine) noteLegacyID(id string) {
	if len(e.cfg.DeleteUnattributed) == 0 {
		return // needed only to check the names
	}
	c := &e.catalog
	c.mu.Lock()
	if c.legacyIDs == nil {
		c.legacyIDs = map[string]bool{}
	}
	c.legacyIDs[id] = true
	c.mu.Unlock()
}

// unattributedDelete is a named object checked to be deleted: the record
// it belongs to, and whether the object is still there.
type unattributedDelete struct {
	name  UnattributedObjectName
	entry unattributedEntry
	there bool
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
	// What only removes records (objects already gone) needs neither: the
	// names of what was deleted before do not stop a later Start.
	if slices.ContainsFunc(todo, func(d unattributedDelete) bool { return d.there }) {
		if running := e.runningRuns(); len(running) > 0 {
			return fmt.Errorf("no data whose run is unknown is deleted: runs restored at this Start go on (%s, of %d), and one could refer to it", running[0], len(running))
		}
		if !blob.CanDeleteIf(e.blobs) {
			return errors.New("no data whose run is unknown is deleted: the blob store does not delete an object only while its content is the one named")
		}
	}
	cd, _ := e.blobs.(blob.ConditionalDeleter)
	for _, d := range todo {
		if d.there {
			want := d.name.Fingerprint
			err := cd.DeleteIf(d.entry.Key, func(content []byte) bool { return objectOf(d.entry.Key, content).Fingerprint == want })
			switch {
			case errors.Is(err, blob.ErrNotFound):
				d.there = false // gone meanwhile: its record goes
			case errors.Is(err, blob.ErrChanged):
				return fmt.Errorf("%s: not deleted: its content changed after it was checked", d.name)
			case err != nil:
				return fmt.Errorf("%s: deleting it: %w", d.name, err)
			}
		}
		if err := e.catalogRemoveUnattributed(d.entry.id()); err != nil {
			return fmt.Errorf("%s: removing its record: %w", d.name, err)
		}
		if d.there {
			log.Printf("kairo: %s %s (run %s, %s): deleted as the operator named it", d.entry.Store, d.entry.Key, d.entry.RunID, d.entry.Reason)
		} else {
			log.Printf("kairo: %s %s (run %s, %s): already gone; its record is removed", d.entry.Store, d.entry.Key, d.entry.RunID, d.entry.Reason)
		}
	}
	c := &e.catalog
	c.mu.Lock()
	c.legacyIDs = nil // needed only to check the names
	c.mu.Unlock()
	return nil
}

// checkUnattributedDelete checks name (ADR 0096, decisions 3 and 4); ok
// is false for a name whose record is gone (deleted before).
func (e *Engine) checkUnattributedDelete(name UnattributedObjectName, listed []UnattributedData) (d unattributedDelete, ok bool, err error) {
	c := &e.catalog
	c.mu.Lock()
	entry, recorded := c.unattributed[name.Store+":"+name.ID]
	legacy := c.legacyIDs[entry.RunID]
	c.mu.Unlock()
	if !recorded || entry.Group || entry.Reason != reasonKeptOutputUnverified {
		// Named as listed, but not an output kept before generations: an
		// object of a group, or the snapshot of an abandoned run without a
		// generation. That nothing refers to those cannot be proven yet.
		for _, l := range listed {
			if l.Store != name.Store || l.Reason == reasonKeptOutputUnverified {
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
		if !recorded {
			// Gone, as a Start before deleted it, only if the store says so.
			s := e.blobs
			if name.Store == storeSnapshots {
				s = e.snaps
			}
			switch _, err := s.Get(name.ID); {
			case errors.Is(err, blob.ErrNotFound):
				log.Printf("kairo: %s: not listed, and not in the store: nothing to delete", name)
				return d, false, nil
			case err != nil:
				return d, false, fmt.Errorf("not listed, and whether the store holds it cannot be told: %w", err)
			}
			return d, false, errors.New("not listed, but the store holds an object at that key: whose it is is not recorded")
		}
		return d, false, fmt.Errorf("data kept as %s is not deleted yet: that nothing refers to it cannot be proven yet", entry.Reason)
	}
	if err := e.Fenced(); err != nil {
		return d, false, err
	}
	data, err := e.blobs.Get(entry.Key)
	switch {
	case errors.Is(err, blob.ErrNotFound):
		// Not seen (a Start that stopped after deleting it?). Its record goes
		// only if the store confirms it is durably gone: a delete not yet
		// durable could bring it back after a crash.
		gone, err := e.durablyGone(entry.Key)
		if err != nil {
			return d, false, err
		}
		if !gone {
			log.Printf("kairo: %s: not seen in the store, but the store cannot confirm it is durably gone: its record is kept", name)
			return d, false, nil
		}
		return unattributedDelete{name: name, entry: entry}, true, nil
	case err != nil:
		return d, false, fmt.Errorf("reading it: %w", err)
	}
	if got := objectOf(entry.Key, data).Fingerprint; got != name.Fingerprint {
		return d, false, fmt.Errorf("its content is not the one named (fingerprint %s now)", got)
	}
	if legacy {
		return d, false, fmt.Errorf("a run %s without a generation is in a log: it may use the key", entry.RunID)
	}
	if e.keptBesides(entry.Store, entry.Key, false, entry.owner()) {
		return d, false, errors.New("it is also kept for another run")
	}
	return unattributedDelete{name: name, entry: entry, there: true}, true, nil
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

// durablyGone says whether the blob store confirms that key is durably not
// there: a store that deletes conditionally says so (blob.ConditionalDeleter
// returns ErrNotFound only then), asked to delete nothing. Another cannot
// confirm it. Content there now is an error: it was not checked.
func (e *Engine) durablyGone(key string) (bool, error) {
	cd, ok := e.blobs.(blob.ConditionalDeleter)
	if !ok || !blob.CanDeleteIf(e.blobs) {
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
