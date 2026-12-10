package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/r-hashi01/kairo/blob"
)

// Data whose run is unknown (ADR 0094, decision 6; ADR 0096): kept, never
// deleted by the engine on its own. What keeps it is recorded in the
// catalog (preserved.go) while the engine can still read why it is kept:
//
//   - the checkpoint of a run from before cleanup records, with no start
//     record and no snapshot (ADR 0090, decision 3): its blob group;
//   - a finished-run marker from before generations that kept the run's
//     output, expired or not, while it is in the done log (ADR 0092,
//     decision 3): that output;
//   - an abandoned run without a generation (ADR 0095, decision 3): its
//     preservation record names its snapshot and blob group.
//
// Each shard's recovery records what it found before any of it can
// retire (the expired markers at the end of the recovery, the logs once
// the shard runs): if the record cannot be written, Start stops, and the
// next Start reads it again. Data whose evidence retired before it was
// recorded is not listed.

// Reasons data whose run is unknown is kept.
const (
	reasonCleanupUnverified          = "cleanup_unverified"
	reasonKeptOutputUnverified       = "kept_output_unverified"
	reasonAbandonedWithoutGeneration = "abandoned_without_generation"
)

// Stores data is in.
const (
	storeSnapshots = "snapshots"
	storeBlobs     = "blobs"
)

type unattributedEntry struct {
	Reason     string `json:"reason"`
	RunID      string `json:"run_id"`
	Generation string `json:"generation,omitempty"` // "" for none
	Tier       string `json:"tier,omitempty"`
	Store      string `json:"store"`
	// Key is the object's key, or, if Group, the group's.
	Key     string `json:"key"`
	Group   bool   `json:"group,omitempty"`
	FoundAt int64  `json:"found_at"`
	// Deleting: for a group, its objects (by the names the store listed
	// them by) the operator named to delete, with their fingerprints,
	// recorded before each is deleted.
	Deleting map[string]string `json:"deleting,omitempty"`
}

func (u unattributedEntry) id() string { return u.Store + ":" + u.Key }

// UnattributedData is data whose run is unknown (ADR 0096): an object, or
// a group of objects, and why it is kept.
type UnattributedData struct {
	// Reason: cleanup_unverified (a run from before cleanup records, ADR
	// 0090), kept_output_unverified (an output kept before generations,
	// ADR 0092) or abandoned_without_generation (ADR 0095).
	Reason string `json:"reason"`
	RunID  string `json:"run_id"`
	Tier   string `json:"tier,omitempty"`
	// Store is the store it is in: snapshots or blobs. Key is the key of
	// the object, or, if Group, of the group.
	Store string `json:"store"`
	Key   string `json:"key"`
	Group bool   `json:"group,omitempty"`
	// Objects are the objects there now, each by an identifier and the
	// fingerprint of its content.
	Objects []UnattributedObject `json:"objects"`
	// Unlisted: the store cannot list the group's objects. They are kept.
	Unlisted bool `json:"unlisted,omitempty"`
}

// UnattributedObject is one object of data whose run is unknown: an
// identifier, valid in its store while the object is there (the key of a
// single object; for an object of a group, the store's name for it, which
// need not tell its key), the fingerprint of its content as read, and its
// size.
type UnattributedObject struct {
	ID          string `json:"id"`
	Fingerprint string `json:"fingerprint"`
	Size        int    `json:"size"`
}

// noteUnattributed notes data whose run is unknown that a shard's recovery
// found, to be recorded before its evidence can retire.
func (e *Engine) noteUnattributed(u unattributedEntry) {
	c := &e.catalog
	c.mu.Lock()
	c.found = append(c.found, u)
	c.keepFor(u.id(), u.owner())
	c.mu.Unlock()
}

// keepRunData notes that the snapshot and blobs of id's generation gen are
// to be kept for that run (to be abandoned), before its preservation
// record is written.
func (e *Engine) keepRunData(id string, gen runGen) {
	c := &e.catalog
	c.mu.Lock()
	owner := runOwner(id, gen.String())
	c.keepFor(storeSnapshots+":"+snapKey(id, gen), owner)
	c.keepFor(storeBlobs+":"+runGroup(id, gen), owner)
	c.mu.Unlock()
}

// keepFor notes that the object or group id is kept for owner (c.mu held).
func (c *preservedCatalog) keepFor(id, owner string) {
	if c.keep[id] == nil {
		c.keep[id] = map[string]bool{}
	}
	c.keep[id][owner] = true
	c.stale.Store(true)
}

// runOwner names the run data is kept for: its id and generation text.
func runOwner(id, gen string) string { return id + "@" + gen }

func (u unattributedEntry) owner() string {
	gen := u.Generation
	if gen == "" {
		gen = "legacy"
	}
	return runOwner(u.RunID, gen)
}

// protectIndex looks up the kept objects and groups by their keys.
type protectIndex struct {
	owners map[storeKey][]string // the runs each is kept for
	blobs  []string              // the keys kept in the blob store, in order
}

type storeKey struct{ store, key string }

// protectIndex returns the index, built again if the records changed.
func (e *Engine) protectIndex() *protectIndex {
	c := &e.catalog
	if idx := c.index.Load(); idx != nil && !c.stale.Load() {
		return idx
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if idx := c.index.Load(); idx != nil && !c.stale.Load() {
		return idx
	}
	c.stale.Store(false)
	idx := &protectIndex{owners: map[storeKey][]string{}}
	add := func(k storeKey, owner string) {
		if !slices.Contains(idx.owners[k], owner) {
			idx.owners[k] = append(idx.owners[k], owner)
		}
	}
	for _, p := range c.entries {
		owner := runOwner(p.RunID, p.Generation)
		if !p.SnapshotDeleted { // deleted by name: nothing of it at the key
			add(storeKey{storeSnapshots, p.Snapshot}, owner)
		}
		add(storeKey{storeBlobs, p.Blobs}, owner)
	}
	for _, u := range c.unattributed {
		add(storeKey{u.Store, u.Key}, u.owner())
	}
	for id, owners := range c.keep {
		store, key, _ := strings.Cut(id, ":")
		for owner := range owners {
			add(storeKey{store, key}, owner)
		}
	}
	for k := range idx.owners {
		if k.store == storeBlobs {
			idx.blobs = append(idx.blobs, k.key)
		}
	}
	slices.Sort(idx.blobs)
	c.index.Store(idx)
	return idx
}

// protects says whether deleting the object, or the group, at key in
// store would delete data that is kept: recorded in the catalog (data
// whose run is unknown, or the data of an abandoned run), or found to be
// kept this Start. It matches the keys themselves, not the run asking:
// keys of different runs can be the same (the run without a generation
// "x#<g>" and the run "x" of generation g), so a run's cleanup deletes
// nothing kept for another (ADR 0095, 0096). A group's delete takes, in
// some stores, the groups under it as well (run/a takes run/a/b): it is
// kept if anything kept is in or under it. Each shard's loadRecovery notes
// what it finds before any shard cleans up. A lookup does not grow with
// the number of records beyond a binary search (ADR 0041).
func (e *Engine) protects(store, key string, group bool) bool {
	idx := e.protectIndex()
	if len(idx.owners) == 0 {
		return false
	}
	if _, ok := idx.owners[storeKey{store, key}]; ok {
		return true
	}
	if !group || store != storeBlobs {
		return false
	}
	return idx.under(key)
}

// under says whether a kept blob key is under key ("key/..."): the first
// key not before key + "/", found by a binary search without building it.
func (idx *protectIndex) under(key string) bool {
	i, _ := slices.BinarySearchFunc(idx.blobs, key, compareToDir)
	return i < len(idx.blobs) && len(idx.blobs[i]) > len(key) && idx.blobs[i][len(key)] == '/' && strings.HasPrefix(idx.blobs[i], key)
}

// compareToDir compares e with dir + "/".
func compareToDir(e, dir string) int {
	n := min(len(e), len(dir))
	if c := strings.Compare(e[:n], dir[:n]); c != 0 {
		return c
	}
	if len(e) <= len(dir) {
		return -1 // e is dir, or a prefix of it
	}
	switch b := e[len(dir)]; {
	case b < '/':
		return -1
	case b > '/':
		return 1
	case len(e) == len(dir)+1:
		return 0
	}
	return 1
}

// keptBesides says whether deleting the object, or the group, at key in
// store would delete data kept for a run other than owner: what protects
// looks for, but not what is kept for owner itself at key.
func (e *Engine) keptBesides(store, key string, group bool, owner string) bool {
	idx := e.protectIndex()
	for _, o := range idx.owners[storeKey{store, key}] {
		if o != owner {
			return true
		}
	}
	return group && store == storeBlobs && idx.under(key)
}

// keptForOthers returns the runs, other than owner, that the object at key
// in store is kept for.
func (e *Engine) keptForOthers(store, key, owner string) []string {
	var out []string
	for _, o := range e.protectIndex().owners[storeKey{store, key}] {
		if o != owner {
			out = append(out, o)
		}
	}
	return out
}

// recordUnattributed adds to the catalog what recovery found and it does
// not have, at once.
//
// An output kept before generations that is not there is not recorded: its
// marker stays in the done log after the output is deleted (by the
// operator, ADR 0096), and nothing is kept for it any more.
func (e *Engine) recordUnattributed() error {
	c := &e.catalog
	c.mu.Lock()
	var check []unattributedEntry
	for _, u := range c.found {
		if _, ok := c.unattributed[u.id()]; !ok && u.Reason == reasonKeptOutputUnverified {
			check = append(check, u)
		}
	}
	c.mu.Unlock()
	gone := map[string]bool{}
	for _, u := range check {
		if _, err := e.blobs.Get(u.Key); errors.Is(err, blob.ErrNotFound) {
			gone[u.id()] = true
		} else if err != nil {
			return fmt.Errorf("recording the data whose run is unknown: reading %s: %w", u.Key, err)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	next := maps.Clone(c.unattributed)
	for _, u := range c.found {
		if _, ok := next[u.id()]; !ok && !gone[u.id()] {
			next[u.id()] = u
		}
	}
	c.found = nil
	if len(next) == len(c.unattributed) {
		return nil
	}
	if err := e.saveCatalog(c.entries, next); err != nil {
		return fmt.Errorf("recording the data whose run is unknown: %w", err)
	}
	c.unattributed = next
	c.stale.Store(true)
	return nil
}

// Unattributed lists the data whose run is unknown that the catalog
// records, with the objects there now (ADR 0096). It reads the stores: not
// from a shard's loop. Data whose evidence retired before it was recorded
// is not listed; it is kept.
func (e *Engine) Unattributed() ([]UnattributedData, error) {
	c := &e.catalog
	c.mu.Lock()
	var targets []unattributedEntry
	for _, id := range slices.Sorted(maps.Keys(c.unattributed)) {
		targets = append(targets, c.unattributed[id])
	}
	for _, name := range slices.Sorted(maps.Keys(c.entries)) {
		p := c.entries[name]
		if p.Provable {
			continue
		}
		if !p.SnapshotDeleted {
			targets = append(targets, unattributedEntry{Reason: reasonAbandonedWithoutGeneration, RunID: p.RunID, Tier: p.Tier.String(), Store: storeSnapshots, Key: p.Snapshot, FoundAt: p.AbandonedAt})
		}
		targets = append(targets, unattributedEntry{Reason: reasonAbandonedWithoutGeneration, RunID: p.RunID, Tier: p.Tier.String(), Store: storeBlobs, Key: p.Blobs, Group: true, FoundAt: p.AbandonedAt})
	}
	c.mu.Unlock()
	out := make([]UnattributedData, 0, len(targets))
	for _, u := range targets {
		d, err := e.unattributedData(u)
		if err != nil {
			return nil, fmt.Errorf("%s %s: %w", u.Store, u.Key, err)
		}
		out = append(out, d)
	}
	return out, nil
}

func (e *Engine) unattributedData(u unattributedEntry) (UnattributedData, error) {
	d := UnattributedData{Reason: u.Reason, RunID: u.RunID, Tier: u.Tier, Store: u.Store, Key: u.Key, Group: u.Group,
		Objects: []UnattributedObject{}}
	s := e.blobs
	if u.Store == storeSnapshots {
		s = e.snaps
	}
	if !u.Group {
		data, err := s.Get(u.Key)
		if errors.Is(err, blob.ErrNotFound) {
			return d, nil
		}
		if err != nil {
			return d, err
		}
		d.Objects = append(d.Objects, objectOf(u.Key, data))
		return d, nil
	}
	l, ok := s.(blob.GroupLister)
	if !ok {
		d.Unlisted = true
		return d, nil
	}
	err := l.ListGroup(u.Key, func(name string, stored []byte) error {
		d.Objects = append(d.Objects, objectOf(name, stored))
		return nil
	})
	if errors.Is(err, blob.ErrNoListing) {
		d.Unlisted, d.Objects = true, []UnattributedObject{}
		return d, nil
	}
	return d, err
}

func objectOf(id string, data []byte) UnattributedObject {
	h := sha256.Sum256(data)
	return UnattributedObject{ID: id, Fingerprint: "sha256:" + hex.EncodeToString(h[:]), Size: len(data)}
}

// noteUncleaned notes, among the runs read from the logs, those from
// before cleanup records whose state is not there (no start record, no
// snapshot, no cleanup record): whether they were cleaned up cannot be
// told, and their blobs are kept (ADR 0090, decision 3). Every run read
// is looked at, before recovery drops any for a later run of its id or
// another generation: the checkpoint of one dropped still retires.
//
// replaced are runs a later start record of their id, in the same log,
// replaced: never restored, whatever snapshot is at their key now (the
// later run's, if it has the same key).
func (s *shard) noteUncleaned(read, replaced []*recovered) error {
	for i, x := range slices.Concat(read, replaced) {
		if x.tier < TierFile || x.startLSN != 0 || x.cpRec == 0 || x.cleanups || x.cleanedUp() || x.abandoned != 0 {
			continue
		}
		id := x.meta.RunID
		if i < len(read) {
			if _, err := s.e.snaps.Get(snapKey(id, x.meta.Gen)); err == nil {
				continue // its state is there: restored, or it stops Start
			} else if !errors.Is(err, blob.ErrNotFound) {
				return fmt.Errorf("run %s: reading its snapshot: %w", x.name(id), err)
			}
		}
		u := unattributedEntry{Reason: reasonCleanupUnverified, RunID: id, Tier: x.tier.String(),
			Store: storeBlobs, Key: runGroup(id, x.meta.Gen), Group: true, FoundAt: s.now}
		if !x.meta.Gen.legacy() {
			u.Generation = x.meta.Gen.String()
		}
		s.e.noteUnattributed(u)
	}
	return nil
}

// markSharedKeys marks the runs to restore whose snapshot's key is that of
// data kept for another run (ADR 0096): the run without a generation
// "x#<g>" and the run "x" of generation g have the same keys. Such a run is
// restored from its own records only, and never writes a snapshot, as one
// that shares its key with an abandoned sibling (ADR 0095); if it would
// need that snapshot, Start stops before any abandonment is logged
// (stateErr). Every shard has noted what it keeps (loadRecovery) before
// any marks.
func (s *shard) markSharedKeys(rc *recovery) error {
	for _, id := range rc.order {
		for _, x := range rc.cands[id] {
			if x.tier < TierFile || x.cleanedUp() || x.abandoned != 0 {
				continue
			}
			others := s.e.keptForOthers(storeSnapshots, snapKey(id, x.meta.Gen), runOwner(id, x.meta.Gen.String()))
			if len(others) == 0 {
				continue
			}
			x.ownLog, x.sharedWith = true, others[0]
			if x.startLSN == 0 {
				_, err := s.e.snaps.Get(snapKey(id, x.meta.Gen))
				if err != nil && !errors.Is(err, blob.ErrNotFound) {
					return fmt.Errorf("run %s: reading its snapshot: %w", x.name(id), err)
				}
				x.sharedSnap = err == nil
			}
		}
	}
	return nil
}

// keepNamed notes the data of the runs named to be abandoned that the
// shards found in their logs (by id, tier and generation) as kept for
// them, after every shard has read its logs: a run of another shard with
// the same keys is then not restored from it. A name that matches no run
// read keeps nothing.
func (e *Engine) keepNamed(rcs []*recovery) {
	for _, a := range e.cfg.Abandon {
		rc := rcs[e.shardFor(a.RunID).id]
		for _, x := range slices.Concat(rc.cands[a.RunID], rc.superseded[a.RunID]) {
			if x.tier == a.Tier && x.meta.Gen.String() == a.Generation {
				e.keepRunData(a.RunID, x.meta.Gen)
			}
		}
	}
}
