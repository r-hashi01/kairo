package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"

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
	Reason string `json:"reason"`
	RunID  string `json:"run_id"`
	Tier   string `json:"tier,omitempty"`
	Store  string `json:"store"`
	// Key is the object's key, or, if Group, the group's.
	Key     string `json:"key"`
	Group   bool   `json:"group,omitempty"`
	FoundAt int64  `json:"found_at"`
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
	c.keep[u.id()] = true
	c.mu.Unlock()
}

// keepRunData notes that the snapshot and blobs of id's generation gen are
// to be kept (a run to be abandoned), before its preservation record is
// written.
func (e *Engine) keepRunData(id string, gen runGen) {
	c := &e.catalog
	c.mu.Lock()
	c.keep[storeSnapshots+":"+snapKey(id, gen)] = true
	c.keep[storeBlobs+":"+runGroup(id, gen)] = true
	c.mu.Unlock()
}

// protects says whether the object, or group, at key in store holds data
// that is kept: recorded in the catalog (data whose run is unknown, or the
// data of an abandoned run), or found to be kept this Start. It matches the
// key itself, not the run asking: keys of different runs can be the same
// (the run without a generation "x#<g>" and the run "x" of generation g),
// so a run's cleanup deletes nothing that is kept for another (ADR 0095,
// 0096). Each shard's loadRecovery notes what it finds before any shard
// cleans up.
func (e *Engine) protects(store, key string) bool {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	id := store + ":" + key
	if _, ok := c.unattributed[id]; ok || c.keep[id] {
		return true
	}
	for _, p := range c.entries {
		if store == storeSnapshots && p.Snapshot == key || store == storeBlobs && p.Blobs == key {
			return true
		}
	}
	return false
}

// recordUnattributed adds to the catalog what recovery found and it does
// not have, at once.
func (e *Engine) recordUnattributed() error {
	c := &e.catalog
	c.mu.Lock()
	defer c.mu.Unlock()
	next := maps.Clone(c.unattributed)
	for _, u := range c.found {
		if _, ok := next[u.id()]; !ok {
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
		targets = append(targets,
			unattributedEntry{Reason: reasonAbandonedWithoutGeneration, RunID: p.RunID, Tier: p.Tier.String(), Store: storeSnapshots, Key: p.Snapshot, FoundAt: p.AbandonedAt},
			unattributedEntry{Reason: reasonAbandonedWithoutGeneration, RunID: p.RunID, Tier: p.Tier.String(), Store: storeBlobs, Key: p.Blobs, Group: true, FoundAt: p.AbandonedAt})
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
		s.e.noteUnattributed(unattributedEntry{Reason: reasonCleanupUnverified, RunID: id, Tier: x.tier.String(),
			Store: storeBlobs, Key: runGroup(id, x.meta.Gen), Group: true, FoundAt: s.now})
	}
	return nil
}
