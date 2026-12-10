package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"reflect"
	"strings"

	"github.com/r-hashi01/kairo/blob"
)

// Deleting data whose run is unknown (ADR 0096, decisions 3 to 5): an
// operator names objects, each by its store, its identifier and its
// fingerprint as Unattributed listed them, and Start deletes them once
// every name is checked. Only what can be proven not referenced is deleted:
// for now, the outputs kept before generations (kept_output_unverified).
// The engine never puts their keys in a state (it refers to a run's blobs
// in its group), and the old marker of such an output answers without
// reading it; a reference to the key in a state (an input can name any
// key) is looked for in every run Start restored.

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
	refs, err := e.blobReferences()
	if err != nil {
		return fmt.Errorf("no data whose run is unknown is deleted: looking for references to it: %w", err)
	}
	listed, err := e.Unattributed()
	if err != nil {
		return fmt.Errorf("no data whose run is unknown is deleted: listing it: %w", err)
	}
	var todo []unattributedDelete
	for _, n := range e.cfg.DeleteUnattributed {
		d, ok, err := e.checkUnattributedDelete(n, refs, listed)
		if err != nil {
			return fmt.Errorf("%s: no data whose run is unknown is deleted: %w", n, err)
		}
		if ok {
			todo = append(todo, d)
		}
	}
	for _, d := range todo {
		if d.there {
			if err := e.blobs.Delete(d.entry.Key); err != nil && !errors.Is(err, blob.ErrNotFound) {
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
func (e *Engine) checkUnattributedDelete(name UnattributedObjectName, refs map[string]bool, listed []UnattributedData) (d unattributedDelete, ok bool, err error) {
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
			log.Printf("kairo: %s: not listed: nothing to delete (deleted before, or never listed)", name)
			return d, false, nil
		}
		return d, false, fmt.Errorf("data kept as %s is not deleted yet: that nothing refers to it cannot be proven yet", entry.Reason)
	}
	if err := e.Fenced(); err != nil {
		return d, false, err
	}
	data, err := e.blobs.Get(entry.Key)
	switch {
	case errors.Is(err, blob.ErrNotFound):
		// Gone (a Start that stopped after deleting it): its record goes.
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
	if refs[entry.Key] {
		return d, false, errors.New("a run Start restored refers to it")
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

// blobReferences returns the blob keys that the runs Start restored refer
// to, or can come to: every {"$blob": key} in any JSON value of their
// states and of their plans (a plan's constants enter a state as the run
// goes on), and, in turn, in the content of every blob so referred to (a
// step's input is resolved once: a blob that holds a reference passes it on
// to the worker, and the worker may return it). They are found by walking
// the states and plans as data, so that a field added to them is walked
// too, and by reading JSON, so that how it is written does not matter. A
// value that is not JSON, or a referred blob that cannot be read, is an
// error: that nothing refers to a key cannot then be told. Start calls it
// before the shards run.
func (e *Engine) blobReferences() (map[string]bool, error) {
	w := &refWalker{refs: map[string]bool{}, seen: map[uintptr]bool{}}
	for _, s := range e.shards {
		for _, r := range s.runs {
			if r.st != nil {
				w.walk(reflect.ValueOf(r.st))
			}
			if r.plan != nil {
				w.walk(reflect.ValueOf(r.plan))
			}
		}
	}
	if w.err != nil {
		return nil, w.err
	}
	// The content of what is referred to, until nothing new is.
	read := map[string]bool{}
	for {
		var next []string
		for k := range w.refs {
			if !read[k] {
				next = append(next, k)
			}
		}
		if len(next) == 0 {
			return w.refs, nil
		}
		for _, k := range next {
			read[k] = true
			data, err := e.blobs.Get(k)
			if errors.Is(err, blob.ErrNotFound) {
				continue // a dangling reference: nothing to read
			}
			if err != nil {
				return nil, fmt.Errorf("reading %s, which a run refers to: %w", k, err)
			}
			if bytes.Contains(data, []byte("blob")) || bytes.Contains(data, []byte(`\u`)) {
				var v any
				if json.Unmarshal(data, &v) == nil {
					w.find(v)
				}
			}
		}
	}
}

var rawType = reflect.TypeOf(json.RawMessage(nil))

// refWalker finds the blob references in every json.RawMessage reachable
// from what it walks, each pointer once.
type refWalker struct {
	refs map[string]bool
	seen map[uintptr]bool
	err  error
}

func (w *refWalker) walk(v reflect.Value) {
	if w.err != nil {
		return
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() || w.seen[v.Pointer()] {
			return
		}
		w.seen[v.Pointer()] = true
		w.walk(v.Elem())
	case reflect.Interface:
		if !v.IsNil() {
			w.walk(v.Elem())
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			w.walk(v.Field(i))
		}
	case reflect.Slice:
		if v.Type() == rawType {
			w.raw(v.Bytes())
			return
		}
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return // bytes, not values
		}
		for i := 0; i < v.Len(); i++ {
			w.walk(v.Index(i))
		}
	case reflect.Array:
		for i := 0; i < v.Len(); i++ {
			w.walk(v.Index(i))
		}
	case reflect.Map:
		it := v.MapRange()
		for it.Next() {
			w.walk(it.Value())
		}
	}
}

// raw adds the keys of the {"$blob": key} objects in data.
func (w *refWalker) raw(data []byte) {
	if len(bytes.TrimSpace(data)) == 0 {
		return
	}
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		w.err = fmt.Errorf("a value that is not JSON: %w", err)
		return
	}
	w.find(v)
}

func (w *refWalker) find(v any) {
	switch x := v.(type) {
	case map[string]any:
		if k, ok := x["$blob"].(string); ok {
			w.refs[k] = true
		}
		for _, y := range x {
			w.find(y)
		}
	case []any:
		for _, y := range x {
			w.find(y)
		}
	}
}
