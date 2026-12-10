package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/wal"
)

// ADR 0096, decisions 3 to 5: an object of data whose run is unknown is
// deleted at Start when named by its identifier and fingerprint, only if
// nothing can refer to it, after every name is checked.

// keptName names the output kept before generations of id, as listed.
func keptName(t *testing.T, e *Engine, id string, gen uint64) UnattributedObjectName {
	t.Helper()
	key := keptKey(id, runGen{}, false, gen)
	d, ok := unattributed(t, e)["blobs:"+key]
	if !ok || len(d.Objects) != 1 {
		t.Fatalf("%s is not listed: %+v", key, d)
	}
	return UnattributedObjectName{Store: storeBlobs, ID: d.Objects[0].ID, Fingerprint: d.Objects[0].Fingerprint}
}

func keptThere(t *testing.T, st *sharedStorage, id string, gen uint64) bool {
	t.Helper()
	_, err := st.blobs.Get(keptKey(id, runGen{}, false, gen))
	return err == nil
}

func TestParseUnattributedObjectName(t *testing.T) {
	n, err := ParseUnattributedObjectName("blobs:kept/a=b/7=sha256:00ff")
	if err != nil || n != (UnattributedObjectName{Store: "blobs", ID: "kept/a=b/7", Fingerprint: "sha256:00ff"}) || n.String() != "blobs:kept/a=b/7=sha256:00ff" {
		t.Fatalf("%+v %v", n, err)
	}
	for _, bad := range []string{"kept/a/7=sha256:00", "other:kept/a/7=sha256:00", "blobs:kept/a/7", "blobs:kept/a/7=md5:00"} {
		if _, err := ParseUnattributedObjectName(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// An output kept before generations is deleted when named; its marker still
// answers that its run cannot be verified, and a later Start with the same
// name does nothing.
func TestDeleteUnattributedKeptOutput(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := keptName(t, e, "k", 7)
	e.Close()
	names := func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} }
	for i := 0; i < 2; i++ {
		e, err := preservedStart(t, st, names)
		if err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		if keptThere(t, st, "k", 7) {
			t.Fatalf("start %d: the output is still there", i)
		}
		if _, ok := unattributed(t, e)["blobs:"+keptKey("k", runGen{}, false, 7)]; ok {
			t.Fatalf("start %d: still listed", i)
		}
		if _, err := e.Get(context.Background(), "k"); !errors.Is(err, ErrKeptOutputUnverified) {
			t.Fatalf("start %d: Get k: %v, want ErrKeptOutputUnverified", i, err)
		}
		e.Close()
	}
}

// Every name is checked before anything is deleted: a fingerprint that is
// not the content's stops Start, and the output named before it is kept.
func TestDeleteUnattributedChecksEveryNameFirst(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "k", 7, time.Now())
	plantOldKept(t, st, "j", 8, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	k, j := keptName(t, e, "k", 7), keptName(t, e, "j", 8)
	e.Close()
	j.Fingerprint = fingerprint("other content")
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{k, j} })
	if err == nil || !strings.Contains(err.Error(), "no data whose run is unknown is deleted") {
		t.Fatalf("Start: %v, want it stopped before deleting", err)
	}
	if !keptThere(t, st, "k", 7) || !keptThere(t, st, "j", 8) {
		t.Fatal("an output was deleted")
	}
}

// plantReferring writes, to the file tier's log, a waiting run of the gate
// plan whose input refers to key, written as raw.
func plantReferring(t *testing.T, st *sharedStorage, id, raw string) {
	t.Helper()
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: id, Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierFile, Gen: runGen{3}}
	b := wal.Frame(nil, encodeStart(nil, m))
	b = wal.Frame(b, encodeEvent(nil, id, &core.Event{Kind: core.EvStart, At: 1, Data: json.RawMessage(`{"q":{"$blob":"` + raw + `"}}`)}))
	if err := st.sink("file-0").Append(b); err != nil {
		t.Fatal(err)
	}
}

// What can refer to the output stops its delete: a restored run whose state
// names its key (however the JSON writes it), or a run of its id without a
// generation in a log.
func TestDeleteUnattributedRefusedWhileSomethingMayReferToIt(t *testing.T) {
	for _, c := range []struct {
		name  string
		plant func(*sharedStorage)
		want  string
	}{
		{"a restored run refers to it", func(st *sharedStorage) { plantReferring(t, st, "r", "kept/k/7") }, "refers to it"},
		{"written with escapes", func(st *sharedStorage) { plantReferring(t, st, "r", `kept\/k\/7`) }, "refers to it"},
		{"a run of its id without a generation", func(st *sharedStorage) { plantWaiting(t, st, "k", TierReplicated, runGen{}) }, "without a generation"},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := newSharedStorage()
			plantOldKept(t, st, "k", 7, time.Now())
			e, err := preservedStart(t, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			name := keptName(t, e, "k", 7)
			e.Close()
			c.plant(st)
			_, err = preservedStart(t, st, func(cfg *Config) { cfg.DeleteUnattributed = []UnattributedObjectName{name} })
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Start: %v, want %q", err, c.want)
			}
			if !keptThere(t, st, "k", 7) {
				t.Fatal("the output was deleted")
			}
		})
	}
}

// Data that cannot be proven unreferenced yet is not deleted, named as
// listed: an object of the blobs of a run from before cleanup records, and
// the snapshot of an abandoned run without a generation. Start stops: it
// does not take them for names of what was deleted before.
func TestDeleteUnattributedNotYetForWhatCannotBeProven(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	abandonLegacyWithSnapshot(t, st, "x")
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := unattributed(t, e)
	e.Close()
	group, snap := got["blobs:"+runGroup("o", runGen{})], got["snapshots:"+snapKey("x", runGen{})]
	if len(group.Objects) == 0 || len(snap.Objects) != 1 {
		t.Fatalf("listed %+v and %+v", group, snap)
	}
	for _, name := range []UnattributedObjectName{
		{Store: storeBlobs, ID: group.Objects[0].ID, Fingerprint: group.Objects[0].Fingerprint},
		{Store: storeBlobs, ID: group.Key, Fingerprint: group.Objects[0].Fingerprint},
		{Store: storeSnapshots, ID: snap.Objects[0].ID, Fingerprint: snap.Objects[0].Fingerprint},
	} {
		_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
		if err == nil || !strings.Contains(err.Error(), "not deleted yet") {
			t.Fatalf("%s: Start: %v, want it refused", name, err)
		}
	}
	if _, err := st.blobs.Get(runGroup("o", runGen{}) + "/a"); err != nil {
		t.Fatalf("the group's object: %v", err)
	}
}

// What a restored run's plan holds can enter its state as it goes on: a
// constant naming the key stops the delete.
func TestDeleteUnattributedRefusedWhileAPlanRefersToIt(t *testing.T) {
	const refPlan = `{"name":"refers","vars":{"ref":{"type":"object"}},"root":{"kind":"seq","nodes":[
	  {"kind":"wait","id":"w","signal":"go"},
	  {"kind":"step","id":"set","action":"kairo.assign","params":{"items":[{"var":"$var.ref","op":"over-write","value":{"$blob":"kept/k/7"}}]}}]}}`
	st := newSharedStorage()
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := keptName(t, e, "k", 7)
	e.Close()
	p := planOf(t, refPlan)
	m := &startMeta{RunID: "r", Plan: "refers", PlanHash: p.Hash, Tenant: "t", Tier: TierFile, Gen: runGen{3}}
	b := wal.Frame(nil, encodeStart(nil, m))
	b = wal.Frame(b, encodeEvent(nil, "r", &core.Event{Kind: core.EvStart, At: 1, Data: json.RawMessage(`{}`)}))
	if err := st.sink("file-0").Append(b); err != nil {
		t.Fatal(err)
	}
	c := st.config()
	c.DeleteUnattributed = []UnattributedObjectName{name}
	e = newEngine(t, c)
	mustPlan(t, e, gatePlan)
	mustPlan(t, e, refPlan)
	err = e.Start()
	e.Close()
	if err == nil || !strings.Contains(err.Error(), "refers to it") {
		t.Fatalf("Start: %v, want it refused", err)
	}
	if !keptThere(t, st, "k", 7) {
		t.Fatal("the output was deleted")
	}
}

// A blob a restored run refers to may hold a reference that it passes on:
// the delete is refused for a key named in such a blob too.
func TestDeleteUnattributedRefusedWhileAReferredBlobHoldsIt(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := keptName(t, e, "k", 7)
	e.Close()
	carrier := runGroup("r", runGen{3}) + "/carrier"
	if err := st.blobs.Put(carrier, []byte(`{"inner":{"$blob":"kept/k/7"}}`)); err != nil {
		t.Fatal(err)
	}
	plantReferring(t, st, "r", carrier)
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err == nil || !strings.Contains(err.Error(), "refers to it") {
		t.Fatalf("Start: %v, want it refused", err)
	}
	if !keptThere(t, st, "k", 7) {
		t.Fatal("the output was deleted")
	}
}

// A deleted output is not listed again from its old marker, still in the
// done log, at a later Start without names.
func TestDeletedUnattributedNotListedAgain(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := keptName(t, e, "k", 7)
	e.Close()
	e, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	e, err = preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if d, ok := unattributed(t, e)["blobs:"+keptKey("k", runGen{}, false, 7)]; ok {
		t.Fatalf("listed again: %+v", d)
	}
}

// fencedDeletes refuses deletes as a store taken over by another engine.
type fencedDeletes struct{ blob.Store }

func (s fencedDeletes) Delete(key string) error { return fmt.Errorf("store: %w", wal.ErrFenced) }

// Only the store's owner deletes: a store that refuses the delete stops
// Start with the output kept and listed.
func TestDeleteUnattributedOnlyByTheOwner(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := keptName(t, e, "k", 7)
	e.Close()
	plain := st.blobs
	st.blobs = fencedDeletes{plain}
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if !errors.Is(err, wal.ErrFenced) && !errors.Is(err, ErrFenced) {
		t.Fatalf("Start: %v, want ErrFenced", err)
	}
	st.blobs = plain
	if !keptThere(t, st, "k", 7) {
		t.Fatal("the output was deleted")
	}
	e, err = preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, ok := unattributed(t, e)["blobs:"+keptKey("k", runGen{}, false, 7)]; !ok {
		t.Fatal("not listed")
	}
}

// A delete that fails stops Start with the record kept; the next Start with
// the same name goes on, whether the object went or not.
func TestDeleteUnattributedGoesOnAfterAFailure(t *testing.T) {
	for _, c := range []struct {
		name string
		snap bool
		what func(op, key string) bool
	}{
		{"the object", false, func(op, key string) bool { return op == "delete" && key == keptKey("k", runGen{}, false, 7) }},
		{"the record", true, func(op, key string) bool { return op == "put" && key == preservedCatalogKey }},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := newSharedStorage()
			plantOldKept(t, st, "k", 7, time.Now())
			e, err := preservedStart(t, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			name := keptName(t, e, "k", 7)
			e.Close()
			f := &failingStep{what: c.what}
			if c.snap {
				f.Store, st.snaps = st.snaps, f
			} else {
				f.Store, st.blobs = st.blobs, f
			}
			names := func(cfg *Config) { cfg.DeleteUnattributed = []UnattributedObjectName{name} }
			f.fail.Store(true)
			if e, err := preservedStart(t, st, names); err == nil {
				e.Close()
				t.Fatal("Start succeeded through the failure")
			}
			f.fail.Store(false)
			e, err = preservedStart(t, st, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := unattributed(t, e)["blobs:"+keptKey("k", runGen{}, false, 7)]; !ok {
				t.Fatal("not listed after the failure")
			}
			e.Close()
			e, err = preservedStart(t, st, names)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			if keptThere(t, st, "k", 7) {
				t.Fatal("the output is still there")
			}
			if _, ok := unattributed(t, e)["blobs:"+keptKey("k", runGen{}, false, 7)]; ok {
				t.Fatal("still listed")
			}
		})
	}
}
