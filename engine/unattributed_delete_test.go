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

// What can refer to the output stops its delete: a restored run that goes
// on (it can build a reference to any key from its data, an input
// {"$blob": "$input.key"}), or a run of its id without a generation in a
// log.
func TestDeleteUnattributedRefusedWhileSomethingMayReferToIt(t *testing.T) {
	for _, c := range []struct {
		name  string
		plant func(*sharedStorage)
		want  string
	}{
		{"a restored run that goes on", func(st *sharedStorage) { plantWaiting(t, st, "w", TierFile, runGen{4}) }, "go on"},
		{"one whose state names the key", func(st *sharedStorage) { plantReferring(t, st, "r", "kept/k/7") }, "go on"},
		{"a run of its id without a generation", func(st *sharedStorage) { plantUncleaned(t, st, "k") }, "without a generation"},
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

// An object of the blobs of a run from before cleanup records is not
// deleted while that run's records are in its log (it may use the key); a
// group's key is not an object's name.
func TestDeleteUnattributedGroupObjectRefusedWhileItsRunIsInALog(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	group := unattributed(t, e)["blobs:"+runGroup("o", runGen{})]
	e.Close()
	for _, c := range []struct {
		name UnattributedObjectName
		want string
	}{
		{UnattributedObjectName{Store: storeBlobs, ID: group.Objects[0].ID, Fingerprint: group.Objects[0].Fingerprint}, "without a generation is in a log"},
		{UnattributedObjectName{Store: storeBlobs, ID: group.Key, Fingerprint: group.Objects[0].Fingerprint}, "not deleted yet"},
	} {
		_, err = preservedStart(t, st, func(cfg *Config) { cfg.DeleteUnattributed = []UnattributedObjectName{c.name} })
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: Start: %v, want %q", c.name, err, c.want)
		}
	}
	if _, err := st.blobs.Get(runGroup("o", runGen{}) + "/a"); err != nil {
		t.Fatalf("the group's object: %v", err)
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
		{"the object", false, func(op, key string) bool { return op == "deleteif" && key == keptKey("k", runGen{}, false, 7) }},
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

// replacing changes the content of other just before the first conditional
// delete, as a change of it after the names were checked.
type replacing struct {
	blob.Store
	other string
	done  bool
}

func (s *replacing) DeleteIf(key string, match func([]byte) bool) error {
	if !s.done {
		s.done = true
		if err := s.Store.Put(s.other, []byte(`"replaced"`)); err != nil {
			return err
		}
	}
	return s.Store.(blob.ConditionalDeleter).DeleteIf(key, match)
}

// An object whose content changes after it was checked is not deleted:
// the delete is made only while the content is the one named.
func TestDeleteUnattributedNotWhatChangedAfterTheCheck(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "j", 6, time.Now())
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	j, k := keptName(t, e, "j", 6), keptName(t, e, "k", 7)
	e.Close()
	plain := st.blobs
	st.blobs = &replacing{Store: plain, other: keptKey("k", runGen{}, false, 7)}
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{j, k} })
	if err == nil || !strings.Contains(err.Error(), "changed after it was checked") {
		t.Fatalf("Start: %v, want k refused", err)
	}
	st.blobs = plain
	if data, err := st.blobs.Get(keptKey("k", runGen{}, false, 7)); err != nil || string(data) != `"replaced"` {
		t.Fatalf("k: %q %v, want the content that replaced it", data, err)
	}
}

// A name not listed is passed over only if its object is not in the store:
// one there, with content whose run is not recorded, stops Start before
// anything is deleted.
func TestDeleteUnattributedNotListedButThere(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "j", 6, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	j := keptName(t, e, "j", 6)
	e.Close()
	// Its marker retired, its record removed, another content at the key.
	stray := keptKey("k", runGen{}, false, 7)
	if err := st.blobs.Put(stray, []byte(`"another"`)); err != nil {
		t.Fatal(err)
	}
	k := UnattributedObjectName{Store: storeBlobs, ID: stray, Fingerprint: fingerprint(`"k"`)}
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{k, j} })
	if err == nil || !strings.Contains(err.Error(), "store holds an object at that key") {
		t.Fatalf("Start: %v, want it stopped", err)
	}
	if !keptThere(t, st, "j", 6) {
		t.Fatal("j was deleted")
	}
	if _, err := st.blobs.Get(stray); err != nil {
		t.Fatalf("the object at k's key: %v", err)
	}
}

// noConditional is a blob store that cannot delete only while the content
// is the one named.
type noConditional struct{ blob.Store }

func TestDeleteUnattributedNotWhereTheStoreCannotCheck(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := keptName(t, e, "k", 7)
	e.Close()
	plain := st.blobs
	st.blobs = noConditional{plain}
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err == nil || !strings.Contains(err.Error(), "does not delete an object only while") {
		t.Fatalf("Start: %v, want it refused", err)
	}
	if !keptThere(t, st, "k", 7) {
		t.Fatal("the output was deleted")
	}
}

// The directory store does not delete only while the content is the one
// named (two may be open on one directory, and nothing orders their
// changes): the delete is refused, the output kept.
func TestDeleteUnattributedNotInADirectoryStore(t *testing.T) {
	st := newSharedStorage()
	d, err := blob.NewDir(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	st.blobs = d
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := keptName(t, e, "k", 7)
	e.Close()
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err == nil || !strings.Contains(err.Error(), "does not delete an object only while") {
		t.Fatalf("Start: %v, want it refused", err)
	}
	if !keptThere(t, st, "k", 7) {
		t.Fatal("the output was deleted")
	}
}

// The name of what was deleted before, left in the configuration, does not
// stop a later Start, whatever runs it restores: only a delete still to do
// needs no run to go on.
func TestDeletedUnattributedNameDoesNotStopALaterStart(t *testing.T) {
	st := newSharedStorage()
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := keptName(t, e, "k", 7)
	e.Close()
	names := func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} }
	e, err = preservedStart(t, st, names)
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	plantWaiting(t, st, "w", TierFile, runGen{4})
	e, err = preservedStart(t, st, names)
	if err != nil {
		t.Fatalf("Start with the name left and a run that goes on: %v", err)
	}
	e.Close()
}

// A recorded object not seen in the store keeps its record unless the
// store confirms it is durably gone: the directory store cannot (a removed
// file whose directory is not yet synced may come back after a crash).
func TestUnattributedRecordKeptUnlessGoneIsDurable(t *testing.T) {
	st := newSharedStorage()
	d, err := blob.NewDir(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	st.blobs = d
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := keptName(t, e, "k", 7)
	e.Close()
	// Removed, as by a Start that stopped right after deleting it.
	if err := d.Delete(keptKey("k", runGen{}, false, 7)); err != nil {
		t.Fatal(err)
	}
	e, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer e.Close()
	if _, ok := unattributed(t, e)["blobs:"+keptKey("k", runGen{}, false, 7)]; !ok {
		t.Fatal("its record was removed without the store confirming it is durably gone")
	}
}

// abandonedSnapshot abandons the run without a generation id with a
// snapshot kept for it, retires its records, and returns the name of its
// snapshot as listed.
func abandonedSnapshot(t *testing.T, st *sharedStorage, id string) UnattributedObjectName {
	t.Helper()
	abandonLegacyWithSnapshot(t, st, id)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	retireRun(t, st, e, id)
	d, ok := unattributed(t, e)["snapshots:"+snapKey(id, runGen{})]
	if !ok || len(d.Objects) != 1 {
		t.Fatalf("its snapshot is not listed: %+v", d)
	}
	return UnattributedObjectName{Store: storeSnapshots, ID: d.Objects[0].ID, Fingerprint: d.Objects[0].Fingerprint}
}

// The snapshot of an abandoned run without a generation is deleted when
// named, once nothing in the logs can use its key; its preservation record
// and its blobs stay, and the name left does nothing at a later Start.
func TestDeleteUnattributedAbandonedSnapshot(t *testing.T) {
	st := newSharedStorage()
	name := abandonedSnapshot(t, st, "x")
	names := func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} }
	for i := 0; i < 2; i++ {
		e, err := preservedStart(t, st, names)
		if err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		if _, err := st.snaps.Get(snapKey("x", runGen{})); !errors.Is(err, blob.ErrNotFound) {
			t.Fatalf("start %d: the snapshot: %v, want it deleted", i, err)
		}
		got := unattributed(t, e)
		if _, ok := got["snapshots:"+snapKey("x", runGen{})]; ok {
			t.Fatalf("start %d: the snapshot is still listed", i)
		}
		if b, ok := got["blobs:"+runGroup("x", runGen{})]; !ok || len(b.Objects) != 1 {
			t.Fatalf("start %d: its blobs: %+v, want them kept and listed", i, b)
		}
		if ps := e.Preserved(); len(ps) != 1 || ps[0].Run.RunID != "x" {
			t.Fatalf("start %d: its preservation record: %+v, want it kept", i, ps)
		}
		e.Close()
	}
}

// The snapshot's key is not deleted while something read from the logs can
// use it: a run of its id without a generation (its own records, not yet
// retired), or a run of another id whose key is the same (the run "y" of
// generation g has the key of the run without a generation "y#<g>").
func TestDeleteUnattributedAbandonedSnapshotRefusedWhileItsKeyIsUsed(t *testing.T) {
	t.Run("its records still in the log", func(t *testing.T) {
		st := newSharedStorage()
		abandonLegacyWithSnapshot(t, st, "x")
		e, err := preservedStart(t, st, nil)
		if err != nil {
			t.Fatal(err)
		}
		d := unattributed(t, e)["snapshots:"+snapKey("x", runGen{})]
		e.Close()
		name := UnattributedObjectName{Store: storeSnapshots, ID: d.Objects[0].ID, Fingerprint: d.Objects[0].Fingerprint}
		_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
		if err == nil || !strings.Contains(err.Error(), "without a generation is in a log") {
			t.Fatalf("Start: %v, want it refused", err)
		}
	})
	t.Run("another id's run with the same key", func(t *testing.T) {
		st := newSharedStorage()
		g := runGen{5}
		name := abandonedSnapshot(t, st, "y#"+g.String())
		plantFinished(t, st, "y", TierReplicated, g)
		_, err := preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
		if err == nil || !strings.Contains(err.Error(), "has that snapshot key") {
			t.Fatalf("Start: %v, want it refused", err)
		}
		if _, err := st.snaps.Get(snapKey("y", g)); err != nil {
			t.Fatalf("the snapshot: %v, want it kept", err)
		}
	})
}

// A snapshot store that cannot delete only while the content is the one
// named keeps the snapshot.
func TestDeleteUnattributedAbandonedSnapshotNotWhereTheStoreCannotCheck(t *testing.T) {
	st := newSharedStorage()
	name := abandonedSnapshot(t, st, "x")
	plain := st.snaps
	st.snaps = noConditional{plain}
	_, err := preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err == nil || !strings.Contains(err.Error(), "does not delete an object only while") {
		t.Fatalf("Start: %v, want it refused", err)
	}
	if _, err := plain.Get(snapKey("x", runGen{})); err != nil {
		t.Fatalf("the snapshot: %v, want it kept", err)
	}
}

// A snapshot found durably gone (a Start that stopped after deleting it)
// is marked deleted; its blobs stay listed.
func TestDeleteUnattributedAbandonedSnapshotAlreadyGone(t *testing.T) {
	st := newSharedStorage()
	name := abandonedSnapshot(t, st, "x")
	if err := st.snaps.Delete(snapKey("x", runGen{})); err != nil {
		t.Fatal(err)
	}
	e, err := preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	got := unattributed(t, e)
	if _, ok := got["snapshots:"+snapKey("x", runGen{})]; ok {
		t.Fatal("the snapshot is still listed")
	}
	if _, ok := got["blobs:"+runGroup("x", runGen{})]; !ok {
		t.Fatal("its blobs are not listed")
	}
}

// A snapshot deleted by name keeps nothing at its key any more: the run "y"
// of generation g, whose key is that of the abandoned run "y#<g>", is
// restored from its own snapshot after it. The abandoned run's blobs are
// still kept from y's cleanup.
func TestDeletedAbandonedSnapshotDoesNotStopARunWithItsKey(t *testing.T) {
	st := newSharedStorage()
	g := runGen{5}
	legacyID := "y#" + g.String()
	name := abandonedSnapshot(t, st, legacyID)
	e, err := preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	// y, its start record retired, restorable from its snapshot.
	p := planOf(t, gatePlan)
	m := &startMeta{RunID: "y", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: TierReplicated, Gen: g}
	if err := st.sink("replicated-0").Append(wal.Frame(nil, encodeCheckpoint(nil, m, 50))); err != nil {
		t.Fatal(err)
	}
	if err := st.snaps.Put(snapKey("y", g), encodeSnapshot(50, gateState(t, "y", false))); err != nil {
		t.Fatal(err)
	}
	e, err = preservedStart(t, st, nil)
	if err != nil {
		t.Fatalf("Start: %v, want y restored", err)
	}
	defer e.Close()
	if ri, err := e.Get(context.Background(), "y"); err != nil || ri.Status != "running" {
		t.Fatalf("Get y: %+v %v", ri, err)
	}
	if !e.protects(storeBlobs, runGroup(legacyID, runGen{}), true) {
		t.Fatal("the abandoned run's blobs are not kept any more")
	}
	if e.protects(storeSnapshots, snapKey(legacyID, runGen{}), false) {
		t.Fatal("the deleted snapshot's key is still kept")
	}
}

// A snapshot shared by one id's runs abandoned in two tiers is marked
// deleted in both records, in one update.
func TestDeleteUnattributedSnapshotSharedByTwoTiers(t *testing.T) {
	st := newSharedStorage()
	plantLost(t, st, "x", "", TierFile, runGen{})
	plantLostIn(t, st, 0, "x", "", TierReplicated, runGen{})
	e, err := preservedStart(t, st, func(c *Config) {
		c.Abandon = []AbandonRun{{RunID: "x", Tier: TierFile, Generation: "legacy"}, {RunID: "x", Tier: TierReplicated, Generation: "legacy"}}
	})
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	if err := st.snaps.Put(snapKey("x", runGen{}), []byte("the abandoned runs' snapshot")); err != nil {
		t.Fatal(err)
	}
	e, err = preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireRunIn(t, st, e, "x", TierFile)
	retireRunIn(t, st, e, "x", TierReplicated)
	d := unattributed(t, e)["snapshots:"+snapKey("x", runGen{})]
	e.Close()
	name := UnattributedObjectName{Store: storeSnapshots, ID: d.Objects[0].ID, Fingerprint: d.Objects[0].Fingerprint}
	e, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	for _, l := range unattributedList(t, e) {
		if l.Store == storeSnapshots {
			t.Fatalf("still listed: %+v", l)
		}
	}
	for _, tier := range []Tier{TierFile, TierReplicated} {
		if p, ok := catalogEntry(t, st, AbandonRun{RunID: "x", Tier: tier, Generation: "legacy"}); !ok || !p.SnapshotDeleted {
			t.Fatalf("%s: %+v %v, want its snapshot marked deleted", tier, p, ok)
		}
	}
}

func unattributedList(t *testing.T, e *Engine) []UnattributedData {
	t.Helper()
	list, err := e.Unattributed()
	if err != nil {
		t.Fatal(err)
	}
	return list
}

// groupObjectName names the object key of a group listed as data whose run
// is unknown.
func groupObjectName(t *testing.T, e *Engine, group, key string) UnattributedObjectName {
	t.Helper()
	d, ok := unattributed(t, e)["blobs:"+group]
	if !ok {
		t.Fatalf("%s is not listed", group)
	}
	for _, o := range d.Objects {
		if o.ID == key {
			return UnattributedObjectName{Store: storeBlobs, ID: o.ID, Fingerprint: o.Fingerprint}
		}
	}
	t.Fatalf("%s is not listed in %s: %+v", key, group, d.Objects)
	return UnattributedObjectName{}
}

// An object of the blobs of a run from before cleanup records is deleted by
// name once that run's records retired: only that object; the group stays
// listed with the others, and the name left does nothing at a later Start.
func TestDeleteUnattributedObjectOfAnUncleanedRunsBlobs(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireRun(t, st, e, "o")
	name := groupObjectName(t, e, runGroup("o", runGen{}), runGroup("o", runGen{})+"/a")
	e.Close()
	names := func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} }
	for i := 0; i < 2; i++ {
		e, err := preservedStart(t, st, names)
		if err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		if _, err := st.blobs.Get(runGroup("o", runGen{}) + "/a"); !errors.Is(err, blob.ErrNotFound) {
			t.Fatalf("start %d: the named object: %v, want it deleted", i, err)
		}
		if _, err := st.blobs.Get(runGroup("o", runGen{}) + "/b"); err != nil {
			t.Fatalf("start %d: the other object: %v, want it kept", i, err)
		}
		d, ok := unattributed(t, e)["blobs:"+runGroup("o", runGen{})]
		if !ok || len(d.Objects) != 1 {
			t.Fatalf("start %d: the group: %+v %v, want it listed with the other object", i, d, ok)
		}
		e.Close()
	}
}

// An object of the blobs of an abandoned run without a generation is
// deleted the same way; its preservation record stays.
func TestDeleteUnattributedObjectOfAnAbandonedRunsBlobs(t *testing.T) {
	st := newSharedStorage()
	abandonedSnapshot(t, st, "x")
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := groupObjectName(t, e, runGroup("x", runGen{}), runGroup("x", runGen{})+"/b")
	e.Close()
	e, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err := st.blobs.Get(runGroup("x", runGen{}) + "/b"); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("the object: %v, want it deleted", err)
	}
	if ps := e.Preserved(); len(ps) != 1 {
		t.Fatalf("its preservation record: %+v, want it kept", ps)
	}
}

// The group's key is not deleted from while a run read from a log has it:
// the run "y" of generation g has the group of the run without a
// generation "y#<g>".
func TestDeleteUnattributedObjectRefusedWhileItsGroupIsUsed(t *testing.T) {
	st := newSharedStorage()
	g := runGen{5}
	legacyID := "y#" + g.String()
	abandonedSnapshot(t, st, legacyID)
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := groupObjectName(t, e, runGroup(legacyID, runGen{}), runGroup(legacyID, runGen{})+"/b")
	e.Close()
	plantFinished(t, st, "y", TierReplicated, g)
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err == nil || !strings.Contains(err.Error(), "has that blob group") {
		t.Fatalf("Start: %v, want it refused", err)
	}
	if _, err := st.blobs.Get(runGroup(legacyID, runGen{}) + "/b"); err != nil {
		t.Fatalf("the object: %v, want it kept", err)
	}
}

// A delete of an object of a group that fails after its record says it is
// being deleted goes on at the next Start with the same name.
func TestDeleteUnattributedObjectGoesOnAfterAFailure(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireRun(t, st, e, "o")
	name := groupObjectName(t, e, runGroup("o", runGen{}), runGroup("o", runGen{})+"/a")
	e.Close()
	f := &failingStep{Store: st.blobs, what: func(op, key string) bool { return op == "deletelisted" }}
	st.blobs = f
	names := func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} }
	f.fail.Store(true)
	if e, err := preservedStart(t, st, names); err == nil {
		e.Close()
		t.Fatal("Start succeeded through the failure")
	}
	if u, ok := catalogUnattributed(t, st, "blobs:"+runGroup("o", runGen{})); !ok || u.Deleting[name.ID] != name.Fingerprint {
		t.Fatalf("its record: %+v %v, want it saying the object is being deleted", u, ok)
	}
	f.fail.Store(false)
	e, err = preservedStart(t, st, names)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err := st.blobs.Get(runGroup("o", runGen{}) + "/a"); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("the object: %v, want it deleted", err)
	}
}

// A store that cannot delete a listed object only while its content is the
// one named keeps it.
func TestDeleteUnattributedObjectNotWhereTheStoreCannotCheck(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireRun(t, st, e, "o")
	name := groupObjectName(t, e, runGroup("o", runGen{}), runGroup("o", runGen{})+"/a")
	e.Close()
	plain := st.blobs
	st.blobs = noListedDelete{plain.(*blob.Mem)}
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err == nil || !strings.Contains(err.Error(), "does not delete an object only while") {
		t.Fatalf("Start: %v, want it refused", err)
	}
	if _, err := plain.Get(runGroup("o", runGen{}) + "/a"); err != nil {
		t.Fatalf("the object: %v, want it kept", err)
	}
}

// noListedDelete lists a group's objects but does not delete them by name.
type noListedDelete struct{ m *blob.Mem }

func (s noListedDelete) Put(k string, b []byte) error { return s.m.Put(k, b) }
func (s noListedDelete) Get(k string) ([]byte, error) { return s.m.Get(k) }
func (s noListedDelete) Delete(k string) error        { return s.m.Delete(k) }
func (s noListedDelete) DeleteGroup(g string) error   { return s.m.DeleteGroup(g) }
func (s noListedDelete) ListGroup(g string, fn func(string, []byte) error) error {
	return s.m.ListGroup(g, fn)
}

// catalogUnattributed reads the record id of data whose run is unknown
// from the catalog in st.
func catalogUnattributed(t *testing.T, st *sharedStorage, id string) (unattributedEntry, bool) {
	t.Helper()
	data, err := st.snaps.Get(preservedCatalogKey)
	if err != nil {
		t.Fatal(err)
	}
	var f catalogFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	for _, u := range f.Unattributed {
		if u.id() == id {
			return u, true
		}
	}
	return unattributedEntry{}, false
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

func (s fencedDeletes) DeleteIf(key string, match func([]byte) bool) error {
	return fmt.Errorf("store: %w", wal.ErrFenced)
}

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

// countingListed counts the deletes by name that delete nothing (a check
// that an object is durably gone).
type countingListed struct {
	*blob.Mem
	checks int
}

func (s *countingListed) DeleteListed(group, name string, match func([]byte) bool) error {
	if !match(nil) {
		s.checks++
	}
	return s.Mem.DeleteListed(group, name, match)
}

// A name deleted before, no longer listed, is found by its group's record
// of it being deleted: the store is asked whether it is durably gone.
func TestDeletedGroupObjectFoundByItsRecord(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireRun(t, st, e, "o")
	name := groupObjectName(t, e, runGroup("o", runGen{}), runGroup("o", runGen{})+"/a")
	e.Close()
	names := func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} }
	e, err = preservedStart(t, st, names)
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	counting := &countingListed{Mem: st.blobs.(*blob.Mem)}
	st.blobs = counting
	e, err = preservedStart(t, st, names)
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	if counting.checks == 0 {
		t.Fatal("the store was not asked whether the object is durably gone")
	}
}

// An object named to delete whose content changed before it was deleted is
// named again with its fingerprint now, as listed: its record takes it.
func TestGroupObjectNamedAgainWithItsNewFingerprint(t *testing.T) {
	st := newSharedStorage()
	plantUncleaned(t, st, "o")
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireRun(t, st, e, "o")
	key := runGroup("o", runGen{}) + "/a"
	name := groupObjectName(t, e, runGroup("o", runGen{}), key)
	e.Close()
	f := &failingStep{Store: st.blobs, what: func(op, k string) bool { return op == "deletelisted" }}
	st.blobs = f
	f.fail.Store(true)
	if e, err := preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} }); err == nil {
		e.Close()
		t.Fatal("Start succeeded through the failure")
	}
	f.fail.Store(false)
	if err := st.blobs.Put(key, []byte("rewritten")); err != nil {
		t.Fatal(err)
	}
	e, err = preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	again := groupObjectName(t, e, runGroup("o", runGen{}), key)
	e.Close()
	if again.Fingerprint == name.Fingerprint {
		t.Fatal("the fingerprint did not change")
	}
	e, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{again} })
	if err != nil {
		t.Fatalf("Start naming it again: %v", err)
	}
	e.Close()
	if _, err := st.blobs.Get(key); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("the object: %v, want it deleted", err)
	}
}

// An object of a group kept for another run too is not deleted: the group
// of the abandoned run without a generation "x#<g>" is also that of the
// abandoned run "x" of generation g.
func TestGroupObjectKeptForAnotherRunNotDeleted(t *testing.T) {
	st := newSharedStorage()
	g := runGen{5}
	legacyID := "x#" + g.String()
	plantLost(t, st, legacyID, "", TierFile, runGen{})
	plantLost(t, st, "x", "", TierReplicated, g)
	e, err := preservedStart(t, st, func(c *Config) {
		c.Abandon = []AbandonRun{{RunID: legacyID, Tier: TierFile, Generation: "legacy"}, {RunID: "x", Tier: TierReplicated, Generation: g.String()}}
	})
	if err != nil {
		t.Fatal(err)
	}
	e.Close()
	e, err = preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	retireRunIn(t, st, e, legacyID, TierFile)
	retireRunIn(t, st, e, "x", TierReplicated)
	name := groupObjectName(t, e, runGroup(legacyID, runGen{}), runGroup(legacyID, runGen{})+"/b")
	e.Close()
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{name} })
	if err == nil || !strings.Contains(err.Error(), "also kept for another run") {
		t.Fatalf("Start: %v, want it refused", err)
	}
	if _, err := st.blobs.Get(runGroup(legacyID, runGen{}) + "/b"); err != nil {
		t.Fatalf("the object: %v, want it kept", err)
	}
}

// In an encrypted store, the name of an object of a group is not a key:
// one neither listed nor recorded cannot be told gone, and stops Start
// before the other names are deleted.
func TestDeleteUnattributedEncryptedNameNotListedStopsStart(t *testing.T) {
	st := newSharedStorage()
	st.blobs = blob.Encrypted(st.blobs, testKeys(t, 31))
	plantOldKept(t, st, "k", 7, time.Now())
	e, err := preservedStart(t, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	k := keptName(t, e, "k", 7)
	e.Close()
	// An object of a group no record keeps, by its name in the store.
	if err := st.blobs.Put(runGroup("z", runGen{1})+"/q", []byte(`"stray"`)); err != nil {
		t.Fatal(err)
	}
	var stray UnattributedObjectName
	if err := st.blobs.(blob.GroupLister).ListGroup(runGroup("z", runGen{1}), func(name string, stored []byte) error {
		stray = UnattributedObjectName{Store: storeBlobs, ID: name, Fingerprint: objectOf(name, stored).Fingerprint}
		return nil
	}); err != nil || stray.ID == "" {
		t.Fatalf("listing the stray object: %v", err)
	}
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{k, stray} })
	if err == nil || !strings.Contains(err.Error(), "cannot be told") {
		t.Fatalf("Start: %v, want it stopped", err)
	}
	if !keptThere(t, st, "k", 7) {
		t.Fatal("the other named output was deleted")
	}
}

// Blobs in a directory, snapshots in memory: the name a directory listed an
// object of a group by (a hash of its key) is not a key, cannot be told
// gone, and stops Start; the snapshot named with it is kept.
func TestDeleteUnattributedDirectoryNameNotListedStopsStart(t *testing.T) {
	st := newSharedStorage()
	d, err := blob.NewDir(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	st.blobs = d
	snap := abandonedSnapshot(t, st, "x")
	// An object of a group no record keeps, by its name in the directory.
	if err := d.Put(runGroup("z", runGen{1})+"/q", []byte(`"stray"`)); err != nil {
		t.Fatal(err)
	}
	var stray UnattributedObjectName
	if err := d.ListGroup(runGroup("z", runGen{1}), func(name string, stored []byte) error {
		stray = UnattributedObjectName{Store: storeBlobs, ID: name, Fingerprint: objectOf(name, stored).Fingerprint}
		return nil
	}); err != nil || stray.ID == "" {
		t.Fatalf("listing the stray object: %v", err)
	}
	_, err = preservedStart(t, st, func(c *Config) { c.DeleteUnattributed = []UnattributedObjectName{stray, snap} })
	if err == nil || !strings.Contains(err.Error(), "cannot be told") {
		t.Fatalf("Start: %v, want it stopped", err)
	}
	if _, err := st.snaps.Get(snapKey("x", runGen{})); err != nil {
		t.Fatalf("the snapshot: %v, want it kept", err)
	}
}
