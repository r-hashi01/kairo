package sqltest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/store/sqlstore"
	"github.com/r-hashi01/kairo/wal"
)

// takeover: a backend whose namespace another backend claimed changes
// nothing in it any more, neither logs nor snapshots nor blobs (ADR 0091).
func takeover(t *testing.T, db *sql.DB, d sqlstore.Dialect) {
	o := sqlstore.Options{Namespace: namespace(t.Name() + time.Now().String())}
	b1, err := sqlstore.NewBackend(db, d, o)
	if err != nil {
		t.Fatal(err)
	}
	log1, err := b1.Sinks(engine.TierFile, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := log1.Append(wal.Frame(nil, []byte("old"))); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"snap/a", "run/a/x", "kept"} {
		if err := b1.Store.Put(k, []byte("old")); err != nil {
			t.Fatal(err)
		}
	}

	b2, err := sqlstore.NewBackend(db, d, o)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"snap/a", "run/a/x"} {
		if err := b2.Store.Put(k, []byte("new")); err != nil {
			t.Fatalf("new owner: %v", err)
		}
	}

	fenced := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, sqlstore.ErrFenced) {
			t.Errorf("%s by the previous owner: %v, want ErrFenced", what, err)
		}
	}
	fenced("Put", b1.Store.Put("snap/a", []byte("stale")))
	fenced("Delete", b1.Store.Delete("snap/a"))
	fenced("Delete", b1.Store.Delete("kept"))
	fenced("DeleteGroup", b1.Store.DeleteGroup("run/a"))
	if err := log1.Append(wal.Frame(nil, []byte("stale"))); err == nil {
		t.Error("the previous owner could still append to a log it had opened")
	}
	if _, err := b1.Sinks(engine.TierFile, 1); !errors.Is(err, sqlstore.ErrFenced) {
		t.Errorf("the previous owner opened another log: %v, want ErrFenced", err)
	}
	if _, err := b1.DoneLogs(0); !errors.Is(err, sqlstore.ErrFenced) {
		t.Errorf("the previous owner opened a done log: %v, want ErrFenced", err)
	}

	for k, want := range map[string]string{"snap/a": "new", "run/a/x": "new", "kept": "old"} {
		if got, err := b2.Store.Get(k); err != nil || string(got) != want {
			t.Errorf("%s after the previous owner's changes: %q %v, want %q", k, got, err, want)
		}
	}
	// Reading needs no ownership.
	if got, err := b1.Store.Get("snap/a"); err != nil || string(got) != "new" {
		t.Errorf("Get by the previous owner: %q %v", got, err)
	}
	// The new owner still changes everything.
	if err := b2.Store.DeleteGroup("run/a"); err != nil {
		t.Fatal(err)
	}
	if err := b2.Store.Delete("kept"); err != nil {
		t.Fatal(err)
	}
	log2, err := b2.Sinks(engine.TierFile, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := log2.Append(wal.Frame(nil, []byte("new"))); err != nil {
		t.Fatalf("new owner append: %v", err)
	}
}

// pausedDeletes holds a store's Delete of one key until released.
type pausedDeletes struct {
	blob.Store
	key     string
	reached chan struct{}
	release chan struct{}
	done    chan error
	once    sync.Once
}

func (p *pausedDeletes) Delete(key string) error {
	if key != p.key {
		return p.Store.Delete(key)
	}
	p.once.Do(func() { close(p.reached) })
	<-p.release
	err := p.Store.Delete(key)
	p.done <- err
	return err
}

// engineTakeover reproduces issue 143: an engine is taken over while it is
// about to delete a finished run's snapshot; the new engine reuses the run
// id and stores a new snapshot; then the old delete goes ahead. It must
// not remove the new run's snapshot.
func engineTakeover(t *testing.T, db *sql.DB, d sqlstore.Dialect) {
	o := sqlstore.Options{Namespace: namespace(t.Name() + time.Now().String())}
	ft := engine.TierFile
	const id = "reused"

	b1, err := sqlstore.NewBackend(db, d, o)
	if err != nil {
		t.Fatal(err)
	}
	snaps := &pausedDeletes{Store: b1.Store, key: "snap/" + id,
		reached: make(chan struct{}), release: make(chan struct{}), done: make(chan error, 1)}
	e1 := engineOn(t, b1, engine.Config{Shards: 1, Snapshots: snaps})
	defer func() {
		select {
		case <-snaps.release:
		default:
			close(snaps.release)
		}
		e1.Close()
	}()
	if _, err := submit(e1, engine.SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"k"}`), Tenant: "t", Tier: &ft, RunID: id}); err != nil {
		t.Fatal(err)
	}
	wait(t, e1, id)
	select {
	case <-snaps.reached:
	case <-time.After(30 * time.Second):
		t.Fatal("the finished run's snapshot was never deleted")
	}

	// Taken over; the new engine's clock is past the idempotency TTL, so
	// the id starts a new run, which waits and is evicted to a snapshot.
	b2, err := sqlstore.NewBackend(db, d, o)
	if err != nil {
		t.Fatal(err)
	}
	later := func() time.Time { return time.Now().Add(48 * time.Hour) }
	e2 := engineOn(t, b2, engine.Config{Shards: 1, Now: later, EvictAfter: 50 * time.Millisecond})
	defer e2.Close()
	r, err := e2.Submit(context.Background(), engine.SubmitRequest{Plan: "approve", Tenant: "t", Tier: &ft, RunID: id})
	if err != nil || r.Existing {
		t.Fatalf("reusing the id after its TTL: %+v %v", r, err)
	}
	// Evicted is reported as the snapshot write starts: wait for the write.
	var before []byte
	waitFor(t, func() bool { before, err = b2.Store.Get("snap/" + id); return err == nil })

	close(snaps.release)
	if err := <-snaps.done; !errors.Is(err, sqlstore.ErrFenced) {
		t.Errorf("the old engine's delete after the takeover: %v, want ErrFenced", err)
	}
	after, err := b2.Store.Get("snap/" + id)
	if err != nil || string(after) != string(before) {
		t.Fatalf("new run's snapshot after the old engine's delete: %v (changed: %v)", err, string(after) != string(before))
	}
	e2.Signal(id, "go", json.RawMessage(`"bob"`))
	if ri := wait(t, e2, id); ri.Status != "completed" {
		t.Fatalf("new run: %+v", ri)
	}
}
