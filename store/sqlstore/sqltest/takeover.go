package sqltest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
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

// putSeen tells the first key written under a prefix.
type putSeen struct {
	blob.Store
	prefix string
	seen   chan string
}

func (p *putSeen) Put(key string, data []byte) error {
	err := p.Store.Put(key, data)
	if err == nil && strings.HasPrefix(key, p.prefix) {
		select {
		case p.seen <- key:
		default:
		}
	}
	return err
}

func (p *pausedDeletes) Delete(key string) error {
	// The run's snapshot, whatever its generation (ADR 0092).
	if !strings.HasPrefix(key, p.key) {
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
	snaps2 := &putSeen{Store: b2.Store, prefix: "snap/" + id, seen: make(chan string, 1)}
	e2 := engineOn(t, b2, engine.Config{Shards: 1, Now: later, EvictAfter: 50 * time.Millisecond, Snapshots: snaps2})
	defer e2.Close()
	r, err := e2.Submit(context.Background(), engine.SubmitRequest{Plan: "approve", Tenant: "t", Tier: &ft, RunID: id})
	if err != nil || r.Existing {
		t.Fatalf("reusing the id after its TTL: %+v %v", r, err)
	}
	// Evicted is reported as the snapshot write starts: wait for the write.
	var key string
	select {
	case key = <-snaps2.seen:
	case <-time.After(30 * time.Second):
		t.Fatal("the new run's snapshot was never written")
	}
	before, err := b2.Store.Get(key)
	if err != nil {
		t.Fatal(err)
	}

	close(snaps.release)
	if err := <-snaps.done; !errors.Is(err, sqlstore.ErrFenced) {
		t.Errorf("the old engine's delete after the takeover: %v, want ErrFenced", err)
	}
	after, err := b2.Store.Get(key)
	if err != nil || string(after) != string(before) {
		t.Fatalf("new run's snapshot after the old engine's delete: %v (changed: %v)", err, string(after) != string(before))
	}
	e2.Signal(id, "go", json.RawMessage(`"bob"`))
	if ri := wait(t, e2, id); ri.Status != "completed" {
		t.Fatalf("new run: %+v", ri)
	}
}

// engineStops: an engine whose namespace another backend claimed stops on
// its first refused write (ADR 0091). Whoever waits is released with
// ErrFenced, it accepts nothing more, and the new owner's engine recovers
// the runs as they were.
func engineStops(t *testing.T, db *sql.DB, d sqlstore.Dialect) {
	o := sqlstore.Options{Namespace: namespace(t.Name() + time.Now().String())}
	ft := engine.TierFile
	b1, err := sqlstore.NewBackend(db, d, o)
	if err != nil {
		t.Fatal(err)
	}
	e1 := engineOn(t, b1, engine.Config{Shards: 1})
	defer e1.Close()
	waiting, err := submit(e1, engine.SubmitRequest{Plan: "approve", Tenant: "t", Tier: &ft})
	if err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() {
		_, err := e1.Wait(context.Background(), waiting) // no deadline
		waited <- err
	}()

	b2, err := sqlstore.NewBackend(db, d, o)
	if err != nil {
		t.Fatal(err)
	}
	// A deadline only so that a regression fails instead of hanging.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = e1.Submit(ctx, engine.SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &ft})
	if !errors.Is(err, engine.ErrFenced) || !errors.Is(err, engine.ErrUnconfirmed) {
		t.Fatalf("a start in flight on a taken-over engine: %v, want ErrUnconfirmed and ErrFenced", err)
	}
	select {
	case err := <-waited:
		if !errors.Is(err, engine.ErrFenced) {
			t.Fatalf("Wait: %v, want ErrFenced", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Wait was left waiting after the takeover")
	}
	if _, err := e1.Submit(context.Background(), engine.SubmitRequest{Plan: "five", Tenant: "t", Tier: &ft}); !errors.Is(err, engine.ErrFenced) {
		t.Fatalf("Submit after the takeover: %v, want ErrFenced", err)
	}
	e1.Close()

	e2 := engineOn(t, b2, engine.Config{Shards: 1})
	defer e2.Close()
	if st := e2.Stats(); st.Active != 1 {
		t.Fatalf("the new owner recovered %d active runs, want 1", st.Active)
	}
	e2.Signal(waiting, "go", json.RawMessage(`"bob"`))
	if ri := wait(t, e2, waiting); ri.Status != "completed" {
		t.Fatalf("%+v", ri)
	}
}
