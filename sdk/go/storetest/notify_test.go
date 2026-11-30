package storetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	kairo "github.com/r-hashi01/kairo/sdk/go"
	"github.com/r-hashi01/kairo/sdk/go/pgnotify"
	"github.com/r-hashi01/kairo/sdk/go/sqlitenotify"
)

func TestSQLiteNotifyPublishesAfterCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kairo.db")
	open := func() *sqlitenotify.Store {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		store, err := kairo.NewSQLStore(db, kairo.SQLite)
		if err != nil {
			t.Fatal(err)
		}
		n := sqlitenotify.Wrap(store, path)
		if err := n.Init(context.Background()); err != nil {
			t.Fatal(err)
		}
		return n
	}
	a, b := open(), open()
	heard := make(chan string, 1)
	stopA, err := a.Listen(context.Background(), func(string) {})
	if err != nil {
		t.Fatal(err)
	}
	defer stopA()
	stopB, err := b.Listen(context.Background(), func(id string) { heard <- id })
	if err != nil {
		t.Fatal(err)
	}
	defer stopB()
	if err := a.WithRun(context.Background(), "n-1", func(*kairo.RunRow) (*kairo.Changes, error) {
		return &kairo.Changes{Notify: true}, nil
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-heard:
		if id != "n-1" {
			t.Fatalf("notification = %q", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SQLite notification was not delivered")
	}
}

// Cancelled from another process, the workflow ends cancelled, not failed
// by its driver seeing a cancelled call first (issue #128, ADR 0089). The
// canceller's steps are taken one at a time: its wait first, as Cancel
// settles the descendants; the driver, notified, sees it before the root
// is cancelled; then the root.
func TestSQLiteCancelFromAnotherProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kairo.db")
	open := func() *kairo.Kairo {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		store, err := kairo.NewSQLStore(db, kairo.SQLite)
		if err != nil {
			t.Fatal(err)
		}
		k, err := kairo.Open(context.Background(), kairo.Options{Store: sqlitenotify.Wrap(store, path)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { k.Close() })
		kairo.Workflow(k, "held", func(ctx *kairo.Context, _ any) (string, error) { return kairo.WaitFor[string](ctx, "go") })
		k.Start(context.Background())
		return k
	}
	a, b := open(), open()
	res := make(chan error, 1)
	go func() {
		_, err := kairo.Run[string](context.Background(), a, "held", nil, kairo.WithID("elsewhere-1"))
		res <- err
	}()
	until := func(what string, cond func() bool) {
		t.Helper()
		for i := 0; !cond(); i++ {
			if i == 400 {
				t.Fatal(what)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	var wait string
	until("no wait made", func() bool {
		kids, err := b.Children(context.Background(), "elsewhere-1")
		if err != nil || len(kids) == 0 {
			return false
		}
		wait = kids[0].RunID
		return true
	})
	if err := b.Cancel(context.Background(), wait); err != nil {
		t.Fatal(err)
	}
	until("the driver did not settle the workflow", func() bool {
		ri, err := b.Get(context.Background(), "elsewhere-1")
		return err == nil && ri.Finished()
	})
	if err := b.Cancel(context.Background(), "elsewhere-1"); err != nil {
		t.Fatal(err)
	}
	if err := <-res; !errors.Is(err, kairo.ErrCancelled) {
		t.Fatalf("driver: %v", err)
	}
	if ri, err := b.Get(context.Background(), "elsewhere-1"); err != nil || ri.Status != "cancelled" {
		t.Fatalf("%+v %v", ri, err)
	}
	if err := b.Cancel(context.Background(), "elsewhere-1"); err != nil {
		t.Fatalf("again: %v", err)
	}
}

// A run settled in another process wakes the wait here at once, through
// LISTEN/NOTIFY: no tick, no polling.
func TestPostgresNotifyWakesWaits(t *testing.T) {
	dsn := os.Getenv("KAIRO_SDK_PG_DSN")
	if dsn == "" {
		t.Skip("KAIRO_SDK_PG_DSN not set")
	}
	prefix := fmt.Sprintf("kgon%d_", os.Getpid())
	openK := func() *kairo.Kairo {
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		store, err := kairo.NewSQLStore(db, kairo.Postgres, prefix)
		if err != nil {
			t.Fatal(err)
		}
		k, err := kairo.Open(context.Background(), kairo.Options{Store: pgnotify.Wrap(store, dsn)})
		if err != nil {
			t.Fatal(err)
		}
		kairo.Workflow(k, "approve", func(ctx *kairo.Context, _ any) (string, error) { return kairo.WaitFor[string](ctx, "ok") })
		if err := k.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		return k
	}
	t.Cleanup(func() {
		db, _ := sql.Open("pgx", dsn)
		defer db.Close()
		for _, tbl := range []string{"run", "event", "timer", "lease", "rate"} {
			db.Exec("DROP TABLE IF EXISTS " + prefix + tbl)
		}
	})
	a, b := openK(), openK()
	defer a.Close()
	defer b.Close()
	out := make(chan string, 1)
	go func() {
		v, err := kairo.Run[string](context.Background(), a, "approve", nil, kairo.WithID("n-1"))
		if err != nil {
			t.Error(err)
		}
		out <- v
	}()
	// The other process delivers the signal (once the wait is there).
	deadline := time.Now().Add(10 * time.Second)
	for b.Signal(context.Background(), "n-1", "ok", "by b") != nil {
		if time.Now().After(deadline) {
			t.Fatal("no wait to signal")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case v := <-out:
		if v != "by b" {
			t.Fatalf("%q", v)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the wait here was not woken by the run settled in the other process")
	}
}
