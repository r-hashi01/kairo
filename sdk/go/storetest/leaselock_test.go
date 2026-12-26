package storetest

import (
	"context"
	"fmt"
	"sync"
	"testing"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// Runs settle at once at each level of a tree of workflows another process
// drives, which renews its leases: none waits for another in a circle (ADR
// 0107), and each renewal renews them all.
func TestPostgresSettlementsAndRenewalsDoNotDeadlock(t *testing.T) {
	w := newCommitWorld(t)
	ctx := context.Background()
	if err := w.store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	settle := func(id, parent string, leases ...kairo.LeaseRow) error {
		return w.store.WithRun(ctx, id, func(*kairo.RunRow) (*kairo.Changes, error) {
			return &kairo.Changes{Generation: "g", SetLeases: leases,
				Row: &kairo.RunRow{ID: id, Plan: "p", Hash: "h", State: []byte{1}, Status: "running", Parent: parent, Workflow: "w", Generation: "g"}}, nil
		})
	}
	tree := []string{"b", "c", "a"} // from the top: not in the order of their ids
	parent := ""
	for i, id := range tree {
		if err := settle(id, parent); err != nil {
			t.Fatal(err)
		}
		if ok, err := w.store.ClaimDrive(ctx, kairo.LeaseRow{Run: id, Attempt: int32(i + 1), Owner: "q", Until: 1 << 50, Generation: "g"}, 1); !ok || err != nil {
			t.Fatal(ok, err)
		}
		parent = id
	}
	untils := func() (least int64) {
		if err := w.db.QueryRowContext(ctx, `SELECT MIN(until) FROM `+w.prefix+`lease WHERE act = 0`).Scan(&least); err != nil {
			t.Error(err)
		}
		return least
	}
	const each = 60
	var wg sync.WaitGroup
	for i := range 3 {
		for _, under := range tree {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for n := range each {
					if err := settle(fmt.Sprintf("%s/%d", under, i), under, kairo.LeaseRow{Run: under, Attempt: int32(100 + n), Until: 5, Generation: "g"}); err != nil {
						t.Errorf("a run under %s: %v", under, err)
						return
					}
				}
			}()
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := range int64(each) {
			until := 1<<50 + n
			if err := w.store.RenewLeases(ctx, "q", until, tree); err != nil {
				t.Errorf("renewing: %v", err)
				return
			}
			if least := untils(); least != until {
				t.Errorf("a lease not renewed: until %d, want %d", least, until)
				return
			}
		}
	}()
	wg.Wait()
}

// Two runs of one workflow, whose drive lease is made between them, settle
// while the lease above is locked: they do not wait for each other in a circle.
func TestPostgresSettlementsWithNoLeaseYetDoNotDeadlock(t *testing.T) {
	w := newCommitWorld(t)
	ctx := context.Background()
	if err := w.store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	put := func(id, parent string, leases ...kairo.LeaseRow) error {
		return w.store.WithRun(ctx, id, func(*kairo.RunRow) (*kairo.Changes, error) {
			return &kairo.Changes{Generation: "g", SetLeases: leases,
				Row: &kairo.RunRow{ID: id, Plan: "p", Hash: "h", State: []byte{1}, Status: "running", Parent: parent, Workflow: "w", Generation: "g"}}, nil
		})
	}
	for _, r := range [][2]string{{"top", ""}, {"mid", "top"}, {"a", "mid"}, {"b", "mid"}} {
		if err := put(r[0], r[1]); err != nil {
			t.Fatal(err)
		}
	}
	claim := func(id string) error {
		_, err := w.store.ClaimDrive(ctx, kairo.LeaseRow{Run: id, Attempt: 1, Owner: "q", Until: 1 << 50, Generation: "g"}, 1)
		return err
	}
	if err := claim("top"); err != nil {
		t.Fatal(err)
	}
	other, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Rollback() }()
	if _, err := other.ExecContext(ctx, `SELECT 1 FROM `+w.prefix+`lease WHERE run = 'top' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	waiting := func(n int) func() bool {
		return func() bool {
			return w.count(`SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%' || $1 || '%'`, w.prefix+"lease") == n
		}
	}
	settle := func(id string) error {
		return put(id, "mid", kairo.LeaseRow{Run: "mid", Attempt: 7, Until: 5, Generation: "g"})
	}
	done := make(chan error, 2)
	go func() { done <- settle("a") }()
	w.until("the first settlement does not wait", waiting(1))
	go func() {
		if err := claim("mid"); err != nil {
			done <- err
			return
		}
		done <- settle("b")
	}()
	w.until("the second does not wait", waiting(2))
	if err := other.Commit(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}
