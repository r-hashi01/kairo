package storetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// dumpTables is every row of the store's tables, as text.
func dumpTables(t *testing.T, db *sql.DB) string {
	t.Helper()
	var b strings.Builder
	for _, table := range []string{"kairo_run", "kairo_event", "kairo_timer", "kairo_lease"} {
		rows, err := db.Query(`SELECT * FROM ` + table + ` ORDER BY 1, 2`)
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			fmt.Fprintf(&b, "%s %v\n", table, vals)
		}
		rows.Close()
	}
	return b.String()
}

// SQLite: a submission with Parent that a child made before generations
// refuses changes nothing, its parent's generation included (ADR 0097,
// 0099).
func TestSQLiteRefusedAttachedChildChangesNoGeneration(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "kairo.db")
	store := openSQLite(t, path)
	k, err := kairo.Open(ctx, kairo.Options{Store: store, Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	kairo.Workflow(k, "hold", func(ctx *kairo.Context, _ any) (string, error) { return kairo.WaitFor[string](ctx, "go") })
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Submit(ctx, "hold", nil, kairo.WithID("parent")); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Submit(ctx, "hold", "a", kairo.WithID("child"), kairo.Parent("parent")); err != nil {
		t.Fatal(err)
	}
	db := store.(*kairo.SQLStore).DB()
	for _, q := range []string{
		`UPDATE kairo_run SET generation = NULL, parent_generation = NULL`,
		`UPDATE kairo_timer SET generation = NULL`,
		`UPDATE kairo_lease SET generation = NULL`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	before := dumpTables(t, db)
	_, err = k.Submit(ctx, "hold", "b", kairo.WithID("child"), kairo.Parent("parent"))
	if !errors.Is(err, kairo.ErrRequestMismatch) {
		t.Fatalf("another input: %v", err)
	}
	if after := dumpTables(t, db); after != before {
		t.Fatalf("the refusal changed the store:\nbefore\n%s\nafter\n%s", before, after)
	}
}
