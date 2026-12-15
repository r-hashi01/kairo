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

// SQLite: every refusal of a submission of a child made before
// generations leaves the store as it was: of another input, under another
// parent, under a parent that can no longer have it (ADR 0065, 0097,
// 0099).
func TestSQLiteRefusalsOfAnOldChildChangeNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		in      string
		opts    []kairo.RunOption
		prepare string
		want    error
	}{
		{"another input", "b", []kairo.RunOption{kairo.WithID("c"), kairo.Parent("p")}, "", kairo.ErrRequestMismatch},
		{"another parent", "a", []kairo.RunOption{kairo.WithID("c"), kairo.Parent("q")}, "", kairo.ErrParentUnavailable},
		{"its parent finished", "a", []kairo.RunOption{kairo.WithID("c")}, `UPDATE kairo_run SET status = 'completed' WHERE id = 'p'`, kairo.ErrParentUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := openSQLite(t, filepath.Join(t.TempDir(), "kairo.db"))
			k, err := kairo.Open(ctx, kairo.Options{Store: store, Mode: kairo.Suspend})
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			kairo.Workflow(k, "hold", func(ctx *kairo.Context, _ string) (string, error) { return kairo.WaitFor[string](ctx, "go") })
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			for _, id := range []string{"p", "q"} {
				if _, err := k.Submit(ctx, "hold", "x", kairo.WithID(id)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := k.Submit(ctx, "hold", "a", kairo.WithID("c"), kairo.Parent("p")); err != nil {
				t.Fatal(err)
			}
			db := store.(*kairo.SQLStore).DB()
			for _, q := range []string{
				`UPDATE kairo_run SET generation = NULL, parent_generation = NULL WHERE id IN ('p', 'q', 'c')`,
				`UPDATE kairo_timer SET generation = NULL WHERE run IN ('p', 'q', 'c')`,
				`UPDATE kairo_lease SET generation = NULL WHERE run IN ('p', 'q', 'c')`,
				tc.prepare,
			} {
				if q == "" {
					continue
				}
				if _, err := db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			before := dumpTables(t, db)
			if _, err := k.Submit(ctx, "hold", tc.in, tc.opts...); !errors.Is(err, tc.want) {
				t.Fatalf("want %v: %v", tc.want, err)
			}
			if after := dumpTables(t, db); after != before {
				t.Fatalf("the refusal changed the store:\nbefore\n%s\nafter\n%s", before, after)
			}
		})
	}
}
