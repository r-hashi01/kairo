// Command kairo-start-records starts workflow runs with the Go SDK of one
// released version (ADR 0100, decision 5) and prints the start records it
// wrote to its store. start-records.sh copies this directory into the
// version's tree (cmd/kairo-start-records) and runs it there, so the SDK
// is the version's own; the directory starts with _ so that this
// repository's go tool leaves it alone.
//
//	go run -tags kairo_version,kairo_parent ./cmd/kairo-start-records
//
// The tags say what the version has (WorkflowVersion, Parent), read from
// its source by start-records.sh. One line per variant goes to stdout:
// {"variant", "raw_hex"}, raw_hex being the bytes of the run row's input
// as the store holds them (MemStore keeps what the runtime gave it).
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

const planWorkflow = "kairo.workflow"

type ordered struct {
	B      int    `json:"b"`
	A      string `json:"a"`
	Nested struct {
		Z []any  `json:"z"`
		Y string `json:"y"`
	} `json:"nested"`
}

func object() map[string]any {
	return map[string]any{"b": 1, "a": "x", "nested": map[string]any{"z": []any{1, 2.5, nil, true}, "y": "é"}}
}

var epoch = time.Unix(0, 0).UTC()

var inputs = []struct {
	kind  string
	value func() any
}{
	{"object", func() any { return object() }},
	{"null", func() any { return nil }},
	{"empty", func() any { return map[string]any{} }},
	{"string", func() any { return "1970-01-01T00:00:00.000Z" }},
	{"number", func() any { return 42 }},
	{"array", func() any { return []any{1, "two", map[string]any{"three": 3}} }},
	{"escape", func() any { return map[string]any{"s": "<&>\"\\   日本語 \U0001F600"} }},
	// What json.Marshal does with a value of its own: MarshalJSON (a
	// time.Time), a struct's field order, a RawMessage's spaces.
	{"date", func() any { return epoch }},
	{"struct", func() any {
		v := ordered{B: 1, A: "x"}
		v.Nested.Z = []any{1, 2.5, nil, true}
		v.Nested.Y = "é"
		return v
	}},
	{"raw-message", func() any { return json.RawMessage(`{ "z" : 1, "a" : [ 1 , 2 ] }`) }},
}

func echo(_ *kairo.Context, in any) (any, error) { return in, nil }

type variant struct {
	name  string
	needs []bool
	run   func(ctx context.Context, k *kairo.Kairo) (id, childOf string, err error)
}

func top(name string, in any) func(context.Context, *kairo.Kairo) (string, string, error) {
	return func(ctx context.Context, k *kairo.Kairo) (string, string, error) {
		_, err := kairo.Run[any](ctx, k, name, in, kairo.WithID("top"))
		return "top", "", err
	}
}

func child(name string, in any) func(context.Context, *kairo.Kairo) (string, string, error) {
	return func(ctx context.Context, k *kairo.Kairo) (string, string, error) {
		_, err := kairo.Run[any](ctx, k, name, in, kairo.WithID("parent"))
		return "", "parent", err
	}
}

// external starts a run from outside under a workflow that has not finished.
func external(name string, in any) func(context.Context, *kairo.Kairo) (string, string, error) {
	return func(ctx context.Context, k *kairo.Kairo) (string, string, error) {
		if _, err := kairo.Run[any](ctx, k, "holder", nil, kairo.WithID("holder")); !errors.Is(err, kairo.ErrSuspended) {
			return "", "", fmt.Errorf("holder: %v", err)
		}
		return "external", "", runWithParent(ctx, k, name, in, "external", "holder")
	}
}

func variants() []variant {
	var vs []variant
	for _, in := range inputs {
		vs = append(vs, variant{name: "top/" + in.kind, run: top("w", in.value())})
	}
	return append(vs,
		variant{name: "top/unicode-name", run: top("注文.処理", object())},
		variant{name: "versioned/object", needs: []bool{hasVersion}, run: top("wv", object())},
		variant{name: "child/object", run: child("parent", object())},
		variant{name: "child/date", run: child("parent", "date")},
		variant{name: "child-versioned/object", needs: []bool{hasVersion}, run: child("parent-v", object())},
		variant{name: "external_parent/object", needs: []bool{hasParent}, run: external("w", object())},
		variant{name: "external_parent-versioned/object", needs: []bool{hasParent, hasVersion}, run: external("wv", object())},
		variant{name: "external_parent/null", needs: []bool{hasParent}, run: external("w", nil)},
	)
}

func record(ctx context.Context, v variant) (string, error) {
	store := kairo.NewMemStore()
	k, err := kairo.Open(ctx, kairo.Options{Store: store, Mode: kairo.Suspend})
	if err != nil {
		return "", err
	}
	defer k.Close()
	for _, name := range []string{"w", "注文.処理", "child"} {
		kairo.Workflow(k, name, echo)
	}
	kairo.Workflow(k, "parent", func(ctx *kairo.Context, in any) (any, error) {
		if in == "date" {
			in = epoch
		}
		return kairo.Child[any](ctx, "child", in)
	})
	kairo.Workflow(k, "holder", func(ctx *kairo.Context, _ any) (any, error) {
		return kairo.WaitFor[any](ctx, "go")
	})
	defineVersioned(k)
	if err := k.Start(ctx); err != nil {
		return "", err
	}
	id, childOf, err := v.run(ctx, k)
	if err != nil {
		return "", err
	}
	if childOf != "" {
		rows, err := store.Children(ctx, childOf)
		if err != nil {
			return "", err
		}
		for _, r := range rows {
			if r.Plan != planWorkflow {
				continue
			}
			if id != "" {
				return "", fmt.Errorf("more than one workflow run under %s", childOf)
			}
			id = r.ID
		}
		if id == "" {
			return "", fmt.Errorf("no workflow run under %s", childOf)
		}
	}
	row, err := store.Get(ctx, id)
	if err != nil {
		return "", err
	}
	if row == nil || row.Plan != planWorkflow || row.Input == nil {
		return "", fmt.Errorf("run %s: no workflow start record", id)
	}
	return hex.EncodeToString(row.Input), nil
}

func main() {
	ctx := context.Background()
	out := json.NewEncoder(os.Stdout)
	for _, v := range variants() {
		skip := false
		for _, ok := range v.needs {
			skip = skip || !ok
		}
		if skip {
			continue
		}
		raw, err := record(ctx, v)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", v.name, err)
			os.Exit(1)
		}
		if err := out.Encode(map[string]string{"variant": v.name, "raw_hex": raw}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}
