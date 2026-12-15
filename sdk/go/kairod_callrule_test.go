package kairo_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// startOnKairod makes workflow run id of workflow on kairod with start
// record input, as another SDK would.
func startOnKairod(t *testing.T, url, id, workflow string, input any) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"plan": "kairo.workflow", "input": input, "tenant": "default", "run_id": id,
		"tier": "file", "keep_output": true, "workflow": workflow})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(url+"/v1/runs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("starting %s on kairod: %s", id, resp.Status)
	}
}

// startRecordOnKairod is run id's start record, as kairod gives it back.
func startRecordOnKairod(t *testing.T, url, id string) map[string]any {
	t.Helper()
	resp, err := http.Get(url + "/v1/runs/" + id + "?input=true")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var ri struct {
		Input map[string]any `json:"input"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ri); err != nil {
		t.Fatal(err)
	}
	return ri.Input
}

// Connected to kairod, the Go SDK keeps the same rule (ADR 0101): a run
// it makes keeps version 1; a run without a version, however written, is
// driven by the JSON rule; one of a version unknown here is not driven by
// Tick, Run and Submit refuse to join it, and it is not failed.
func TestKairodCallIDRule(t *testing.T) {
	url, sock := startKairod(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	k, err := kairo.Connect(ctx, url, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var mu sync.Mutex
	ran := map[string]int{}
	kairo.Workflow(k, "echo", func(ctx *kairo.Context, in string) (string, error) {
		mu.Lock()
		ran[ctx.ID()]++
		mu.Unlock()
		return "echo " + in, nil
	})
	kairo.Workflow(k, "hold", func(ctx *kairo.Context, _ any) (string, error) { return kairo.WaitFor[string](ctx, "go") })
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// Unfinished: kairod gives its start record back.
	if _, err := kairo.Run[string](ctx, k, "hold", nil, kairo.WithID("new")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("a new run: %v", err)
	}
	if rec := startRecordOnKairod(t, url, "new"); rec["call_id_rule"] != float64(1) || rec["workflow"] != "hold" {
		t.Fatalf("a new run's start record: %v", rec)
	}
	startOnKairod(t, url, "unversioned", "echo", map[string]any{"workflow": "echo", "input": "a"})
	startOnKairod(t, url, "version-2", "echo", map[string]any{"call_id_rule": 2, "workflow": "echo", "input": "a"})
	if _, _, err := k.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if out, err := kairo.Run[string](ctx, k, "echo", "a", kairo.WithID("unversioned")); err != nil || out != "echo a" {
		t.Fatalf("the run without a version: %q, %v", out, err)
	}
	_, err = kairo.Run[string](ctx, k, "echo", "a", kairo.WithID("version-2"))
	var rule *kairo.CallIDRuleError
	if !errors.Is(err, kairo.ErrCallIDRule) || !errors.As(err, &rule) || rule.RunID != "version-2" || rule.Kind != kairo.CallIDRuleUnknown {
		t.Fatalf("the run of version 2: %v", err)
	}
	if _, err := k.Submit(ctx, "echo", "a", kairo.WithID("version-2")); !errors.As(err, &rule) || rule.RunID != "version-2" {
		t.Fatalf("Submit of the run of version 2: %v", err)
	}
	if info, err := k.Get(ctx, "version-2"); err != nil || info.Finished() {
		t.Fatalf("the run of version 2: %+v, %v", info, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if ran["version-2"] != 0 || ran["unversioned"] != 1 {
		t.Fatalf("drives: %v", ran)
	}
}
