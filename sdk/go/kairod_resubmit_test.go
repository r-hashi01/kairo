package kairo_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"testing"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// ADR 0103, decision 4: a kairod that does not check a resubmission's
// request is found when connecting, before anything is submitted.
func TestConnectRefusesAKairodThatDoesNotCheck(t *testing.T) {
	var submitted bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			submitted = true
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	if _, err := kairo.Connect(context.Background(), srv.URL, "", kairo.Options{}); !errors.Is(err, kairo.ErrKairodOutdated) {
		t.Fatalf("Connect to a kairod without the check: %v", err)
	}
	if submitted {
		t.Fatal("submitted to it")
	}
}

// ADR 0103, decision 3: a workflow's drive on kairod makes and reaches its
// calls and child workflows naming the parent run it drives, by its
// generation; a run kairod gave a process to drive is not submitted again
// (no submission names a parent without its generation).
func TestKairodCallsNameTheParentRun(t *testing.T) {
	target, sock := startKairod(t)
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var bodies []map[string]any
	rp := httputil.NewSingleHostReverseProxy(u)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/runs" {
			b, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(b))
			var m map[string]any
			if json.Unmarshal(b, &m) == nil {
				mu.Lock()
				bodies = append(bodies, m)
				mu.Unlock()
			}
		}
		rp.ServeHTTP(w, r)
	}))
	defer srv.Close()
	ctx := context.Background()
	k, err := kairo.Connect(ctx, srv.URL, sock, kairo.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	kairo.Action(k, "act", kairo.Unprotected, func(_ *kairo.TaskContext, in string) (string, error) { return "did " + in, nil })
	kairo.Workflow(k, "child", func(ctx *kairo.Context, _ any) (string, error) {
		return kairo.Call[string](ctx, "act", "y")
	})
	kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
		if _, err := kairo.Child[string](ctx, "child", nil); err != nil {
			return "", err
		}
		return kairo.Call[string](ctx, "act", "x")
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if out, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID("wf")); err != nil || out != "did x" {
		t.Fatalf("run: %q %v", out, err)
	}
	resp, err := http.Get(target + "/v1/runs/wf")
	if err != nil {
		t.Fatal(err)
	}
	var wf struct {
		Generation string `json:"generation"`
	}
	err = json.NewDecoder(resp.Body).Decode(&wf)
	resp.Body.Close()
	if err != nil || wf.Generation == "" {
		t.Fatalf("the workflow's generation: %+v %v", wf, err)
	}
	mu.Lock()
	defer mu.Unlock()
	calls, children := 0, 0
	for _, b := range bodies {
		if b["parent"] != nil && b["parent_gen"] == nil {
			t.Fatalf("submitted naming a parent without its generation: %v", b)
		}
		if b["parent"] != "wf" {
			continue
		}
		if b["parent_gen"] != wf.Generation {
			t.Fatalf("submitted under wf as %v, want its generation %s", b, wf.Generation)
		}
		switch b["plan"] {
		case "kairo.call/act":
			calls++
		case "kairo.workflow":
			children++
		}
	}
	if calls == 0 || children == 0 {
		t.Fatalf("calls %d, child workflows %d submitted under wf", calls, children)
	}
}

// ADR 0103: a run kairod gave this process to drive is driven only as the
// run of the generation given: a claim of another run of the id stops it,
// its function not run.
func TestKairodDriveGivenForAnotherRunIsStopped(t *testing.T) {
	target, sock := startKairod(t)
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.URL.Path != "/v1/workflow-drives/claim" || resp.StatusCode != http.StatusOK {
			return nil
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return err
		}
		var out map[string]any
		if json.Unmarshal(body, &out) == nil {
			if claim, ok := out["claim"].(map[string]any); ok {
				if run, ok := claim["run"].(map[string]any); ok {
					run["generation"] = "00000000000000000000000000000001"
					if body, err = json.Marshal(out); err != nil {
						return err
					}
				}
			}
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		resp.Header.Del("Content-Length")
		return nil
	}
	srv := httptest.NewServer(rp)
	defer srv.Close()
	ctx := context.Background()
	k, err := kairo.Connect(ctx, srv.URL, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var ran sync.Mutex
	runs := 0
	kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
		ran.Lock()
		runs++
		ran.Unlock()
		return "done", nil
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if out, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID("stale")); err == nil {
		t.Fatalf("driven as another run of the id: %q", out)
	}
	ran.Lock()
	defer ran.Unlock()
	if runs != 0 {
		t.Fatalf("the function ran %d times", runs)
	}
}
