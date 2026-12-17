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
// calls naming the parent run it drives, by its generation.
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
	kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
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
	calls := 0
	for _, b := range bodies {
		if b["plan"] != "kairo.call/act" {
			continue
		}
		calls++
		if b["parent"] != "wf" || b["parent_gen"] != wf.Generation {
			t.Fatalf("a call submitted as %v, want parent wf of generation %s", b, wf.Generation)
		}
	}
	if calls == 0 {
		t.Fatal("no call submitted")
	}
}
