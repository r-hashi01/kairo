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
	"strings"
	"sync"
	"testing"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// On kairod too, a run that exists is driven with the workflow and input it
// started with: a submission that finds it does not drive it with its own
// (ADR 0099, decision 1).

type payment struct {
	Approved bool `json:"approved"`
}

func TestKairodDrivesARunWithTheInputItStartedWith(t *testing.T) {
	url, sock := startKairod(t)
	k, err := kairo.Connect(context.Background(), url, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var mu sync.Mutex
	var seen []string // "<workflow>:<approved>" of every evaluation
	see := func(name string, in payment) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, name+":"+map[bool]string{true: "approved", false: "unapproved"}[in.Approved])
	}
	pay := func(name string) func(*kairo.Context, payment) (string, error) {
		return func(ctx *kairo.Context, in payment) (string, error) {
			see(name, in)
			if in.Approved {
				return name + " without approval", nil
			}
			by, err := kairo.WaitFor[string](ctx, "approve")
			if err != nil {
				return "", err
			}
			return name + " approved by " + by, nil
		}
	}
	kairo.Workflow(k, "pay", pay("pay"))
	kairo.Workflow(k, "refund", pay("refund"))
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := kairo.Run[string](ctx, k, "pay", payment{}, kairo.WithID("w")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("first run: %v", err)
	}
	// Submitted again, approved, and under another workflow's name: kairod
	// refuses it, changing nothing (ADR 0103), and the run still waits for
	// its approval.
	for wf, differs := range map[string]string{"pay": "input", "refund": "name,input"} {
		out, err := kairo.Run[string](ctx, k, wf, payment{Approved: true}, kairo.WithID("w"))
		var mismatch *kairo.RequestMismatchError
		if !errors.As(err, &mismatch) || mismatch.RunID != "w" || strings.Join(mismatch.Differs, ",") != differs {
			t.Fatalf("approved resubmission as %s: out=%q err=%v, want its %s differs", wf, out, err, differs)
		}
	}
	if err := k.Signal(ctx, "w", "approve", "alice"); err != nil {
		t.Fatal(err)
	}
	if out, err := kairo.Run[string](ctx, k, "pay", payment{}, kairo.WithID("w")); err != nil || out != "pay approved by alice" {
		t.Fatalf("after the approval: out=%q err=%v", out, err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, s := range seen {
		if s != "pay:unapproved" {
			t.Fatalf("evaluated as %s; every evaluation: %v", s, seen)
		}
	}
}

// A run's saved input is read as kairod keeps it: a number keeps every
// digit, whatever strings named "$blob" the input holds (ADR 0102).
func TestKairodDrivesARunWithItsInputAsSubmitted(t *testing.T) {
	url, sock := startKairod(t)
	ctx := context.Background()
	k, err := kairo.Connect(ctx, url, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	type order struct {
		N    int64  `json:"n"`
		Note string `json:"note"`
	}
	kairo.Workflow(k, "echo", func(ctx *kairo.Context, in order) (int64, error) { return in.N, nil })
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for _, note := range []string{"plain", "$blob"} {
		if n, err := kairo.Run[int64](ctx, k, "echo", order{N: 9007199254740993, Note: note}, kairo.WithID(note)); err != nil || n != 9007199254740993 {
			t.Fatalf("note %q: driven with n=%d (err %v)", note, n, err)
		}
	}
}

// kairodRewritingRuns is kairod, with each run's saved input that GET
// /v1/runs/{id} gives rewritten by rewrite.
func kairodRewritingRuns(t *testing.T, rewrite func(run map[string]json.RawMessage)) (url_, sock string) {
	t.Helper()
	target, sock := startKairod(t)
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Method != http.MethodGet || !strings.HasPrefix(resp.Request.URL.Path, "/v1/runs/") || resp.StatusCode != http.StatusOK {
			return nil
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return err
		}
		var run map[string]json.RawMessage
		if json.Unmarshal(body, &run) == nil {
			rewrite(run)
			if body, err = json.Marshal(run); err != nil {
				return err
			}
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		resp.Header.Del("Content-Length")
		return nil
	}
	srv := httptest.NewServer(rp)
	t.Cleanup(srv.Close)
	return srv.URL, sock
}

// A run whose saved workflow and input kairod does not give is not driven,
// with the caller's input in their place or none (ADR 0102, decision 4). A
// start record always holds its input, null when there is none: one without
// is not read. One with a null input and no version is driven.
func TestKairodRunWithoutItsSavedInputIsNotDriven(t *testing.T) {
	for _, c := range []struct {
		name    string
		rewrite func(run map[string]json.RawMessage)
		driven  bool
	}{
		{"no input given", func(run map[string]json.RawMessage) { delete(run, "input") }, false},
		{"start record without its input", func(run map[string]json.RawMessage) {
			if _, ok := run["input"]; ok {
				run["input"] = json.RawMessage(`{"workflow":"pay"}`)
			}
		}, false},
		{"null input and no version", func(run map[string]json.RawMessage) {
			if _, ok := run["input"]; ok {
				run["input"] = json.RawMessage(`{"workflow":"pay","input":null}`)
			}
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			url, sock := kairodRewritingRuns(t, c.rewrite)
			k, err := kairo.Connect(context.Background(), url, sock, kairo.Options{Mode: kairo.Suspend})
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			var mu sync.Mutex
			var seen []payment
			kairo.Workflow(k, "pay", func(ctx *kairo.Context, in payment) (string, error) {
				mu.Lock()
				seen = append(seen, in)
				mu.Unlock()
				return "paid", nil
			})
			if err := k.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			out, err := kairo.Run[string](context.Background(), k, "pay", payment{Approved: true}, kairo.WithID("w"))
			mu.Lock()
			defer mu.Unlock()
			if !c.driven {
				if err == nil || len(seen) != 0 {
					t.Fatalf("driven without its saved input: out=%q err=%v, evaluated with %v", out, err, seen)
				}
				return
			}
			if err != nil || out != "paid" || len(seen) == 0 {
				t.Fatalf("out=%q err=%v, evaluated with %v", out, err, seen)
			}
			for _, in := range seen {
				if in.Approved {
					t.Fatalf("evaluated with the caller's input: %v", seen)
				}
			}
		})
	}
}
