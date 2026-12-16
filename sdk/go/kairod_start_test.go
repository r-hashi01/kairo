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
	// Submitted again, approved, and under another workflow's name: the run
	// still waits for its approval.
	if out, err := kairo.Run[string](ctx, k, "pay", payment{Approved: true}, kairo.WithID("w")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("approved resubmission: out=%q err=%v", out, err)
	}
	if out, err := kairo.Run[string](ctx, k, "refund", payment{Approved: true}, kairo.WithID("w")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("resubmission as refund: out=%q err=%v", out, err)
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

// A kairod that does not give the run's saved input: the run is not driven
// with the caller's input in its place.
func TestKairodRunWithoutItsSavedInputIsNotDriven(t *testing.T) {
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
			delete(run, "input")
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
	defer srv.Close()
	k, err := kairo.Connect(context.Background(), srv.URL, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var mu sync.Mutex
	evaluated := 0
	kairo.Workflow(k, "pay", func(ctx *kairo.Context, in payment) (string, error) {
		mu.Lock()
		evaluated++
		mu.Unlock()
		return "paid", nil
	})
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if out, err := kairo.Run[string](context.Background(), k, "pay", payment{Approved: true}, kairo.WithID("w")); err == nil {
		t.Fatalf("driven without its saved input: out=%q", out)
	}
	mu.Lock()
	defer mu.Unlock()
	if evaluated != 0 {
		t.Fatalf("evaluated %d times with the caller's input", evaluated)
	}
}
