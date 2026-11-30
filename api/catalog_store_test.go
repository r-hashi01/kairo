package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/wal"
)

// With a Catalog, a plan registered through the API is kept there too: a
// daemon with a new (or lost) data directory loads it from the store, and
// can run it (ADR 0087).
func TestCatalogStoreOutlivesTheDataDirectory(t *testing.T) {
	store := blob.NewMem()
	e1 := newRegistryEngine(t)
	if err := LoadWith(e1, t.TempDir(), store); err != nil {
		t.Fatal(err)
	}
	h := (&API{E: e1, Dir: t.TempDir(), Catalog: store}).Handler()
	if w := postPlanDefinition(t, h, "kept", "w", "go"); w.Code != http.StatusOK && w.Code != http.StatusCreated {
		t.Fatalf("register: %d %s", w.Code, w.Body)
	}

	e2 := newRegistryEngine(t)
	if err := LoadWith(e2, t.TempDir(), store); err != nil {
		t.Fatal(err)
	}
	if err := e2.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := e2.Submit(context.Background(), engine.SubmitRequest{Plan: "kept", Tenant: "t"}); err != nil {
		t.Fatalf("the plan, loaded from the store: %v", err)
	}
}

// Without a copy in the store, the data directory's catalog goes into it.
func TestCatalogStoreIsSeededFromTheDataDirectory(t *testing.T) {
	dir := t.TempDir()
	e1 := newRegistryEngine(t)
	h := (&API{E: e1, Dir: dir}).Handler()
	if w := postPlanDefinition(t, h, "old", "w", "go"); w.Code != http.StatusOK && w.Code != http.StatusCreated {
		t.Fatalf("register: %d %s", w.Code, w.Body)
	}
	store := blob.NewMem()
	if err := LoadWith(newRegistryEngine(t), dir, store); err != nil {
		t.Fatal(err)
	}
	e3 := newRegistryEngine(t)
	if err := LoadWith(e3, t.TempDir(), store); err != nil {
		t.Fatal(err)
	}
	if err := e3.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := e3.Submit(context.Background(), engine.SubmitRequest{Plan: "old", Tenant: "t"}); err != nil {
		t.Fatalf("the plan, seeded into the store: %v", err)
	}
}

// takenCatalog refuses writes once another kairod took the storage over.
type takenCatalog struct {
	blob.Store
	taken *atomic.Bool
}

func (s takenCatalog) Put(k string, b []byte) error {
	if s.taken.Load() {
		return fmt.Errorf("catalog: %w", wal.ErrFenced)
	}
	return s.Store.Put(k, b)
}

// A catalog write refused as taken over is the first refusal the engine
// hears of: it stops all the same, and the request is answered 503
// (ADR 0091).
func TestRefusedCatalogWriteStopsEngine(t *testing.T) {
	var taken atomic.Bool
	store := takenCatalog{Store: blob.NewMem(), taken: &taken}
	e := newRegistryEngine(t)
	if err := LoadWith(e, t.TempDir(), store); err != nil {
		t.Fatal(err)
	}
	h := (&API{E: e, Dir: t.TempDir(), Catalog: store}).Handler()
	if w := postPlanDefinition(t, h, "gate", "w", "go"); w.Code != http.StatusOK && w.Code != http.StatusCreated {
		t.Fatalf("register: %d %s", w.Code, w.Body)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	r, err := e.Submit(context.Background(), engine.SubmitRequest{Plan: "gate", Tenant: "t"})
	if err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() {
		_, err := e.Wait(context.Background(), r.RunID)
		waited <- err
	}()

	taken.Store(true)
	if w := postPlanDefinition(t, h, "other", "w", "go"); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("register after the takeover: %d %s, want 503", w.Code, w.Body)
	}
	if err := e.Fenced(); !errors.Is(err, engine.ErrFenced) {
		t.Fatalf("engine after a refused catalog write: %v, want ErrFenced", err)
	}
	select {
	case err := <-waited:
		if !errors.Is(err, engine.ErrFenced) {
			t.Fatalf("Wait: %v, want ErrFenced", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Wait was left waiting after a refused catalog write")
	}
	if _, err := e.Submit(context.Background(), engine.SubmitRequest{Plan: "gate", Tenant: "t"}); !errors.Is(err, engine.ErrFenced) {
		t.Fatalf("Submit after a refused catalog write: %v, want ErrFenced", err)
	}
}
