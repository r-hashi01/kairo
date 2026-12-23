package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/wal"
)

// ADR 0105, decision 3: a call is judged as the new run would be made, not
// as its parent was attached: one that waited for admission while its
// parent went past its retention is not made.
func TestCallPastRetentionWhileQueuedIsNotMade(t *testing.T) {
	st := newSharedStorage()
	cfg := st.config()
	cfg.RecentRuns = 1
	cfg.Admission.MaxActive = 2
	cfg.Admission.MaxQueued = 3
	e := newEngine(t, cfg)
	mustPlan(t, e, workflowPlan)
	mustPlan(t, e, sdkCallPlan)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	g := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Input: startRecord("parent", false)}).Generation
	c := SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "p", ParentGen: g, Input: json.RawMessage(`{"in":1}`)}
	mustSubmit(t, e, c)
	// x takes the last active place; the call of c made again waits.
	xDone := make(chan error, 1)
	go func() {
		_, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "x", Input: c.Input})
		xDone <- err
	}()
	waitFor(t, func() bool { return e.Stats().AdmissionQueued == 1 })
	type answer struct {
		res SubmitResult
		err error
	}
	again := make(chan answer, 1)
	go func() { res, err := trySubmit(e, c); again <- answer{res, err} }()
	waitFor(t, func() bool { return e.Stats().AdmissionQueued == 2 })
	e.Signal("c", "go", json.RawMessage("1"))
	wait(t, e, "c")
	if err := <-xDone; err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { _, ok := e.marker("c"); return ok })
	st.skew.Store(int64(25 * time.Hour)) // c's marker expires; p is past its retention
	e.Signal("x", "go", json.RawMessage("1"))
	if a := <-again; !errors.Is(a.err, ErrResumeExpired) {
		t.Fatalf("the call made past the parent's retention: %+v %v", a.res, a.err)
	}
}

// ADR 0105, decision 6: a workflow of the memory tier keeps no retention:
// it is not judged, and goes on being driven past IdempotencyTTL.
func TestMemoryTierWorkflowIsNotJudged(t *testing.T) {
	st := newSharedStorage()
	cfg := st.config()
	file := cfg.Sinks
	cfg.Sinks = func(tier Tier, shard int) (wal.Sink, error) {
		if tier == TierMemory {
			return st.sink("mem"), nil
		}
		return file(tier, shard)
	}
	e := newEngine(t, cfg)
	mustPlan(t, e, workflowPlan)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ctx := context.Background()
	memory := TierMemory
	if _, err := e.Submit(ctx, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Drive: true, Tier: &memory, Tenant: "t", Input: startRecord("parent", false)}); err != nil {
		t.Fatal(err)
	}
	st.skew.Store(int64(25 * time.Hour))
	if cs, err := e.DriveCandidates(ctx); err != nil || len(cs) != 1 {
		t.Fatalf("its drive past IdempotencyTTL: %+v %v", cs, err)
	}
	if _, ok, err := e.ClaimWorkflow(ctx, "p", "owner", time.Minute); !ok || err != nil {
		t.Fatalf("claimed past IdempotencyTTL: %v %v", ok, err)
	}
}
