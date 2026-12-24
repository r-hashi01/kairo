package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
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

// ADR 0105: a child workflow (no listing name) is judged by when it
// started after its start record is retired and the engine restarts: its
// checkpoint keeps the start time. Within its retention it is driven and
// makes a new call; past it, neither.
func TestChildWorkflowStartSurvivesRetirementAndRestart(t *testing.T) {
	for _, tc := range []struct {
		name    string
		elapsed time.Duration
		past    bool
	}{{"within", 2 * time.Hour, false}, {"past", 25 * time.Hour, true}} {
		t.Run(tc.name, func(t *testing.T) {
			st := newSharedStorage()
			cfg := st.config()
			cfg.EvictAfter = 20 * time.Millisecond
			cfg.CompactEvery = 8
			e := newEngine(t, cfg)
			mustPlan(t, e, workflowPlan)
			mustPlan(t, e, sdkCallPlan)
			if err := e.Start(); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			g := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Workflow: "parent", Input: startRecord("parent", false)}).Generation
			child := SubmitRequest{Plan: "kairo.workflow", RunID: "w", Parent: "p", ParentGen: g, Drive: true, Input: startRecord("child", false)}
			gw := mustSubmit(t, e, child).Generation
			waitFor(t, func() bool { ri, _ := e.Get(ctx, "w"); return ri.Evicted })
			ri, err := e.Get(ctx, "w")
			if err != nil || ri.CreatedAt == 0 {
				t.Fatalf("w: %+v %v", ri, err)
			}
			started := ri.CreatedAt
			// The log grows until w's start record is retired: only its
			// checkpoint is left.
			for i := 0; startRecorded(t, st, "w"); i++ {
				if i == 2000 {
					t.Fatal("w's start record not retired")
				}
				id := "x" + strconv.Itoa(i)
				mustSubmit(t, e, SubmitRequest{Plan: "kairo.call/act", RunID: id, Input: json.RawMessage(`{"in":1}`)})
				e.Signal(id, "go", json.RawMessage("1"))
				wait(t, e, id)
			}
			e.Close()

			e = newEngine(t, cfg)
			mustPlan(t, e, workflowPlan)
			mustPlan(t, e, sdkCallPlan)
			if err := e.Start(); err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			if ri, err := e.Get(ctx, "w"); err != nil || ri.CreatedAt != started {
				t.Fatalf("w's start after a restart: %d, was %d (%v)", ri.CreatedAt, started, err)
			}
			st.skew.Store(int64(tc.elapsed))
			// The parent's replay submits w again, as its SDK does: w is
			// reached, and ready to be driven.
			if res := mustSubmit(t, e, child); !res.Existing || res.Generation != gw {
				t.Fatalf("w submitted again: %+v", res)
			}
			_, ok, err := e.ClaimWorkflow(ctx, "w", "owner", time.Minute)
			if tc.past {
				if ok || !errors.Is(err, ErrResumeExpired) {
					t.Fatalf("w driven past its retention: claimed=%t %v", ok, err)
				}
			} else if !ok || err != nil {
				t.Fatalf("w not driven within its retention: claimed=%t %v", ok, err)
			}
			res, err := trySubmit(e, SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "w", ParentGen: gw, Input: json.RawMessage(`{"in":1}`)})
			if tc.past {
				if !errors.Is(err, ErrResumeExpired) {
					t.Fatalf("a call made for w past its retention: %+v %v", res, err)
				}
			} else if err != nil || res.Existing {
				t.Fatalf("a call not made for w within its retention: %+v %v", res, err)
			}
		})
	}
}

// startRecorded says whether a log of st still holds a start record of id.
func startRecorded(t *testing.T, st *sharedStorage, id string) bool {
	t.Helper()
	st.mu.Lock()
	logs := make([]*wal.MemSink, 0, len(st.logs))
	for name, l := range st.logs {
		if !strings.HasPrefix(name, "done-") {
			logs = append(logs, l)
		}
	}
	st.mu.Unlock()
	found := false
	for _, l := range logs {
		if err := l.ReadAll(func(_ uint64, rec []byte) error {
			r, err := decodeRecord(rec)
			if err != nil {
				return err
			}
			if (r.kind == recStart || r.kind == recStartV2 || r.kind == recStartV3) && r.runID == id {
				found = true
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return found
}

// ADR 0105, decision 3: a call refused past its parent's retention gives
// back the place its attach took in the parent's children, also when its
// submitter stopped waiting before the refusal (ErrUnconfirmed): a place
// left would keep the parent from finishing (ErrChildrenUnsettled).
func TestCallRefusedAfterItsSubmitterStoppedWaitingLeavesNoPlace(t *testing.T) {
	st := newSharedStorage()
	cfg := st.config()
	cfg.Shards = 4
	e := newEngine(t, cfg)
	mustPlan(t, e, workflowPlan)
	mustPlan(t, e, sdkCallPlan)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	g := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Workflow: "parent", Input: startRecord("parent", false)}).Generation
	c := ""
	for i := 0; c == "" || e.shardFor(c) == e.shardFor("p"); i++ {
		c = "c" + strconv.Itoa(i)
	}
	st.skew.Store(int64(25 * time.Hour)) // p is past its retention
	ft := TierFile
	// c's shard loop stops at a reply no one reads, until it is read.
	block := make(chan attachReply)
	cs := e.shardFor(c)
	cs.inbox.Push(msg{kind: mAttach, runID: "nobody", child: "x", attachReply: block})
	waitFor(t, func() bool { return cs.inbox.Len() == 0 })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := e.Submit(ctx, SubmitRequest{Plan: "kairo.call/act", Tier: &ft, RunID: c, Parent: "p", ParentGen: g, Input: json.RawMessage(`{"in":1}`)})
		done <- err
	}()
	waitFor(t, func() bool { return cs.inbox.Len() == 1 }) // its start is handed to its shard
	cancel()
	if err := <-done; !errors.Is(err, ErrUnconfirmed) {
		t.Fatalf("submit: %v", err)
	}
	<-block // the shard goes on, and refuses the call
	waitFor(t, func() bool {
		reply := make(chan []string, 1)
		e.shardFor("p").inbox.Push(msg{kind: mQueryChildren, runID: "p", childrenReply: reply})
		return len(<-reply) == 0
	})
}
