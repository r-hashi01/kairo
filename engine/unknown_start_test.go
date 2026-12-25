package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/wal"
)

// startsLost leaves in st, of the runs with the given ids, what a kairod
// before ADR 0105 left once compaction had retired their start events: the
// latest checkpoint of each, logged again further ahead, with no start time
// unless the run has a listing name. e, which ran them, is closed.
func startsLost(t *testing.T, st *sharedStorage, e *Engine, ids ...string) {
	t.Helper()
	const name = "file-0"
	last := func() map[string]record {
		out := map[string]record{}
		if err := st.sink(name).ReadAll(func(_ uint64, rec []byte) error {
			r, err := decodeRecord(rec)
			if err == nil && r.kind == recCheckpoint {
				out[r.meta.RunID] = r
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	waitFor(t, func() bool {
		cps := last()
		return !slices.ContainsFunc(ids, func(id string) bool { _, ok := cps[id]; return !ok })
	})
	e.Close()

	old := st.sink(name)
	l := &wal.MemSink{}
	var retired []byte
	for lsn := uint64(1); lsn < old.Next(); lsn++ {
		retired = wal.Frame(retired, []byte{0})
	}
	if err := l.Append(retired); err != nil {
		t.Fatal(err)
	}
	cps := last()
	for _, id := range ids {
		r := cps[id]
		if r.meta.Workflow == "" {
			r.meta.Created, r.meta.Updated = 0, 0 // then its info fields are not written, as before ADR 0105
		}
		if err := l.Append(wal.Frame(nil, encodeCheckpoint(nil, r.meta, r.snapLSN))); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Retire(old.Next()); err != nil {
		t.Fatal(err)
	}
	st.mu.Lock()
	st.logs[name] = l
	st.mu.Unlock()
}

// unknownStarts is a storage whose workflows w (a child of p) and u (no
// parent and no listing name) have no start time in their records, and an
// engine started on it with cfg changed by change. w made the call c, not
// finished; child and call are the submissions of w and c.
func unknownStarts(t *testing.T, change func(*sharedStorage, *Config)) (e *Engine, child, call SubmitRequest) {
	t.Helper()
	st := newSharedStorage()
	cfg := st.config()
	cfg.EvictAfter = time.Millisecond // each is checkpointed
	start := func() *Engine {
		e := newEngine(t, cfg)
		mustPlan(t, e, workflowPlan)
		mustPlan(t, e, sdkCallPlan)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e = start()
	gp := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "p", Workflow: "parent", Input: startRecord("parent", false)}).Generation
	child = SubmitRequest{Plan: "kairo.workflow", RunID: "w", Parent: "p", ParentGen: gp, Drive: true, Input: startRecord("child", false)}
	gw := mustSubmit(t, e, child).Generation
	mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "u", Input: startRecord("root", false)})
	call = SubmitRequest{Plan: "kairo.call/act", RunID: "c", Parent: "w", ParentGen: gw, Input: json.RawMessage(`{"in":1}`)}
	mustSubmit(t, e, call)
	startsLost(t, st, e, "p", "w", "u", "c")

	if change != nil {
		change(st, &cfg)
	}
	e = start()
	t.Cleanup(func() { e.Close() })
	for id, known := range map[string]bool{"p": true, "w": false, "u": false} {
		if ri, err := e.Get(context.Background(), id); err != nil || ri.Status != "running" || (ri.CreatedAt != 0) != known {
			t.Fatalf("%s after the restart: %+v %v, want it running, its start known: %t", id, ri, err, known)
		}
	}
	return e, child, call
}

// refusedUnknown fails unless err is the refusal of workflow for its start
// time not recorded, told apart from one past its retention.
func refusedUnknown(t *testing.T, what, workflow string, err error) {
	t.Helper()
	if !errors.Is(err, ErrResumeExpired) {
		t.Errorf("%s: %v, want ErrResumeExpired", what, err)
		return
	}
	if s := err.Error(); !strings.Contains(s, "workflow "+workflow+": its records hold no start time") || strings.Contains(s, "ago") {
		t.Errorf("%s: the refusal says %q", what, s)
	}
}

// ADR 0106, decision 1: a workflow whose start time its records do not hold
// is not known to be within its retention. It is not driven, and no new
// call is made for it. It stays running, what is recorded is still
// answered, and it can be cancelled.
func TestWorkflowOfUnknownStartIsNotResumed(t *testing.T) {
	e, child, call := unknownStarts(t, nil)
	ctx := context.Background()
	if res := mustSubmit(t, e, child); !res.Existing { // the parent's replay reaches it
		t.Fatalf("w submitted again: %+v", res)
	}
	cs, err := e.DriveCandidates(ctx)
	if err != nil || len(cs) != 1 || cs[0].Run.RunID != "p" {
		t.Errorf("drive candidates: %+v %v, want only p, whose start is known", cs, err)
	}
	for _, id := range []string{"w", "u"} {
		_, _, err := e.ClaimWorkflow(ctx, id, "owner", time.Minute)
		refusedUnknown(t, "the drive of "+id, id, err)
	}
	if _, ok, err := e.ClaimWorkflow(ctx, "p", "owner", time.Minute); !ok || err != nil {
		t.Fatalf("p not driven: %v %v", ok, err)
	}

	again := call
	again.RunID = "c2"
	_, err = trySubmit(e, again)
	refusedUnknown(t, "a new call of w", "w", err)
	if _, err := e.Get(ctx, "c2"); !errors.Is(err, ErrUnknownRun) {
		t.Errorf("the call refused was made: %v", err)
	}
	places := make(chan []string, 1)
	e.shardFor("w").inbox.Push(msg{kind: mQueryChildren, runID: "w", childrenReply: places})
	if ids := <-places; !slices.Equal(ids, []string{"c"}) {
		t.Errorf("w's children: %v, want only c (the place of the call refused given back)", ids)
	}
	if res := mustSubmit(t, e, call); !res.Existing {
		t.Fatalf("the call recorded, submitted again: %+v", res)
	}

	if ri, err := e.Get(ctx, "w"); err != nil || ri.Status != "running" {
		t.Fatalf("w after the refusals: %+v %v", ri, err)
	}
	for _, id := range []string{"c", "w"} { // the children first (ErrChildrenUnsettled)
		if err := e.CancelTree(ctx, id, "operator"); err != nil {
			t.Fatal(err)
		}
		if ri := wait(t, e, id); ri.Status != "cancelled" {
			t.Fatalf("%s cancelled: %+v", id, ri)
		}
	}
}

// ADR 0106: a workflow just made is driven, and makes calls: its start time
// is known from the moment another request can reach it.
func TestWorkflowJustMadeIsNotOfUnknownStart(t *testing.T) {
	e, _, call := unknownStarts(t, nil)
	n := mustSubmit(t, e, SubmitRequest{Plan: "kairo.workflow", RunID: "n", Drive: true, Input: startRecord("root", false)})
	if _, ok, err := e.ClaimWorkflow(context.Background(), "n", "owner", time.Minute); !ok || err != nil {
		t.Fatalf("n not driven: %v %v", ok, err)
	}
	call.RunID, call.Parent, call.ParentGen = "nc", "n", n.Generation
	if res := mustSubmit(t, e, call); res.Existing {
		t.Fatalf("n's call: %+v", res)
	}
}

// ADR 0106, decision 4: with no retention, nothing is judged, the start
// time known or not: markers off (IdempotencyTTL negative), and a call of
// the memory tier. (A workflow of the memory tier does not lose its start
// time: it is never checkpointed.)
func TestUnknownStartWithNoRetentionIsNotJudged(t *testing.T) {
	t.Run("markers off", func(t *testing.T) {
		e, _, call := unknownStarts(t, func(_ *sharedStorage, cfg *Config) { cfg.IdempotencyTTL = -1 })
		if cs, err := e.DriveCandidates(context.Background()); err != nil || len(cs) != 2 {
			t.Fatalf("drive candidates: %+v %v, want p and u (w is not reached yet)", cs, err)
		}
		if _, ok, err := e.ClaimWorkflow(context.Background(), "u", "owner", time.Minute); !ok || err != nil {
			t.Fatalf("u not driven: %v %v", ok, err)
		}
		call.RunID = "c2"
		if res := mustSubmit(t, e, call); res.Existing {
			t.Fatalf("w's new call: %+v", res)
		}
	})
	t.Run("memory call", func(t *testing.T) {
		e, _, call := unknownStarts(t, func(st *sharedStorage, cfg *Config) {
			file := cfg.Sinks
			cfg.Sinks = func(tier Tier, shard int) (wal.Sink, error) {
				if tier == TierMemory {
					return st.sink("mem"), nil
				}
				return file(tier, shard)
			}
		})
		memory := TierMemory
		call.RunID, call.Tier, call.Tenant = "c2", &memory, "t"
		if res, err := e.Submit(context.Background(), call); err != nil || res.Existing {
			t.Fatalf("w's new call of the memory tier: %+v %v", res, err)
		}
	})
}
