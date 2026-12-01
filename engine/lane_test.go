package engine

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/r-hashi01/kairo/task"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/sched"
	"github.com/r-hashi01/kairo/wal"
)

// laneEngine has two shards; shard 0's memory-tier log fails once broken.
func laneEngine(t *testing.T, broken *atomic.Bool, adm sched.AdmissionConfig) *Engine {
	t.Helper()
	e := newEngine(t, Config{Shards: 2, Admission: adm, Sinks: func(tier Tier, shard int) (wal.Sink, error) {
		if tier != TierMemory {
			return nil, nil
		}
		if shard == 0 {
			return breakableSink{&wal.MemSink{}, broken}, nil
		}
		return &wal.MemSink{}, nil
	}})
	mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	return e
}

// idOn returns the next run id from *n on shard.
func idOn(e *Engine, shard int, n *int) string {
	for ; ; *n++ {
		id := "run-" + strconv.Itoa(*n)
		if e.shardFor(id) == e.shards[shard] {
			*n++
			return id
		}
	}
}

// Issue 145, ADR 0093: one lane's log fails for good. A request taken
// before the failure comes back at once as unknown; the lane's runs give
// their shared admission slot back, so the healthy shard keeps accepting;
// requests to the stopped lane are refused at once, as not recorded; and
// the stopped lane is reported with the runs it holds.
func TestFailedLaneStopsAloneAndGivesItsSlotsBack(t *testing.T) {
	var broken atomic.Bool
	e := laneEngine(t, &broken, sched.AdmissionConfig{MaxActive: 1, MaxQueued: 2})
	defer e.Close()
	mt := TierMemory
	n := 0
	waiting := idOn(e, 0, &n)
	if _, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: waiting}); err != nil {
		t.Fatal(err)
	}
	broken.Store(true)
	// Taken, then its log fails: unknown, at once (no deadline here).
	_, err := e.ApplySignal(context.Background(), waiting, SignalRequest{Name: "go", ID: "s1", Payload: json.RawMessage(`1`)})
	if !errors.Is(err, ErrUnconfirmed) || !errors.Is(err, ErrLaneFailed) || errors.Is(err, ErrNotAccepted) {
		t.Fatalf("a signal in flight when its lane failed: %v, want ErrUnconfirmed and ErrLaneFailed", err)
	}
	if got := e.Stats().FailedLanes; len(got) != 1 || got[0] != (LaneStat{Shard: 0, Tier: TierMemory, Runs: 1}) {
		t.Fatalf("failed lanes: %+v", got)
	}
	// The healthy shard accepts, with the slot the stopped lane's run gave back.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := e.Submit(ctx, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: idOn(e, 1, &n)}); err != nil {
		t.Fatalf("a start on the healthy shard: %v", err)
	}
	// The stopped lane refuses at once: not recorded.
	_, err = e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: idOn(e, 0, &n)})
	if !errors.Is(err, ErrNotAccepted) || !errors.Is(err, ErrLaneFailed) {
		t.Fatalf("a start on the stopped lane: %v, want ErrNotAccepted and ErrLaneFailed", err)
	}
	// A signal carries its id, and may repeat one recorded before the
	// failure: unknown, not "not accepted".
	_, err = e.ApplySignal(context.Background(), waiting, SignalRequest{Name: "go", ID: "s2", Payload: json.RawMessage(`2`)})
	if !errors.Is(err, ErrUnconfirmed) || !errors.Is(err, ErrLaneFailed) || errors.Is(err, ErrNotAccepted) {
		t.Fatalf("a signal to a run of the stopped lane: %v, want ErrUnconfirmed and ErrLaneFailed", err)
	}
	// The id of a run whose start was durable before the failure: it is
	// there, not "not accepted".
	if r, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: waiting}); err != nil || !r.Existing {
		t.Fatalf("submitting a durably started run of the stopped lane again: %+v %v", r, err)
	}
	if st := e.Stats(); st.AdmissionQueued != 0 {
		t.Fatalf("the stopped lane holds %d places in the admission queue", st.AdmissionQueued)
	}
}

// A start whose own record fails comes back at once as unknown, with its
// run id (ADR 0093).
func TestStartInFlightOnAFailingLaneIsUnknown(t *testing.T) {
	var broken atomic.Bool
	e := laneEngine(t, &broken, sched.AdmissionConfig{})
	defer e.Close()
	mt := TierMemory
	n := 0
	id := idOn(e, 0, &n)
	broken.Store(true)
	r, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: id})
	if !errors.Is(err, ErrUnconfirmed) || !errors.Is(err, ErrLaneFailed) || r.RunID != id {
		t.Fatalf("a start whose record failed: %+v %v, want its id with ErrUnconfirmed and ErrLaneFailed", r, err)
	}
	// Retried with its id: still unknown, at once (a deadline only so that
	// a regression fails instead of hanging).
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	r, err = e.Submit(ctx, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: id})
	if !errors.Is(err, ErrUnconfirmed) || !errors.Is(err, ErrLaneFailed) || r.RunID != id {
		t.Fatalf("the start retried: %+v %v, want its id with ErrUnconfirmed and ErrLaneFailed", r, err)
	}
}

// Starts queued for admission behind a healthy one when the lane stops:
// the healthy start takes the slot the stopped lane gave back, and the
// start to the stopped lane is withdrawn and refused, not left in the
// shared queue (ADR 0093).
func TestStartQueuedForAStoppedLaneIsWithdrawn(t *testing.T) {
	var broken atomic.Bool
	e := laneEngine(t, &broken, sched.AdmissionConfig{MaxActive: 1, MaxQueued: 4})
	defer e.Close()
	mt := TierMemory
	n := 0
	waiting := idOn(e, 0, &n)
	if _, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: waiting}); err != nil {
		t.Fatal(err)
	}
	type result struct {
		r   SubmitResult
		err error
	}
	healthy, stopped := make(chan result, 1), make(chan result, 1)
	go func() {
		r, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: idOn(e, 1, new(int))})
		healthy <- result{r, err}
	}()
	waitFor(t, func() bool { return e.Stats().AdmissionQueued == 1 })
	m := 1000
	go func() {
		r, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: idOn(e, 0, &m)})
		stopped <- result{r, err}
	}()
	waitFor(t, func() bool { return e.Stats().AdmissionQueued == 2 })
	broken.Store(true)
	if _, err := e.ApplySignal(context.Background(), waiting, SignalRequest{Name: "go", ID: "s1", Payload: json.RawMessage(`1`)}); !errors.Is(err, ErrLaneFailed) {
		t.Fatalf("the signal that finds the log failed: %v", err)
	}
	if r := <-healthy; r.err != nil {
		t.Fatalf("the healthy start: %v", r.err)
	}
	select {
	case r := <-stopped:
		if !errors.Is(r.err, ErrNotAccepted) || !errors.Is(r.err, ErrLaneFailed) {
			t.Fatalf("the start queued for the stopped lane: %+v %v, want ErrNotAccepted and ErrLaneFailed", r.r, r.err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the start queued for the stopped lane was left waiting")
	}
	if q := e.Stats().AdmissionQueued; q != 0 {
		t.Fatalf("%d starts left in the admission queue", q)
	}
}

// A run of a stopped lane submitted again with its id and another tier is
// answered by its own lane, at once, not queued for admission (ADR 0093).
func TestResubmitWithAnotherTierIsAnsweredByTheRunsLane(t *testing.T) {
	var broken atomic.Bool
	e := laneEngine(t, &broken, sched.AdmissionConfig{MaxActive: 1, MaxQueued: 4})
	defer e.Close()
	mt, nt := TierMemory, TierNone
	n := 0
	waiting := idOn(e, 0, &n)
	if _, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: waiting}); err != nil {
		t.Fatal(err)
	}
	broken.Store(true)
	if _, err := e.ApplySignal(context.Background(), waiting, SignalRequest{Name: "go", ID: "s1", Payload: json.RawMessage(`1`)}); !errors.Is(err, ErrLaneFailed) {
		t.Fatalf("the signal that finds the log failed: %v", err)
	}
	if _, err := submit(e, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: idOn(e, 1, &n)}); err != nil {
		t.Fatal(err) // the healthy shard takes the only slot
	}
	// A deadline only so that a regression fails instead of hanging.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	r, err := e.Submit(ctx, SubmitRequest{Plan: "gate", Tenant: "t", Tier: &nt, RunID: waiting})
	if err != nil || !r.Existing {
		t.Fatalf("the stopped lane's run submitted again with another tier: %+v %v, want existing", r, err)
	}
}

// A claim of a stopped lane's workflow by its id says why it fails,
// rather than answering "nothing to claim" (ADR 0093).
func TestClaimOfAStoppedLanesWorkflowFails(t *testing.T) {
	var broken atomic.Bool
	e := laneEngine(t, &broken, sched.AdmissionConfig{})
	defer e.Close()
	mustPlan(t, e, workflowPlan)
	mt := TierMemory
	n := 0
	wf := idOn(e, 0, &n)
	if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", RunID: wf, Tier: &mt, Input: json.RawMessage(`{"workflow":"orders","version":"1"}`), Drive: true}); err != nil {
		t.Fatal(err)
	}
	broken.Store(true)
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &mt, RunID: idOn(e, 0, &n)}); !errors.Is(err, ErrLaneFailed) {
		t.Fatalf("the start that finds the log failed: %v", err)
	}
	if _, ok, err := e.ClaimWorkflow(context.Background(), wf, "driver", time.Minute); ok || !errors.Is(err, ErrLaneFailed) {
		t.Fatalf("claiming the stopped lane's workflow: ok=%v %v, want ErrLaneFailed", ok, err)
	}
}

// holdThenFailSink holds appends while held, then fails them all once
// failing: a log that stalls, then goes bad for good.
type holdThenFailSink struct {
	*wal.MemSink
	held, failing *atomic.Bool
	release       chan struct{}
}

func (s holdThenFailSink) Append(b []byte) error {
	if s.held.Load() {
		<-s.release
	}
	if s.failing.Load() {
		return errors.New("disk on fire")
	}
	return s.MemSink.Append(b)
}

// A large callback to a run that ended, its end not yet durable, whose
// blobs finish storing after the lane stopped: answered at once as
// unknown, not held on a lane that releases nothing (ADR 0093).
func TestLargeCallbackStoredAfterTheLaneStoppedIsUnknown(t *testing.T) {
	var held, failing atomic.Bool
	release := make(chan struct{})
	blobs := newGatedPuts("run/cb#")
	e := newEngine(t, Config{Shards: 1, BlobThreshold: 32, Blobs: blobs, Sinks: func(tier Tier, _ int) (wal.Sink, error) {
		if tier != TierMemory {
			return nil, nil
		}
		return holdThenFailSink{&wal.MemSink{}, &held, &failing, release}, nil
	}})
	defer e.Close()
	defer blobs.open()
	mustPlan(t, e, oneStep)
	sent := make(chan *task.Task, 1)
	stepHeld := make(chan struct{})
	defer close(stepHeld)
	e.RegisterExecutor([]string{"llm"}, 1, ExecutorFunc(func(_ context.Context, tk *task.Task, _ func([]byte)) task.Result {
		sent <- tk
		<-stepHeld
		return task.Result{Err: "late"}
	}))
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	mt := TierMemory
	if _, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &mt, RunID: "cb"}); err != nil {
		t.Fatal(err)
	}
	tk := <-sent
	held.Store(true) // the run's end will wait for its log
	e.Cancel("cb", "stop")
	ev := e.resultEvent(tk, task.Result{Output: json.RawMessage(`{"pad":"` + strings.Repeat("x", 64) + `"}`)}, true)
	reply := make(chan error, 1)
	e.shardFor("cb").inbox.Push(msg{kind: mCallback, runID: "cb", ev: ev, errReply: reply, fromTask: true, gen: runGen(tk.Gen), task: tk})
	<-blobs.reached // its blob is being stored
	failing.Store(true)
	held.Store(false)
	close(release) // the held append fails: the lane stops
	waitFor(t, func() bool { return len(e.Stats().FailedLanes) == 1 })
	blobs.open()
	select {
	case err := <-reply:
		if !errors.Is(err, ErrUnconfirmed) || !errors.Is(err, ErrLaneFailed) {
			t.Fatalf("the callback: %v, want ErrUnconfirmed and ErrLaneFailed", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the callback was left waiting on the stopped lane")
	}
}
