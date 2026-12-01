package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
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
