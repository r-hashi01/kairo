package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/task"
	"github.com/r-hashi01/kairo/wal"
)

// sharedStorage keeps logs, done logs, snapshots and blobs across engines,
// as a restart on the same storage does. The file and replicated tiers are
// memory sinks that outlive the engine.
type sharedStorage struct {
	mu    sync.Mutex
	logs  map[string]*wal.MemSink
	snaps blob.Store
	blobs blob.Store
	skew  atomic.Int64
}

func newSharedStorage() *sharedStorage {
	return &sharedStorage{logs: map[string]*wal.MemSink{}, snaps: blob.NewMem(), blobs: blob.NewMem()}
}

func (s *sharedStorage) sink(name string) *wal.MemSink {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.logs[name]
	if l == nil {
		l = &wal.MemSink{}
		s.logs[name] = l
	}
	return l
}

func (s *sharedStorage) config() Config {
	return Config{Shards: 1, Snapshots: s.snaps, Blobs: s.blobs,
		Now: func() time.Time { return time.Now().Add(time.Duration(s.skew.Load())) },
		Sinks: func(t Tier, shard int) (wal.Sink, error) {
			if t < TierFile {
				return nil, nil
			}
			return s.sink(fmt.Sprintf("%s-%d", t, shard)), nil
		},
		DoneLogs: func(shard int) (wal.Sink, error) { return s.sink(fmt.Sprintf("done-%d", shard)), nil },
	}
}

func (s *sharedStorage) engine(t *testing.T) *Engine {
	t.Helper()
	e := newEngine(t, s.config())
	mustPlan(t, e, fiveNodes)
	mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	e.RegisterExecutor([]string{"llm"}, 4, echoExec())
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	return e
}

// Issue 144: a run id reused across tiers after its idempotency TTL. The
// earlier run finished in the replicated tier; the later one waits in the
// file tier. After a restart the later run is recovered, whatever order
// the tiers' logs are read in (ADR 0092).
func TestRunIDReusedAcrossTiersSurvivesRestart(t *testing.T) {
	for _, tiers := range [][2]Tier{{TierReplicated, TierFile}, {TierFile, TierReplicated}} {
		t.Run(fmt.Sprintf("%s-then-%s", tiers[0], tiers[1]), func(t *testing.T) {
			st := newSharedStorage()
			e1 := st.engine(t)
			first, later := tiers[0], tiers[1]
			if _, err := submit(e1, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &first, RunID: "reused"}); err != nil {
				t.Fatal(err)
			}
			wait(t, e1, "reused")
			e1.Close()
			st.skew.Store(int64(25 * time.Hour)) // past the idempotency TTL
			e1 = st.engine(t)
			r, err := e1.Submit(context.Background(), SubmitRequest{Plan: "gate", Tenant: "t", Tier: &later, RunID: "reused"})
			if err != nil || r.Existing {
				t.Fatalf("reusing the id: %+v %v", r, err)
			}
			e1.Close()

			e2 := st.engine(t)
			defer e2.Close()
			ri, err := e2.Get(context.Background(), "reused")
			if err != nil || ri.Status != "running" || ri.Tier != later {
				t.Fatalf("the later run after a restart: %+v %v", ri, err)
			}
			e2.Signal("reused", "go", json.RawMessage(`"bob"`))
			if ri := wait(t, e2, "reused"); ri.Status != "completed" {
				t.Fatalf("%+v", ri)
			}
		})
	}
}

// putKeys records the keys written to a store.
type putKeys struct {
	blob.Store
	mu   sync.Mutex
	keys []string
}

func (p *putKeys) Put(k string, b []byte) error {
	p.mu.Lock()
	p.keys = append(p.keys, k)
	p.mu.Unlock()
	return p.Store.Put(k, b)
}

func (p *putKeys) has(prefix, content string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, k := range p.keys {
		if strings.HasPrefix(k, prefix) {
			if b, err := p.Store.Get(k); err == nil && strings.Contains(string(b), content) {
				return true
			}
		}
	}
	return false
}

// A result of an earlier run with the same id never applies to the later
// run, even with the same step and attempt (ADR 0092). The earlier run's
// step is held while the run is cancelled and a later run with its id
// starts and sends the same step; then the earlier result comes in. It is
// stored in the earlier run's group and dropped; the later run goes on
// with its own result.
func TestLateResultOfEarlierGenerationIsDropped(t *testing.T) {
	blobs := &putKeys{Store: blob.NewMem()}
	e := newEngine(t, Config{Shards: 1, BlobThreshold: 32, RecentRuns: 1, Blobs: blobs})
	defer e.Close()
	mustPlan(t, e, oneStep)
	type call struct {
		t      *task.Task
		answer chan task.Result
	}
	calls := make(chan call, 3)
	e.RegisterExecutor([]string{"llm"}, 3, ExecutorFunc(func(_ context.Context, tk *task.Task, _ func([]byte)) task.Result {
		c := call{t: tk, answer: make(chan task.Result)}
		calls <- c
		return <-c.answer // ignores its context: it answers late
	}))
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	mt := TierMemory
	if _, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &mt, RunID: "id"}); err != nil {
		t.Fatal(err)
	}
	earlier := <-calls
	defer close(earlier.answer) // the held step returns at the end
	e.Cancel("id", "stop")
	if ri := wait(t, e, "id"); ri.Status != "cancelled" {
		t.Fatalf("earlier run: %+v", ri)
	}
	// Another run pushes it out of the recent runs: its id is free.
	if _, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &mt, RunID: "filler"}); err != nil {
		t.Fatal(err)
	}
	(<-calls).answer <- task.Result{Output: json.RawMessage(`{}`)}
	wait(t, e, "filler")
	if r, err := e.Submit(context.Background(), SubmitRequest{Plan: "one", Tenant: "t", Tier: &mt, RunID: "id"}); err != nil || r.Existing {
		t.Fatalf("reusing the id: %+v %v", r, err)
	}
	later := <-calls
	if later.t.Act != earlier.t.Act || later.t.Attempt != earlier.t.Attempt || later.t.Gen == earlier.t.Gen {
		t.Fatalf("the later run's step: act %d attempt %d gen %x; the earlier's: act %d attempt %d gen %x",
			later.t.Act, later.t.Attempt, later.t.Gen, earlier.t.Act, earlier.t.Attempt, earlier.t.Gen)
	}
	// The earlier step's result comes in now, as its executor would report
	// it: a large output, stored as a blob.
	e.Complete(earlier.t, task.Result{Output: json.RawMessage(`{"who":"earlier","pad":"` + strings.Repeat("x", 64) + `"}`)})
	ri, err := e.Get(context.Background(), "id") // after the result in the shard's inbox
	if err != nil || ri.Status != "running" {
		t.Fatalf("the later run after the earlier run's result: %+v %v", ri, err)
	}
	if !blobs.has(runGroup("id", runGen(earlier.t.Gen))+"/", "earlier") {
		t.Error("the earlier result was not stored in the earlier run's group")
	}
	if blobs.has(runGroup("id", runGen(later.t.Gen))+"/", "earlier") {
		t.Error("the earlier result was stored in the later run's group")
	}
	later.answer <- task.Result{Output: json.RawMessage(`{"who":"later"}`)}
	if ri := wait(t, e, "id"); ri.Status != "completed" || !strings.Contains(string(ri.Output), "later") {
		t.Fatalf("the later run: %+v", ri)
	}
}

// Two runs without generations with the same id in two tiers cannot be
// told apart: recovery stops and leaves them (ADR 0092).
func TestLegacyRunsOfOneIDInTwoTiersStopRecovery(t *testing.T) {
	st := newSharedStorage()
	e := newEngine(t, st.config())
	defer e.Close()
	p := mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	for _, tier := range []Tier{TierFile, TierReplicated} {
		m := &startMeta{RunID: "old", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: tier}
		rec := encodeStart(nil, m)
		if rec[0] != recStart {
			t.Fatalf("a run without a generation is written as a legacy start record")
		}
		if err := st.sink(fmt.Sprintf("%s-0", tier)).Append(wal.Frame(nil, rec)); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Start(); !errors.Is(err, errGenerationAmbiguous) {
		t.Fatalf("Start with two legacy runs of one id: %v, want errGenerationAmbiguous", err)
	}
}

// An output kept under a marker written before generations is neither
// returned nor deleted (ADR 0092): Get says it cannot be verified, and
// the output is still there after its marker expires.
func TestKeptOutputBeforeGenerationsIsKeptInPlace(t *testing.T) {
	st := newSharedStorage()
	m := marker{runID: "k", at: time.Now().UnixMilli(), status: "completed", kept: true, gen: 7}
	if err := st.sink("done-0").Append(wal.Frame(nil, encodeMarkerVersion(nil, m, 5-1))); err != nil {
		t.Fatal(err)
	}
	key := keptKey("k", runGen{}, false, 7)
	if key != "kept/k/7" {
		t.Fatalf("an earlier marker's key: %s", key)
	}
	if err := st.blobs.Put(key, []byte(`"old output"`)); err != nil {
		t.Fatal(err)
	}
	e := st.engine(t)
	if _, err := e.Get(context.Background(), "k"); !errors.Is(err, ErrKeptOutputUnverified) {
		t.Fatalf("Get of an output kept before generations: %v, want ErrKeptOutputUnverified", err)
	}
	ft := TierFile
	if r, _ := e.Submit(context.Background(), SubmitRequest{Plan: "five", Tenant: "t", Tier: &ft, RunID: "k"}); !r.Existing {
		t.Fatal("the marker no longer keeps the id from running again")
	}
	e.Close()
	st.skew.Store(int64(25 * time.Hour)) // the marker expires
	e2 := st.engine(t)
	defer e2.Close()
	if _, err := submit(e2, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"y"}`), Tenant: "t", Tier: &ft, RunID: "k", KeepOutput: true}); err != nil {
		t.Fatal(err)
	}
	if ri := wait(t, e2, "k"); ri.Status != "completed" {
		t.Fatalf("%+v", ri)
	}
	if got, err := st.blobs.Get(key); err != nil || string(got) != `"old output"` {
		t.Fatalf("the output kept before generations was not kept in place: %q %v", got, err)
	}
}
