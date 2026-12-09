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
	// Not stored at all: its run is gone, so nothing would delete it.
	if blobs.has("run/", "earlier") {
		t.Error("the earlier run's result was stored")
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

// Two finished generations of an id, the earlier one's records still in the
// other tier: after a restart the later one's marker stands, so the id is
// still taken within its TTL, and its kept output (with blob references)
// is still there (ADR 0092).
func TestBothFinishedGenerationsKeepTheLaterMarker(t *testing.T) {
	for _, tiers := range [][2]Tier{{TierReplicated, TierFile}, {TierFile, TierReplicated}} {
		t.Run(fmt.Sprintf("%s-then-%s", tiers[0], tiers[1]), func(t *testing.T) {
			st := newSharedStorage()
			start := func() *Engine {
				c := st.config()
				c.BlobThreshold = 32
				e := newEngine(t, c)
				mustPlan(t, e, fiveNodes)
				e.RegisterExecutor([]string{"llm"}, 4, echoExec())
				if err := e.Start(); err != nil {
					t.Fatal(err)
				}
				return e
			}
			first, later := tiers[0], tiers[1]
			e1 := start()
			if _, err := submit(e1, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &first, RunID: "reused"}); err != nil {
				t.Fatal(err)
			}
			wait(t, e1, "reused")
			e1.Close()
			st.skew.Store(int64(25 * time.Hour)) // past the earlier run's TTL
			e1 = start()
			big := strings.Repeat("y", 200)
			if r, err := e1.Submit(context.Background(), SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"` + big + `"}`), Tenant: "t", Tier: &later, RunID: "reused", KeepOutput: true}); err != nil || r.Existing {
				t.Fatalf("reusing the id: %+v %v", r, err)
			}
			wait(t, e1, "reused")
			e1.Close()

			e2 := start()
			defer e2.Close()
			ri, err := e2.Get(context.Background(), "reused")
			if err != nil || !strings.Contains(string(ri.Output), big) {
				t.Fatalf("the later run after a restart: %+v %v", ri, err)
			}
			if r, err := e2.Submit(context.Background(), SubmitRequest{Plan: "five", Tenant: "t", Tier: &later, RunID: "reused"}); err != nil || !r.Existing {
				t.Fatalf("within the later run's TTL the id is not taken: %+v %v", r, err)
			}
		})
	}
}

// A finished run whose records are still in the log, under a marker
// written before generations whose kept output had blob references: its
// blobs are gone, so the output cannot be kept again. The earlier marker
// stays, and the output is refused as unverified, not answered as trimmed
// (ADR 0092).
func TestPreGenerationMarkerOutputThatCannotBeKeptAgainIsUnverified(t *testing.T) {
	st := newSharedStorage()
	groups := &groupWatch{Store: st.blobs, deleted: map[string]bool{}}
	st.blobs = groups
	start := func() *Engine {
		c := st.config()
		c.BlobThreshold = 32
		e := newEngine(t, c)
		mustPlan(t, e, fiveNodes)
		e.RegisterExecutor([]string{"llm"}, 4, echoExec())
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	ft := TierFile
	e1 := start()
	if _, err := submit(e1, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"` + strings.Repeat("y", 200) + `"}`), Tenant: "t", Tier: &ft, RunID: "k", KeepOutput: true}); err != nil {
		t.Fatal(err)
	}
	wait(t, e1, "k")
	var en doneEntry
	waitFor(t, func() bool { var ok bool; en, ok = e1.marker("k"); return ok && en.kept })
	out, err := e1.blobs.Get(keptKey("k", en.run, en.known, en.gen))
	if err != nil {
		t.Fatal(err)
	}
	// The run's blobs left behind would let the restart keep the output
	// again from them: close only once they are deleted.
	waitFor(t, func() bool { return groups.wasDeleted(runGroup("k", en.run)) })
	e1.Close()
	// As if the marker and the kept output were written before generations.
	st.mu.Lock()
	st.logs["done-0"] = &wal.MemSink{}
	st.mu.Unlock()
	m := marker{runID: "k", at: en.at, status: en.status, kept: true, gen: en.gen, creationOrder: 1}
	if err := st.sink("done-0").Append(wal.Frame(nil, encodeMarkerVersion(nil, m, 5))); err != nil {
		t.Fatal(err)
	}
	if err := st.blobs.Put(keptKey("k", runGen{}, false, en.gen), out); err != nil {
		t.Fatal(err)
	}

	e2 := start()
	defer e2.Close()
	if ri, err := e2.Get(context.Background(), "k"); !errors.Is(err, ErrKeptOutputUnverified) {
		t.Fatalf("after a restart: %+v %v, want ErrKeptOutputUnverified", ri, err)
	}
}

// groupWatch records the blob groups whose deletion has returned.
type groupWatch struct {
	blob.Store
	mu      sync.Mutex
	deleted map[string]bool
}

func (g *groupWatch) DeleteGroup(group string) error {
	err := g.Store.(blob.Grouper).DeleteGroup(group)
	if err == nil {
		g.mu.Lock()
		g.deleted[group] = true
		g.mu.Unlock()
	}
	return err
}

func (g *groupWatch) wasDeleted(group string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.deleted[group]
}

// The key of an output kept for a run without a generation, since
// generations, is no key written before them, whatever the run ids.
func TestLegacyKeptKeyIsNoEarlierKey(t *testing.T) {
	now := keptKey("x", runGen{}, true, 5)
	for _, id := range []string{"x", "x#legacy", "x#legacy#5", "x#legacy/5"} {
		for _, n := range []uint64{0, 5} {
			if before := keptKey(id, runGen{}, false, n); before == now {
				t.Fatalf("%s is also the key run %q kept before generations", now, id)
			}
		}
	}
}

// recordsOf counts the records of id in a log.
func recordsOf(t *testing.T, l wal.Sink, id string) int {
	t.Helper()
	n := 0
	if err := l.ReadAll(func(_ uint64, rec []byte) error {
		if r, err := decodeRecord(rec); err == nil && r.runID == id {
			n++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// The later run's records are retired from its log (its log grew), the
// earlier run's are not (its log did not): recovery finds only the earlier
// run, finished. It must leave the later run's marker alone: being the only
// run left in the logs does not make the marker its own (ADR 0092).
func TestEarlierGenerationLeavesTheLaterMarkerWhenTheLaterRecordsAreRetired(t *testing.T) {
	st := newSharedStorage()
	start := func() *Engine {
		c := st.config()
		c.CompactEvery = 8
		e := newEngine(t, c)
		mustPlan(t, e, fiveNodes)
		e.RegisterExecutor([]string{"llm"}, 4, echoExec())
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	rt, ft := TierReplicated, TierFile
	e1 := start()
	if _, err := submit(e1, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &rt, RunID: "reused"}); err != nil {
		t.Fatal(err)
	}
	wait(t, e1, "reused")
	e1.Close()
	st.skew.Store(int64(25 * time.Hour)) // past the earlier run's TTL
	e1 = start()
	if r, err := e1.Submit(context.Background(), SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"y"}`), Tenant: "t", Tier: &ft, RunID: "reused"}); err != nil || r.Existing {
		t.Fatalf("reusing the id: %+v %v", r, err)
	}
	wait(t, e1, "reused")
	// Other runs in the file tier grow its log until the later run's
	// records are retired.
	for i := 0; recordsOf(t, st.sink("file-0"), "reused") > 0; i++ {
		if i == 500 {
			t.Fatal("the later run's records were not retired")
		}
		id, err := submit(e1, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"z"}`), Tenant: "t", Tier: &ft})
		if err != nil {
			t.Fatal(err)
		}
		wait(t, e1, id)
	}
	if recordsOf(t, st.sink("replicated-0"), "reused") == 0 {
		t.Fatal("the earlier run's records were retired too: the case is not made")
	}
	e1.Close()

	e2 := start()
	defer e2.Close()
	if ri, err := e2.Get(context.Background(), "reused"); err != nil || ri.Status != "completed" {
		t.Fatalf("the later run after a restart: %+v %v", ri, err)
	}
	if r, err := e2.Submit(context.Background(), SubmitRequest{Plan: "five", Tenant: "t", Tier: &ft, RunID: "reused"}); err != nil || !r.Existing {
		t.Fatalf("within the later run's TTL the id is not taken: %+v %v", r, err)
	}
}

// Two generations of an id in two tiers, each with only a checkpoint record
// left (start retired, no snapshot): neither's state is known, so neither
// is known to have finished. Recovery stops before deleting anything
// (ADR 0092).
func TestGenerationsWithNoStateLeftStopRecovery(t *testing.T) {
	st := newSharedStorage()
	e := newEngine(t, st.config())
	defer e.Close()
	p := mustPlan(t, e, `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`)
	gens := []runGen{{1}, {2}}
	for i, tier := range []Tier{TierReplicated, TierFile} {
		m := &startMeta{RunID: "x", Plan: "gate", PlanHash: p.Hash, Tenant: "t", Tier: tier, Gen: gens[i]}
		if err := st.sink(fmt.Sprintf("%s-0", tier)).Append(wal.Frame(nil, encodeCheckpoint(nil, m, 1))); err != nil {
			t.Fatal(err)
		}
		if err := st.blobs.Put(runGroup("x", gens[i])+"/b", []byte("kept")); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Start(); !errors.Is(err, errGenerationAmbiguous) {
		t.Fatalf("Start: %v, want errGenerationAmbiguous", err)
	}
	for _, g := range gens {
		if _, err := st.blobs.Get(runGroup("x", g) + "/b"); err != nil {
			t.Fatalf("a blob of generation %s was deleted: %v", g, err)
		}
	}
}

// A callback after its run finished is a retry when it is the run's own
// (accepted again), and not this run's when it is another generation's
// (404): whether the engine remembers the run in its recent runs or only by
// its marker (ADR 0070, ADR 0092).
func TestCallbackAfterTheRunFinishedMatchesItsGeneration(t *testing.T) {
	st := newSharedStorage()
	c := st.config()
	c.RecentRuns = 1
	e := newEngine(t, c)
	defer e.Close()
	mustPlan(t, e, oneStep)
	sent := make(chan task.Task, 2)
	e.RegisterExecutor([]string{"llm"}, 2, ExecutorFunc(func(_ context.Context, tk *task.Task, _ func([]byte)) task.Result {
		sent <- *tk
		return task.Result{Output: json.RawMessage(`{}`)}
	}))
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	if _, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &ft, RunID: "cb"}); err != nil {
		t.Fatal(err)
	}
	own := <-sent
	wait(t, e, "cb")
	other := own
	other.Gen[0] ^= 1
	check := func(where string) {
		t.Helper()
		ctx := context.Background()
		res := task.Result{Output: json.RawMessage(`{"late":true}`)}
		if err := e.Callback(ctx, &other, res); !errors.Is(err, ErrUnknownRun) {
			t.Fatalf("%s: another generation's callback: %v, want ErrUnknownRun", where, err)
		}
		if err := e.Callback(ctx, &own, res); err != nil {
			t.Fatalf("%s: the run's own callback, again: %v", where, err)
		}
	}
	check("recent runs")
	// Another run pushes it out of the recent runs: only its marker is left.
	if _, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &ft, RunID: "filler"}); err != nil {
		t.Fatal(err)
	}
	<-sent
	wait(t, e, "filler")
	waitFor(t, func() bool { en, ok := e.marker("cb"); return ok && en.known })
	check("marker")
}

// gatedPuts holds Puts under a prefix until released, and tells when such
// a Put is done. It deletes groups, as the engine's stores do: the run's
// cleanup deletes its blobs through the group.
type gatedPuts struct {
	*blob.Mem
	prefix  string
	reached chan string
	release chan struct{}
	done    chan struct{}
	once    sync.Once
}

// open lets the held Puts go on (once).
func (g *gatedPuts) open() { g.once.Do(func() { close(g.release) }) }

func newGatedPuts(prefix string) *gatedPuts {
	return &gatedPuts{Mem: blob.NewMem(), prefix: prefix, reached: make(chan string, 1), release: make(chan struct{}), done: make(chan struct{}, 1)}
}

func (g *gatedPuts) Put(k string, b []byte) error {
	if !strings.HasPrefix(k, g.prefix) {
		return g.Mem.Put(k, b)
	}
	select {
	case g.reached <- k:
	default:
	}
	<-g.release
	err := g.Mem.Put(k, b)
	select {
	case g.done <- struct{}{}:
	default:
	}
	return err
}

func bigResult(context.Context, *task.Task, func([]byte)) task.Result {
	return task.Result{Output: json.RawMessage(`{"pad":"` + strings.Repeat("x", 64) + `"}`)}
}

// A result's blob being stored while its run finishes is still deleted
// with the run's blobs: the run's cleanup waits for it (ADR 0092, ADR
// 0024).
func TestResultBlobStoredWhileTheRunFinishesIsDeletedWithIt(t *testing.T) {
	blobs := newGatedPuts("run/race#")
	var _ blob.Grouper = blobs
	e := newEngine(t, Config{Shards: 1, BlobThreshold: 32, Blobs: blobs})
	defer e.Close()
	defer blobs.open() // before Close, whatever the outcome
	cleanup := make(chan bool, 1)
	e.testCleanup = func(id string, waited bool) {
		if id == "race" {
			cleanup <- waited
		}
	}
	mustPlan(t, e, oneStep)
	e.RegisterExecutor([]string{"llm"}, 1, ExecutorFunc(bigResult))
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	mt := TierMemory
	if _, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &mt, RunID: "race"}); err != nil {
		t.Fatal(err)
	}
	key := <-blobs.reached // the result's blob is being stored
	e.Cancel("race", "stop")
	if !<-cleanup {
		t.Fatal("the run's cleanup did not wait for the result being stored")
	}
	blobs.open()
	<-blobs.done // stored: only the cleanup can remove it now
	waitFor(t, func() bool { _, err := blobs.Mem.Get(key); return errors.Is(err, blob.ErrNotFound) })
}

// The same while the engine closes: the shard loop stops before the blob is
// stored, and the cleanup that waited for it is still done before Close
// returns, for a memory-tier run nothing recovers (ADR 0092).
func TestResultBlobStoredWhileTheEngineClosesIsDeleted(t *testing.T) {
	blobs := newGatedPuts("run/race#")
	e := newEngine(t, Config{Shards: 1, BlobThreshold: 32, Blobs: blobs})
	e.testShardsStopped = blobs.open // the store finishes only now
	mustPlan(t, e, oneStep)
	e.RegisterExecutor([]string{"llm"}, 1, ExecutorFunc(bigResult))
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	mt := TierMemory
	if _, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &mt, RunID: "race"}); err != nil {
		t.Fatal(err)
	}
	key := <-blobs.reached
	e.Cancel("race", "stop")
	if ri := wait(t, e, "race"); ri.Status != "cancelled" {
		t.Fatalf("%+v", ri)
	}
	e.Close()
	select {
	case <-blobs.done:
	default:
		t.Fatal("Close returned before the result's blob was stored")
	}
	if _, err := blobs.Mem.Get(key); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("the result's blob outlived Close: %v", err)
	}
}

// blockingSink holds appends while blocked.
type blockingSink struct {
	*wal.MemSink
	blocked *atomic.Bool
	release chan struct{}
}

func (s blockingSink) Append(b []byte) error {
	if s.blocked.Load() {
		<-s.release
	}
	return s.MemSink.Append(b)
}

// A large callback to a run that ended (cancelled) before its end is
// durable is answered only once that end is durable, as any event to an
// ended run is (ADR 0070).
func TestLargeCallbackToAnEndingRunWaitsForDurability(t *testing.T) {
	var blocked atomic.Bool
	release := make(chan struct{})
	e := newEngine(t, Config{Shards: 1, BlobThreshold: 32, Sinks: func(tier Tier, _ int) (wal.Sink, error) {
		if tier != TierFile {
			return nil, nil
		}
		return blockingSink{&wal.MemSink{}, &blocked, release}, nil
	}})
	defer e.Close()
	mustPlan(t, e, oneStep)
	sent := make(chan *task.Task, 1)
	held := make(chan struct{})
	e.RegisterExecutor([]string{"llm"}, 1, ExecutorFunc(func(_ context.Context, tk *task.Task, _ func([]byte)) task.Result {
		sent <- tk
		<-held
		return task.Result{Err: "late"}
	}))
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	defer close(held)
	var once sync.Once
	unblock := func() { blocked.Store(false); once.Do(func() { close(release) }) }
	defer unblock() // before Close, whatever the outcome
	ft := TierFile
	if _, err := submit(e, SubmitRequest{Plan: "one", Tenant: "t", Tier: &ft, RunID: "cb"}); err != nil {
		t.Fatal(err)
	}
	tk := <-sent
	blocked.Store(true) // its end will not be durable until released
	e.Cancel("cb", "stop")
	ev := e.resultEvent(tk, task.Result{Output: json.RawMessage(`{"pad":"` + strings.Repeat("x", 64) + `"}`)}, true)
	reply := make(chan error, 1)
	s := e.shardFor("cb")
	s.inbox.Push(msg{kind: mCallback, runID: "cb", ev: ev, errReply: reply, fromTask: true, gen: runGen(tk.Gen), task: tk})
	// The callback handled and its blob stored: no result of the run is
	// being stored any more (the query comes after the callback in the
	// shard's inbox).
	waitFor(t, func() bool {
		reply := make(chan int, 1)
		s.inbox.Push(msg{kind: mQueryStoring, runID: "cb", intReply: reply})
		return <-reply == 0
	})
	select {
	case err := <-reply:
		t.Fatalf("the callback was answered (%v) before the run's end was durable", err)
	default:
	}
	unblock()
	select {
	case err := <-reply:
		if err != nil {
			t.Fatalf("callback after the end was durable: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the callback was never answered")
	}
}
