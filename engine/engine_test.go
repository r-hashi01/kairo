package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/ir"
	opmetrics "github.com/r-hashi01/kairo/metrics"
	"github.com/r-hashi01/kairo/sched"
	"github.com/r-hashi01/kairo/task"
	"github.com/r-hashi01/kairo/wal"
)

type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) { return 0, r.err }

func testRegistry() *ir.Registry {
	r := ir.NewRegistry()
	r.Register(ir.NodeSpec{Action: "llm", Effect: ir.EffectUnprotected, Outputs: map[string]ir.FieldType{
		"label": {Type: ir.FieldEnum, Values: []string{"big", "small"}},
	}})
	r.Register(ir.NodeSpec{Action: "send", Effect: ir.EffectReal})
	return r
}

func mustPlan(t testing.TB, e *Engine, js string) *ir.Plan {
	t.Helper()
	d, err := ir.ParseDefinition([]byte(js))
	if err != nil {
		t.Fatal(err)
	}
	p, err := e.RegisterPlan(d)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func newEngine(t testing.TB, cfg Config) *Engine {
	t.Helper()
	if cfg.Registry == nil {
		cfg.Registry = testRegistry()
	}
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func echoExec() Executor {
	return ExecutorFunc(func(_ context.Context, t *task.Task, _ func([]byte)) task.Result {
		return task.Result{Output: json.RawMessage(fmt.Sprintf(`{"step":%q,"in":%s}`, t.StepID, t.Input))}
	})
}

const fiveNodes = `{"name":"five","root":{"kind":"seq","nodes":[
  {"kind":"step","id":"n1","action":"llm","input":{"q":"$input.q"}},
  {"kind":"step","id":"n2","action":"llm","input":{"p":"n1.in.q"}},
  {"kind":"step","id":"n3","action":"llm","input":{"p":"n2.in.p"}},
  {"kind":"step","id":"n4","action":"llm","input":{"p":"n3.in.p"}},
  {"kind":"step","id":"n5","action":"llm","input":{"p":"n4.in.p"}}]}}`

func wait(t testing.TB, e *Engine, id string) RunInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ri, err := e.Wait(ctx, id)
	if err != nil {
		t.Fatalf("waiting for %s: %v", id, err)
	}
	return ri
}

func TestFiveNodeRun(t *testing.T) {
	for _, tier := range []Tier{TierNone, TierMemory, TierFile} {
		t.Run(tier.String(), func(t *testing.T) {
			e := newEngine(t, Config{Shards: 4, DataDir: t.TempDir(), NoSync: true})
			defer e.Close()
			mustPlan(t, e, fiveNodes)
			e.RegisterExecutor([]string{"llm"}, 8, echoExec())
			if err := e.Start(); err != nil {
				t.Fatal(err)
			}
			tr := tier
			id, err := submit(e, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"hi"}`), Tenant: "t1", Tier: &tr})
			if err != nil {
				t.Fatal(err)
			}
			ri := wait(t, e, id)
			if ri.Status != "completed" || !strings.Contains(string(ri.Output), `"p":"hi"`) {
				t.Fatalf("%+v", ri)
			}
		})
	}
}

func TestSubmitStopsBeforeCreatingStateWhenEntropyFails(t *testing.T) {
	entropyErr := errors.New("entropy unavailable")
	e := newEngine(t, Config{Shards: 2, Random: errorReader{err: entropyErr}})
	defer e.Close()
	mustPlan(t, e, `{"name":"hold","root":{"kind":"wait","id":"w","signal":"go"}}`)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	result, err := e.Submit(context.Background(), SubmitRequest{Plan: "hold", Tenant: "t"})
	if !errors.Is(err, entropyErr) || result.RunID != "" {
		t.Fatalf("Submit = %+v, %v", result, err)
	}
	if stats := e.Stats(); stats.Active != 0 || stats.InMemory != 0 {
		t.Fatalf("state created after entropy failure: %+v", stats)
	}
}

func TestGeneratedRunIDRetriesCollision(t *testing.T) {
	collisionBytes := bytes.Repeat([]byte{0x11}, 12)
	uniqueBytes := bytes.Repeat([]byte{0x22}, 12)
	random := bytes.NewReader(append(append([]byte{}, collisionBytes...), uniqueBytes...))
	e := newEngine(t, Config{Shards: 2, Random: random})
	defer e.Close()
	mustPlan(t, e, `{"name":"hold","root":{"kind":"wait","id":"w","signal":"go"}}`)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	collisionID := strings.Repeat("11", 12)
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "hold", Tenant: "t", RunID: collisionID}); err != nil {
		t.Fatal(err)
	}
	result, err := e.Submit(context.Background(), SubmitRequest{Plan: "hold", Tenant: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if want := strings.Repeat("22", 12); result.RunID != want || result.Existing {
		t.Fatalf("Submit = %+v, want new run %s", result, want)
	}
}

func TestSnapshotDeleteFailureKeepsLogPinned(t *testing.T) {
	r := &run{id: "r"}
	s := &shard{id: 7, pins: map[string]*run{"r": r}}
	s.handle(&msg{kind: mSnapDeleted, run: r, err: errors.New("injected delete failure")})
	if s.pins[r.id] != r {
		t.Fatal("a deletion failure released the run's log pin")
	}
	s.handle(&msg{kind: mSnapDeleted, run: r})
	if _, ok := s.pins[r.id]; ok {
		t.Fatal("a successful deletion did not release the run's log pin")
	}
}

func TestCanceledWaitersAreRemoved(t *testing.T) {
	e := newEngine(t, Config{Shards: 2})
	defer e.Close()
	mustPlan(t, e, `{"name":"hold","root":{"kind":"wait","id":"w","signal":"go"}}`)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "hold", RunID: "live", Tenant: "t"}); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 256; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
		<-ctx.Done()
		if _, err := e.Wait(ctx, fmt.Sprintf("missing-%d", i)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unknown Wait error = %v", err)
		}
		cancel()

		ctx, cancel = context.WithCancel(context.Background())
		cancel()
		if _, err := e.Wait(ctx, "live"); !errors.Is(err, context.Canceled) {
			t.Fatalf("live Wait error = %v", err)
		}
	}
	e.waitMu.Lock()
	defer e.waitMu.Unlock()
	if len(e.waiters) != 0 {
		t.Fatalf("canceled Waits retained %d run entries", len(e.waiters))
	}
}

func TestWaitCancellationRacesCompletion(t *testing.T) {
	e := newEngine(t, Config{Shards: 2})
	defer e.Close()
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 256; i++ {
		id := fmt.Sprintf("race-%d", i)
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan struct {
			ri  RunInfo
			err error
		}, 1)
		go func() {
			ri, err := e.Wait(ctx, id)
			result <- struct {
				ri  RunInfo
				err error
			}{ri, err}
		}()
		waitFor(t, func() bool {
			e.waitMu.Lock()
			defer e.waitMu.Unlock()
			return len(e.waiters[id]) == 1
		})

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			cancel()
		}()
		go func() {
			defer wg.Done()
			<-start
			e.finish(RunInfo{RunID: id, Status: "completed"})
		}()
		close(start)
		got := <-result
		wg.Wait()
		if got.err != nil && !errors.Is(got.err, context.Canceled) {
			t.Fatalf("Wait error = %v", got.err)
		}
		if got.err == nil && (got.ri.RunID != id || got.ri.Status != "completed") {
			t.Fatalf("Wait completion = %+v", got.ri)
		}
		e.waitMu.Lock()
		_, retained := e.waiters[id]
		e.waitMu.Unlock()
		if retained {
			t.Fatalf("Wait retained after finish/cancel race for %s", id)
		}
	}
}

func TestCancelRemovesOnlyItsWaiter(t *testing.T) {
	e := newEngine(t, Config{Shards: 2})
	defer e.Close()
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	id := "shared"
	cancelCtx, cancel := context.WithCancel(context.Background())
	type waitResult struct {
		ri  RunInfo
		err error
	}
	canceled := make(chan waitResult, 1)
	active := make(chan waitResult, 1)
	go func() {
		ri, err := e.Wait(cancelCtx, id)
		canceled <- waitResult{ri, err}
	}()
	go func() {
		ri, err := e.Wait(context.Background(), id)
		active <- waitResult{ri, err}
	}()
	waitFor(t, func() bool {
		e.waitMu.Lock()
		defer e.waitMu.Unlock()
		return len(e.waiters[id]) == 2
	})
	cancel()
	select {
	case got := <-canceled:
		if !errors.Is(got.err, context.Canceled) {
			t.Fatalf("canceled Wait = %+v, %v", got.ri, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled Wait did not return")
	}
	e.waitMu.Lock()
	remaining := len(e.waiters[id])
	e.waitMu.Unlock()
	if remaining != 1 {
		t.Fatalf("remaining waiters = %d, want 1", remaining)
	}
	e.finish(RunInfo{RunID: id, Status: "completed"})
	select {
	case got := <-active:
		if got.err != nil || got.ri.RunID != id || got.ri.Status != "completed" {
			t.Fatalf("active Wait = %+v, %v", got.ri, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("active Wait did not receive completion")
	}
}

func TestInitialSignalRecoversWithItsWaitAndDeduplicates(t *testing.T) {
	dir := t.TempDir()
	open := func() *Engine {
		e := newEngine(t, Config{Shards: 2, DataDir: dir, NoSync: true})
		mustPlan(t, e, `{"name":"kairo.workflow","root":{"kind":"wait","id":"done","signal":"done"}}`)
		mustPlan(t, e, `{"name":"kairo.wait/approve","root":{"kind":"wait","id":"w","signal":"approve"}}`)
		if err := e.Start(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	tier := TierFile
	e := open()
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "kairo.workflow", Input: json.RawMessage(`null`), Tenant: "t", Tier: &tier, RunID: "workflow-1"}); err != nil {
		t.Fatal(err)
	}
	initial := &SignalRequest{Name: "approve", Payload: json.RawMessage(`{"by":"alice"}`), ID: "signal-1"}
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "kairo.wait/approve", Input: json.RawMessage(`{"in":null}`), Tenant: "t", Tier: &tier,
		RunID: "wait-1", Parent: "workflow-1", KeepOutput: true, InitialSignal: initial}); err != nil {
		t.Fatal(err)
	}
	if ri := wait(t, e, "wait-1"); ri.Status != "completed" || !strings.Contains(string(ri.Output), `"signal-1"`) {
		t.Fatalf("before restart: %+v", ri)
	}
	e.Close()

	e = open()
	defer e.Close()
	ri, err := e.Get(context.Background(), "wait-1")
	if err != nil || ri.Status != "completed" || !strings.Contains(string(ri.Output), `"signal-1"`) {
		t.Fatalf("after restart: %+v %v", ri, err)
	}
	res, err := e.ApplySignal(context.Background(), "wait-1", *initial)
	if err != nil || !res.Applied || !res.Duplicate || !res.Early {
		t.Fatalf("duplicate after restart: %+v %v", res, err)
	}
}

// Real commands must never be released before their intent (and everything
// before it) is durable. The sink here acknowledges slowly; the executor
// checks the durable log contents at the moment it receives the command.
func TestRealCommandWaitsForDurableIntent(t *testing.T) {
	var sinks [64]*wal.MemSink
	var durableMu sync.Mutex
	durable := map[int][]byte{}
	cfg := Config{Shards: 2, RealMinTier: TierMemory, Sinks: func(tier Tier, shard int) (wal.Sink, error) {
		if tier != TierMemory {
			return nil, nil
		}
		m := &wal.MemSink{}
		m.Delay = func() { time.Sleep(15 * time.Millisecond) }
		sinks[shard] = m
		return durableSink{m, shard, &durableMu, durable}, nil
	}}
	e := newEngine(t, cfg)
	defer e.Close()
	mustPlan(t, e, `{"name":"r","root":{"kind":"seq","nodes":[
	  {"kind":"step","id":"prep","action":"llm"},
	  {"kind":"step","id":"send","action":"send","input":{"x":"prep.step"}}]}}`)
	e.RegisterExecutor([]string{"llm"}, 4, echoExec())
	var violations, checked atomic.Int32
	e.RegisterExecutor([]string{"send"}, 4, ExecutorFunc(func(_ context.Context, tk *task.Task, _ func([]byte)) task.Result {
		sh := e.shardFor(tk.RunID).id
		durableMu.Lock()
		data := append([]byte(nil), durable[sh]...)
		durableMu.Unlock()
		found := false
		wal.Scan(data, func(rec []byte) error {
			r, _ := decodeRecord(rec)
			if r.kind == recEvent && r.runID == tk.RunID && r.ev.Kind == core.EvIntent && r.ev.Act == tk.Act && r.ev.Attempt == tk.Attempt {
				found = true
			}
			return nil
		})
		if !found {
			violations.Add(1)
		}
		checked.Add(1)
		return task.Result{Output: json.RawMessage(`"sent"`)}
	}))
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for i := 0; i < 50; i++ {
		id, err := submit(e, SubmitRequest{Plan: "r", Tenant: "t"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for _, id := range ids {
		if ri := wait(t, e, id); ri.Status != "completed" {
			t.Fatalf("%+v", ri)
		}
	}
	if checked.Load() != 50 || violations.Load() != 0 {
		t.Fatalf("checked %d, released before durable: %d", checked.Load(), violations.Load())
	}
}

// durableSink records what has been acknowledged.
type durableSink struct {
	*wal.MemSink
	shard int
	mu    *sync.Mutex
	acked map[int][]byte
}

func (d durableSink) Append(b []byte) error {
	if err := d.MemSink.Append(b); err != nil {
		return err
	}
	d.mu.Lock()
	d.acked[d.shard] = append(d.acked[d.shard], b...)
	d.mu.Unlock()
	return nil
}

func TestRecoveryAfterRestart(t *testing.T) {
	dir := t.TempDir()
	plan := `{"name":"rec","root":{"kind":"seq","nodes":[
	  {"kind":"step","id":"a","action":"llm","input":{"q":"$input.q"}},
	  {"kind":"wait","id":"approve","signal":"ok"},
	  {"kind":"step","id":"b","action":"llm","input":{"by":"approve.payload"}}]}}`

	e1 := newEngine(t, Config{Shards: 2, DataDir: dir, EvictAfter: time.Millisecond})
	mustPlan(t, e1, plan)
	e1.RegisterExecutor([]string{"llm"}, 2, echoExec())
	if err := e1.Start(); err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	id, err := submit(e1, SubmitRequest{Plan: "rec", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &ft})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { ri, _ := e1.Get(context.Background(), id); return ri.Evicted })
	e1.Close()

	e2 := newEngine(t, Config{Shards: 2, DataDir: dir})
	defer e2.Close()
	mustPlan(t, e2, plan)
	e2.RegisterExecutor([]string{"llm"}, 2, echoExec())
	if err := e2.Start(); err != nil {
		t.Fatal(err)
	}
	e2.Signal(id, "ok", json.RawMessage(`"alice"`))
	ri := wait(t, e2, id)
	if ri.Status != "completed" || !strings.Contains(string(ri.Output), `"by":"alice"`) {
		t.Fatalf("%+v", ri)
	}
}

// A crash while a real command may have been executed must not re-execute
// it: the run stops for review. An unprotected step is simply re-issued.
func TestRecoveryRealStepNeedsReview(t *testing.T) {
	dir := t.TempDir()
	plan := `{"name":"crash","root":{"kind":"par","nodes":[
	  {"kind":"step","id":"read","action":"llm"},
	  {"kind":"step","id":"send","action":"send"}]}}`
	block := make(chan struct{})
	var sendCalls atomic.Int32
	hang := ExecutorFunc(func(ctx context.Context, t *task.Task, _ func([]byte)) task.Result {
		if t.Action == "send" {
			sendCalls.Add(1)
		}
		select {
		case <-block:
		case <-ctx.Done():
		}
		return task.Result{Unknown: true, Err: "shutdown"}
	})
	e1 := newEngine(t, Config{Shards: 1, DataDir: dir, NoSync: true})
	mustPlan(t, e1, plan)
	e1.RegisterExecutor([]string{"llm", "send"}, 4, hang)
	e1.Start()
	id, _ := submit(e1, SubmitRequest{Plan: "crash", Tenant: "t"})
	waitFor(t, func() bool { return sendCalls.Load() == 1 })
	// Simulate a crash: stop without letting results reach the shard.
	for _, s := range e1.shards {
		s.inbox.Push(msg{kind: mStop})
	}
	e1.wg.Wait()
	close(block)
	e1.Close()

	var reads atomic.Int32
	measured := make(chan opmetrics.Measurement, 8)
	e2 := newEngine(t, Config{Shards: 1, DataDir: dir, NoSync: true, Metrics: opmetrics.SinkFunc(func(batch []opmetrics.Measurement) error {
		for _, metric := range batch {
			measured <- metric
		}
		return nil
	})})
	defer e2.Close()
	mustPlan(t, e2, plan)
	e2.RegisterExecutor([]string{"llm"}, 2, ExecutorFunc(func(context.Context, *task.Task, func([]byte)) task.Result {
		reads.Add(1)
		return task.Result{Output: json.RawMessage(`"r"`)}
	}))
	e2.RegisterExecutor([]string{"send"}, 2, ExecutorFunc(func(context.Context, *task.Task, func([]byte)) task.Result {
		sendCalls.Add(1)
		return task.Result{Output: json.RawMessage(`"sent"`)}
	}))
	e2.Start()
	var ri RunInfo
	waitFor(t, func() bool {
		ri, _ = e2.Get(context.Background(), id)
		return ri.Status == "blocked" && reads.Load() == 1
	})
	if sendCalls.Load() != 1 || len(ri.Reviews) != 1 {
		t.Fatalf("send executed %d times, reviews %+v", sendCalls.Load(), ri.Reviews)
	}
	select {
	case metric := <-measured:
		if metric.Name != opmetrics.RunBlocked || metric.Labels.Reason != "real_outcome_unknown" {
			t.Fatalf("blocked measurement = %+v", metric)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked measurement was not emitted")
	}
	// The operator confirms the message was sent.
	e2.Resolve(id, ri.Reviews[0].Act, json.RawMessage(`"confirmed"`), "")
	if ri := wait(t, e2, id); ri.Status != "completed" || ri.Output == nil {
		t.Fatalf("%+v", ri)
	}
}

// Real steps that wait in the dispatcher (here for the one executor slot)
// have no intent yet: after a crash only the step that was running is left
// for review; the ones that waited run once each (ADR 0085, issue #114).
func TestRecoveryWaitingRealStepsRunAgain(t *testing.T) {
	dir := t.TempDir()
	plan := `{"name":"one","root":{"kind":"step","id":"send","action":"send"}}`
	block := make(chan struct{})
	var mu sync.Mutex
	sent := map[string]int{}
	hang := ExecutorFunc(func(ctx context.Context, t *task.Task, _ func([]byte)) task.Result {
		mu.Lock()
		sent[t.RunID]++
		mu.Unlock()
		select {
		case <-block:
		case <-ctx.Done():
		}
		return task.Result{Unknown: true, Err: "shutdown"}
	})
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(sent)
	}
	e1 := newEngine(t, Config{Shards: 1, DataDir: dir, NoSync: true})
	mustPlan(t, e1, plan)
	e1.RegisterExecutor([]string{"send"}, 1, hang)
	e1.Start()
	var ids []string
	for range 5 {
		id, err := submit(e1, SubmitRequest{Plan: "one", Tenant: "t"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	waitFor(t, func() bool { return count() == 1 }) // one runs; four wait for the slot
	// Simulate a crash: stop without letting results reach the shard.
	for _, s := range e1.shards {
		s.inbox.Push(msg{kind: mStop})
	}
	e1.wg.Wait()
	close(block)
	e1.Close()

	e2 := newEngine(t, Config{Shards: 1, DataDir: dir, NoSync: true})
	defer e2.Close()
	mustPlan(t, e2, plan)
	e2.RegisterExecutor([]string{"send"}, 4, ExecutorFunc(func(_ context.Context, t *task.Task, _ func([]byte)) task.Result {
		mu.Lock()
		sent[t.RunID]++
		mu.Unlock()
		return task.Result{Output: json.RawMessage(`"sent"`)}
	}))
	e2.Start()
	var blocked, completed int
	waitFor(t, func() bool {
		blocked, completed = 0, 0
		for _, id := range ids {
			ri, _ := e2.Get(context.Background(), id)
			switch ri.Status {
			case "blocked":
				blocked++
			case "completed":
				completed++
			}
		}
		return blocked+completed == len(ids)
	})
	if blocked != 1 || completed != 4 {
		t.Fatalf("blocked %d, completed %d", blocked, completed)
	}
	mu.Lock()
	defer mu.Unlock()
	for id, n := range sent {
		if n != 1 {
			t.Errorf("%s sent %d times", id, n)
		}
	}
	if len(sent) != len(ids) {
		t.Fatalf("sent %v", sent)
	}
}

func TestEvictionAndTimers(t *testing.T) {
	e := newEngine(t, Config{Shards: 2, EvictAfter: 50 * time.Millisecond})
	defer e.Close()
	mustPlan(t, e, `{"name":"sleep","root":{"kind":"seq","nodes":[
	  {"kind":"wait","id":"w","duration":"300ms"},{"kind":"step","id":"a","action":"llm"}]}}`)
	e.RegisterExecutor([]string{"llm"}, 2, echoExec())
	e.Start()
	mem := TierMemory
	var ids []string
	for i := 0; i < 100; i++ {
		id, _ := submit(e, SubmitRequest{Plan: "sleep", Tenant: "t", Tier: &mem})
		ids = append(ids, id)
	}
	waitFor(t, func() bool { return e.Stats().Evicted == 100 })
	for _, id := range ids {
		if ri := wait(t, e, id); ri.Status != "completed" {
			t.Fatalf("%+v", ri)
		}
	}
}

func TestLargeOutputsBecomeBlobs(t *testing.T) {
	e := newEngine(t, Config{Shards: 1, BlobThreshold: 1024})
	defer e.Close()
	mustPlan(t, e, `{"name":"blob","root":{"kind":"seq","nodes":[
	  {"kind":"step","id":"gen","action":"llm"},
	  {"kind":"cond","if":{"field":"gen.label","op":"eq","value":"big"},
	   "then":{"kind":"step","id":"use","action":"llm","input":{"doc":"gen.doc","label":"gen.label"}}}]}}`)
	big := strings.Repeat("x", 100_000)
	var got atomic.Value
	e.RegisterExecutor([]string{"llm"}, 1, ExecutorFunc(func(_ context.Context, t *task.Task, _ func([]byte)) task.Result {
		if t.StepID == "gen" {
			return task.Result{Output: json.RawMessage(`{"label":"big","doc":"` + big + `"}`)}
		}
		got.Store(string(t.Input))
		return task.Result{Output: json.RawMessage(`"ok"`)}
	}))
	e.Start()
	id, _ := submit(e, SubmitRequest{Plan: "blob", Tenant: "t"})
	if ri := wait(t, e, id); ri.Status != "completed" {
		t.Fatalf("%+v", ri)
	}
	in, _ := got.Load().(string)
	if in != `{"doc":"`+big+`","label":"big"}` {
		t.Fatalf("resolved input wrong (len %d)", len(in))
	}
}

func TestLiveStream(t *testing.T) {
	e := newEngine(t, Config{Shards: 1})
	defer e.Close()
	mustPlan(t, e, `{"name":"s","root":{"kind":"seq","nodes":[{"kind":"wait","id":"go","signal":"go"},{"kind":"step","id":"a","action":"llm"}]}}`)
	e.RegisterExecutor([]string{"llm"}, 1, ExecutorFunc(func(_ context.Context, t *task.Task, emit func([]byte)) task.Result {
		for i := 0; i < 5; i++ {
			emit([]byte(fmt.Sprint(i)))
		}
		return task.Result{Output: json.RawMessage(`"done"`)}
	}))
	e.Start()
	id, _ := submit(e, SubmitRequest{Plan: "s", Tenant: "t"})
	sub := e.Live().Subscribe(id, 64)
	e.Signal(id, "go", nil)
	var got []string
	for {
		b, ok := sub.Next(nil)
		for _, c := range b {
			if !c.Control {
				got = append(got, string(c.Data))
			}
		}
		if !ok {
			break
		}
	}
	if strings.Join(got, "") != "01234" {
		t.Fatalf("chunks %v", got)
	}
}

func waitFor(t testing.TB, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// --- invariants -----------------------------------------------------------

// No goroutine per run: 20k waiting runs must not grow the goroutine count.
func TestNoGoroutinePerRun(t *testing.T) {
	e := newEngine(t, Config{Shards: 4, EvictAfter: -1})
	defer e.Close()
	mustPlan(t, e, `{"name":"w","root":{"kind":"wait","id":"w","signal":"never"}}`)
	e.Start()
	before := runtime.NumGoroutine()
	for i := 0; i < 20000; i++ {
		if _, err := submit(e, SubmitRequest{Plan: "w", Tenant: "t"}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return e.Stats().InMemory == 20000 })
	if after := runtime.NumGoroutine(); after > before+10 {
		t.Fatalf("goroutines grew from %d to %d for 20000 runs", before, after)
	}
}

// No polling: an engine holding waiting runs and timers far in the future
// does not wake up.
func TestIdleEngineDoesNotWake(t *testing.T) {
	e := newEngine(t, Config{Shards: 4, EvictAfter: -1})
	defer e.Close()
	mustPlan(t, e, `{"name":"w","root":{"kind":"par","nodes":[
	  {"kind":"wait","id":"a","signal":"never"},{"kind":"wait","id":"b","duration":"1h"}]}}`)
	e.Start()
	for i := 0; i < 1000; i++ {
		submit(e, SubmitRequest{Plan: "w", Tenant: "t"})
	}
	waitFor(t, func() bool { return e.Stats().InMemory == 1000 })
	time.Sleep(20 * time.Millisecond)
	count := func() (n uint64) {
		for _, s := range e.shards {
			n += s.wakeups.Load()
		}
		return
	}
	w0 := count()
	time.Sleep(300 * time.Millisecond)
	if w1 := count(); w1 != w0 {
		t.Fatalf("idle shards woke %d times", w1-w0)
	}
}

// waitingRunMemoryChild marks the test process that a case of
// TestWaitingRunMemory starts to measure in.
const waitingRunMemoryChild = "KAIRO_WAITING_RUN_MEMORY_CHILD"

// measureInOwnProcess runs test case t, a subtest of TestWaitingRunMemory,
// alone in a test process of its own, and logs its measurement here. The
// process is given a time limit, so that one that hangs does not hold the
// test run.
func measureInOwnProcess(t *testing.T) {
	const limit = 5 * time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), limit+30*time.Second)
	defer cancel()
	parent, sub, _ := strings.Cut(t.Name(), "/")
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(parent)+"$/^"+regexp.QuoteMeta(sub)+"$",
		"-test.count=1", "-test.v", "-test.timeout="+limit.String())
	cmd.Env = append(os.Environ(), waitingRunMemoryChild+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("measuring in a process of its own: %v\n%s", err, out)
	}
	n := 0
	for _, line := range strings.Split(string(out), "\n") {
		if strings.Contains(line, "heap per waiting run") {
			t.Log(strings.TrimSpace(line))
			n++
		}
	}
	if n != 1 {
		t.Fatalf("the process of its own made %d measurements, not 1:\n%s", n, out)
	}
}

// Memory of a waiting run. Eviction is disabled here: this is the in-memory
// cost; evicted runs cost only their snapshot bytes.
//
// Each case is measured in a test process of its own. In one shared with the
// other tests, heap that they still held when the measurement began (after a
// GC) can be freed during it, and the difference is then not the runs'
// (issue #179). A heap that shrank anyway is reported as a measurement that
// does not hold, not as a cost.
func TestWaitingRunMemory(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	for _, evict := range []time.Duration{-1, time.Millisecond} {
		t.Run(fmt.Sprint("evict=", evict > 0), func(t *testing.T) {
			if os.Getenv(waitingRunMemoryChild) == "" {
				measureInOwnProcess(t)
				return
			}
			e := newEngine(t, Config{Shards: 4, EvictAfter: evict})
			defer e.Close()
			mustPlan(t, e, `{"name":"w","root":{"kind":"seq","nodes":[
			  {"kind":"step","id":"p","action":"kairo.pass","input":{"q":"$input.q"}},
			  {"kind":"wait","id":"approve","signal":"approve","timeout":"72h"},
			  {"kind":"step","id":"a","action":"llm"}]}}`)
			e.Start()
			const n = 100_000
			runtime.GC()
			var m0, m1 runtime.MemStats
			runtime.ReadMemStats(&m0)
			for i := 0; i < n; i++ {
				submit(e, SubmitRequest{Plan: "w", Tenant: "t", Input: json.RawMessage(`{"q":"hello"}`)})
			}
			waitFor(t, func() bool {
				st := e.Stats()
				if evict > 0 {
					return st.Evicted == n
				}
				return st.InMemory == n
			})
			runtime.GC()
			runtime.ReadMemStats(&m1)
			before, after := m0.HeapAlloc, m1.HeapAlloc
			if after < before {
				t.Fatalf("the measurement does not hold: the heap shrank while %d runs waited (HeapAlloc before=%d, after=%d)", n, before, after)
			}
			per := float64(after-before) / n
			t.Logf("heap per waiting run: %.0f bytes (HeapAlloc before=%d, after=%d)", per, before, after)
			if per > 20*1024 {
				t.Fatalf("waiting run costs %.0f bytes (> 20 KB)", per)
			}
		})
	}
}

func BenchmarkFiveNodeRun(b *testing.B) {
	for _, tier := range []Tier{TierNone, TierMemory} {
		b.Run(tier.String(), func(b *testing.B) {
			e := newEngine(b, Config{})
			defer e.Close()
			mustPlan(b, e, fiveNodes)
			e.RegisterExecutor([]string{"llm"}, 256, ExecutorFunc(func(context.Context, *task.Task, func([]byte)) task.Result {
				return task.Result{Output: json.RawMessage(`{"in":{"q":"x","p":"x"}}`)}
			}))
			e.Start()
			tr := tier
			b.ReportAllocs()
			b.ResetTimer()
			var ru0, ru1 runtime.MemStats
			_ = ru0
			_ = ru1
			start := time.Now()
			cpu0 := cpuTime()
			const inflight = 2048
			sem := make(chan struct{}, inflight)
			var wg sync.WaitGroup
			for i := 0; i < b.N; i++ {
				sem <- struct{}{}
				id, err := submit(e, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: fmt.Sprint(i % 8), Tier: &tr})
				if err != nil {
					b.Fatal(err)
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					e.Wait(context.Background(), id)
					<-sem
				}()
			}
			wg.Wait()
			el := time.Since(start)
			b.ReportMetric(float64(b.N)/el.Seconds(), "runs/s")
			b.ReportMetric(float64((cpuTime()-cpu0).Microseconds())/float64(b.N), "cpu-µs/run")
		})
	}
}

func BenchmarkWorkflowCreation(b *testing.B) {
	e := newEngine(b, Config{Shards: 8})
	defer e.Close()
	mustPlan(b, e, workflowPlan)
	if err := e.Start(); err != nil {
		b.Fatal(err)
	}
	tier := TierNone
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	cpu0 := cpuTime()
	for i := 0; i < b.N; i++ {
		if _, err := submit(e, SubmitRequest{Plan: "kairo.workflow", RunID: fmt.Sprint(i), Workflow: "orders", Tenant: fmt.Sprint(i % 8), Tier: &tier}); err != nil {
			b.Fatal(err)
		}
	}
	elapsed := time.Since(start)
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "runs/s")
	b.ReportMetric(float64((cpuTime()-cpu0).Microseconds())/float64(b.N), "cpu-µs/run")
}

// Hand-off latency between nodes: from an executor returning the result of
// step k to the executor receiving step k+1 of the same run. A measurement,
// not a check (ADR 0056): it depends on the machine, so it runs only for
// scripts/bench.sh (KAIRO_MEASURE=1), which reports it against its budget.
func TestHandoffLatency(t *testing.T) {
	if os.Getenv("KAIRO_MEASURE") == "" {
		t.Skip("a measurement: scripts/bench.sh runs it (KAIRO_MEASURE=1)")
	}
	e := newEngine(t, Config{Shards: 8})
	defer e.Close()
	mustPlan(t, e, fiveNodes)
	var mu sync.Mutex
	last := map[string]time.Time{}
	var lats []time.Duration
	e.RegisterExecutor([]string{"llm"}, 512, ExecutorFunc(func(_ context.Context, tk *task.Task, _ func([]byte)) task.Result {
		now := time.Now()
		mu.Lock()
		if t0, ok := last[tk.RunID]; ok {
			lats = append(lats, now.Sub(t0))
		}
		mu.Unlock()
		time.Sleep(2 * time.Millisecond) // pretend to wait on a provider
		mu.Lock()
		last[tk.RunID] = time.Now()
		mu.Unlock()
		return task.Result{Output: json.RawMessage(`{"in":{"q":"x","p":"x"}}`)}
	}))
	e.Start()
	mem := TierMemory
	var ids []string
	for i := 0; i < 2000; i++ {
		id, _ := submit(e, SubmitRequest{Plan: "five", Tenant: fmt.Sprint(i % 4), Input: json.RawMessage(`{"q":"x"}`), Tier: &mem})
		ids = append(ids, id)
		if i%100 == 99 {
			time.Sleep(5 * time.Millisecond)
		}
	}
	for _, id := range ids {
		wait(t, e, id)
	}
	slices.Sort(lats)
	p50, p99 := lats[len(lats)/2], lats[len(lats)*99/100]
	t.Logf("node hand-off latency over %d hand-offs: p50=%v p99=%v max=%v", len(lats), p50, p99, lats[len(lats)-1])
	// The distribution: a slow machine shifts it all; a fixed delay on the
	// path would show as a heap of its own.
	bounds := []time.Duration{250 * time.Microsecond, 500 * time.Microsecond, 750 * time.Microsecond, time.Millisecond,
		1250 * time.Microsecond, 1500 * time.Microsecond, 2 * time.Millisecond}
	counts := make([]int, len(bounds)+1)
	for _, l := range lats {
		i, _ := slices.BinarySearch(bounds, l)
		counts[i]++
	}
	t.Logf("hand-off latency histogram (GOMAXPROCS=%d): <=250µs %d, <=500µs %d, <=750µs %d, <=1ms %d, <=1.25ms %d, <=1.5ms %d, <=2ms %d, >2ms %d",
		runtime.GOMAXPROCS(0), counts[0], counts[1], counts[2], counts[3], counts[4], counts[5], counts[6], counts[7])
}

// A burst of evictions to the file tier (thousands of snapshot writes at
// once) must not start goroutines: I/O runs on a fixed pool.
func TestEvictionBurstUsesFixedIOPool(t *testing.T) {
	e := newEngine(t, Config{Shards: 4, DataDir: t.TempDir(), NoSync: true, EvictAfter: time.Millisecond})
	defer e.Close()
	mustPlan(t, e, `{"name":"w","root":{"kind":"wait","id":"w","signal":"never"}}`)
	e.Start()
	before := runtime.NumGoroutine()
	file := TierFile
	peak := before
	for i := 0; i < 10000; i++ {
		submit(e, SubmitRequest{Plan: "w", Tenant: "t", Tier: &file})
		if i%500 == 0 {
			peak = max(peak, runtime.NumGoroutine())
		}
	}
	waitFor(t, func() bool {
		peak = max(peak, runtime.NumGoroutine())
		return e.Stats().Evicted == 10000
	})
	if peak > before+10 {
		t.Fatalf("goroutines peaked at %d (from %d) during an eviction burst", peak, before)
	}
}

func walSegments(t testing.TB, dir string) []string {
	t.Helper()
	segs, _ := filepath.Glob(filepath.Join(dir, "wal", "shard-*.wal"))
	return segs
}

// ADR 0016: finished runs' records are retired a whole segment at a time,
// runs that live on are checkpointed so they stop pinning old segments, and
// everything still recovers after a restart from the compacted log.
func TestLogCompaction(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Shards: 1, DataDir: dir, NoSync: true, SegmentSize: 4 << 10, CompactEvery: 64, EvictAfter: 50 * time.Millisecond}
	plans := []string{fiveNodes,
		`{"name":"approve","root":{"kind":"seq","nodes":[{"kind":"wait","id":"w","signal":"go"},{"kind":"step","id":"a","action":"llm","input":{"by":"w.payload"}}]}}`,
		`{"name":"slow","root":{"kind":"step","id":"s","action":"blocker"}}`,
	}
	ft := TierFile
	release := make(chan struct{})
	blocking := ExecutorFunc(func(ctx context.Context, tk *task.Task, _ func([]byte)) task.Result {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return task.Result{Output: json.RawMessage(`"slow done"`)}
	})
	reg := func() *ir.Registry {
		r := testRegistry()
		r.Register(ir.NodeSpec{Action: "blocker", Effect: ir.EffectUnprotected})
		return r
	}

	e1 := newEngine(t, func() Config { c := cfg; c.Registry = reg(); return c }())
	for _, p := range plans {
		mustPlan(t, e1, p)
	}
	e1.RegisterExecutor([]string{"llm"}, 16, echoExec())
	e1.RegisterExecutor([]string{"blocker"}, 1, blocking)
	e1.Start()
	// Started first, so their start records sit in the oldest segment.
	waiting, _ := submit(e1, SubmitRequest{Plan: "approve", Tenant: "t", Tier: &ft}) // evicted to a snapshot
	running, _ := submit(e1, SubmitRequest{Plan: "slow", Tenant: "t", Tier: &ft})    // stays in memory, in flight
	waitFor(t, func() bool { ri, _ := e1.Get(context.Background(), waiting); return ri.Evicted })
	var ids []string
	for i := 0; i < 400; i++ {
		id, err := submit(e1, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &ft})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for _, id := range ids {
		if ri := wait(t, e1, id); ri.Status != "completed" {
			t.Fatalf("%+v", ri)
		}
	}
	// Compaction is checked only as the log grows (no timer), so keep a
	// trickle of work going while checkpoints and snapshot deletes finish.
	// Retirement removes segments one after another off the shard loop:
	// the oldest one gone does not mean the rest are. Wait for both, with
	// the same bound (not a count taken mid-retirement).
	var segs []string
	for deadline := time.Now().Add(10 * time.Second); ; {
		id, _ := submit(e1, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"y"}`), Tenant: "t", Tier: &ft})
		wait(t, e1, id)
		segs = walSegments(t, dir)
		if !strings.HasSuffix(filepath.Base(segs[0]), ".L00000000000000000001.wal") && len(segs) <= 30 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("log not compacted: %d segments, the oldest %s", len(segs), filepath.Base(segs[0]))
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Logf("%d segments left after ~%d records", len(segs), 450*13)
	// Crash without draining the blocked task.
	for _, s := range e1.shards {
		s.inbox.Push(msg{kind: mStop})
	}
	e1.wg.Wait()
	e1.Close()
	close(release)

	e2 := newEngine(t, func() Config { c := cfg; c.Registry = reg(); return c }())
	defer e2.Close()
	for _, p := range plans {
		mustPlan(t, e2, p)
	}
	e2.RegisterExecutor([]string{"llm"}, 4, echoExec())
	e2.RegisterExecutor([]string{"blocker"}, 1, blocking)
	if err := e2.Start(); err != nil {
		t.Fatal(err)
	}
	if st := e2.Stats(); st.Active != 2 {
		t.Fatalf("recovered %d active runs, want 2 (finished runs must stay finished)", st.Active)
	}
	if ri := wait(t, e2, running); ri.Status != "completed" || string(ri.Output) != `"slow done"` {
		t.Fatalf("in-flight run after restart: %+v", ri)
	}
	e2.Signal(waiting, "go", json.RawMessage(`"bob"`))
	if ri := wait(t, e2, waiting); ri.Status != "completed" || !strings.Contains(string(ri.Output), `"by":"bob"`) {
		t.Fatalf("waiting run after restart: %+v", ri)
	}
}

// Compaction must not feed itself: on an idle engine with many waiting
// runs (more than 2*CompactEvery), the checkpoint records it writes do not
// trigger further checks, so the shards go quiet.
func TestCompactionDoesNotWakeIdleEngine(t *testing.T) {
	for _, evict := range []time.Duration{20 * time.Millisecond, -1} {
		t.Run(fmt.Sprint("evict=", evict > 0), func(t *testing.T) {
			dir := t.TempDir()
			var io ioCount
			e := newEngine(t, Config{Shards: 1, DataDir: dir, NoSync: true, CompactEvery: 8, EvictAfter: evict,
				Snapshots: countedStore{Store: mustDir(t, filepath.Join(dir, "snapshots")), io: &io},
				Sinks: func(tier Tier, shard int) (wal.Sink, error) {
					if tier != TierFile {
						return nil, nil
					}
					fs, err := wal.OpenFile(filepath.Join(dir, "wal"), fmt.Sprintf("shard-%03d", shard), true)
					if err != nil {
						return nil, err
					}
					return countedSink{Sink: fs, io: &io}, nil
				}})
			defer e.Close()
			mustPlan(t, e, `{"name":"w","root":{"kind":"wait","id":"w","signal":"never"}}`)
			e.Start()
			ft := TierFile
			for i := 0; i < 40; i++ {
				submit(e, SubmitRequest{Plan: "w", Tenant: "t", Tier: &ft})
			}
			waitFor(t, func() bool { st := e.Stats(); return st.InMemory+st.Evicted == 40 })
			s := e.shards[0]
			wakes := func() uint64 { return s.wakeups.Load() }
			// Settled: no snapshot write or log append is under way or
			// queued, and nothing reached the shard, at both ends of a
			// window. A write in flight, however slow the disk, keeps it
			// unsettled (issue #89: not a quiet window alone).
			idle := func() bool { return io.inFlight.Load() == 0 && e.ioq.Len() == 0 && s.inbox.Len() == 0 }
			var w0 uint64
			waitFor(t, func() bool {
				a, done := wakes(), io.done.Load()
				if !idle() {
					return false
				}
				time.Sleep(100 * time.Millisecond)
				w0 = wakes()
				return idle() && a == w0 && done == io.done.Load()
			})
			time.Sleep(300 * time.Millisecond)
			if w1 := wakes(); w1 != w0 {
				t.Fatalf("idle shard woke %d times in 300ms", w1-w0)
			}
		})
	}
}

// ioCount counts I/O the engine does: under way, and done.
type ioCount struct{ inFlight, done atomic.Int64 }

func (c *ioCount) do(f func() error) error {
	c.inFlight.Add(1)
	defer func() {
		c.done.Add(1)
		c.inFlight.Add(-1)
	}()
	return f()
}

// countedStore counts a blob store's writes and deletes.
type countedStore struct {
	blob.Store
	io *ioCount
}

func (s countedStore) Put(key string, data []byte) error {
	return s.io.do(func() error { return s.Store.Put(key, data) })
}

func (s countedStore) Delete(key string) error {
	return s.io.do(func() error { return s.Store.Delete(key) })
}

// countedSink counts a log's appends and retirements.
type countedSink struct {
	wal.Sink
	io *ioCount
}

func (s countedSink) Append(batch []byte) error {
	return s.io.do(func() error { return s.Sink.Append(batch) })
}

func (s countedSink) Retire(lsn uint64) error {
	r, ok := s.Sink.(wal.Retirer)
	if !ok {
		return nil
	}
	return s.io.do(func() error { return r.Retire(lsn) })
}

func mustDir(t *testing.T, dir string) blob.Store {
	t.Helper()
	s, err := blob.NewDir(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Reusing the id of a finished run: the new run must survive a restart
// (recovery must not mix in the old run's records), and the old run's
// snapshot delete must not race the new run.
func TestRunIDReuseSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	plans := []string{fiveNodes, `{"name":"w","root":{"kind":"wait","id":"w","signal":"go"}}`}
	ft := TierFile
	// RecentRuns: 1, so finishing another run moves "x" out of the
	// in-memory window (ADR 0023), and the clock then passes
	// IdempotencyTTL, so its marker expires too (ADR 0027).
	var skew atomic.Int64
	now := func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
	e1 := newEngine(t, Config{Shards: 1, DataDir: dir, NoSync: true, EvictAfter: time.Millisecond, RecentRuns: 1, Now: now})
	for _, p := range plans {
		mustPlan(t, e1, p)
	}
	e1.RegisterExecutor([]string{"llm"}, 4, echoExec())
	e1.Start()
	if _, err := submit(e1, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"x"}`), Tenant: "t", Tier: &ft, RunID: "x"}); err != nil {
		t.Fatal(err)
	}
	wait(t, e1, "x")
	other, _ := submit(e1, SubmitRequest{Plan: "five", Input: json.RawMessage(`{"q":"y"}`), Tenant: "t", Tier: &ft})
	wait(t, e1, other)
	if r, _ := e1.Submit(context.Background(), SubmitRequest{Plan: "w", Tenant: "t", Tier: &ft, RunID: "x"}); !r.Existing {
		t.Fatal("reused within IdempotencyTTL")
	}
	skew.Store(int64(25 * time.Hour))
	if r, err := e1.Submit(context.Background(), SubmitRequest{Plan: "w", Tenant: "t", Tier: &ft, RunID: "x"}); err != nil || r.Existing {
		t.Fatalf("reuse after the window: %+v %v", r, err)
	}
	waitFor(t, func() bool { ri, _ := e1.Get(context.Background(), "x"); return ri.Plan == "w" && ri.Evicted })
	e1.Close()

	e2 := newEngine(t, Config{Shards: 1, DataDir: dir, NoSync: true, Now: now})
	defer e2.Close()
	for _, p := range plans {
		mustPlan(t, e2, p)
	}
	e2.Start()
	ri, err := e2.Get(context.Background(), "x")
	if err != nil || ri.Plan != "w" || ri.Status != "running" {
		t.Fatalf("reused run after restart: %+v %v", ri, err)
	}
	e2.Signal("x", "go", nil)
	if ri := wait(t, e2, "x"); ri.Status != "completed" {
		t.Fatalf("%+v", ri)
	}
}

// submit is Submit for tests that only need the run id.
func submit(e *Engine, req SubmitRequest) (string, error) {
	r, err := e.Submit(context.Background(), req)
	return r.RunID, err
}

// --- ADR 0023: durable, idempotent Submit ---------------------------------

// Submit returns only once the start record is durable: here the sink
// acknowledges after 100ms, and the start is in the acknowledged bytes by
// the time Submit returns.
func TestSubmitWaitsForDurableStart(t *testing.T) {
	var mu sync.Mutex
	acked := map[int][]byte{}
	cfg := Config{Shards: 1, DefaultTier: TierMemory, Sinks: func(tier Tier, shard int) (wal.Sink, error) {
		if tier != TierMemory {
			return nil, nil
		}
		m := &wal.MemSink{Delay: func() { time.Sleep(100 * time.Millisecond) }}
		return durableSink{m, shard, &mu, acked}, nil
	}}
	e := newEngine(t, cfg)
	defer e.Close()
	mustPlan(t, e, `{"name":"w","root":{"kind":"wait","id":"w","signal":"never"}}`)
	e.Start()
	t0 := time.Now()
	r, err := e.Submit(context.Background(), SubmitRequest{Plan: "w", Tenant: "t", RunID: "durable-1"})
	if err != nil || r.Existing {
		t.Fatalf("%+v %v", r, err)
	}
	if el := time.Since(t0); el < 90*time.Millisecond {
		t.Fatalf("Submit returned after %v, before the start could be durable", el)
	}
	mu.Lock()
	data := append([]byte(nil), acked[0]...)
	mu.Unlock()
	found := false
	wal.Scan(data, func(rec []byte) error {
		if r, _ := decodeRecord(rec); r.kind == recStart && r.runID == "durable-1" {
			found = true
		}
		return nil
	})
	if !found {
		t.Fatal("Submit returned but the start record was not acknowledged")
	}
	// A context shorter than the acknowledgement: started, not confirmed.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := e.Submit(ctx, SubmitRequest{Plan: "w", Tenant: "t", RunID: "durable-2"}); !errors.Is(err, ErrUnconfirmed) {
		t.Fatalf("got %v, want ErrUnconfirmed", err)
	}
	// Retrying with the same id answers for the same run once durable.
	if r, err := e.Submit(context.Background(), SubmitRequest{Plan: "w", Tenant: "t", RunID: "durable-2"}); err != nil || !r.Existing {
		t.Fatalf("retry: %+v %v", r, err)
	}
	if st := e.Stats(); st.Active != 2 {
		t.Fatalf("%d active runs, want 2 (no duplicate)", st.Active)
	}
}

func TestSubmitIsIdempotent(t *testing.T) {
	e := newEngine(t, Config{Shards: 2})
	defer e.Close()
	mustPlan(t, e, `{"name":"w","root":{"kind":"wait","id":"w","signal":"go"}}`)
	e.Start()
	ctx := context.Background()
	r1, err := e.Submit(ctx, SubmitRequest{Plan: "w", Tenant: "t", RunID: "same"})
	if err != nil || r1.Existing {
		t.Fatalf("%+v %v", r1, err)
	}
	r2, err := e.Submit(ctx, SubmitRequest{Plan: "w", Tenant: "t", RunID: "same"})
	if err != nil || !r2.Existing {
		t.Fatalf("duplicate while running: %+v %v", r2, err)
	}
	e.Signal("same", "go", nil)
	wait(t, e, "same")
	r3, err := e.Submit(ctx, SubmitRequest{Plan: "w", Tenant: "t", RunID: "same"})
	if err != nil || !r3.Existing {
		t.Fatalf("duplicate after finishing: %+v %v", r3, err)
	}
	if st := e.Stats(); st.Active != 0 {
		t.Fatalf("a duplicate started: %d active", st.Active)
	}
}

// A run still waiting for admission when ctx ends is withdrawn: it never
// starts.
func TestSubmitNotAcceptedWhileQueued(t *testing.T) {
	e := newEngine(t, Config{Shards: 1, Admission: sched.AdmissionConfig{MaxActive: 1}})
	defer e.Close()
	mustPlan(t, e, `{"name":"w","root":{"kind":"wait","id":"w","signal":"go"}}`)
	e.Start()
	if _, err := submit(e, SubmitRequest{Plan: "w", Tenant: "t", RunID: "first"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := e.Submit(ctx, SubmitRequest{Plan: "w", Tenant: "t", RunID: "queued"}); !errors.Is(err, ErrNotAccepted) {
		t.Fatalf("got %v, want ErrNotAccepted", err)
	}
	e.Signal("first", "go", nil)
	wait(t, e, "first")
	time.Sleep(50 * time.Millisecond)
	if _, err := e.Get(context.Background(), "queued"); !errors.Is(err, ErrUnknownRun) {
		t.Fatalf("withdrawn run exists: %v", err)
	}
	if active, queued := e.adm.Stats(); active != 0 || queued != 0 {
		t.Fatalf("admission leaked: active %d queued %d", active, queued)
	}
}

func TestDurableStartAdmissionRejectsBeforeCreatingRun(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	e := newEngine(t, Config{
		Shards:      1,
		DefaultTier: TierMemory,
		Admission:   sched.AdmissionConfig{MaxStarting: 1},
		Sinks: func(tier Tier, _ int) (wal.Sink, error) {
			if tier != TierMemory {
				return nil, nil
			}
			return &wal.MemSink{Delay: func() {
				once.Do(func() { close(entered) })
				<-release
			}}, nil
		},
	})
	defer e.Close()
	mustPlan(t, e, `{"name":"w","root":{"kind":"wait","id":"w","signal":"go"}}`)
	e.Start()

	errs := make(chan error, 5)
	go func() {
		_, err := e.Submit(context.Background(), SubmitRequest{Plan: "w", Tenant: "A", RunID: "start-0"})
		errs <- err
	}()
	<-entered
	for i := 1; i <= 4; i++ {
		i := i
		go func() {
			_, err := e.Submit(context.Background(), SubmitRequest{Plan: "w", Tenant: string(rune('A' + i%2)), RunID: fmt.Sprintf("start-%d", i)})
			errs <- err
		}()
	}
	waitFor(t, func() bool {
		st := e.Stats().Starts
		return len(st) == 1 && st[0].Inflight == 1 && st[0].Queued == 4
	})
	if _, err := e.Submit(context.Background(), SubmitRequest{Plan: "w", Tenant: "C", RunID: "rejected"}); !errors.Is(err, sched.ErrOverloaded) {
		t.Fatalf("sixth start: %v, want ErrOverloaded", err)
	}
	if _, err := e.Get(context.Background(), "rejected"); !errors.Is(err, ErrUnknownRun) {
		t.Fatalf("rejected run exists: %v", err)
	}
	close(release)
	for range 5 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool {
		st := e.Stats().Starts[0]
		return st.Inflight == 0 && st.Queued == 0 && st.Rejected == 1
	})
}

// GetInput gives a run's input back as it was submitted, loading an
// evicted run for it; Get does not carry it (ADR 0060).
func TestGetInput(t *testing.T) {
	dir := t.TempDir()
	e := newEngine(t, Config{Shards: 2, DataDir: dir, EvictAfter: time.Millisecond})
	defer e.Close()
	mustPlan(t, e, `{"name":"w","root":{"kind":"wait","id":"approve","signal":"ok"}}`)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	in := json.RawMessage(`{"workflow":"refund","input":{"order":42},"version":"2"}`)
	id, err := submit(e, SubmitRequest{Plan: "w", Input: in, Tenant: "t", Tier: &ft})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { ri, _ := e.Get(context.Background(), id); return ri.Evicted })
	if ri, _ := e.Get(context.Background(), id); ri.Input != nil {
		t.Fatalf("Get carries the input: %s", ri.Input)
	}
	ri, err := e.GetInput(context.Background(), id)
	if err != nil || string(ri.Input) != string(in) {
		t.Fatalf("GetInput of an evicted run: %s %v", ri.Input, err)
	}
	ri, err = e.GetInput(context.Background(), id) // loaded now, or evicted again
	if err != nil || string(ri.Input) != string(in) {
		t.Fatalf("GetInput again: %s %v", ri.Input, err)
	}
	if _, err := e.GetInput(context.Background(), "no-such-run"); err != ErrUnknownRun {
		t.Fatalf("an unknown run: %v", err)
	}
}
