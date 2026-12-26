package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/r-hashi01/kairo/wasmcore"
)

// The embedded runtime (ADR 0051), as the TypeScript and Python SDKs have
// it (sdk/ts/src/embedded.ts), with the core called directly instead of
// through WASM (ADR 0058). Each event is one transaction: lock the run,
// apply the event, append it, replace the state, arm or disarm timers and
// leases. Commands are carried out after the commit; a real step only once
// its intent was committed with it (invariant 4).

// errUnknownPlan: a run whose plan this process does not have (another
// process's to take up).
var errUnknownPlan = errors.New("kairo: plan not registered here")

// ErrEffectWeakened: a call's action is no longer real while a real
// attempt of it is out (ADR 0060). The call waits: restore the action, or
// settle the call with Resolve, ResolveFailed or Cancel.
var ErrEffectWeakened = errors.New("kairo: a real attempt is out and its action is no longer real")

// errStopping: the process closes, and a real step that waited for its
// limits does not start here.
var errStopping = errors.New("kairo: the runtime stops")

// ErrUnknownRun: no such run.
var ErrUnknownRun = errors.New("kairo: no such run")

// RunInfo describes a run.
type RunInfo struct {
	RunID  string          `json:"run_id"`
	Plan   string          `json:"plan"`
	Status string          `json:"status"`
	Input  json.RawMessage `json:"input,omitempty"`
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`
	// ErrorCode is kairod's stable reason of a failure callers branch on:
	// CodeRunAbandoned (ADR 0094). Empty otherwise.
	ErrorCode string `json:"error_code,omitempty"`
	Parent    string `json:"parent,omitempty"`
	// Workflow names a workflow run's workflow; Meta is what it was started
	// with (WithMeta). Created and Updated: when the run started and last
	// changed (ADR 0059).
	Workflow string          `json:"workflow,omitempty"`
	Version  string          `json:"version,omitempty"` // a workflow run's version (ADR 0060)
	Meta     json.RawMessage `json:"meta,omitempty"`
	Created  time.Time       `json:"created_at"`
	Updated  time.Time       `json:"updated_at"`
	// trimmed: finished, its result no longer kept (kairod, ADR 0027).
	trimmed bool
	nextAt  int64 // kairod quiescent response (ADR 0069)
	// kairodGen: the run's generation on kairod (ADR 0103).
	kairodGen string
	// generation and parentGeneration are the run's (ADR 0097), internal.
	generation, parentGeneration string
	// read: settled in this process, a replay here being sure to read it: its
	// workflow is not to be driven on for it (Changes.Read).
	read bool
}

// Finished reports whether the run is over (completed, failed or
// cancelled).
func (r RunInfo) Finished() bool { return doneStatus[r.Status] }

// abandoned: an operator abandoned the run (ADR 0094). Its result is no
// longer kept either, but that is not why it ended.
func (r RunInfo) abandoned() bool { return r.ErrorCode == CodeRunAbandoned }

func info(row *RunRow) RunInfo {
	var version string
	if row.Plan == planWorkflow {
		_, version, _, _ = workflowOf(row.Input)
	}
	return RunInfo{Version: version, RunID: row.ID, Plan: row.Plan, Status: row.Status, Input: row.Input, Output: row.Output, Error: row.Error, Parent: row.Parent,
		Workflow: row.Workflow, Meta: row.Meta, Created: time.UnixMilli(row.CreatedAt), Updated: time.UnixMilli(row.UpdatedAt),
		generation: row.Generation, parentGeneration: row.ParentGeneration}
}

// task is a dispatched step, as an action handler gets it.
type task struct {
	RunID, StepID, Action, IdemKey, Destination string
	Act                                         uint32
	Attempt                                     int32
	Input                                       json.RawMessage
	Callback                                    string
	// Generation is the run's the step is of (ADR 0097): its outcome
	// applies to that run only.
	Generation string
}

// result is a step's outcome.
type result struct {
	Output      json.RawMessage
	Err         string
	ErrType     string
	Retryable   bool
	Unknown     bool
	Weight      int
	RetryAfter  int64
	RateLimited bool
	Wait        *waitResult
	// Internal embedded-runtime metadata, never sent over the worker protocol.
	sharedRate  *SharedRateSettlement
	dispatchErr error
	// Pending: the step runs elsewhere and its outcome comes later
	// (complete); its lease goes to Owner (ADR 0052).
	Pending *pending
}

type waitResult struct {
	Until  int64
	Output json.RawMessage
}

type pending struct {
	Owner   string
	LeaseMs int64
}

type handlerFunc func(ctx context.Context, t task, emit func([]byte)) result

// Chunk is a step's live output (ADR 0058): delivered to subscribers in
// this process while it is produced, never recorded.
type Chunk struct {
	RunID  string
	StepID string
	Data   []byte
}

type runtime struct {
	core    *wasmcore.Core
	coreMu  sync.RWMutex // Compile appends plans; Apply reads them
	store   Store
	rates   SharedRateStore
	trees   TreeStore // nil: the store cannot read runs' events (ADR 0088)
	now     func() int64
	owner   string
	leaseMs int64
	keepMs  int64 // < 0: kept for ever
	random  *randomSource

	mu        sync.Mutex
	plans     map[string]wasmcore.Compiled
	handler   handlerFunc
	waiters   map[string]map[chan RunInfo]struct{}
	hooks     map[int]func(RunInfo)
	nextHook  int
	timers    map[string]*time.Timer
	running   map[string]context.CancelFunc
	reached   map[string]int // child runs reached by workflow functions here
	subs      map[int]*subscription
	nextSub   int
	closed    bool
	closedCh  chan struct{}
	renewStop chan struct{}

	busyMu    sync.Mutex
	busyCond  *sync.Cond
	busyN     int            // work started here and not done (steps, timers that fired, sweeps)
	busyOf    map[string]int // of which, by the run it is for
	stopping  bool           // no real step starts here any more (stop)
	lastSweep atomic.Int64
	unlisten  func()

	// unreached: expired drive leases of child workflows the last tick left,
	// as no replay had reached them, by workflow id. The replay that reaches
	// one ends its lease: it reads what settled before (ADR 0107).
	unreached map[string]LeaseRow
	// readers: the replays here yet to read how a child run settles, by the
	// run (reachKey). In suspend mode only. Of busyMu.
	readers map[string]map[*reachMark]struct{}

	// Set by Kairo before it starts (ADR 0059). drives counts the workflows
	// this process drives (their leases are renewed with its steps').
	// leaseParents: a run that settles leaves in its parent's lease that it is
	// to be driven on (suspend mode). lostDrive takes up a drive
	// lease whose owner stopped; missingPlan registers a plan on demand.
	drives       int
	leaseParents bool
	logger       *slog.Logger
	observer     func(Observation)
	metrics      *metricEmitter
	manualTimers bool
	// draining (Kairo.Drain): no timer is armed here and no sweep runs; the
	// steps already dispatched run to their end.
	draining  atomic.Bool
	lostDrive func(ctx context.Context, l LeaseRow) error
	// drivesHeld are the workflows driven here, whose leases are renewed.
	drivesHeld func() []string
	// live is this process's liveness mark (ADR 0086), if the store has
	// one; onLost, set by Kairo, is told when it is lost (it must stop).
	live        Liveness
	leaseOwners LivenessStore
	onLost      func()
	// admitNow, set by Kairo, lets a real step being dispatched pass its
	// limits at once, if it can: what gives its slots back, or nil. Its
	// intent is recorded with its dispatch only then; one that is to wait
	// records it once it passes (ADR 0085). Without it, every real step's
	// intent goes with its dispatch.
	admitNow    func(runID string, c wasmcore.Command) func(*result)
	atOnceMu    sync.Mutex
	atOnce      map[string]func(*result) // admitted at once, by run, act and attempt
	missingPlan func(name string) bool
	// wakeTree wakes the drive that can reach a child its parent's replay
	// has not reached: the root's in wait mode, its parent's in suspend
	// mode (ADR 0062, decision 1).
	wakeTree func(parent, root string)
}

type subscription struct {
	prefix string
	ch     chan Chunk
}

const removePerTick = 100

func newRuntime(store Store, now func() int64, owner string, leaseMs, keepMs int64, random *randomSource) *runtime {
	r := &runtime{core: wasmcore.New(), store: wrapStore(store), now: now, owner: owner, leaseMs: leaseMs, keepMs: keepMs, random: random,
		plans: map[string]wasmcore.Compiled{}, waiters: map[string]map[chan RunInfo]struct{}{}, hooks: map[int]func(RunInfo){},
		timers: map[string]*time.Timer{}, running: map[string]context.CancelFunc{}, reached: map[string]int{}, subs: map[int]*subscription{}, closedCh: make(chan struct{})}
	r.busyCond = sync.NewCond(&r.busyMu)
	if rates, ok := store.(SharedRateStore); ok {
		r.rates = rates
	}
	// From the store itself, as rates: the retrying wrapper is for a
	// workflow's drive, and reading a tree is not one.
	if trees, ok := store.(TreeStore); ok {
		r.trees = trees
	}
	r.logger = slog.Default()
	return r
}

func (r *runtime) open(ctx context.Context, named bool) error {
	if err := r.store.Init(ctx); err != nil {
		return err
	}
	if named {
		// A process of the same name that stopped: its steps are not running.
		if err := r.store.ExpireLeases(ctx, r.owner, r.now()); err != nil {
			return err
		}
	}
	// Its mark, held while it lives (ADR 0086).
	if l, ls := liveness(r.store); l != nil {
		if err := l.Hold(ctx, r.owner); err != nil {
			return err
		}
		r.live, r.leaseOwners = l, ls
	}
	if n, ok := r.store.(Notifier); ok {
		stop, err := n.Listen(context.Background(), r.settledElsewhere)
		if err != nil {
			return err
		}
		r.unlisten = stop
	}
	return nil
}

// track runs f as work started here, for run runID ("": for none).
func (r *runtime) track(runID string, f func()) {
	r.busyMu.Lock()
	r.busyN++
	if r.busyOf == nil {
		r.busyOf = map[string]int{}
	}
	r.busyOf[runID]++
	r.busyMu.Unlock()
	go func() {
		defer func() {
			r.busyMu.Lock()
			if r.busyOf[runID]--; r.busyOf[runID] == 0 {
				delete(r.busyOf, runID)
				r.busyCond.Broadcast()
			}
			r.busyMu.Unlock()
			r.done()
		}()
		f()
	}()
}

func (r *runtime) done() {
	r.busyMu.Lock()
	r.busyN--
	if r.busyN == 0 {
		r.busyCond.Broadcast()
	}
	r.busyMu.Unlock()
}

// begin counts a transaction about to record a real step's intent as work
// started here, until done: false, and nothing counted, once the runtime
// stops. close waits for it, so a step whose intent is recorded has its
// handler started: none is taken for one that may have run when it never
// did (issue #273).
func (r *runtime) begin() bool {
	r.busyMu.Lock()
	defer r.busyMu.Unlock()
	if r.stopping {
		return false
	}
	r.busyN++
	return true
}

// stop has no real step start here any more, and no drive wait for the
// steps that run (quiet). Those go on until close.
func (r *runtime) stop() {
	r.busyMu.Lock()
	r.stopping = true
	r.busyCond.Broadcast()
	r.busyMu.Unlock()
}

func (r *runtime) isStopping() bool {
	r.busyMu.Lock()
	defer r.busyMu.Unlock()
	return r.stopping
}

// quiet returns once the work started here for call runID is done: false if
// the runtime stops before. It may end only once close cancels it, and close
// comes after the drives. Other calls' is not waited for: the drive would
// hold its lease as long as the process is busy with anything (ADR 0107).
//
// The replay that waits here reads next: what settles run runID from now on
// it may miss (ADR 0107).
func (r *runtime) quiet(runID string, reach *reachMark) bool {
	r.busyMu.Lock()
	defer r.busyMu.Unlock()
	for r.busyOf[runID] > 0 && !r.stopping {
		r.busyCond.Wait()
	}
	r.unread(runID, reach)
	return r.busyOf[runID] == 0
}

// readerOf is a replay sure to read that child run runID, made under the
// parent run of generation parentGen, settles now: nil if none is. own: by
// the outcome of a step this process runs. nested as reachMark's.
func (r *runtime) readerOf(runID, parentGen string, own bool) (by *LeaseRow, nested bool) {
	r.busyMu.Lock()
	defer r.busyMu.Unlock()
	for m := range r.readers[reachKey(runID, parentGen)] {
		if own || m.settles {
			return &LeaseRow{Run: m.drive.Run, Generation: m.drive.Generation, Owner: r.owner}, m.nested
		}
	}
	return nil, false
}

// reads notes that the replay of reach is yet to read how child run runID
// settles, if a step this process runs settles it; or (settles) if the
// replay does itself, a child workflow it drives.
func (r *runtime) reads(runID string, reach *reachMark, settles bool) {
	if !r.leaseParents {
		return
	}
	r.busyMu.Lock()
	defer r.busyMu.Unlock()
	reach.settles = settles
	key := reachKey(runID, reach.gen)
	if r.readers[key] == nil {
		if r.readers == nil {
			r.readers = map[string]map[*reachMark]struct{}{}
		}
		r.readers[key] = map[*reachMark]struct{}{}
	}
	r.readers[key][reach] = struct{}{}
}

// unread ends reads; r.busyMu is held.
func (r *runtime) unread(runID string, reach *reachMark) {
	if reach == nil {
		return
	}
	key := reachKey(runID, reach.gen)
	delete(r.readers[key], reach)
	if len(r.readers[key]) == 0 {
		delete(r.readers, key)
	}
}

// unreach ends the reach of child run runID by the replay of reach, if it
// was published.
func (r *runtime) unreach(runID string, reach *reachMark) {
	r.busyMu.Lock()
	r.unread(runID, reach)
	r.busyMu.Unlock()
	if reach.on {
		r.reach(runID, reach.gen, false)
	}
}

// idle returns once the work started here (steps, timers that fired) is
// done, including work that work started.
func (r *runtime) idle() {
	r.busyMu.Lock()
	for r.busyN > 0 {
		r.busyCond.Wait()
	}
	r.busyMu.Unlock()
}

// waitIdle is idle, as long as ctx allows.
func (r *runtime) waitIdle(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		r.idle()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stopTimers drops the timers armed in this process: they stay in the
// store, for a tick (here or elsewhere) to fire.
func (r *runtime) stopTimers() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, t := range r.timers {
		t.Stop()
		delete(r.timers, key)
	}
}

func (r *runtime) registerActions(specs []byte, h handlerFunc) error {
	r.coreMu.Lock()
	defer r.coreMu.Unlock()
	if err := r.core.Register(specs); err != nil {
		return err
	}
	r.mu.Lock()
	r.handler = h
	r.mu.Unlock()
	return nil
}

func (r *runtime) registerPlan(def []byte) (wasmcore.Compiled, error) {
	r.coreMu.Lock()
	c, err := r.core.Compile(def)
	r.coreMu.Unlock()
	if err != nil {
		return c, err
	}
	r.mu.Lock()
	r.plans[c.Name] = c
	r.mu.Unlock()
	return c, nil
}

func (r *runtime) plan(name string) (wasmcore.Compiled, bool) {
	r.mu.Lock()
	c, ok := r.plans[name]
	missing := r.missingPlan
	r.mu.Unlock()
	if ok || missing == nil || !missing(name) {
		return c, ok
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok = r.plans[name]
	return c, ok
}

func (r *runtime) onSettled(h func(RunInfo)) func() {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := r.nextHook
	r.nextHook++
	r.hooks[id] = h
	return func() {
		r.mu.Lock()
		delete(r.hooks, id)
		r.mu.Unlock()
	}
}

type startInfo struct {
	plan wasmcore.Compiled
	at   int64
	runSpec
}

// runSpec is what a new run starts with, besides its plan and input.
type runSpec struct {
	vars   map[string]any
	parent string
	// guardParent atomically requires parent to be an unfinished workflow
	// when this run is first created (ADR 0065).
	guardParent bool
	// parentGen, for a run a workflow's drive makes: the generation of the
	// parent run it drives. The run is made only under that run (ADR 0097).
	parentGen string
	// genOut, if set, is given the generation of the run made or found
	// ("" for one made before generations).
	genOut *string
	// existingGen, if set: the run of this generation is found, and none is
	// made (ADR 0097). Gone, or made again since: errStaleRun, checked in
	// the transaction that would make it. For a drive of a run of the id.
	existingGen string
	workflow    string
	meta        json.RawMessage
	// drive, for a workflow run: its drive lease, set with its start
	// (token; 0: none).
	drive int32
	// then: events applied in the start's transaction (a signal received
	// before the wait was reached, ADR 0059).
	then []wasmcore.Event
	// initialSignal is the kairod form of then for an early wait (ADR 0071).
	initialSignal *remoteSignalRequest
	// request is what the run is made for (ADR 0099): embedded, a new run's
	// row keeps its digest. With check, a run of the id found is checked
	// with it, in the transaction that finds it: one made for another
	// request (or that cannot be checked) is refused, and nothing changes.
	request *request
	check   bool
	// reach, if set, is the reach of this run by its parent's replay (ADR
	// 0062): published once the transaction that checked the run with
	// request, or made it, has committed; not before, and not if it did
	// not. In that transaction the start itself says the parent's replay
	// reached it.
	reach *reachMark
	// submitted: a submission from outside a drive (Run, Submit). A run it
	// finds is refused, before anything of it is written, if it is under
	// another parent than spec.parent (when one is given); and a run made
	// before generations it joins is given one only if its parent, while
	// it runs, can still have it (GuardParent): every refusal of the
	// submission leaves it as it was (ADR 0065, 0099).
	submitted bool
	// needParentGen: the parent has no generation yet; a run is not made
	// under it here (errParentGenNeeded), but one there is checked.
	needParentGen bool
}

// reachMark is a reach a start publishes after its transaction committed
// (runSpec.reach): of the child run by a replay of the parent run of
// generation gen; on, once it did.
type reachMark struct {
	gen string
	on  bool
	// drive is the drive lease the replay runs under (Run, Generation).
	drive LeaseRow
	// nested: the workflow replayed is a child, so more than one drive
	// lease may be held on it and above it.
	nested bool
	// settles: the replay settles the run itself, and then reads it (ADR
	// 0107). Of busyMu.
	settles bool
}

// errParentGenNeeded: the run is to be made under a parent made before
// generations, which is given one first (ADR 0097), then the start tried
// again. Nothing was written.
var errParentGenNeeded = errors.New("kairo: the parent is given a generation first")

// run starts a run of plan, or finds it: a run id is an idempotency key.
func (r *runtime) run(ctx context.Context, plan string, input any, runID string, spec runSpec) (existing bool, err error) {
	p, ok := r.plan(plan)
	if !ok {
		return false, fmt.Errorf("%w: %s", errUnknownPlan, plan)
	}
	data, err := json.Marshal(input)
	if err != nil {
		return false, err
	}
	at := r.now()
	ev := wasmcore.Event{Kind: "start", At: at, Data: data}
	if spec.vars != nil {
		if ev.Vars, err = json.Marshal(spec.vars); err != nil {
			return false, err
		}
	}
	events := append([]wasmcore.Event{ev}, spec.then...)
	start := &startInfo{plan: p, at: at, runSpec: spec}
	existing, err = r.process(ctx, runID, anyRun, events, start)
	if err != nil && !errors.Is(err, errStaleRun) && !refused(err) {
		// Two processes starting one id at once: the one that lost finds it,
		// in a transaction of its own, where it is checked with the run it
		// finds (ADR 0099), not taken as its own.
		if row, gerr := r.store.Get(ctx, runID); gerr == nil && row != nil {
			return r.process(ctx, runID, anyRun, events, start)
		}
	}
	return existing, err
}

func (r *runtime) get(ctx context.Context, runID string) (RunInfo, error) {
	row, err := r.store.Get(ctx, runID)
	if err != nil {
		return RunInfo{}, err
	}
	if row == nil {
		return RunInfo{}, fmt.Errorf("%w: %s", ErrUnknownRun, runID)
	}
	return info(row), nil
}

// wait returns once the run has finished or stopped for review.
func (r *runtime) wait(ctx context.Context, runID string) (RunInfo, error) {
	return r.waitUntil(ctx, runID, "", settledStatus)
}

// waitDone returns once the run has finished: a run stopped for review is
// waited for until it is resolved (ADR 0058).
func (r *runtime) waitDone(ctx context.Context, runID string) (RunInfo, error) {
	return r.waitUntil(ctx, runID, "", func(s string) bool { return doneStatus[s] })
}

// waitGen and waitDoneGen are wait and waitDone of the run of runID of
// generation gen, the one a request was checked with or made (ADR 0097,
// 0099): another run of the id there (or none) is not it, and its outcome
// is not this run's: errStaleRun.
func (r *runtime) waitGen(ctx context.Context, runID, gen string) (RunInfo, error) {
	return r.waitUntil(ctx, runID, gen, settledStatus)
}

func (r *runtime) waitDoneGen(ctx context.Context, runID, gen string) (RunInfo, error) {
	return r.waitUntil(ctx, runID, gen, func(s string) bool { return doneStatus[s] })
}

// getGen is get of the run of runID of generation gen (errStaleRun if the
// run there is another, or there is none).
func (r *runtime) getGen(ctx context.Context, runID, gen string) (RunInfo, error) {
	ri, err := r.get(ctx, runID)
	switch {
	case errors.Is(err, ErrUnknownRun):
		// Gone, none in its place: its result no longer kept. Still an
		// earlier run's to every check of errStaleRun (ADR 0097).
		return RunInfo{}, fmt.Errorf("%w (%w): %s", errStaleRun, errNotKept, runID)
	case err == nil && ri.generation != gen:
		return RunInfo{}, fmt.Errorf("%w: %s", errStaleRun, runID)
	}
	return ri, err
}

func (r *runtime) waitUntil(ctx context.Context, runID, gen string, ok func(status string) bool) (RunInfo, error) {
	ch := make(chan RunInfo, 4)
	r.mu.Lock()
	if r.waiters[runID] == nil {
		r.waiters[runID] = map[chan RunInfo]struct{}{}
	}
	r.waiters[runID][ch] = struct{}{}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.waiters[runID], ch)
		if len(r.waiters[runID]) == 0 {
			delete(r.waiters, runID)
		}
		r.mu.Unlock()
	}()
	// Registered first, then read: an end between the two still wakes us.
	get := r.get
	if gen != "" {
		get = func(ctx context.Context, runID string) (RunInfo, error) { return r.getGen(ctx, runID, gen) }
	}
	now, err := get(ctx, runID)
	if err != nil {
		return RunInfo{}, err
	}
	if ok(now.Status) {
		return now, nil
	}
	for {
		select {
		case ri := <-ch:
			if gen != "" && ri.generation != gen {
				// Another run of the id settled: the one waited for is gone.
				return RunInfo{}, fmt.Errorf("%w: %s", errStaleRun, runID)
			}
			if ok(ri.Status) {
				return ri, nil
			}
		case <-ctx.Done():
			return RunInfo{}, ctx.Err()
		}
	}
}

func (r *runtime) wake(ri RunInfo) {
	r.mu.Lock()
	var chs []chan RunInfo
	for ch := range r.waiters[ri.RunID] {
		chs = append(chs, ch)
	}
	var hooks []func(RunInfo)
	ids := make([]int, 0, len(r.hooks))
	for id := range r.hooks {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	for _, id := range ids {
		hooks = append(hooks, r.hooks[id])
	}
	r.mu.Unlock()
	for _, ch := range chs {
		select {
		case ch <- ri:
		default:
		}
	}
	for _, h := range hooks {
		h(ri)
	}
}

// settledElsewhere: a run settled in another process (Notifier).
func (r *runtime) settledElsewhere(runID string) {
	r.mu.Lock()
	n := len(r.waiters[runID])
	r.mu.Unlock()
	if n == 0 {
		return
	}
	r.track("", func() {
		if ri, err := r.get(context.Background(), runID); err == nil && settledStatus(ri.Status) {
			r.wake(ri)
		}
	})
}

func (r *runtime) signal(ctx context.Context, runID, name string, payload any) error {
	_, err := r.signalApplied(ctx, runID, name, payload, nil)
	return err
}

// signalApplied applies signal name to wait runID. meta, if any, is kept in
// the wait's outcome as "_kairo_signal" (ADR 0071).
func (r *runtime) signalApplied(ctx context.Context, runID, name string, payload any, meta json.RawMessage) (bool, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	return r.signalData(ctx, runID, anyRun, name, data, meta)
}

// signalGen applies signal name to the run of runID of generation gen
// (ADR 0097).
func (r *runtime) signalGen(ctx context.Context, runID, gen, name string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = r.signalData(ctx, runID, gen, name, data, nil)
	return err
}

// signalData applies signal name (data: its payload, JSON) to the run of
// runID of generation gen (ADR 0097).
func (r *runtime) signalData(ctx context.Context, runID, gen, name string, data, meta json.RawMessage) (bool, error) {
	report, err := r.processReported(ctx, runID, gen, []wasmcore.Event{{Kind: "signal", At: r.now(), Name: name, Data: data, Meta: meta}}, nil)
	return report.applied, err
}

func (r *runtime) cancel(ctx context.Context, runID string) error {
	return r.cancelGen(ctx, runID, anyRun)
}

// cancelGen cancels the run of runID of generation gen (ADR 0097; "":
// whichever run has the id).
func (r *runtime) cancelGen(ctx context.Context, runID, gen string) error {
	_, err := r.process(ctx, runID, orAny(gen), []wasmcore.Event{{Kind: "cancel", At: r.now(), Err: "cancelled"}}, nil)
	return err
}

// cancelChild cancels run runID if it is a child of the parent run of
// generation parentGen (ADR 0097): one made for an earlier run of the
// parent's id is not this parent's. parentGen "": any.
func (r *runtime) cancelChild(ctx context.Context, runID, parentGen string) error {
	if parentGen == "" {
		return r.cancel(ctx, runID)
	}
	_, err := r.processIf(ctx, runID, anyRun, []wasmcore.Event{{Kind: "cancel", At: r.now(), Err: "cancelled"}}, nil, nil, func(row *RunRow) bool {
		return row != nil && row.ParentGeneration == parentGen
	}, false)
	return err
}

// orAny is gen, or anyRun for a run read without one (made before
// generations: given one as the work applies).
func orAny(gen string) string {
	if gen == "" {
		return anyRun
	}
	return gen
}

// resolve settles a step stopped for review (ADR 0058): it took effect
// (with output) or it did not (errMsg; the run fails).
func (r *runtime) resolve(ctx context.Context, runID string, output any, errMsg string) error {
	row, err := r.store.Get(ctx, runID)
	if err != nil {
		return err
	}
	if row == nil {
		return fmt.Errorf("%w: %s", ErrUnknownRun, runID)
	}
	in, err := wasmcore.Inspect(row.State)
	if err != nil {
		return err
	}
	// Stopped for review; or a real attempt out that cannot go on because
	// its action is no longer real (ADR 0060): only then, not one out as
	// usual.
	acts, out := in.Review, false
	if len(acts) == 0 && len(in.Intents) > 0 {
		if p, ok := r.plan(row.Plan); ok && p.Hash != row.Hash &&
			errors.Is(adoptable(p, row, []wasmcore.Event{{Kind: "step_err"}}), ErrEffectWeakened) {
			acts, out = in.Intents, true
		}
	}
	if len(acts) == 0 {
		return fmt.Errorf("kairo: run %s has no step stopped for review", runID)
	}
	ev := wasmcore.Event{Kind: "resolve", At: r.now(), Act: acts[0], Err: errMsg, Unknown: out}
	if errMsg == "" {
		if ev.Data, err = json.Marshal(output); err != nil {
			return err
		}
	}
	_, err = r.process(ctx, runID, orAny(row.Generation), []wasmcore.Event{ev}, nil)
	return err
}

// tick takes up what no process is doing: steps whose lease expired, timers
// that are due, and finished trees past the time they are kept.
func (r *runtime) tick(ctx context.Context) error {
	r.lastSweep.Store(r.now())
	// Owners whose mark is gone first: their leases expire now (ADR 0086).
	if _, err := r.checkOwners(ctx); err != nil {
		r.logger.Warn("kairo: checking owners", "err", err)
	}
	leases, err := r.store.ExpiredLeases(ctx, r.now(), 1000)
	if err != nil {
		return err
	}
	runs := make([]string, 0, len(leases))
	for _, l := range leases {
		if l.Generation == "" {
			runs = append(runs, l.Run)
		}
	}
	if again, err := r.adoptRuns(ctx, runs); err != nil {
		return err
	} else if again {
		if leases, err = r.store.ExpiredLeases(ctx, r.now(), 1000); err != nil {
			return err
		}
	}
	// One run that cannot go on does not stop the others (ADR 0060): it is
	// logged, and put off a lease period, so that it does not stay first of
	// what each tick takes up.
	r.mu.Lock()
	r.unreached = map[string]LeaseRow{}
	r.mu.Unlock()
	for _, l := range leases {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var err error
		if l.Act == 0 {
			// A workflow's driver stopped (ADR 0059).
			r.mu.Lock()
			r.unreached[l.Run] = l // before what may reach it is driven
			r.mu.Unlock()
			var ok bool
			ok, err = r.mayAdvance(ctx, l.Run, true)
			if ok {
				r.takeUnreached(l.Run)
			}
			if err == nil && ok && r.lostDrive != nil {
				err = skipUnknownPlan(r.lostDrive(ctx, l))
			}
		} else {
			err = skipUnknownPlan(r.recover(ctx, l))
		}
		if errors.Is(err, errParentNotReached) {
			continue
		}
		if err != nil && ctx.Err() == nil {
			if !errors.Is(err, errStaleRun) {
				r.stuck(l.Run, err)
			}
			l.Owner, l.Until = "", r.now()+r.leaseMs
			if herr := r.store.HandOver(ctx, l); herr != nil {
				r.logger.Warn("kairo: putting off a lease", "run", l.Run, "err", herr)
			}
		}
	}
	timers, err := r.store.DueTimers(ctx, r.now(), 1000)
	if err != nil {
		return err
	}
	runs = runs[:0]
	for _, t := range timers {
		if t.Generation == "" {
			runs = append(runs, t.Run)
		}
	}
	if again, err := r.adoptRuns(ctx, runs); err != nil {
		return err
	} else if again {
		if timers, err = r.store.DueTimers(ctx, r.now(), 1000); err != nil {
			return err
		}
	}
	for _, t := range timers {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := skipUnknownPlan(r.fire(ctx, t)); err != nil && ctx.Err() == nil {
			if errors.Is(err, errParentNotReached) {
				continue
			}
			if !errors.Is(err, errStaleRun) {
				r.stuck(t.Run, err)
			}
			r.putOff(ctx, t)
		}
	}
	if r.keepMs >= 0 {
		if _, err := r.store.RemoveFinished(ctx, r.now()-r.keepMs, removePerTick); err != nil {
			return err
		}
	}
	if r.rates != nil {
		if _, err := r.rates.PruneDestinationRates(ctx, removePerTick); err != nil {
			return storeRetry(ctx, err)
		}
	}
	return nil
}

// adoptRuns gives runs made before generations theirs, with their leases
// and timers (ADR 0097); again: some were, so what was read of them is to
// be read again (it now carries the generation).
func (r *runtime) adoptRuns(ctx context.Context, runs []string) (again bool, err error) {
	seen := map[string]bool{}
	for _, id := range runs {
		if seen[id] {
			continue
		}
		seen[id] = true
		if _, err := r.ensureGeneration(ctx, id); err != nil {
			return again, err
		}
		again = true
	}
	return again, nil
}

// putOff arms due timer t a lease period later: a run that cannot go on
// does not stay first of what each tick takes up. A timer of an earlier run
// of the id (ADR 0097) is removed instead.
func (r *runtime) putOff(ctx context.Context, t TimerRow) {
	t.At = r.now() + r.leaseMs
	if err := r.store.WithRun(ctx, t.Run, func(row *RunRow) (*Changes, error) {
		if row == nil {
			return nil, nil
		}
		if row.Generation != t.Generation {
			return &Changes{Generation: t.Generation, DeleteTimers: []uint32{t.Timer}}, nil
		}
		return &Changes{Generation: t.Generation, SetTimers: []TimerRow{t}}, nil
	}); err != nil {
		r.logger.Warn("kairo: putting off a timer", "run", t.Run, "err", err)
	}
}

// recheck reads the runs waited for here. It is the fallback when a notifier
// is absent or loses a best-effort notification (ADR 0059, 0079).
func (r *runtime) recheck(ctx context.Context) {
	r.mu.Lock()
	ids := make([]string, 0, len(r.waiters))
	for id := range r.waiters {
		ids = append(ids, id)
	}
	r.mu.Unlock()
	for _, id := range ids {
		if ri, err := r.get(ctx, id); err == nil && settledStatus(ri.Status) {
			r.wake(ri)
		}
	}
}

// driving counts a workflow driven here (its lease renewed) while it is.
func (r *runtime) driving(on bool) {
	r.mu.Lock()
	if on {
		r.drives++
	} else {
		r.drives--
	}
	r.mu.Unlock()
	r.renew()
}

// stuck logs and observes a run that could not go on now (err nil: it
// could).
func (r *runtime) stuck(runID string, err error) {
	if err == nil {
		return
	}
	r.logger.Warn("kairo: a run cannot go on", "run", runID, "err", err)
	r.observe(Observation{Kind: ObsRunStuck, RunID: runID, Error: err.Error()})
}

// adoptable says whether run row, which started under another version of
// plan, may go on under the current one (ADR 0060). Only the SDK's own
// plans (one node each) may; and not while a real attempt is out whose
// action the current plan does not treat as real (it would be retried on
// an unknown outcome, invariant 5), unless the events settle the call
// (cancel, resolve).
func adoptable(plan wasmcore.Compiled, row *RunRow, events []wasmcore.Event) error {
	if plan.Name != planWorkflow && !strings.HasPrefix(plan.Name, planCall) && !strings.HasPrefix(plan.Name, planWait) {
		return fmt.Errorf("plan %s changed since it started", row.Plan)
	}
	// Events that cannot make a retry of an outcome unknown: a cancel, a
	// resolve, an attempt's definite success or wait.
	settles := len(events) > 0
	for _, e := range events {
		switch e.Kind {
		case "cancel", "resolve", "step_ok", "step_wait":
		default:
			settles = false
		}
	}
	if settles || strictlyReal(plan) {
		return nil
	}
	in, err := wasmcore.Inspect(row.State)
	if err != nil {
		return err
	}
	if in.IntentDurable {
		return fmt.Errorf("%w (%s)", ErrEffectWeakened, row.Plan)
	}
	return nil
}

// strictlyReal: every action of plan is real and not retried on an unknown
// outcome.
func strictlyReal(plan wasmcore.Compiled) bool {
	for a, e := range plan.Effects {
		if e != "real" || plan.Idempotent[a] {
			return false
		}
	}
	return len(plan.Effects) > 0
}

func skipUnknownPlan(err error) error {
	if errors.Is(err, errUnknownPlan) {
		return nil
	}
	return err
}

// recover: the process that ran l's step stopped; its outcome is unknown.
func (r *runtime) recover(ctx context.Context, l LeaseRow) error {
	ok, err := r.mayAdvance(ctx, l.Run, false)
	if err != nil || !ok {
		return err
	}
	// A real step whose intent was recorded may have acted: its outcome is
	// unknown. One without its intent was still waiting to pass its limits
	// and never acted (ADR 0085): the core's recovery dispatches it again,
	// once no step of its run is still out elsewhere (it recovers the whole
	// run). Any other step records no intent and may have acted: its
	// attempt's outcome is unknown too. That waits for its backoff, and a
	// second recovery of the same attempt finds it stale (issue #192).
	row, err := r.store.Get(ctx, l.Run)
	if err != nil {
		return err
	}
	if row != nil {
		in, err := r.inspectRun(row)
		if err != nil {
			return err
		}
		if slices.Contains(in.Waiting, l.Act) {
			leases, _, err := r.store.Recoverable(ctx, l.Run, r.now())
			if err != nil {
				return err
			}
			lost := map[uint32]bool{}
			for _, x := range leases {
				lost[x.Act] = true
			}
			for _, a := range in.Dispatched {
				if !lost[a] {
					return nil // another step of the run is still out: later
				}
			}
			// Steps of the run that may have acted (all but those waiting)
			// are settled as unknown first (their leases end with it); then
			// the rest go again.
			for _, x := range leases {
				if x.Act != 0 && !slices.Contains(in.Waiting, x.Act) {
					if err := r.unknownOutcome(ctx, x); err != nil {
						return err
					}
				}
			}
			// Still never acted: another recovery (this process's replay, or
			// another process) may have dispatched it again meanwhile, its
			// intent recorded; that one is not recovered twice.
			_, err = r.processIf(ctx, l.Run, l.Generation, []wasmcore.Event{{Kind: "recover", At: r.now()}}, nil, nil, func(row *RunRow) bool {
				if row == nil {
					return false
				}
				in, err := r.inspectRun(row)
				return err == nil && slices.Contains(in.Waiting, l.Act)
			}, false)
			return err
		}
	}
	return r.unknownOutcome(ctx, l)
}

// inspectRun inspects row with what its plan tells (wasmcore.InspectRun).
// A step without its intent never acted only if it was real when its
// attempt started: the plan here tells that only if it is the one the run
// goes on under (same hash). A plan changed since (an action declared real
// now, issue #192 review) or not here tells nothing: no step of it is known
// to have never acted. Only the SDK's plans adopt a changed plan, and of
// those only a call's has steps, one: an event applied under the new plan
// either settles its attempt out or was its intent.
func (r *runtime) inspectRun(row *RunRow) (wasmcore.Inspection, error) {
	plan, ok := r.plan(row.Plan)
	if !ok || plan.Hash != row.Hash {
		return wasmcore.Inspect(row.State)
	}
	r.coreMu.RLock()
	defer r.coreMu.RUnlock()
	return r.core.InspectRun(plan.Plan, row.State)
}

func isOutcome(e wasmcore.Event) bool {
	return e.Kind == "step_ok" || e.Kind == "step_err" || e.Kind == "step_wait"
}

// endedLeases: of the steps acts whose outcomes came, those whose leases
// end. An outcome the core applied ends its attempt's lease; a stale one
// (ignored) ends it only if no attempt of its step is out in state. A
// step's lease is written with its dispatch, in the same transaction as the
// state, so one of a step with an attempt out is that attempt's.
func endedLeases(acts []uint32, applied map[uint32]bool, state []byte) ([]uint32, error) {
	var out []uint32
	var in *wasmcore.Inspection
	for _, a := range acts {
		if !applied[a] && in == nil {
			i, err := wasmcore.Inspect(state)
			if err != nil {
				return nil, err
			}
			in = &i
		}
		if applied[a] || !slices.Contains(in.Dispatched, a) {
			out = append(out, a)
		}
	}
	return out, nil
}

func (r *runtime) unknownOutcome(ctx context.Context, l LeaseRow) error {
	_, err := r.process(ctx, l.Run, l.Generation, []wasmcore.Event{{Kind: "step_err", At: r.now(), Act: l.Act, Attempt: l.Attempt, Unknown: true,
		Retryable: true, Err: "the process running the step stopped", ErrType: "process_lost"}}, nil)
	return err
}

func (r *runtime) fire(ctx context.Context, t TimerRow) error {
	ok, err := r.mayAdvance(ctx, t.Run, false)
	if err != nil || !ok {
		return err
	}
	_, err = r.process(ctx, t.Run, t.Generation, []wasmcore.Event{{Kind: "timer", At: r.now(), Act: t.Act, Timer: t.Timer}}, nil)
	return err
}

// resumeReached processes only the recovery work of run. The parent calls it
// after its replay has opened the same child again (ADR 0062).
// parentGen is the generation of the parent run whose replay reached it,
// and gen the child run's (ADR 0097): a run of the id made under another
// parent run is not resumed, and only what is of the child run checked is
// (one made again after the check is another, which this replay did not
// reach). gen "": read with the check.
func (r *runtime) resumeReached(ctx context.Context, runID, parentGen, gen string) error {
	if gen == "" || parentGen != "" {
		row, err := r.store.Get(ctx, runID)
		if err != nil {
			return err
		}
		if row == nil {
			return nil
		}
		if parentGen != "" && row.ParentGeneration != parentGen {
			return fmt.Errorf("%w: %s is not a child of this run of %s", errStaleRun, runID, row.Parent)
		}
		if gen != "" && row.Generation != gen {
			return fmt.Errorf("%w: %s", errStaleRun, runID)
		}
		if gen = row.Generation; gen == "" {
			// Made before generations: given one first.
			if gen, err = r.ensureGeneration(ctx, runID); err != nil {
				return err
			}
		}
	}
	leases, timers, err := r.store.Recoverable(ctx, runID, r.now())
	if err != nil {
		return err
	}
	leases = slices.DeleteFunc(leases, func(l LeaseRow) bool { return l.Generation != gen })
	timers = slices.DeleteFunc(timers, func(t TimerRow) bool { return t.Generation != gen })
	for _, l := range leases {
		if err := skipUnknownPlan(r.recover(ctx, l)); err != nil {
			r.stuck(runID, err)
			l.Owner, l.Until = "", r.now()+r.leaseMs
			if herr := r.store.HandOver(ctx, l); herr != nil {
				r.logger.Warn("kairo: putting off a lease", "run", runID, "err", herr)
			}
			return err
		}
	}
	for _, t := range timers {
		if err := skipUnknownPlan(r.fire(ctx, t)); err != nil {
			r.stuck(runID, err)
			r.putOff(ctx, t)
			return err
		}
	}
	return nil
}

var errParentNotReached = errors.New("kairo: the parent replay has not reached this child")

// reachKey keys a replay's reach of child run runID made under the parent
// run of generation parentGen (ADR 0097): a replay of an earlier run of the
// parent's id does not reach the child made under the parent run now.
func reachKey(runID, parentGen string) string { return runID + "\x00" + parentGen }

// reach marks (on) or unmarks the reach of child run runID by a replay of
// the parent run of generation parentGen.
func (r *runtime) reach(runID, parentGen string, on bool) {
	key := reachKey(runID, parentGen)
	r.mu.Lock()
	if on {
		r.reached[key]++
	} else if r.reached[key] <= 1 {
		delete(r.reached, key)
	} else {
		r.reached[key]--
	}
	r.mu.Unlock()
}

// takeUnreached is the lease the last tick left of child workflow id, as no
// replay had reached it (nil: none), once.
func (r *runtime) takeUnreached(id string) *LeaseRow {
	r.mu.Lock()
	defer r.mu.Unlock()
	l, ok := r.unreached[id]
	if !ok {
		return nil
	}
	delete(r.unreached, id)
	return &l
}

// reachedBy: whether a replay of the parent run of generation parentGen
// reached child run runID.
func (r *runtime) reachedBy(runID, parentGen string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reached[reachKey(runID, parentGen)] > 0
}

// mayAdvance gates recovery of a child run on its parent's current replay.
// drive: it is for its drive lease. No replay reaches a child started from
// outside: that lease is lostDrive's to judge (ADR 0065).
func (r *runtime) mayAdvance(ctx context.Context, runID string, drive bool) (bool, error) {
	row, err := r.store.Get(ctx, runID)
	if err != nil || row == nil || row.Parent == "" {
		return true, err
	}
	root := row.Parent
	parentGen := row.ParentGeneration // of the parent run each one was made under
	for parent := row.Parent; parent != ""; {
		p, err := r.store.Get(ctx, parent)
		if err != nil {
			return false, err
		}
		// Gone, finished, or made again since (ADR 0097): the run each one
		// was made under is gone.
		if p == nil || doneStatus[p.Status] || parentGen != "" && p.Generation != "" && p.Generation != parentGen {
			return false, r.cancelGen(ctx, runID, orAny(row.Generation))
		}
		root, parent, parentGen = parent, p.Parent, p.ParentGeneration
	}
	// Reached by a replay of the parent run it was made under, not of an
	// earlier run of the parent's id (ADR 0097).
	if !r.reachedBy(runID, row.ParentGeneration) && !(drive && externallyAttached(row.Input)) {
		if r.wakeTree != nil {
			r.wakeTree(row.Parent, root)
		}
		return false, errParentNotReached
	}
	return true, nil
}

// close stops as a process that stops: no new step starts, timers are
// dropped (they stay in the store), steps running here are cancelled.
func (r *runtime) close() error {
	r.stop()
	r.mu.Lock()
	if !r.closed {
		r.closed = true
		close(r.closedCh)
	}
	for k, t := range r.timers {
		t.Stop()
		delete(r.timers, k)
	}
	for k, c := range r.running {
		c()
		delete(r.running, k)
	}
	r.mu.Unlock()
	r.renew()
	r.idle()
	if r.unlisten != nil {
		r.unlisten()
	}
	r.mu.Lock()
	for id, s := range r.subs {
		close(s.ch)
		delete(r.subs, id)
	}
	r.mu.Unlock()
	if r.live != nil {
		_ = r.live.Close()
	}
	return r.store.Close()
}

// checkOwners takes up the leases of owners whose mark is provably gone,
// without waiting for them to expire (ADR 0086): whether there were any. A
// process that lost its own mark is told to stop (onLost).
func (r *runtime) checkOwners(ctx context.Context) (bool, error) {
	if r.live == nil || r.isClosed() {
		return false, nil
	}
	if r.live.Lost() {
		r.lostMark()
		return false, nil
	}
	owners, err := r.leaseOwners.LeaseOwners(ctx, r.now())
	if err != nil {
		return false, err
	}
	took := false
	for _, o := range owners {
		if o == r.owner || !r.live.Gone(ctx, o) {
			continue
		}
		if err := r.store.ExpireLeases(ctx, o, r.now()); err != nil {
			return took, err
		}
		took = true
	}
	if r.live.Lost() {
		r.lostMark()
	}
	return took, nil
}

func (r *runtime) lostMark() {
	if r.onLost != nil {
		r.onLost()
	}
}

func (r *runtime) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

// renew keeps one goroutine renewing this process's leases while it runs
// steps or drives workflows.
func (r *runtime) renew() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if (len(r.running) > 0 || r.drives > 0) && !r.closed {
		if r.renewStop == nil {
			stop := make(chan struct{})
			r.renewStop = stop
			every := time.Duration(max(r.leaseMs/3, 10)) * time.Millisecond
			go func() {
				t := time.NewTicker(every)
				defer t.Stop()
				for {
					select {
					case <-stop:
						return
					case <-t.C:
						if err := r.store.RenewLeases(context.Background(), r.owner, r.now()+r.leaseMs, r.drivesHeld()); err != nil {
							r.logger.Warn("kairo: renewing leases", "err", err)
						}
					}
				}
			}()
		}
		return
	}
	if r.renewStop != nil {
		close(r.renewStop)
		r.renewStop = nil
	}
}

// stepKey names an attempt of an activation.
func stepKey(act uint32, attempt int32) string {
	return strconv.FormatUint(uint64(act), 10) + "\x00" + strconv.FormatInt(int64(attempt), 10)
}

// dispatches says whether commands dispatch the attempt named k.
func dispatches(commands []wasmcore.Command, k string) bool {
	for _, c := range commands {
		if c.Kind == "dispatch" && stepKey(c.Act, c.Attempt) == k {
			return true
		}
	}
	return false
}

// takeAdmitted is what gives back the slots of step t if it passed its
// limits as it was dispatched (its intent recorded with it), or nil.
func (r *runtime) takeAdmitted(t task) func(*result) {
	r.atOnceMu.Lock()
	defer r.atOnceMu.Unlock()
	k := t.RunID + "\x00" + t.Generation + "\x00" + stepKey(t.Act, t.Attempt)
	finish := r.atOnce[k]
	delete(r.atOnce, k)
	return finish
}

// recordIntent records the intent of a real step that passed its limits
// after it was dispatched (ADR 0085): whether it was (not if the step is no
// longer that attempt's: cancelled, or taken up elsewhere). errStopping,
// and nothing recorded, once the runtime stops.
func (r *runtime) recordIntent(ctx context.Context, t task) (bool, error) {
	stopping := false
	report, err := r.processIf(ctx, t.RunID, t.Generation, []wasmcore.Event{{Kind: "intent", At: r.now(), Act: t.Act, Attempt: t.Attempt}}, nil, nil, func(*RunRow) bool {
		stopping = r.isStopping()
		return !stopping
	}, false)
	if err == nil && stopping {
		err = errStopping
	}
	return report.applied, err
}

// process applies events to run runID in one transaction, then carries out
// the commands. With start, a new run of that plan (or the existing one:
// existing says which).
type processReport struct {
	existing bool
	applied  bool
}

// anyRun, as the generation work is for: work addressed to whichever run
// has the id now (the application's signal, cancel, resolve), not work
// begun for a run (ADR 0097).
const anyRun = "\x00any"

func (r *runtime) process(ctx context.Context, runID, gen string, events []wasmcore.Event, start *startInfo) (bool, error) {
	report, err := r.processReported(ctx, runID, gen, events, start)
	return report.existing, err
}

func (r *runtime) processReported(ctx context.Context, runID, gen string, events []wasmcore.Event, start *startInfo) (processReport, error) {
	return r.processReportedWithRates(ctx, runID, gen, events, start, nil)
}

// processOutcome applies the outcome of a step this process ran. Until it
// returns, the step is counted as under way (track): a replay that waits for
// it has not begun to read (quiet).
func (r *runtime) processOutcome(ctx context.Context, runID, gen string, ev wasmcore.Event, rates []SharedRateSettlement) error {
	_, err := r.processIf(ctx, runID, gen, []wasmcore.Event{ev}, nil, rates, nil, true)
	return err
}

func (r *runtime) processReportedWithRates(ctx context.Context, runID, gen string, events []wasmcore.Event, start *startInfo, rates []SharedRateSettlement) (processReport, error) {
	return r.processIf(ctx, runID, gen, events, start, rates, nil, false)
}

// adopted is row given generation gen (ADR 0097): written as it is, with
// Changes.AdoptGeneration.
func adopted(row *RunRow, gen string) *RunRow {
	a := copyRow(row)
	a.Generation = gen
	return a
}

// ensureGeneration returns the generation of run runID ("" if there is no
// such run), giving one first to a run made before generations (ADR 0097).
func (r *runtime) ensureGeneration(ctx context.Context, runID string) (string, error) {
	var gen string
	err := r.store.WithRun(ctx, runID, func(row *RunRow) (*Changes, error) {
		gen = ""
		if row == nil {
			return nil, nil
		}
		if row.Generation != "" {
			gen = row.Generation
			return nil, nil
		}
		g, err := r.random.generation()
		if err != nil {
			return nil, err
		}
		gen = g
		return &Changes{Row: adopted(row, g), AdoptGeneration: true, Generation: g}, nil
	})
	return gen, err
}

// processIf is processReportedWithRates, applying events only if when
// (read in the same transaction) says the run is still as it was seen.
// gen is the generation of the run the events are for (ADR 0097): they
// apply to that run only, checked in the same transaction; anyRun for
// whichever run has the id; "" (work that carries none) for no run.
// Work for another run changes nothing of it, and returns errStaleRun.
// own: as processOutcome.
func (r *runtime) processIf(ctx context.Context, runID, gen string, events []wasmcore.Event, start *startInfo, rates []SharedRateSettlement, when func(*RunRow) bool, own bool) (processReport, error) {
	var (
		existing, settled, applied, stale bool
		changes                           *Changes
		commands                          []wasmcore.Command
		newRow                            *RunRow
		withIntent                        map[string]bool
		runGen                            string
	)
	// Steps admitted at once, in any try of the transaction below: given
	// back unless carried out.
	admitted := map[string]func(*result){}
	held := false // begin, for the intents recorded with their dispatch
	release := func() {
		if held {
			held = false
			r.done()
		}
	}
	defer release()
	reached := false // the start is checked, or made: its reach is published once committed
	err := r.store.WithRun(ctx, runID, func(row *RunRow) (*Changes, error) {
		existing, settled, stale, commands, newRow, runGen, reached, changes = false, false, false, nil, nil, "", false, nil
		withIntent = map[string]bool{}
		// A step's outcome ends its lease; a stale one only if no attempt
		// of its step is out now, as the lease then is a newer attempt's
		// (issue #192 review).
		var endLeases []uint32
		for _, e := range events {
			if isOutcome(e) {
				endLeases = append(endLeases, e.Act)
			}
		}
		if start != nil && start.existingGen != "" && (row == nil || row.Generation != start.existingGen) {
			stale = true // the run driven is gone: no other is made for it
			return nil, nil
		}
		if row != nil && start != nil {
			var ch *Changes
			found := row.Generation
			if start.check {
				// The run found was made for this request, or nothing of it
				// changes (ADR 0099).
				if err := verifyRequest(runID, row, start.request); err != nil {
					return nil, err
				}
				if start.submitted && start.parent != "" && row.Parent != start.parent {
					// Under another parent: refused as the request is, before
					// anything is written (ADR 0065, 0099).
					return nil, fmt.Errorf("%w: %s: run %s already belongs to parent %q", ErrParentUnavailable, start.parent, runID, row.Parent)
				}
				if found == "" {
					// Joined, a run made before generations is given its own
					// in the same transaction (ADR 0097): what the request
					// goes on with is this run, not one of the id made
					// after (ADR 0099).
					g, err := r.random.generation()
					if err != nil {
						return nil, err
					}
					found = g
					ch = &Changes{Row: adopted(row, g), AdoptGeneration: true, Generation: g}
					if start.submitted && row.Parent != "" && !doneStatus[row.Status] {
						// Only if its parent can still have it: the
						// submission is refused otherwise (ADR 0065), and
						// this is not written.
						ch.GuardParent = row.Parent
					}
				}
			}
			existing = true
			if start.genOut != nil {
				*start.genOut = found
			}
			reached = true
			return ch, nil
		}
		if row == nil && start != nil && start.request == nil {
			// Every run is made with its request's digest (ADR 0099).
			return nil, fmt.Errorf("kairo: run %s made without its request", runID)
		}
		if row == nil && start != nil && start.needParentGen {
			return nil, errParentGenNeeded
		}
		// The run's generation; a run made before them is given one now.
		adopt := false
		if row != nil {
			runGen = row.Generation
			if runGen == "" {
				g, err := r.random.generation()
				if err != nil {
					return nil, err
				}
				runGen, adopt = g, true
			}
		} else if start != nil {
			g, err := r.random.generation()
			if err != nil {
				return nil, err
			}
			runGen = g
		}
		if row == nil && start == nil && gen == anyRun {
			return nil, nil // no run of the id
		}
		if gen != anyRun && (row == nil && start == nil || row != nil && gen != runGen) {
			// For an earlier run of the id (or for none known): nothing of
			// this run changes. The leases of its own generation, if any are
			// left, are that earlier run's, and end.
			stale = true
			ch := &Changes{}
			if gen != "" || row == nil {
				// No run of the id: leases left without generation are of
				// none, and end too (a run made since has its own).
				ch.Generation, ch.EndLeases = gen, endLeases
			}
			if adopt {
				ch.Row, ch.AdoptGeneration = adopted(row, runGen), true
			}
			return ch, nil
		}
		if when != nil && !when(row) {
			if adopt {
				return &Changes{Row: adopted(row, runGen), AdoptGeneration: true, Generation: runGen}, nil
			}
			return nil, nil
		}
		var plan wasmcore.Compiled
		if start != nil {
			plan = start.plan
		} else {
			p, ok := r.plan(row.Plan)
			if !ok {
				return nil, fmt.Errorf("%w: run %s, plan %s", errUnknownPlan, runID, row.Plan)
			}
			plan = p
		}
		if row != nil && row.Hash != plan.Hash {
			if err := adoptable(plan, row, events); err != nil {
				return nil, fmt.Errorf("kairo: run %s: %w", runID, err)
			}
			// Goes on under the current plan (ADR 0060): next has its hash.
		}
		var state []byte
		status, output, errMsg := "running", json.RawMessage(nil), ""
		if row != nil {
			state, status, output, errMsg = row.State, row.Status, row.Output, row.Error
		}
		var recorded []json.RawMessage
		var applyErr error
		appliedOutcome := map[uint32]bool{}
		var apply func(ev wasmcore.Event)
		apply = func(ev wasmcore.Event) {
			if applyErr != nil {
				return
			}
			evJSON, err := json.Marshal(ev)
			if err != nil {
				applyErr = err
				return
			}
			r.coreMu.RLock()
			s, res, err := r.core.Apply(plan.Plan, runID, state, evJSON, false)
			r.coreMu.RUnlock()
			if err != nil {
				applyErr = err
				return
			}
			if res.Ignored {
				return
			}
			if isOutcome(ev) {
				appliedOutcome[ev.Act] = true
			}
			state = s
			recorded = append(recorded, evJSON)
			status, output, errMsg = res.Status, res.Output, res.Error
			for _, c := range res.Commands {
				commands = append(commands, c)
				// A real step's intent, committed with what dispatched it if
				// it passes its limits at once; else once it does (ADR 0085).
				// None once the runtime stops: the step does not start here.
				if c.Kind == "dispatch" && c.Effect == "real" {
					if !held {
						if held = r.begin(); !held {
							continue
						}
					}
					k := stepKey(c.Act, c.Attempt)
					if _, ok := admitted[k]; !ok && r.admitNow != nil {
						finish := r.admitNow(runID, c)
						if finish == nil {
							continue
						}
						admitted[k] = finish
					}
					withIntent[k] = true
					apply(wasmcore.Event{Kind: "intent", At: ev.At, Act: c.Act, Attempt: c.Attempt})
				}
			}
		}
		for _, ev := range events {
			apply(ev)
		}
		if applyErr != nil {
			return nil, applyErr
		}
		endLeases, err := endedLeases(endLeases, appliedOutcome, state)
		if err != nil {
			return nil, err
		}
		if len(recorded) == 0 {
			ch := &Changes{EndLeases: endLeases, Generation: runGen}
			if adopt {
				ch.Row, ch.AdoptGeneration = adopted(row, runGen), true
			}
			return ch, nil
		}
		applied = true
		at := r.now()
		if start != nil {
			at = start.at
		}
		next := &RunRow{ID: runID, Plan: plan.Name, Hash: plan.Hash, State: state, Status: status, Output: output, Error: errMsg, UpdatedAt: at, Generation: runGen}
		if row != nil {
			next.Input, next.CreatedAt, next.Parent, next.Workflow, next.Meta = row.Input, row.CreatedAt, row.Parent, row.Workflow, row.Meta
			next.ParentGeneration, next.InputDigestVersion, next.InputDigest = row.ParentGeneration, row.InputDigestVersion, row.InputDigest
		} else {
			next.Input, next.CreatedAt, next.Parent, next.Workflow, next.Meta = events[0].Data, at, start.parent, start.workflow, start.meta
			next.ParentGeneration, next.InputDigestVersion, next.InputDigest = start.parentGen, inputDigestVersion, start.request.digest
			if next.Input == nil {
				next.Input = json.RawMessage("null")
			}
		}
		ch := &Changes{Events: recorded, Row: next, EndLeases: endLeases, Clear: doneStatus[status], Generation: runGen, AdoptGeneration: adopt}
		// Only a newly recorded outcome is settled. If COMMIT succeeded but its
		// answer was lost, the retry sees an ignored event and must not settle twice.
		ch.SharedRates = append(ch.SharedRates, rates...)
		if row == nil && start.guardParent {
			ch.GuardParent = start.parent
		}
		if row == nil && start.parentGen != "" {
			ch.GuardParentGeneration = start.parentGen
		}
		if next.Workflow != "" && doneStatus[status] {
			ch.GuardTreeSettled = true
		}
		if row == nil && start.drive != 0 && !ch.Clear {
			// Driven by this process from its start (ADR 0059).
			ch.SetLeases = append(ch.SetLeases, LeaseRow{Run: runID, Act: 0, Attempt: start.drive, Owner: r.owner, Until: at + r.leaseMs, Generation: runGen})
		}
		for _, c := range commands {
			switch c.Kind {
			case "timer":
				ch.SetTimers = append(ch.SetTimers, TimerRow{Run: runID, Timer: c.Timer, Act: c.Act, At: c.At, Generation: runGen})
			case "cancel_timer":
				ch.DeleteTimers = append(ch.DeleteTimers, c.Timer)
			case "dispatch":
				// Dispatched to this process: leased to it while it runs.
				ch.SetLeases = append(ch.SetLeases, LeaseRow{Run: runID, Act: c.Act, Attempt: c.Attempt, Owner: r.owner, Until: at + r.leaseMs, Generation: runGen})
			}
		}
		was := ""
		if row != nil {
			was = row.Status
		}
		settled = settledStatus(status) && status != was
		ch.Notify = settled
		if start != nil {
			reached = true // made: reached by the replay that made it
		}
		if settled && next.Parent != "" && r.leaseParents {
			// Its workflow is to be driven on: by this process, or, if it
			// stops first, by whichever takes the lease up (ADR 0059). Left
			// out only if a replay here is sure to read it, under a drive
			// lease that is still this process's (ADR 0107).
			ch.ReadBy, ch.ReadNested = r.readerOf(runID, next.ParentGeneration, own)
			token, tokenErr := r.random.token()
			if tokenErr != nil {
				return nil, tokenErr
			}
			ch.SetLeases = append(ch.SetLeases, LeaseRow{Run: next.Parent, Act: 0, Attempt: token, Until: at + r.leaseMs, Generation: next.ParentGeneration})
		}
		newRow, changes = next, ch
		if start != nil && start.genOut != nil {
			*start.genOut = runGen
		}
		return ch, nil
	})
	if err == nil && !stale && reached && start != nil && start.reach != nil && !start.reach.on {
		// Committed: the reach is published, before what the run does next
		// (its step, carried out below) can settle it or be recovered.
		r.reach(runID, start.reach.gen, true)
		start.reach.on = true
		if start.workflow == "" {
			r.reads(runID, start.reach, false)
		}
	}
	closed := !held && r.isClosed()
	for k, finish := range admitted {
		if err == nil && !closed && withIntent[k] && dispatches(commands, k) {
			r.atOnceMu.Lock()
			if r.atOnce == nil {
				r.atOnce = map[string]func(*result){}
			}
			r.atOnce[runID+"\x00"+runGen+"\x00"+k] = finish
			r.atOnceMu.Unlock()
			continue
		}
		finish(&result{})
	}
	if err != nil {
		return processReport{}, err
	}
	if stale {
		r.logger.Warn("kairo: work for an earlier run of the id changed nothing (ADR 0097)", "run", runID)
		return processReport{}, fmt.Errorf("%w: %s", errStaleRun, runID)
	}
	if closed {
		return processReport{existing: existing, applied: applied}, nil
	}
	// The steps with their intent recorded are handed over first, to start
	// after the rest: a close, even one the observer calls, waits for them
	// and not for this.
	if held {
		rest := make(chan struct{})
		defer close(rest)
		for _, c := range commands {
			if c.Kind == "dispatch" && withIntent[stepKey(c.Act, c.Attempt)] {
				r.track(runID, func() {
					select {
					case <-rest:
					case <-r.closedCh:
					}
					r.dispatch(runID, runGen, c, true)
				})
			}
		}
		release()
	}
	if start != nil && !existing && newRow != nil {
		r.observe(Observation{Kind: ObsRunStarted, RunID: runID, Parent: newRow.Parent, Plan: newRow.Plan, Workflow: newRow.Workflow})
	}
	for _, c := range commands {
		if c.Kind != "dispatch" || !withIntent[stepKey(c.Act, c.Attempt)] {
			r.carryOut(runID, runGen, c)
		}
	}
	// Settled by this transaction (not a run found settled already).
	if settled && newRow != nil {
		r.observe(Observation{Kind: ObsRunSettled, RunID: runID, Parent: newRow.Parent, Plan: newRow.Plan, Workflow: newRow.Workflow,
			Status: newRow.Status, Error: newRow.Error})
		ri := info(newRow)
		ri.read = changes.Read
		r.wake(ri)
	}
	// Along the way: what no process is doing (at most once a lease period).
	if r.now()-r.lastSweep.Load() >= r.leaseMs && !r.draining.Load() && !r.isStopping() {
		r.lastSweep.Store(r.now())
		r.track("", func() {
			if err := r.tick(context.Background()); err != nil {
				r.logger.Warn("kairo: sweeping", "err", err)
			}
		})
	}
	return processReport{existing: existing, applied: applied}, nil
}

// carryOut carries out command c of the run of runID of generation gen.
// What this process keeps of it is keyed by both: a run of the id made
// again is another (ADR 0097).
func (r *runtime) carryOut(runID, gen string, c wasmcore.Command) {
	switch c.Kind {
	case "dispatch":
		r.track(runID, func() { r.dispatch(runID, gen, c, false) })
	case "timer":
		if r.manualTimers || r.draining.Load() || r.isStopping() {
			return // fired by Tick only, or by another process
		}
		key := fmt.Sprintf("%s\x00%s\x00t%d", runID, gen, c.Timer)
		t := TimerRow{Run: runID, Timer: c.Timer, Act: c.Act, At: c.At, Generation: gen}
		r.mu.Lock()
		if old := r.timers[key]; old != nil {
			old.Stop()
		}
		r.timers[key] = time.AfterFunc(time.Duration(max(0, c.At-r.now()))*time.Millisecond, func() {
			r.mu.Lock()
			delete(r.timers, key)
			closed := r.closed
			r.mu.Unlock()
			if !closed {
				r.track(runID, func() {
					if err := skipUnknownPlan(r.fire(context.Background(), t)); err != nil && !errors.Is(err, errParentNotReached) {
						r.logger.Warn("kairo: firing a timer", "run", runID, "err", err)
					}
				})
			}
		})
		r.mu.Unlock()
	case "cancel_timer":
		key := fmt.Sprintf("%s\x00%s\x00t%d", runID, gen, c.Timer)
		r.mu.Lock()
		if t := r.timers[key]; t != nil {
			t.Stop()
			delete(r.timers, key)
		}
		r.mu.Unlock()
	case "abort":
		r.mu.Lock()
		if cancel := r.running[fmt.Sprintf("%s\x00%s\x00%d", runID, gen, c.Act)]; cancel != nil {
			cancel()
		}
		r.mu.Unlock()
	}
}

// dispatch runs a dispatched step here and applies its outcome. Once the
// runtime stops, only a step whose intent is recorded with its dispatch
// starts, told to stop as those that run are.
func (r *runtime) dispatch(runID, gen string, c wasmcore.Command, intent bool) {
	r.mu.Lock()
	h := r.handler
	if h == nil || !intent && r.isStopping() {
		r.mu.Unlock()
		return
	}
	key := fmt.Sprintf("%s\x00%s\x00%d", runID, gen, c.Act)
	ctx, cancel := context.WithCancel(context.Background())
	r.running[key] = cancel
	if r.closed {
		cancel()
	}
	r.mu.Unlock()
	r.renew()
	t := task{RunID: runID, StepID: c.StepID, Act: c.Act, Attempt: c.Attempt, IdemKey: c.IdemKey,
		Action: c.Action, Destination: c.Destination, Input: c.Input, Generation: gen}
	r.observe(Observation{Kind: ObsStepStarted, RunID: runID, Action: c.Action, StepID: c.StepID, Attempt: c.Attempt})
	began := time.Now()
	var res result
	for {
		res = r.call(ctx, h, t)
		if res.dispatchErr == nil {
			break
		}
		if r.isStopping() {
			return // not started, and its intent not recorded
		}
		r.logger.Warn("kairo: admitting a step", "run", runID, "err", res.dispatchErr)
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			res = result{Err: ctx.Err().Error(), Retryable: true, ErrType: "cancelled"}
		case <-timer.C:
			if r.isClosed() {
				return
			}
			continue
		}
		break
	}
	r.observe(Observation{Kind: ObsStepFinished, RunID: runID, Action: c.Action, StepID: c.StepID, Attempt: c.Attempt,
		Status: stepStatus(res), Error: res.Err, Duration: time.Since(began)})
	if res.Pending != nil {
		// It runs elsewhere (ADR 0052): its lease goes there until its
		// outcome comes (complete) or the lease expires.
		if err := r.store.HandOver(context.Background(), LeaseRow{Run: runID, Act: c.Act, Attempt: c.Attempt,
			Owner: res.Pending.Owner, Until: r.now() + res.Pending.LeaseMs, Generation: gen}); err != nil {
			r.logger.Warn("kairo: handing over a lease", "run", runID, "err", err)
		}
		r.mu.Lock()
		delete(r.running, key)
		r.mu.Unlock()
		cancel()
		r.renew()
		return
	}
	var rates []SharedRateSettlement
	if res.sharedRate != nil {
		rates = append(rates, *res.sharedRate)
	}
	ev := outcome(res, c.Act, c.Attempt, r.now())
	for delay := 100 * time.Millisecond; !r.isClosed(); delay = min(delay*2, 5*time.Second) {
		if err := r.processOutcome(context.Background(), runID, gen, ev, rates); err == nil || errors.Is(err, errStaleRun) {
			break
		} else if !retryWorkflow(err) {
			r.logger.Warn("kairo: applying a step's outcome", "run", runID, "err", err)
			break
		} else {
			r.logger.Warn("kairo: retrying a step's outcome", "run", runID, "err", err)
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-r.closedCh:
			timer.Stop()
		}
	}
	r.mu.Lock()
	delete(r.running, key)
	r.mu.Unlock()
	cancel()
	r.renew()
}

// call runs a handler; a panic is the step's definite failure.
func (r *runtime) call(ctx context.Context, h handlerFunc, t task) (res result) {
	defer func() {
		if p := recover(); p != nil {
			res = result{Err: fmt.Sprint(p), ErrType: "panic"}
		}
	}()
	return h(ctx, t, func(data []byte) { r.publish(Chunk{RunID: t.RunID, StepID: t.StepID, Data: data}) })
}

// complete applies the outcome of a step that ran elsewhere (ADR 0052),
// to the run of generation gen only (ADR 0097; "": to none).
func (r *runtime) complete(ctx context.Context, runID string, act uint32, attempt int32, gen string, res result) error {
	r.observe(Observation{Kind: ObsStepFinished, RunID: runID, Attempt: attempt, Status: stepStatus(res), Error: res.Err})
	_, err := r.process(ctx, runID, gen, []wasmcore.Event{outcome(res, act, attempt, r.now())}, nil)
	return err
}

func outcome(res result, act uint32, attempt int32, at int64) wasmcore.Event {
	if res.Err != "" || res.Unknown {
		msg := res.Err
		if msg == "" {
			msg = "outcome unknown"
		}
		retryAfter := int64(0)
		if res.Retryable && !res.Unknown {
			retryAfter = max(res.RetryAfter, 0)
		}
		return wasmcore.Event{Kind: "step_err", At: at, Act: act, Attempt: attempt, Err: msg, Retryable: res.Retryable,
			Unknown: res.Unknown, ErrType: res.ErrType, RetryAfter: retryAfter}
	}
	if res.Wait != nil {
		return wasmcore.Event{Kind: "step_wait", At: at, Act: act, Attempt: attempt, Deadline: res.Wait.Until, Data: orNull(res.Wait.Output)}
	}
	return wasmcore.Event{Kind: "step_ok", At: at, Act: act, Attempt: attempt, Data: orNull(res.Output)}
}

func orNull(b json.RawMessage) json.RawMessage {
	if len(b) == 0 {
		return json.RawMessage("null")
	}
	return b
}

// subscribe delivers the live output of run id and of every run under it
// (ids that start with id + "/": its calls and child workflows). Chunks a
// slow subscriber cannot take are dropped.
func (r *runtime) subscribe(id string, buffer int) (<-chan Chunk, func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ch := make(chan Chunk, buffer)
	if r.closed {
		close(ch)
		return ch, func() {}
	}
	n := r.nextSub
	r.nextSub++
	r.subs[n] = &subscription{prefix: id, ch: ch}
	return ch, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if s := r.subs[n]; s != nil {
			close(s.ch)
			delete(r.subs, n)
		}
	}
}

func (r *runtime) publish(c Chunk) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.subs {
		if c.RunID == s.prefix || strings.HasPrefix(c.RunID, s.prefix+"/") {
			select {
			case s.ch <- c:
			default:
			}
		}
	}
}

func (r *runtime) nextWake(ctx context.Context) (int64, bool, error) {
	return r.store.NextWake(ctx)
}
