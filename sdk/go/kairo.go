// Package kairo is kairo's Go SDK (ADR 0058): workflows written as code,
// run by the runtime embedded in this process with a database (ADR 0051).
// The core runs here directly, not through WASM. It speaks the TypeScript
// and Python SDKs' tables, call ids and contracts, so processes of any of
// them may share one database.
//
//	k, _ := kairo.Open(ctx, kairo.Options{Store: kairo.NewSQLStore(db, kairo.SQLite)})
//	kairo.Action(k, "classify", kairo.Unprotected, func(t *kairo.TaskContext, in Req) (Verdict, error) { ... })
//	kairo.Workflow(k, "refund", func(ctx *kairo.Context, in Req) (Receipt, error) {
//		v, err := kairo.Call[Verdict](ctx, "classify", in)
//		...
//	})
//	_ = k.Start(ctx)
//	out, err := kairo.Run[Receipt](ctx, k, "refund", req, kairo.WithID("refund-o-42"))
package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/r-hashi01/kairo/internal/inputdigest"
	"io"
	"log/slog"
	"math"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/r-hashi01/kairo/httpaction"
	opmetrics "github.com/r-hashi01/kairo/metrics"
	"github.com/r-hashi01/kairo/protocol"
	"github.com/r-hashi01/kairo/wasmcore"
)

const (
	planCall     = "kairo.call/"
	planWait     = "kairo.wait/"
	planWorkflow = "kairo.workflow"
	builtinNow   = "kairo.now"
	builtinRand  = "kairo.random"
	builtinSleep = "kairo.sleep"
)

// ErrSuspended: in suspend mode, the workflow waits (a timer, a signal);
// Tick or Signal drives it on later.
var ErrSuspended = errors.New("kairo: the workflow waits")

// ErrCancelled: the workflow was cancelled. A workflow function that
// returns an error that is ErrCancelled (a cancelled call, wait or child
// workflow it did not handle) ends cancelled, not failed (ADR 0089).
var ErrCancelled = errors.New("kairo: cancelled")

// ErrStopped: the caller stopped waiting (its context ended), or the
// process is closing. The workflow is not cancelled: it goes on (ADR 0059).
var ErrStopped = errors.New("kairo: stopped waiting for the workflow")

// WorkflowRetryError asks the current workflow drive to stop without
// recording an outcome, so the same run can be replayed later (ADR 0063).
// It is distinct from Retryable, which retries one action attempt.
type WorkflowRetryError struct{ err error }

func (e *WorkflowRetryError) Error() string { return e.err.Error() }
func (e *WorkflowRetryError) Unwrap() error { return e.err }

// RetryWorkflow marks err as a transient reason to replay the workflow
// later without recording success or failure. A nil error stays nil.
func RetryWorkflow(err error) error {
	if err == nil {
		return nil
	}
	var retry *WorkflowRetryError
	if errors.As(err, &retry) {
		return err
	}
	return &WorkflowRetryError{err: err}
}

func retryWorkflow(err error) bool {
	var retry *WorkflowRetryError
	return errors.As(err, &retry)
}

// stuckDrive: err is a drive that stopped at something only a change can
// move: a replay that left its record (ADR 0084), a request refused (ADR
// 0099), a call's run not of this run, a call-id rule version not here (ADR
// 0101), or a call's result lost. Such a drive is given back to kairod without a retry: it is driven
// again when something of it happens, not at once (ADR 0060, 0063).
func stuckDrive(err error) bool {
	return err != nil && (errors.Is(err, ErrDiverged) || callRefused(err) || errors.Is(err, ErrResultLost))
}

// retryDrive: kairod is asked to drive again at once: an explicit
// RetryWorkflow or a transient error, not a stuck drive.
func retryDrive(err error) bool { return retryWorkflow(err) && !stuckDrive(err) }

// ErrTimedOut: a wait's timeout came before its signal (WaitTimeout).
var ErrTimedOut = errors.New("kairo: the wait timed out")

// ErrRunSettled: Cancel did not change the workflow because it had already
// completed or failed. A workflow already cancelled is an idempotent success
// (ADR 0061).
var ErrRunSettled = errors.New("kairo: the workflow had already settled")

// CallError is a call that did not complete: it failed (its action's
// failure, after its retries) or was cancelled (errors.Is ErrCancelled).
type CallError struct {
	RunID   string // the call's run
	Action  string // the action called ("" for a wait)
	Status  string // "failed" or "cancelled"
	Message string
	// Code is kairod's error_code: CodeRunAbandoned (errors.Is
	// ErrRunAbandoned) for a run an operator abandoned.
	Code string
}

func (e *CallError) Error() string {
	what := e.RunID
	if e.Action != "" {
		what += " (" + e.Action + ")"
	}
	if e.Message == "" {
		return "call " + what + " " + e.Status
	}
	return "call " + what + " " + e.Status + ": " + e.Message
}

func (e *CallError) Unwrap() error {
	if e.Status == "cancelled" {
		return ErrCancelled
	}
	if e.Code == CodeRunAbandoned {
		return ErrRunAbandoned
	}
	return nil
}

// WorkflowError is a workflow that failed: its function returned an error
// (Err, when it failed in this process: errors.As finds a CallError in it)
// or panicked. Message is what is recorded.
type WorkflowError struct {
	ID      string
	Message string
	Err     error
}

func (e *WorkflowError) Error() string { return "workflow " + e.ID + " failed: " + e.Message }
func (e *WorkflowError) Unwrap() error { return e.Err }

// errDrivenElsewhere: another process holds the workflow's drive lease.
var errDrivenElsewhere = errors.New("kairo: the workflow is driven by another process")

// Effect is what an action does to the world (ADR 0049).
type Effect string

const (
	// Unprotected: may run again (an LLM call, a read).
	Unprotected Effect = "unprotected"
	// Real: acts on the world (a payment, a write); recorded before it
	// runs, never run twice, stopped for review when its outcome is unknown.
	Real Effect = "real"
)

// Mode is how calls that wait behave.
type Mode int

const (
	// Wait: a call waits in this process (a resident process).
	Wait Mode = iota
	// Suspend: a call that waits makes the workflow return ErrSuspended;
	// Tick and Signal drive it on (serverless, ADR 0051).
	Suspend
)

// Forever keeps finished runs for ever (Options.KeepFinished).
const Forever time.Duration = -1

// Options configure Open.
type Options struct {
	// Store keeps the runs: NewSQLStore for SQLite or PostgreSQL, or
	// NewMemStore.
	Store Store
	Mode  Mode
	// Owner names this process in the leases (default: random). A process
	// with the name its earlier self had takes that self's steps as stopped
	// when it opens.
	Owner string
	// Lease: how long a step is leased to this process without renewal
	// (default 30s).
	Lease time.Duration
	// OwnerCheck: how often a resident process checks whether the owners
	// of other leases are gone (default: a sixth of Lease, at least 1s), to
	// take their work up before their leases expire (ADR 0086), where the
	// store can tell (SQLite files, PostgreSQL).
	OwnerCheck time.Duration
	// KeepFinished: how long a finished tree of runs is kept (ADR 0054).
	// Default: KAIRO_KEEP_FINISHED ("30m", "24h", "7d", "forever"), or 24h.
	KeepFinished time.Duration
	// Wake, in suspend mode, is told when something is next to do before
	// Run, Tick and Signal return (ADR 0053): schedule a Tick then.
	Wake func(at time.Time) error
	// Concurrency: at most this many steps of actions run here at once
	// (default: no limit). Steps over it wait, leased, for a slot.
	Concurrency int
	// DestinationLimits resolves the current limits of a destination when a
	// step is admitted (ADR 0077, 0078).
	DestinationLimits func(string) (DestinationLimits, error)
	// Logger takes what goes wrong in the runtime's background work (lease
	// renewals, sweeps, callbacks; default slog.Default()).
	Logger *slog.Logger
	// Observe, if set, is given each Observation as it happens: runs that
	// start and settle, steps' attempts that start and finish. It is called
	// on the runtime's goroutines: it must not block.
	Observe func(Observation)
	// Metrics receives non-durable, bounded-cardinality operational
	// measurements outside the runtime's execution path (ADR 0076).
	Metrics MetricSink
	// HTTP configures actions over HTTP(S) and /tick (ADR 0052, 0053).
	HTTP HTTPOptions
	// Now is the clock (tests).
	Now func() time.Time
	// Random supplies cryptographically secure bytes for generated IDs and
	// workflow fencing tokens. Nil uses crypto/rand.Reader. Tests may replace
	// it with an erroring reader.
	Random io.Reader
	// WorkerToken is kairod's worker token, if it has one (Connect only,
	// ADR 0037).
	WorkerToken string
	// ManualTimers: timers are kept in the store but not armed in this
	// process: only Tick fires them. For tests on a clock they move
	// (kairotest.New), and for schedulers that own time.
	ManualTimers bool
}

// Kairo declares actions and workflows and drives them.
type Kairo struct {
	rt       *runtime
	runs     runs    // where the runs live: rt, or remote
	remote   *remote // Connect: kairod (ADR 0058)
	mode     Mode
	wake     func(time.Time) error
	nowFn    func() time.Time
	closing  atomic.Bool
	http     HTTPOptions
	client   *http.Client
	tickSlot chan struct{}

	mu           sync.Mutex
	actions      map[string]*actionDef
	workflows    map[string]*workflowDef
	planned      map[string]bool
	driving      map[*drive]struct{}
	drivingIDs   map[string]int // the drives here of each run (driveKey)
	cancelReqs   map[string]*cancelRequest
	treeCancels  map[string]int
	redriving    map[string]bool
	again        map[string]bool
	stopHook     func()
	driveChanged chan struct{}

	draining atomic.Bool // Drain

	redriveMu   sync.Mutex
	redriveCond *sync.Cond
	redrivesN   int

	// Wait mode (ADR 0059): workflows driven in the background here (by
	// id), the sweep that takes up those whose driver stopped, and what
	// ends them when the process closes.
	owned map[string]bool
	// waking: roots wakeRoot is reading, by id.
	waking    map[string]bool
	bgCtx     context.Context
	bgCancel  context.CancelFunc
	bgWG      sync.WaitGroup
	sweepStop chan struct{}

	concurrency int
	ownerCheck  time.Duration       // Options.OwnerCheck (ADR 0086)
	slots       chan struct{}       // Concurrency (nil: no limit)
	limits      map[string]*limiter // by destination
	limitFor    func(string) (DestinationLimits, error)
	rates       SharedRateStore
}

// DestinationLimits are limits for one runtime destination. Concurrency is
// always process-local. Shared makes request, weight, and Retry-After state
// common to embedded runtimes using the same capable Store (ADR 0078).
// Zero values are unlimited.
type DestinationLimits struct {
	Concurrency    int
	RequestsPerMin int
	WeightPerMin   int
	Shared         bool
}

type drive struct {
	id        string
	cancel    context.CancelFunc
	cancelReq *cancelRequest
}

type cancelRequest struct {
	done chan struct{}
	ok   bool
}

type workflowFn func(ctx *Context, in json.RawMessage) (any, error)

// workflowDef is a workflow's versions (ADR 0060): the current one starts
// new runs; the others only finish the runs they started.
type workflowDef struct {
	versions map[string]workflowFn
	current  string
	currents int
}

// WorkflowOption configures Workflow.
type WorkflowOption func(*workflowOpts)

type workflowOpts struct {
	version  string
	draining bool
}

// WorkflowVersion names this function's version of the workflow (ADR
// 0060). A run is driven by the version it started with, to its end: a
// process drives only the runs whose version it has. Default "": none.
func WorkflowVersion(v string) WorkflowOption { return func(o *workflowOpts) { o.version = v } }

// Draining: this version only finishes the runs that started with it; new
// runs start with the workflow's current version (the one not Draining).
func Draining() WorkflowOption { return func(o *workflowOpts) { o.draining = true } }

// workflowInput is a workflow run's input, its start record: the
// workflow, its version (when it has one), the input it was given, and the
// call-id rule it starts with (ADR 0101), whatever makes it.
func workflowInput(name, version string, in json.RawMessage) map[string]any {
	m := map[string]any{"workflow": name, "input": in, callIDRuleKey: callIDRuleVersion}
	if version != "" {
		m["version"] = version
	}
	return m
}

// externallyAttached reports whether this workflow was started from outside
// another workflow with Parent (ADR 0065).
func externallyAttached(input json.RawMessage) bool {
	r, ok := inputdigest.ReadStartRecord(input)
	return ok && r.ExternalParent
}

// workflowOf reads a workflow run's input, its start record, as kairod
// reads it (inputdigest.ReadStartRecord): one without its input is not
// read (ADR 0102, decision 4); a version missing is none.
func workflowOf(input json.RawMessage) (name, version string, in json.RawMessage, ok bool) {
	r, ok := inputdigest.ReadStartRecord(input)
	if !ok {
		return "", "", nil, false
	}
	return r.Workflow, r.Version, r.Input, true
}

// fnFor is workflow name's function at version (nil: not here).
func (k *Kairo) fnFor(name, version string) workflowFn {
	k.mu.Lock()
	defer k.mu.Unlock()
	if d := k.workflows[name]; d != nil {
		return d.versions[version]
	}
	return nil
}

// currentVersion is the version new runs of workflow name start with.
func (k *Kairo) currentVersion(name string) (string, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	d := k.workflows[name]
	if d == nil || d.currents == 0 {
		return "", false
	}
	return d.current, true
}

// notHere: a workflow run whose version this process does not have
// (another process's to drive).
func notHere(name, version string) error {
	return fmt.Errorf("%w: workflow %s version %q", errUnknownPlan, name, version)
}

type actionDef struct {
	spec    map[string]any
	handler func(t *TaskContext, in json.RawMessage) (any, error)
	url     string // called over HTTP(S) (ADR 0052)
	async   bool
	limit   int // steps at once (0: no limit)
	rate    int // steps started a minute (0: no limit)
	weight  int // reported weight a minute (0: no limit)
	shared  bool
}

// Open opens the runtime on opts.Store. Declare actions and workflows, then
// Start.
func Open(ctx context.Context, opts Options) (*Kairo, error) {
	if opts.Store == nil {
		return nil, errors.New("kairo: Options.Store is required")
	}
	maxBody, err := httpaction.NormalizeMaxBody(opts.HTTP.MaxBodyBytes)
	if err != nil {
		return nil, fmt.Errorf("kairo: HTTP.MaxBodyBytes: %w", err)
	}
	opts.HTTP.MaxBodyBytes = maxBody
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	lease := opts.Lease
	if lease <= 0 {
		lease = 30 * time.Second
	}
	keep, err := keepFinished(opts.KeepFinished, os.Getenv("KAIRO_KEEP_FINISHED"))
	if err != nil {
		return nil, err
	}
	random := newRandomSource(opts.Random)
	owner := opts.Owner
	if owner == "" {
		owner, err = random.id()
		if err != nil {
			return nil, err
		}
	}
	keepMs := int64(-1)
	if keep >= 0 {
		keepMs = keep.Milliseconds()
	}
	rt := newRuntime(opts.Store, func() int64 { return nowFn().UnixMilli() }, owner, lease.Milliseconds(), keepMs, random)
	if opts.Logger != nil {
		rt.logger = opts.Logger
	}
	rt.manualTimers = opts.ManualTimers
	rt.observer = opts.Observe
	if err := rt.open(ctx, opts.Owner != ""); err != nil {
		return nil, err
	}
	rt.metrics = newMetricEmitter(opts.Metrics)
	k := &Kairo{rt: rt, mode: opts.Mode, wake: opts.Wake, nowFn: nowFn, http: opts.HTTP, actions: map[string]*actionDef{}, workflows: map[string]*workflowDef{},
		planned: map[string]bool{}, driving: map[*drive]struct{}{}, drivingIDs: map[string]int{}, cancelReqs: map[string]*cancelRequest{}, treeCancels: map[string]int{}, redriving: map[string]bool{}, again: map[string]bool{},
		owned: map[string]bool{}, waking: map[string]bool{}, concurrency: opts.Concurrency, ownerCheck: opts.OwnerCheck, limits: map[string]*limiter{}, limitFor: opts.DestinationLimits,
		tickSlot: make(chan struct{}, 1), driveChanged: make(chan struct{})}
	if rates, ok := opts.Store.(SharedRateStore); ok {
		k.rates = rates
	}
	k.tickSlot <- struct{}{}
	k.runs = rt
	// Not of Start: a workflow may run before it.
	rt.drivesHeld, rt.leaseParents = k.drivesHeld, k.mode == Suspend
	k.bgCtx, k.bgCancel = context.WithCancel(context.Background())
	k.redriveCond = sync.NewCond(&k.redriveMu)
	k.client = k.httpClient()
	return k, nil
}

var durationRE = regexp.MustCompile(`^(\d+(?:\.\d+)?)(ms|s|m|h|d)$`)

// keepFinished is opt, or KAIRO_KEEP_FINISHED (env), or 24 hours; Forever
// keeps runs for ever.
func keepFinished(opt time.Duration, env string) (time.Duration, error) {
	if opt != 0 {
		return opt, nil
	}
	if env == "" {
		return 24 * time.Hour, nil
	}
	if env == "forever" {
		return Forever, nil
	}
	m := durationRE.FindStringSubmatch(env)
	if m == nil {
		return 0, fmt.Errorf("KAIRO_KEEP_FINISHED=%s: a duration such as 30m, 24h, 7d, or forever", env)
	}
	n, _ := strconv.ParseFloat(m[1], 64)
	unit := map[string]time.Duration{"ms": time.Millisecond, "s": time.Second, "m": time.Minute, "h": time.Hour, "d": 24 * time.Hour}[m[2]]
	return time.Duration(n * float64(unit)), nil
}

// ActionOption configures an action.
type ActionOption func(spec map[string]any)

// Timeout: how long a step may run before its outcome is unknown.
func Timeout(d time.Duration) ActionOption {
	return func(s map[string]any) { s["timeout"] = d.String() }
}

// Destination: the rate-limit key (default: the action).
func Destination(name string) ActionOption {
	return func(s map[string]any) { s["destination"] = name }
}

// MaxAttempts: a step of the action is tried at most n times when it
// fails retryably (Retryable; default 3, or 1 for a Real action without
// IdempotentRetry: such a step is retried only when it did not take
// effect).
func MaxAttempts(n int) ActionOption {
	return func(s map[string]any) { s["max_attempts"] = n }
}

// Backoff: the wait before a step's second attempt, doubled for each one
// after (default 200ms).
func Backoff(d time.Duration) ActionOption {
	return func(s map[string]any) { s["backoff"] = d.String() }
}

// Limit: at most n steps of the action (of its Destination, if it has
// one) run here at once (ADR 0059).
func Limit(n int) ActionOption {
	return func(s map[string]any) { s["$limit"] = n }
}

// Rate: at most perMinute steps of the action (of its Destination) start
// here a minute, spaced evenly (ADR 0059).
func Rate(perMinute int) ActionOption {
	return func(s map[string]any) { s["$rate"] = perMinute }
}

// WeightRate limits the non-negative weight reported by completed steps
// of the destination per minute (ADR 0077).
func WeightRate(perMinute int) ActionOption {
	return func(s map[string]any) { s["$weight_rate"] = perMinute }
}

// SharedLimits makes Rate, WeightRate, and Retry-After common to embedded
// runtimes using the same SQL store. Limit remains process-local (ADR 0078).
func SharedLimits() ActionOption {
	return func(s map[string]any) { s["$shared_limits"] = true }
}

// IdempotentRetry declares that a real action may run again with the same
// idempotency key when its outcome is unknown (instead of stopping for
// review).
func IdempotentRetry() ActionOption {
	return func(s map[string]any) { s["idempotent_retry"] = true }
}

// TaskContext is what an action's handler gets: cancelled when the step is
// (a timeout, its workflow cancelled, the process closing).
type TaskContext struct {
	context.Context
	RunID, StepID, IdempotencyKey string
	Attempt                       int32
	emit                          func([]byte)
	weight                        atomic.Int64
}

// Emit sends a chunk of live output to subscribers (Kairo.Subscribe); it
// is not recorded.
func (t *TaskContext) Emit(chunk []byte) { t.emit(chunk) }

// SetWeight reports the non-negative admission weight consumed by this
// attempt (for example, provider tokens). The last call wins.
func (t *TaskContext) SetWeight(n int) {
	if n < 0 {
		panic("kairo: step weight must not be negative")
	}
	t.weight.Store(int64(n))
}

// stepError carries how a failure is to be taken.
type stepError struct {
	err        error
	retryable  bool
	unknown    bool
	retryAfter time.Duration
}

func (e *stepError) Error() string { return e.err.Error() }
func (e *stepError) Unwrap() error { return e.err }

// Retryable marks an action's failure as one that may be retried (it did
// not take effect).
func Retryable(err error) error { return &stepError{err: err, retryable: true} }

// RetryAfter marks a definite failure retryable and asks this attempt and
// the destination's other work to wait at least d (ADR 0077).
func RetryAfter(err error, d time.Duration) error {
	if err == nil {
		return nil
	}
	var se *stepError
	if errors.As(err, &se) {
		return &stepError{err: err, retryable: true, unknown: se.unknown, retryAfter: max(d, 0)}
	}
	return &stepError{err: err, retryable: true, retryAfter: max(d, 0)}
}

// Unknown marks an action's failure as an unknown outcome (it may have
// taken effect): never taken as success (invariant 5).
func Unknown(err error) error { return &stepError{err: err, unknown: true, retryable: true} }

// Action declares an action; its handler runs the steps of it here.
func Action[I, O any](k *Kairo, name string, effect Effect, fn func(t *TaskContext, in I) (O, error), opts ...ActionOption) {
	if strings.HasPrefix(name, "kairo.") {
		panic(fmt.Sprintf(`kairo: action %s: names beginning with "kairo." are kairo's`, name))
	}
	spec := map[string]any{"action": name, "effect": string(effect)}
	for _, o := range opts {
		o(spec)
	}
	u, _ := spec["$url"].(string)
	async, _ := spec["$async"].(bool)
	limit, _ := spec["$limit"].(int)
	rate, _ := spec["$rate"].(int)
	weight, _ := spec["$weight_rate"].(int)
	shared, _ := spec["$shared_limits"].(bool)
	for _, key := range []string{"$url", "$async", "$limit", "$rate", "$weight_rate", "$shared_limits"} {
		delete(spec, key)
	}
	spec["destination_from"] = "$kairo_destination"
	k.mu.Lock()
	defer k.mu.Unlock()
	k.actions[name] = &actionDef{spec: spec, url: u, async: async, limit: limit, rate: rate, weight: weight, shared: shared, handler: func(t *TaskContext, raw json.RawMessage) (any, error) {
		var in I
		if len(raw) > 0 && string(raw) != "null" {
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, fmt.Errorf("action %s: its input: %w", name, err)
			}
		}
		return fn(t, in)
	}}
}

// Workflow declares a workflow, or one of its versions (WorkflowVersion,
// Draining).
func Workflow[I, O any](k *Kairo, name string, fn func(ctx *Context, in I) (O, error), opts ...WorkflowOption) {
	var o workflowOpts
	for _, f := range opts {
		f(&o)
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	d := k.workflows[name]
	if d == nil {
		d = &workflowDef{versions: map[string]workflowFn{}}
		k.workflows[name] = d
	}
	if !o.draining {
		d.current = o.version
		d.currents++
	}
	d.versions[o.version] = func(ctx *Context, raw json.RawMessage) (any, error) {
		var in I
		if len(raw) > 0 && string(raw) != "null" {
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, fmt.Errorf("workflow %s: its input: %w", name, err)
			}
		}
		ctx.calls.start()
		return fn(ctx, in)
	}
}

// Start registers the actions and their plans, and starts running the
// actions' steps.
func (k *Kairo) Start(ctx context.Context) error {
	k.mu.Lock()
	for name, d := range k.workflows {
		if d.currents != 1 {
			k.mu.Unlock()
			return fmt.Errorf("kairo: workflow %s: %d current versions (one, the others Draining)", name, d.currents)
		}
	}
	specs := make([]map[string]any, 0, len(k.actions)+3)
	remote := false
	if k.concurrency > 0 {
		k.slots = make(chan struct{}, k.concurrency)
	}
	for name, a := range k.actions {
		if a.shared && a.async {
			k.mu.Unlock()
			return fmt.Errorf("kairo: action %s: SharedLimits does not support asynchronous URL actions", name)
		}
		if a.shared && (k.remote != nil || k.rates == nil) {
			k.mu.Unlock()
			return fmt.Errorf("kairo: action %s: SharedLimits needs an embedded runtime with a shared-rate Store", name)
		}
		if a.shared && (a.rate < 0 || a.weight < 0) {
			k.mu.Unlock()
			return fmt.Errorf("kairo: action %s: shared rates must be non-negative", name)
		}
		if a.limit > 0 || a.rate > 0 || a.weight > 0 || a.shared {
			// Actions of one destination share its limits: the strictest.
			key := destination(name, a)
			l := k.limits[key]
			if l == nil {
				l = &limiter{}
				k.limits[key] = l
			}
			l.declare(DestinationLimits{Concurrency: a.limit, RequestsPerMin: a.rate, WeightPerMin: a.weight, Shared: a.shared})
		}
		specs = append(specs, a.spec)
		if a.url != "" {
			remote = true
			if err := checkURL(a.url, k.http.AllowInsecure); err != nil {
				k.mu.Unlock()
				return err
			}
		}
	}
	k.mu.Unlock()
	if remote {
		if k.http.Secret == "" {
			return errors.New("kairo: actions with a URL need HTTP.Secret")
		}
		// An embedded runtime owns its callback endpoint. With kairod the
		// daemon supplies a capability URL on each negotiated task (ADR 0070).
		if k.remote == nil {
			if k.http.CallbackURL == "" {
				return errors.New("kairo: actions with a URL need HTTP.CallbackURL with the embedded runtime")
			}
			if err := checkURL(k.http.CallbackURL, k.http.AllowInsecure); err != nil {
				return err
			}
		}
	}
	for _, b := range []string{builtinNow, builtinRand, builtinSleep} {
		specs = append(specs, map[string]any{"action": b, "effect": "unprotected"})
	}
	js, err := json.Marshal(specs)
	if err != nil {
		return err
	}
	if err := k.rt.registerActions(js, k.serve); err != nil {
		return err
	}
	if k.remote != nil {
		// kairod runs the steps: of this process's actions, through its
		// worker connection (ADR 0058).
		if err := k.remote.start(ctx, k, specs); err != nil {
			return err
		}
	}
	for _, s := range specs {
		a := s["action"].(string)
		root := map[string]any{"kind": "step", "id": "call", "action": a,
			"input": map[string]any{"in": "$input.in", "$kairo_destination": "$input.destination"}}
		if err := k.plan(planCall+a, root, nil); err != nil {
			return err
		}
	}
	if err := k.planWorkflow(); err != nil {
		return err
	}
	k.rt.mu.Lock()
	k.rt.lostDrive, k.rt.missingPlan, k.rt.wakeTree = k.lostDrive, k.missingPlan, k.wakeTree
	// A process that lost its liveness mark may have had its work taken up
	// already: it stops, as a process that stops (ADR 0086).
	k.rt.onLost = func() {
		if k.closing.Load() {
			return
		}
		k.rt.logger.Warn("kairo: this process lost its liveness mark; it stops")
		go k.Close()
	}
	// A real step's intent goes with its dispatch only if it passes its
	// limits at once; one that waits records it once it passes (ADR 0085).
	k.rt.admitNow = k.admitNow
	k.rt.mu.Unlock()
	if k.remote != nil {
		return nil // kairod takes up what stopped processes left
	}
	if k.mode == Suspend {
		// A call that settles drives its workflow on (its id is the
		// workflow's id, "/", the call's key).
		k.stopHook = k.rt.onSettled(func(r RunInfo) {
			if i := strings.LastIndex(r.RunID, "/"); i > 0 && !r.read {
				k.redrive(r.RunID[:i])
			}
		})
		return nil
	}
	// Wait mode: a resident process takes up, once a lease period, what
	// processes that stopped left (ADR 0059): their workflows, steps and
	// timers. One goroutine for the process, not one for each run.
	k.sweepStop = make(chan struct{})
	k.bgWG.Add(1)
	go func(stop chan struct{}) {
		defer k.bgWG.Done()
		t := time.NewTicker(time.Duration(k.rt.leaseMs) * time.Millisecond)
		defer t.Stop()
		// Between sweeps: owners whose mark is gone have their work taken up
		// at once, without waiting for their leases (ADR 0086).
		check := k.ownerCheck
		if check <= 0 {
			check = max(time.Second, time.Duration(k.rt.leaseMs)*time.Millisecond/6)
		}
		owners := time.NewTicker(check)
		defer owners.Stop()
		for {
			if !k.draining.Load() { // draining: left to other processes
				if err := k.rt.tick(k.bgCtx); err != nil && k.bgCtx.Err() == nil {
					k.rt.logger.Warn("kairo: sweeping", "err", err)
				}
			}
			k.rt.recheck(k.bgCtx)
		wait:
			select {
			case <-stop:
				return
			case <-t.C:
			case <-owners.C:
				if k.draining.Load() || k.rt.live == nil {
					goto wait
				}
				took, err := k.rt.checkOwners(k.bgCtx)
				if err != nil && k.bgCtx.Err() == nil {
					k.rt.logger.Warn("kairo: checking owners", "err", err)
				}
				if !took {
					goto wait
				}
			}
		}
	}(k.sweepStop)
	return nil
}

// missingPlan registers a plan that this process has not used yet but
// another one made a run of: a wait, with its timeout (ADR 0059).
func (k *Kairo) missingPlan(name string) bool {
	rest, ok := strings.CutPrefix(name, planWait)
	if !ok {
		return false
	}
	signal, ms := rest, int64(0)
	if i := strings.LastIndex(rest, "@"); i >= 0 {
		if n, err := strconv.ParseInt(rest[i+1:], 10, 64); err == nil && n > 0 {
			signal, ms = rest[:i], n
		}
	}
	return k.plan(name, waitRoot(signal, ms), nil) == nil
}

func (k *Kairo) planWorkflow() error {
	return k.plan(planWorkflow, map[string]any{"kind": "wait", "id": "done", "signal": "done"},
		map[string]any{"started_at": map[string]any{"type": "integer", "value": 0}})
}

func (k *Kairo) plan(name string, root, vars map[string]any) error {
	k.mu.Lock()
	done := k.planned[name]
	k.mu.Unlock()
	if done {
		return nil
	}
	def := map[string]any{"name": name, "root": root}
	if vars != nil {
		def["vars"] = vars
	}
	js, err := json.Marshal(def)
	if err != nil {
		return err
	}
	if _, err := k.rt.registerPlan(js); err != nil {
		return err
	}
	if k.remote != nil {
		if err := k.remote.registerPlan(context.Background(), js); err != nil {
			return err
		}
	}
	k.mu.Lock()
	k.planned[name] = true
	k.mu.Unlock()
	return nil
}

// serve runs a dispatched step: a builtin, or a declared action.
func (k *Kairo) serve(ctx context.Context, t task, emit func([]byte)) result {
	var in struct {
		In json.RawMessage `json:"in"`
	}
	if len(t.Input) > 0 {
		_ = json.Unmarshal(t.Input, &in)
	}
	now := k.nowFn().UnixMilli()
	switch t.Action {
	case builtinNow:
		return result{Output: json.RawMessage(strconv.FormatInt(now, 10))}
	case builtinRand:
		out, _ := json.Marshal(mrand.Float64())
		return result{Output: out}
	case builtinSleep:
		// Waits in kairo, not here (ADR 0045).
		var s struct {
			Ms float64 `json:"ms"`
		}
		_ = json.Unmarshal(in.In, &s)
		return result{Wait: &waitResult{Until: now + int64(math.Round(s.Ms))}}
	}
	k.mu.Lock()
	a := k.actions[t.Action]
	k.mu.Unlock()
	if a == nil {
		return result{Err: "no action " + t.Action + " here"}
	}
	// Over a limit, the step waits here for a slot, leased (ADR 0059, 0077);
	// unless it passed at once, its intent recorded with its dispatch.
	finish := k.rt.takeAdmitted(t)
	if finish == nil {
		var err error
		if finish, err = k.admit(ctx, t.Destination, a); err != nil {
			if retryWorkflow(err) {
				return result{dispatchErr: err}
			}
			return result{Err: err.Error(), Retryable: true, ErrType: "cancelled"}
		}
		if k.remote == nil && k.rt.admitNow != nil && a.spec["effect"] == string(Real) {
			// A real step dispatched without its intent: recorded now that it
			// passed, before it acts (ADR 0085, invariant 4).
			recorded, err := k.rt.recordIntent(ctx, t)
			if errors.Is(err, errStaleRun) {
				recorded, err = false, nil // an earlier run's step (ADR 0097)
			}
			if err != nil {
				finish(&result{})
				return result{dispatchErr: RetryWorkflow(err)}
			}
			if !recorded {
				// Cancelled meanwhile, or taken up elsewhere: not this attempt's to run.
				finish(&result{})
				return result{Err: "step of " + t.Action + " is no longer dispatched here", ErrType: "cancelled"}
			}
		}
	}
	var res result
	if a.url != "" {
		res = k.callRemote(ctx, t, a, in.In)
	} else {
		tc := &TaskContext{Context: ctx, RunID: t.RunID, StepID: t.StepID, IdempotencyKey: t.IdemKey, Attempt: t.Attempt, emit: emit}
		res = k.runHandler(a, tc, t.Action, in.In)
		res.Weight = int(tc.weight.Load())
	}
	finish(&res)
	return res
}

// runHandler runs an action's handler and takes its outcome.
func (k *Kairo) runHandler(a *actionDef, tc *TaskContext, action string, in json.RawMessage) result {
	out, err := a.handler(tc, in)
	if err != nil {
		var se *stepError
		if errors.As(err, &se) {
			retryAfter := int64(0)
			if !se.unknown {
				retryAfter = max(se.retryAfter.Milliseconds(), 0)
			}
			return result{Err: err.Error(), Retryable: se.retryable, Unknown: se.unknown, ErrType: "error",
				RetryAfter: retryAfter, RateLimited: retryAfter > 0}
		}
		return result{Err: err.Error(), ErrType: "error"}
	}
	js, err := json.Marshal(out)
	if err != nil {
		return result{Err: "action " + action + ": its output: " + err.Error()}
	}
	return result{Output: js}
}

// RunOption configures Run.
type RunOption func(*runOpts)

type runOpts struct {
	id     string
	meta   map[string]any
	parent string
}

// WithID runs the workflow as execution id (an idempotency key): running it
// again resumes it, or returns its result.
func WithID(id string) RunOption { return func(o *runOpts) { o.id = id } }

// WithMeta gives the workflow's run meta, kept with it (RunInfo.Meta) and
// returned by List; set when it starts (ADR 0059).
func WithMeta(meta map[string]any) RunOption { return func(o *runOpts) { o.meta = meta } }

// Parent keeps this externally started workflow in parentID's tree. The
// parent must be an unfinished workflow in the same backend (ADR 0065, 0067).
func Parent(parentID string) RunOption { return func(o *runOpts) { o.parent = parentID } }

// Run runs workflow name, or resumes it, and returns its result: calls that
// finished return their recorded results. In wait mode the workflow is
// driven in the background (by this process, or by whichever process holds
// it): a ctx that ends returns ErrStopped and the workflow goes on. In
// suspend mode it is driven here until it waits: ErrSuspended.
func Run[O any](ctx context.Context, k *Kairo, name string, in any, opts ...RunOption) (O, error) {
	var out O
	id, token, raw, parent, gen, err := k.start(ctx, name, in, opts)
	if err != nil {
		return out, err
	}
	var res json.RawMessage
	if k.mode == Suspend {
		res, err = k.drive(ctx, id, gen, name, raw, parent, token)
		if errors.Is(err, errDrivenElsewhere) {
			err = ErrSuspended
		}
		if werr := k.wakeUp(ctx); err == nil && werr != nil {
			err = werr
		}
	} else {
		k.driveBackground(id, gen, name, raw, parent, token)
		res, err = k.runResult(ctx, id, gen)
	}
	if err != nil {
		return out, lostRun(id, err)
	}
	if len(res) > 0 && string(res) != "null" {
		err = json.Unmarshal(res, &out)
	}
	return out, err
}

// Submit starts workflow name and returns its id once the start is
// recorded, without waiting for it (ADR 0059): Await its result, from any
// process. In wait mode it is driven in the background; in suspend mode it
// is driven here until it waits. The id is an idempotency key, as in Run.
func (k *Kairo) Submit(ctx context.Context, name string, in any, opts ...RunOption) (string, error) {
	id, token, raw, parent, gen, err := k.start(ctx, name, in, opts)
	if err != nil {
		return "", err
	}
	if k.mode == Wait {
		k.driveBackground(id, gen, name, raw, parent, token)
		return id, nil
	}
	// Its outcome (suspended, failed, ...) is recorded: Await reads it.
	_, _ = k.drive(ctx, id, gen, name, raw, parent, token)
	return id, k.wakeUp(ctx)
}

// Await returns workflow id's result once it has finished. In wait mode
// it waits; a ctx that ends returns ErrStopped (the workflow goes on). In
// suspend mode it does not wait: ErrSuspended while it has not finished.
func Await[O any](ctx context.Context, k *Kairo, id string) (O, error) {
	var out O
	res, err := k.await(ctx, id)
	if err != nil {
		return out, err
	}
	if len(res) > 0 && string(res) != "null" {
		err = json.Unmarshal(res, &out)
	}
	return out, err
}

func (k *Kairo) await(ctx context.Context, id string) (json.RawMessage, error) {
	return k.awaitGen(ctx, id, "")
}

// runResult is what Run gives in wait mode, of the run its start made or
// checked the request with (gen): its result, not that of a run of the id
// made after it (ADR 0097, 0099).
func (k *Kairo) runResult(ctx context.Context, id, gen string) (json.RawMessage, error) {
	res, err := k.awaitGen(ctx, id, gen)
	return res, lostRun(id, err)
}

// lostRun is err, unless it says that the run a request made or was
// checked with (the run Run went on with) is no longer the run of its id:
// it finished, and its tree was removed. Its result is then lost: no other
// run's is returned for it (ADR 0099). The reason: no longer kept, when no
// run of the id is there (errNotKept); else another run in its place.
func lostRun(id string, err error) error {
	switch {
	case errors.Is(err, errNotKept):
		return &ResultLostError{Workflow: id, Reason: ReasonNotKept}
	case errors.Is(err, errStaleRun):
		return &ResultLostError{Workflow: id, Reason: ReasonRunReplaced}
	}
	return err
}

// awaitGen is await of the run of id of generation gen ("": the run of id
// now; on kairod, the generation kairod gave).
func (k *Kairo) awaitGen(ctx context.Context, id, gen string) (json.RawMessage, error) {
	get, waitDone := k.runs.get, k.runs.waitDone
	if gen != "" && k.remote == nil {
		get = func(ctx context.Context, id string) (RunInfo, error) { return k.rt.getGen(ctx, id, gen) }
		waitDone = func(ctx context.Context, id string) (RunInfo, error) { return k.rt.waitDoneGen(ctx, id, gen) }
	} else if gen != "" {
		get, waitDone = k.remote.ofGen(k.runs.get, gen), k.remote.ofGen(k.runs.waitDone, gen)
	}
	if k.mode == Suspend {
		ri, err := get(ctx, id)
		if err != nil {
			return nil, err
		}
		if !ri.Finished() {
			return nil, ErrSuspended
		}
		return done(id, ri)
	}
	// Until it finishes, the caller stops waiting, or the process closes.
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(k.bgCtx, cancel)()
	ri, err := waitDone(wctx, id)
	if err != nil {
		if wctx.Err() != nil {
			return nil, fmt.Errorf("workflow %s: %w", id, ErrStopped)
		}
		return nil, err
	}
	return done(id, ri)
}

// start makes workflow name's run (or finds it). A new one is leased to
// this process to drive in the same transaction: token (0: it existed).
// One found is checked with this request first, in the transaction that
// finds it (ADR 0099): refused, nothing of it changes. Embedded, a run is
// driven with its own input, not raw (runAs reads it from its row).
func (k *Kairo) start(ctx context.Context, name string, in any, opts []RunOption) (id string, token int32, raw json.RawMessage, parent, gen string, err error) {
	o := runOpts{}
	for _, f := range opts {
		f(&o)
	}
	generated := o.id == ""
	version, ok := k.currentVersion(name)
	if !ok {
		return "", 0, nil, "", "", fmt.Errorf("kairo: no workflow %s", name)
	}
	if raw, err = json.Marshal(in); err != nil {
		return "", 0, nil, "", "", err
	}
	// The request a run of the id was started for is checked with this one
	// (ADR 0099): with the JSON text the run's input keeps, not the call
	// ids' rounded form. An input with no canonical form is not submitted.
	var q *request
	if k.remote == nil {
		if q, err = newRequest(requestWorkflow, name, nil, raw); err != nil {
			return "", 0, nil, "", "", err
		}
	}
	var meta json.RawMessage
	if o.meta != nil {
		if meta, err = json.Marshal(o.meta); err != nil {
			return "", 0, nil, "", "", err
		}
	}
	if err := k.planWorkflow(); err != nil {
		return "", 0, nil, "", "", err
	}
	workflowIn := workflowInput(name, version, raw)
	var parentGen string
	needParentGen := false
	if o.parent != "" {
		workflowIn["external_parent"] = true
		// Made under the parent run of now (ADR 0097): its generation also
		// goes on the drive lease the parent gets when this one settles.
		// Read only: a parent made before generations is given one only if
		// a run is to be made under it, not for a request a run there now
		// refuses (ADR 0099).
		if k.remote == nil {
			row, err := k.rt.store.Get(ctx, o.parent)
			if err != nil {
				return "", 0, nil, "", "", err
			}
			if row != nil {
				parentGen, needParentGen = row.Generation, row.Generation == ""
			}
		} else if p, err := k.runs.get(ctx, o.parent); err == nil {
			// Attached under the parent run of now (ADR 0103); a parent that
			// is not there is refused by kairod.
			parentGen = p.kairodGen
		} else if !errors.Is(err, ErrUnknownRun) {
			return "", 0, nil, "", "", err
		}
	}
	attempts := 1
	if generated {
		attempts = generatedIDAttempts
	}
	for range attempts {
		if generated {
			o.id, err = k.rt.random.id()
			if err != nil {
				return "", 0, nil, "", "", err
			}
		}
		token, err = k.rt.random.token()
		if err != nil {
			return "", 0, nil, "", "", err
		}
		// A generated id found taken is another's: tried again, not checked.
		spec := runSpec{
			vars: map[string]any{"started_at": k.nowFn().UnixMilli()}, parent: o.parent, guardParent: o.parent != "", parentGen: parentGen, workflow: name, meta: meta, drive: token, genOut: &gen,
			request: q, check: !generated, needParentGen: needParentGen, submitted: true}
		existing, runErr := k.runs.run(ctx, planWorkflow, workflowIn, o.id, spec)
		if errors.Is(runErr, errParentGenNeeded) {
			// No run of the id: the parent is given its generation, and the
			// run made under it.
			if spec.parentGen, runErr = k.rt.ensureGeneration(ctx, o.parent); runErr == nil {
				spec.needParentGen = false
				existing, runErr = k.runs.run(ctx, planWorkflow, workflowIn, o.id, spec)
			}
		}
		if errors.Is(runErr, errStaleRun) && o.parent != "" {
			// The parent's id was used again meanwhile.
			runErr = fmt.Errorf("%w: %s: it was started again", ErrParentUnavailable, o.parent)
		}
		if runErr != nil {
			return "", 0, nil, "", "", runErr
		}
		if generated && existing {
			continue
		}
		parent = o.parent
		if existing {
			token = 0
			if k.remote == nil {
				ri, getErr := k.rt.getGen(ctx, o.id, gen)
				if getErr != nil {
					return "", 0, nil, "", "", lostRun(o.id, getErr)
				}
				if err := joinable(o.id, ri); err != nil {
					return "", 0, nil, "", "", err
				}
				parent = ri.Parent
				if o.parent != "" && o.parent != parent {
					return "", 0, nil, "", "", fmt.Errorf("%w: %s: run %s already belongs to parent %q", ErrParentUnavailable, o.parent, o.id, parent)
				}
				if parent != "" && !ri.Finished() {
					p, parentErr := k.runs.get(ctx, parent)
					if errors.Is(parentErr, ErrUnknownRun) {
						return "", 0, nil, "", "", fmt.Errorf("%w: %s: it does not exist", ErrParentUnavailable, parent)
					}
					if parentErr != nil {
						return "", 0, nil, "", "", parentErr
					}
					if p.Plan != planWorkflow || p.Workflow == "" {
						return "", 0, nil, "", "", fmt.Errorf("%w: %s: it is not a workflow", ErrParentUnavailable, parent)
					}
					if p.Finished() {
						return "", 0, nil, "", "", fmt.Errorf("%w: %s: it has finished", ErrParentUnavailable, parent)
					}
				}
			} else {
				ri, getErr := k.runs.getInput(ctx, o.id)
				if getErr == nil {
					getErr = ofKairodGen(ri, gen) // the run kairod checked
				}
				getErr = notKept(getErr, gen)
				if getErr != nil {
					return "", 0, nil, "", "", lostRun(o.id, getErr)
				}
				if err := joinable(o.id, ri); err != nil {
					return "", 0, nil, "", "", err
				}
			}
		}
		return o.id, token, raw, parent, gen, nil
	}
	return "", 0, nil, "", "", fmt.Errorf("kairo: generating id: %d consecutive collisions", generatedIDAttempts)
}

// drive runs workflow id's function here, holding its drive lease (ADR
// 0059): token is the lease set with its start, or 0 to claim it now.
// What it leaves: nothing when it finished (the lease ends with it), no
// lease when it waits (suspend mode: what it waits for drives it on), an
// expired lease when it stopped otherwise (a tick takes it up).
//
// Embedded, gen is the generation of the run of id to drive ("": the run
// of id now; ADR 0097); on kairod, the generation kairod gave.
func (k *Kairo) drive(ctx context.Context, id, gen, name string, in json.RawMessage, parent string, token int32) (json.RawMessage, error) {
	if k.remote != nil {
		// On kairod, gen ("": any) is the run kairod made or checked for
		// this request: neither the result nor the drive of a later run of
		// the id is this one's (ADR 0103).
		ri, getErr := k.runs.getInput(ctx, id)
		if getErr == nil {
			getErr = ofKairodGen(ri, gen)
		}
		if getErr = notKept(getErr, gen); getErr != nil {
			return nil, getErr
		}
		if ri.Finished() {
			return done(id, ri)
		}
		claim, _, err := k.remote.claim(ctx, id, k.supportedWorkflows(), 0)
		if errors.Is(err, ErrResumeExpired) {
			// Past kairod's retention: not driven, nothing failed (ADR
			// 0105). Reported as a stuck drive is; the caller can tell why.
			k.rt.stuck(id, err)
			if k.mode == Suspend {
				return nil, fmt.Errorf("%w: %w", ErrSuspended, err)
			}
			return nil, fmt.Errorf("workflow %s: %w: %w", id, ErrStopped, err)
		}
		if err != nil {
			return nil, err
		}
		if claim == nil {
			return nil, errDrivenElsewhere
		}
		if gen != "" && claim.Run.Generation != gen {
			_ = k.remote.release(context.Background(), *claim, true) // a later run's, for its own driver
			return nil, errStaleRun
		}
		k.remote.hold(*claim)
		res, err := k.runAs(ctx, name, in, id, parent, nil, "", "", claim.Run.Generation, nil)
		if ctx.Err() != nil || errors.Is(err, ErrStopped) {
			// Graceful process stop hands it back for replay. A crash is covered
			// by the same claim's ordinary expiry.
			_ = k.remote.release(context.Background(), *claim, true)
			return res, err
		}
		if releaseErr := k.remote.release(context.Background(), *claim, retryDrive(err)); releaseErr != nil && err == nil {
			return nil, releaseErr
		}
		if retryWorkflow(err) {
			// A stuck drive was reported (run.stuck): it is not retried, and
			// is not logged as if it were.
			if !stuckDrive(err) {
				k.rt.logger.Warn("kairo: retrying a workflow after a transient error", "workflow", id, "err", err)
			}
			if callRefused(err) || errors.Is(err, ErrResultLost) {
				// Stopped at a call or child made for another request, or at
				// a call whose result is lost: the caller can tell why, as
				// embedded.
				if k.mode == Suspend {
					return nil, fmt.Errorf("%w: %w", ErrSuspended, errors.Unwrap(err))
				}
				return nil, fmt.Errorf("workflow %s: %w: %w", id, ErrStopped, errors.Unwrap(err))
			}
			if k.mode == Suspend {
				return nil, fmt.Errorf("%w: %v", ErrSuspended, err)
			}
			return nil, fmt.Errorf("workflow %s: %w: %v", id, ErrStopped, err)
		}
		return res, err
	}
	// The drive is of one run of id: what it changes, it changes of that
	// run only (ADR 0097). runAs checks it is the run of id now.
	if gen == "" {
		var err error
		if gen, err = k.currentGen(ctx, id); err != nil {
			return nil, err
		}
	}
	k.holdDrive(id, gen)
	defer k.letDriveGo(id, gen)
	// Of a child started from outside: with its start, or as recorded.
	external := parent != "" && k.mode == Suspend
	if token == 0 {
		ri, err := k.rt.getGen(ctx, id, gen) // the run driven, not one of the id after it
		if err != nil {
			return nil, err
		}
		if ri.Finished() {
			return done(id, ri)
		}
		external = external && externallyAttached(ri.Input)
		if wname, version, _, ok := workflowOf(ri.Input); ok && k.fnFor(wname, version) == nil {
			return nil, notHere(wname, version) // not claimed: another process's
		}
		if err := k.drivable(id, ri.Input); err != nil {
			return nil, err // not claimed: of a call-id rule version not here (ADR 0101)
		}
		token, err = k.rt.random.token()
		if err != nil {
			return nil, err
		}
		now := k.rt.now()
		ok, err := k.rt.store.ClaimDrive(ctx, LeaseRow{Run: id, Attempt: token, Owner: k.rt.owner, Until: now + k.rt.leaseMs, Generation: gen}, now)
		if err != nil {
			// Claimed all the same, maybe: that lease expires, not renewed once
			// the drive let go.
			if external {
				k.later(k.rt.leaseMs+50, func() { k.redrive(id) })
			}
			return nil, err
		}
		if !ok {
			return nil, errDrivenElsewhere
		}
	}
	k.rt.driving(true)
	defer k.rt.driving(false)
	held := &driveHold{lease: LeaseRow{Run: id, Generation: gen}, child: parent != ""}
	res, err := k.runAs(ctx, name, in, id, parent, nil, gen, "", "", held)
	if err != nil {
		stopped, failed := held.hidden()
		if errors.Is(err, ErrSuspended) && failed != nil {
			err = failed
		}
		if retryWorkflow(err) {
			retryAt := k.rt.now() + k.rt.leaseMs
			// Handed to nobody, its expiry drives the replay (ADR 0063). If a
			// run settled meanwhile it is not, and expires as any other.
			if eerr := k.rt.store.HandOver(context.Background(), LeaseRow{Run: id, Attempt: token, Owner: "", Until: retryAt, Generation: gen}); eerr != nil {
				k.rt.logger.Warn("kairo: handing over a workflow for retry", "workflow", id, "err", eerr)
			}
			if external && !stuckDrive(err) {
				// A tick would leave it to who started it (ADR 0065).
				k.later(k.rt.leaseMs+50, func() { k.redrive(id) })
			}
			if !stuckDrive(err) {
				k.rt.logger.Warn("kairo: retrying a workflow after a transient error", "workflow", id, "err", err, "retry_at", time.UnixMilli(retryAt))
			}
			if k.mode == Suspend {
				if callRefused(err) || errors.Is(err, ErrResultLost) {
					// Stopped at a call or child made for another request
					// (ADR 0099), not driven by its call-id rule (ADR 0101),
					// or at a call whose result is lost: the caller can tell
					// why.
					return nil, fmt.Errorf("%w: %w", ErrSuspended, errors.Unwrap(err))
				}
				return nil, fmt.Errorf("%w: %v", ErrSuspended, err)
			}
			return nil, err
		}
		k.mu.Lock()
		// Another drive of it here has the lease from now on, or had it: the
		// token tells what settled during the later one only.
		beside := k.drivingIDs[driveKey(id, gen)] > 1
		if stopped && ctx.Err() != nil && k.mode == Suspend {
			k.again[id] = true // its caller left, not the process (letDriveGo)
		}
		k.mu.Unlock()
		k.endDrive(id, gen, token, !errors.Is(err, ErrSuspended) || stopped || beside)
	}
	return res, err
}

// endDrive ends this process's drive lease on workflow id (Store.EndDrive).
// One the store did not end is ended later, until the process closes.
func (k *Kairo) endDrive(id, gen string, token int32, resume bool) {
	err := k.rt.store.EndDrive(context.Background(), LeaseRow{Run: id, Owner: k.rt.owner, Attempt: token, Generation: gen}, k.rt.now(), resume)
	if err != nil {
		k.rt.logger.Warn("kairo: ending a drive lease", "workflow", id, "err", err)
		k.later(k.rt.leaseMs/3, func() { k.endDrive(id, gen, token, resume) })
	}
}

// later does fn ms from now, unless the process closes first.
func (k *Kairo) later(ms int64, fn func()) {
	time.AfterFunc(time.Duration(max(ms, 10))*time.Millisecond, func() {
		k.mu.Lock()
		if k.closing.Load() {
			k.mu.Unlock()
			return
		}
		k.bgWG.Add(1)
		k.mu.Unlock()
		defer k.bgWG.Done()
		fn()
	})
}

// holdDrive counts a drive of the run of id of generation gen here, until
// letDriveGo: a request to drive it on meanwhile is kept for its end.
func (k *Kairo) holdDrive(id, gen string) {
	k.mu.Lock()
	k.drivingIDs[driveKey(id, gen)]++
	k.mu.Unlock()
}

// drivesHeld are the workflows driven here (their ids).
func (k *Kairo) drivesHeld() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	ids := make([]string, 0, len(k.drivingIDs))
	for key := range k.drivingIDs {
		id, _, _ := strings.Cut(key, "\x00")
		ids = append(ids, id)
	}
	return ids
}

func (k *Kairo) letDriveGo(id, gen string) {
	k.mu.Lock()
	key := driveKey(id, gen)
	k.drivingIDs[key]--
	asked := false
	if k.drivingIDs[key] == 0 {
		delete(k.drivingIDs, key)
		// Of a redrive that goes on by itself, or asked during this drive.
		asked = k.again[id] && !k.redriving[id]
	}
	k.mu.Unlock()
	if asked {
		k.redrive(id)
	}
}

func (k *Kairo) supportedWorkflows() map[string][]string {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := make(map[string][]string, len(k.workflows))
	for name, d := range k.workflows {
		versions := make([]string, 0, len(d.versions))
		for version := range d.versions {
			versions = append(versions, version)
		}
		sort.Strings(versions)
		out[name] = versions
	}
	return out
}

// runChildAs creates/reaches a child before claiming it. Top-level Run has
// already done that in start; a Child call reaches it during parent replay.
// parentGen is the generation of the parent run driven (ADR 0097), and under
// the drive its replay runs in (Context.drive).
func (k *Kairo) runChildAs(ctx context.Context, name string, in json.RawMessage, id, parent, parentGen string, under *driveHold, parentCancelled func() bool) (json.RawMessage, error) {
	if k.remote == nil {
		return k.runAs(ctx, name, in, id, parent, parentCancelled, "", parentGen, "", under)
	}
	version, ok := k.currentVersion(name)
	if !ok {
		return nil, fmt.Errorf("kairo: no workflow %s", name)
	}
	if err := k.planWorkflow(); err != nil {
		return nil, err
	}
	token, err := k.rt.random.token()
	if err != nil {
		return nil, err
	}
	var made string // the child run kairod made or checked: its result is that run's (ADR 0103)
	if _, err := k.runs.run(ctx, planWorkflow, workflowInput(name, version, in), id, runSpec{
		vars: map[string]any{"started_at": k.nowFn().UnixMilli()}, parent: parent, parentGen: parentGen, drive: token, genOut: &made,
	}); err != nil {
		return nil, err
	}
	claim, _, err := k.remote.claim(ctx, id, k.supportedWorkflows(), 0)
	if err != nil {
		return nil, err
	}
	if claim == nil {
		// Not to drive: finished (its result is taken, of the run kairod
		// checked, ADR 0099, 0103), or driven by another process.
		info, readErr := k.remote.ofGen(k.runs.get, made)(ctx, id)
		if readErr != nil {
			return nil, readErr
		}
		if info.Finished() {
			return done(id, info)
		}
		return nil, errDrivenElsewhere
	}
	if made != "" && claim.Run.Generation != made {
		// A later run of the child's id: handed back, not driven for this
		// call, whose result is lost (Child's lostCall).
		_ = k.remote.release(context.Background(), *claim, true)
		return nil, errStaleRun
	}
	k.remote.hold(*claim)
	res, runErr := k.runAs(ctx, name, in, id, parent, parentCancelled, "", "", claim.Run.Generation, nil)
	if ctx.Err() != nil || errors.Is(runErr, ErrStopped) {
		_ = k.remote.release(context.Background(), *claim, true)
		return res, runErr
	}
	if releaseErr := k.remote.release(context.Background(), *claim, retryDrive(runErr)); releaseErr != nil && runErr == nil {
		return nil, releaseErr
	}
	return res, runErr
}

// driveBackground, in wait mode, drives workflow id in the background,
// unless this process drives it already.
// gen: the generation of the run of id (ADR 0097): a drive here of an
// earlier run of the id does not keep it from being driven.
func (k *Kairo) driveBackground(id, gen, name string, in json.RawMessage, parent string, token int32) {
	key := driveKey(id, gen)
	k.mu.Lock()
	if k.owned[key] || k.closing.Load() {
		k.mu.Unlock()
		return
	}
	k.owned[key] = true
	k.bgWG.Add(1)
	k.mu.Unlock()
	go func() {
		defer k.bgWG.Done()
		defer func() {
			k.mu.Lock()
			delete(k.owned, key)
			k.mu.Unlock()
		}()
		_, err := k.drive(k.bgCtx, id, gen, name, in, parent, token)
		k.logDrive(id, err)
	}()
}

// logDrive logs what stopped a background drive of workflow id, unless it
// is expected: driven elsewhere, retried, stopped or cancelled, or the
// process closing.
func (k *Kairo) logDrive(id string, err error) {
	if err != nil && !errors.Is(err, errDrivenElsewhere) && !errors.Is(err, errUnknownPlan) &&
		!retryWorkflow(err) &&
		!errors.Is(err, ErrStopped) && !errors.Is(err, ErrCancelled) && k.bgCtx.Err() == nil { // not the process closing
		k.rt.logger.Warn("kairo: driving a workflow", "workflow", id, "err", err)
	}
}

// lostDrive takes up workflow l.Run, whose driver stopped (its drive lease
// expired, ADR 0059).
func (k *Kairo) lostDrive(ctx context.Context, l LeaseRow) error {
	ri, err := k.runs.get(ctx, l.Run)
	if errors.Is(err, ErrUnknownRun) || (err == nil && (ri.Plan != planWorkflow || ri.Finished() || ri.generation != l.Generation)) {
		// Nothing left to drive; or the lease is an earlier run's of the id
		// (ADR 0097).
		return k.rt.store.EndDrive(ctx, l, k.rt.now(), false)
	}
	if err != nil {
		return err
	}
	name, version, input, ok := workflowOf(ri.Input)
	if !ok {
		return nil
	}
	if externallyAttached(ri.Input) && (l.Owner != "" || l.Attempt != 0) {
		// An external re-submission is this workflow's replay reach. A drive
		// lease expiring by itself must not invent that reach (ADR 0065). One
		// left as a drive ended, for a run that settled during it, is not
		// that: the process the run settled in would have driven it on, had
		// the drive ended before (ADR 0107).
		return k.rt.store.EndDrive(ctx, l, k.rt.now(), false)
	}
	if k.fnFor(name, version) == nil {
		return notHere(name, version) // another process's
	}
	if k.mode == Suspend {
		k.redrive(l.Run)
		return nil
	}
	k.driveBackground(l.Run, l.Generation, name, input, ri.Parent, 0)
	return nil
}

// runAs drives workflow id. parentCancelled reports whether the workflow
// that made this one was cancelled in kairo (nil for a top-level one).
// Embedded, gen is the generation of the run of id to drive ("": the run
// of id now), and parentGen that of the parent run driven, for a child
// workflow it reaches (ADR 0097).
// driven, on kairod: the generation of the run kairod gave this process to
// drive (its claim). That run is found as it is, not submitted again: a
// submission naming the parent without its generation would reach it by
// the parent's id, were it unreached again by a restart (ADR 0103).
// under is the drive it is driven in (Context.drive).
func (k *Kairo) runAs(ctx context.Context, name string, in json.RawMessage, id, parent string, parentCancelled func() bool, gen, parentGen, driven string, under *driveHold) (json.RawMessage, error) {

	current, ok := k.currentVersion(name)
	if !ok {
		return nil, fmt.Errorf("kairo: no workflow %s", name)
	}
	if err := k.planWorkflow(); err != nil {
		return nil, err
	}
	// A new run starts with the current version; one that exists goes on
	// with the version it started with (ADR 0060).
	// Of a run of the id (gen given): found only if it is still there, as
	// that run; none is made for it (ADR 0097).
	// A child workflow the parent's replay reaches (embedded, gen not
	// given) is made for this request, or found and checked with it: one
	// started for another is neither driven nor its result used (ADR 0099).
	var q *request
	var reach *reachMark
	if k.remote == nil && gen == "" {
		var err error
		if q, err = newRequest(requestWorkflow, name, nil, in); err != nil {
			return nil, err
		}
		if parent != "" {
			// Reached by the parent's replay once checked, or made (ADR
			// 0062, 0099).
			reach = under.reach(parent, parentGen)
			defer k.rt.unreach(id, reach)
		}
	}
	var made string
	if k.remote == nil || driven == "" {
		if _, err := k.runs.run(ctx, planWorkflow, workflowInput(name, current, in), id, runSpec{vars: map[string]any{"started_at": k.nowFn().UnixMilli()}, parent: parent, workflow: name, parentGen: parentGen, genOut: &made, existingGen: gen,
			request: q, check: q != nil, reach: reach}); err != nil {
			return nil, err
		}
	}
	if k.remote == nil && gen == "" {
		gen = made
		if gen == "" {
			// Made before generations: given one first.
			var err error
			if gen, err = k.rt.ensureGeneration(ctx, id); err != nil {
				return nil, err
			}
		}
	}
	ri, err := k.runs.getInput(ctx, id)
	if err != nil {
		return nil, err
	}
	if k.remote == nil && (ri.generation != gen || parentGen != "" && ri.parentGeneration != parentGen) {
		return nil, fmt.Errorf("%w: workflow %s", errStaleRun, id)
	}
	if k.remote != nil && driven != "" && ri.kairodGen != driven {
		return nil, fmt.Errorf("%w: workflow %s", errStaleRun, id)
	}
	if k.remote == nil && parent != "" && reach == nil {
		// A drive of a child run: reached, as a child of the parent run it
		// was made under (ADR 0062, 0097). One the parent's replay reached
		// was published as it was checked.
		k.rt.reach(id, ri.parentGeneration, true)
		defer k.rt.reach(id, ri.parentGeneration, false)
	}
	if ri.Finished() {
		return done(id, ri)
	}
	// Driven with the workflow, version and input it started with, whoever
	// drives it, embedded or on kairod: not the input of a submission that
	// found it, even when the saved one cannot be read (ADR 0099, decision 1).
	wname, version, started, ok := workflowOf(ri.Input)
	if !ok {
		return nil, fmt.Errorf("kairo: workflow %s has no saved workflow input", id)
	}
	name, in = wname, started
	fn := k.fnFor(name, version)
	if fn == nil {
		return nil, notHere(name, version)
	}
	if err := k.drivable(id, ri.Input); err != nil {
		// A child the parent's replay reached, or a run kairod gave: of a
		// call-id rule version not here, it is not driven (ADR 0101).
		return nil, err
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d := &drive{id: id, cancel: cancel}
	k.holdDrive(id, gen)
	defer k.letDriveGo(id, gen)
	if reach != nil && k.mode == Suspend {
		// A drive lease of its own, expired, asked for a replay to reach it:
		// this one, which has read nothing yet (ADR 0107).
		if l := k.rt.takeUnreached(id); l != nil {
			if err := k.rt.store.EndDrive(ctx, *l, k.rt.now(), false); err != nil {
				return nil, err
			}
		}
	}
	k.mu.Lock()
	if req := k.cancelReqs[id]; req != nil {
		d.cancelReq = req
	}
	k.driving[d] = struct{}{}
	// Closing: Close has stopped the drives already, and would not stop this one.
	cancelling := d.cancelReq != nil || k.treeCancels[id] > 0 || k.closing.Load()
	close(k.driveChanged)
	k.driveChanged = make(chan struct{})
	k.mu.Unlock()
	if cancelling {
		cancel()
	}
	defer func() {
		k.mu.Lock()
		delete(k.driving, d)
		close(k.driveChanged)
		k.driveChanged = make(chan struct{})
		k.mu.Unlock()
	}()
	// Cancelled in kairo (its run, or a workflow above it): only then are
	// its calls cancelled. A context that ends only stops the driving here.
	var self atomic.Bool
	cancelled := func() bool {
		k.mu.Lock()
		requested := d.cancelReq != nil || k.treeCancels[id] > 0
		k.mu.Unlock()
		return self.Load() || requested || (parentCancelled != nil && parentCancelled())
	}
	if k.mode == Wait {
		// The workflow's own run ends when it is cancelled: stop the calls.
		go func() {
			if r, err := k.runs.wait(cctx, id); err == nil && r.Status == "cancelled" {
				self.Store(true)
				cancel()
			}
		}()
	}
	c := &Context{Context: cctx, k: k, id: id, gen: gen, drive: under, kairodGen: ri.kairodGen, seen: map[string]int{}, cancelled: cancelled, div: newDivergence()}
	value, err := k.callOrLeave(fn, c, in)
	if derr := c.div.diverged(); derr != nil {
		// Left its record (ADR 0084), or reached a call or child made for
		// another request (ADR 0099): nothing more was made, and no outcome
		// is recorded, even if the workflow caught the error. The drive is
		// given up for a lease period, as for a transient error (ADR 0063).
		cancel()
		k.rt.stuck(id, derr)
		return nil, RetryWorkflow(derr)
	}
	if err != nil {
		k.mu.Lock()
		cancelReq := d.cancelReq
		k.mu.Unlock()
		switch {
		case errors.Is(err, errStaleRun):
			// Driven for an earlier run of the id: it changes nothing of
			// the run of the id now (ADR 0097).
			return nil, err
		case errors.Is(err, ErrSuspended):
			return nil, ErrSuspended // goes on later
		case errors.Is(err, errUnknownPlan):
			// A child workflow of a version not here (ADR 0060): not this
			// workflow's failure; a process with both versions drives it.
			return nil, err
		case errors.Is(err, ErrEffectWeakened):
			// The call stays for an operator to resolve (ADR 0060).
			return nil, err
		case retryWorkflow(err):
			// A transient store or application error leaves this workflow and
			// its descendants unfinished for the same run's replay (ADR 0063).
			return nil, err
		case cancelReq != nil:
			<-cancelReq.done
			if cancelReq.ok {
				return k.workflowOutcome(ctx, id, gen, nil)
			}
			return nil, fmt.Errorf("workflow %s: %w", id, ErrStopped)
		case cancelled():
			if !self.Load() {
				// Cancelled with the workflow above it: so is its run.
				_ = k.cancelGen(context.Background(), id, gen)
			}
			return nil, fmt.Errorf("workflow %s: %w", id, ErrCancelled)
		case cctx.Err() != nil:
			// Not driven here any more; the workflow stays, to go on later.
			return nil, fmt.Errorf("workflow %s: %w", id, ErrStopped)
		}
		cancel() // no branch left may start another child while the tree settles
		if errors.Is(err, ErrCancelled) {
			// A cancellation the function did not handle cancels the
			// workflow, from whichever process it came (ADR 0089).
			if cerr := k.cancelTree(ctx, id, gen); cerr != nil {
				return nil, cerr
			}
			return k.workflowOutcome(ctx, id, gen, err)
		}
		if signalErr := k.finishWorkflow(ctx, id, gen, reach, map[string]any{"ok": false, "error": err.Error()}); signalErr != nil {
			return nil, signalErr
		}
		return k.workflowOutcome(ctx, id, gen, err)
	}
	js, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	cancel() // no branch left may start another child while the tree settles
	if err := k.finishWorkflow(ctx, id, gen, reach, map[string]any{"ok": true, "value": json.RawMessage(js)}); err != nil {
		return nil, err
	}
	return k.workflowOutcome(ctx, id, gen, nil)
}

// finishWorkflow closes the race between the last descendant scan and the
// terminal event. A child that entered first makes the store reject that
// event; settle it, then try the terminal transaction again (ADR 0065).
// gen: the generation of the run of id driven (ADR 0097). reach: of the
// replay of its parent that drives it, and reads how it finished (nil:
// driven on its own).
func (k *Kairo) finishWorkflow(ctx context.Context, id, gen string, reach *reachMark, payload any) error {
	if reach != nil {
		k.rt.reads(id, reach, true)
	}
	for {
		if err := k.settleDescendants(ctx, id, gen); err != nil {
			return err
		}
		var err error
		if k.remote != nil {
			err = k.remote.finish(ctx, id, payload)
		} else {
			err = k.runs.signalGen(ctx, id, gen, "done", payload)
		}
		if errors.Is(err, errChildrenUnsettled) {
			continue
		}
		return err
	}
}

// settleDescendants cancels every unfinished run under workflow id, deepest
// first, before the workflow records its own outcome (ADR 0062). Embedded,
// with gen (the generation of the run of id driven), only the runs made
// under that run (ADR 0097).
func (k *Kairo) settleDescendants(ctx context.Context, id, gen string) error {
	for {
		var rows []RunInfo
		var parentGens []string
		var walk func(string, string) error
		walk = func(parent, parentGen string) error {
			children, err := k.Children(ctx, parent)
			if err != nil {
				return err
			}
			for i := range children {
				if parentGen != "" && children[i].parentGeneration != parentGen {
					continue // made under an earlier run of the parent's id
				}
				if err := walk(children[i].RunID, children[i].generation); err != nil {
					return err
				}
				rows = append(rows, children[i])
				parentGens = append(parentGens, parentGen)
			}
			return nil
		}
		if err := walk(id, gen); err != nil {
			return err
		}
		var marked []string
		k.mu.Lock()
		if k.treeCancels == nil {
			k.treeCancels = map[string]int{}
		}
		for i := range rows {
			if rows[i].Finished() {
				continue
			}
			marked = append(marked, rows[i].RunID)
			k.treeCancels[rows[i].RunID]++
			for d := range k.driving {
				if d.id == rows[i].RunID {
					d.cancel()
				}
			}
		}
		k.mu.Unlock()
		defer func(ids []string) {
			k.mu.Lock()
			defer k.mu.Unlock()
			for _, child := range ids {
				k.treeCancels[child]--
				if k.treeCancels[child] == 0 {
					delete(k.treeCancels, child)
				}
			}
		}(marked)
		unfinished := 0
		for i := range rows {
			if rows[i].Finished() {
				continue
			}
			unfinished++
			if err := k.runs.cancelChild(ctx, rows[i].RunID, parentGens[i]); err != nil {
				if errors.Is(err, errChildrenUnsettled) {
					continue
				}
				return err
			}
			if _, err := k.runs.waitDone(ctx, rows[i].RunID); err != nil {
				return err
			}
		}
		if unfinished == 0 {
			return nil
		}
	}
}

// workflowOutcome returns only the durable outcome of id, never the local
// function's outcome when cancellation won the race (ADR 0061). cause is
// retained when this drive recorded the workflow's failure.
// Embedded, gen is the generation of the run of id driven: its outcome,
// not that of a run of the id made after it (ADR 0097).
func (k *Kairo) workflowOutcome(ctx context.Context, id, gen string, cause error) (json.RawMessage, error) {
	wait := k.runs.wait
	if gen != "" && k.remote == nil {
		wait = func(ctx context.Context, id string) (RunInfo, error) { return k.rt.waitGen(ctx, id, gen) }
	}
	ri, err := wait(ctx, id)
	if err != nil {
		return nil, err
	}
	out, err := done(id, ri)
	var we *WorkflowError
	if cause != nil && errors.As(err, &we) && we.Message == cause.Error() {
		we.Err = cause
	}
	return out, err
}

// leavable marks the context of a drive whose workflow function, and those
// of the child workflows it drives, Close leaves behind (redrive).
type leavable struct{}

// errFunctionExited: a workflow function ended its goroutine
// (runtime.Goexit). No outcome is recorded, and it is driven again later.
var errFunctionExited = RetryWorkflow(errors.New("kairo: the workflow's function ended its goroutine"))

// callOrLeave is callWorkflow, except that a function of a leavable drive is
// left behind once the process closes: it may never return. Close waits for
// its start and its calls, not for what it does between them. The drive then
// ends, as one suspended if the function's last call was, else as one
// stopped; the function makes no more calls, and what it returns is dropped.
// So it runs on a goroutine of its own, as long as it is driven.
func (k *Kairo) callOrLeave(fn workflowFn, c *Context, in json.RawMessage) (any, error) {
	if c.Value(leavable{}) == nil {
		return callWorkflow(fn, c, in)
	}
	type outcome struct {
		value any
		err   error
	}
	c.calls = newCallsUnderWay()
	returned := make(chan outcome, 1)
	go func() {
		o := outcome{err: errFunctionExited} // unless it returns, or panics
		defer func() {
			c.calls.start() // if it did not get to
			returned <- o
		}()
		o.value, o.err = callWorkflow(fn, c, in)
	}()
	select {
	case o := <-returned:
		return o.value, o.err
	case <-k.bgCtx.Done():
		select {
		case o := <-returned: // before the process closed, or as it did
			return o.value, o.err
		default:
		}
		suspended := c.calls.leave()
		<-c.Done() // it ends with bgCtx, but after it: what stopped the drive is told by it
		if suspended {
			return nil, ErrSuspended
		}
		return nil, ErrStopped
	}
}

// callWorkflow runs a workflow's function; a panic is its failure.
func callWorkflow(fn workflowFn, c *Context, in json.RawMessage) (v any, err error) {
	defer func() {
		if p := recover(); p != nil {
			v, err = nil, fmt.Errorf("workflow %s panicked: %v", c.id, p)
		}
	}()
	return fn(c, in)
}

// done is the result of a finished workflow run.
func done(id string, ri RunInfo) (json.RawMessage, error) {
	if ri.abandoned() {
		return nil, &WorkflowError{ID: id, Message: ri.Status + ": " + ri.Error, Err: ErrRunAbandoned}
	}
	if ri.trimmed {
		return nil, &ResultLostError{Workflow: id, Reason: ReasonNotKept}
	}
	if ri.Status == "cancelled" {
		return nil, fmt.Errorf("workflow %s: %w", id, ErrCancelled)
	}
	var out struct {
		Payload *struct {
			OK    bool            `json:"ok"`
			Value json.RawMessage `json:"value"`
			Error string          `json:"error"`
		} `json:"payload"`
	}
	if len(ri.Output) > 0 {
		_ = json.Unmarshal(ri.Output, &out)
	}
	if out.Payload == nil {
		return nil, &WorkflowError{ID: id, Message: ri.Status + ": " + ri.Error}
	}
	if !out.Payload.OK {
		return nil, &WorkflowError{ID: id, Message: out.Payload.Error}
	}
	return out.Payload.Value, nil
}

// callRun runs one call: a run of its own, found again by its id.
func (k *Kairo) callRun(c *Context, plan string, root map[string]any, in json.RawMessage, runID string) (json.RawMessage, error) {
	return k.callRunTo(c, plan, root, in, runID, "")
}

// callRunTo runs a call with input in: the JSON text of the call's input,
// made once (its id, its digest, its row and its handler all have that
// text, ADR 0099).
func (k *Kairo) callRunTo(c *Context, plan string, root map[string]any, in json.RawMessage, runID, destination string) (json.RawMessage, error) {
	if c.replay != nil {
		kind, name := replayCallKind(plan)
		q, err := callRequest(plan, in, destination)
		if err != nil {
			return nil, err
		}
		return c.replay.call(c, runID, kind, name, q, in)
	}
	action, isCall := strings.CutPrefix(plan, planCall)
	if err := c.keepsToRecord(runID, isCall && k.actionHasEffect(action)); err != nil {
		return nil, err
	}
	if k.draining.Load() {
		// Draining: no new call starts here (its step would be
		// dispatched); one already made is waited for as before.
		if _, err := k.runs.get(c, runID); errors.Is(err, ErrUnknownRun) {
			return nil, fmt.Errorf("call %s: %w", runID, ErrStopped)
		}
	}
	if root != nil {
		if err := k.plan(plan, root, nil); err != nil {
			return nil, err
		}
	}
	// Kept and removed with the workflow that makes it (ADR 0054).
	runInput := map[string]any{"in": in}
	if destination != "" {
		runInput["destination"] = destination
	}
	// Made for this request, or found and checked with it: call ids do not
	// tell all inputs apart (ADR 0099).
	// Reached by this replay once it is checked, or made: not before, so
	// that a call made for another request is not recovered (ADR 0062,
	// 0099).
	var q *request
	var reach *reachMark
	if k.remote == nil {
		var err error
		if q, err = callRequest(plan, in, destination); err != nil {
			return nil, err
		}
		reach = c.drive.reach(c.id, c.gen)
		defer k.rt.unreach(runID, reach)
	}
	var made string
	existing, err := k.runs.run(c, plan, runInput, runID, runSpec{parent: c.id, parentGen: c.parentGen(), genOut: &made, request: q, check: q != nil, reach: reach})
	if err != nil {
		if callRefused(err) {
			// A call this replay reached was made for another request, or
			// is not of this run: neither it goes on nor its result is used,
			// and the drive stops with it, as one that left its record (ADR
			// 0084, 0099).
			err = c.refuse(err)
		}
		return nil, err
	}
	if k.remote == nil {
		// One made before is resumed only if made under this run; and only
		// what is of the run checked (ADR 0097).
		parentGen := ""
		if existing {
			parentGen = c.gen
		}
		if err := k.rt.resumeReached(c, runID, parentGen, made); err != nil {
			return nil, c.lostCall(runID, err)
		}
	}
	// The outcome of the call made or checked, not of another run of its
	// id (ADR 0097, 0099).
	waitDone := k.runs.waitDone
	if k.remote == nil && made != "" {
		waitDone = func(ctx context.Context, id string) (RunInfo, error) { return k.rt.waitDoneGen(ctx, id, made) }
	} else if made != "" {
		waitDone = k.remote.ofGen(waitDone, made)
	}
	var r RunInfo
	if k.mode == Suspend {
		// Once what this process does for the call is done, a call still
		// going waits for a timer or a signal.
		if k.remote == nil {
			if !k.rt.quiet(runID, reach) {
				return nil, fmt.Errorf("call %s: %w", runID, ErrStopped)
			}
			if made != "" {
				r, err = k.rt.getGen(c, runID, made)
			} else {
				r, err = k.runs.get(c, runID)
			}
		} else {
			r, err = k.remote.ofGen(k.runs.waitQuiescent, made)(c, runID)
			k.remote.noteNext(r.nextAt)
		}
		if err != nil {
			return nil, c.lostCall(runID, err)
		}
		if !r.Finished() {
			// Waiting, or stopped for review until it is resolved.
			return nil, ErrSuspended
		}
	} else if r, err = waitDone(c, runID); err != nil {
		if c.Err() != nil {
			// The workflow was cancelled in kairo: so is the call. If not,
			// the workflow is only no longer driven here: the call goes on.
			if c.cancelled() {
				_ = k.runs.cancelChild(context.Background(), runID, c.gen)
				return nil, &CallError{RunID: runID, Action: calledAction(plan), Status: "cancelled"}
			}
			return nil, fmt.Errorf("call %s: %w", runID, ErrStopped)
		}
		return nil, c.lostCall(runID, err)
	}
	out, err := callResult(c.id, runID, plan, r)
	return out, c.lostCall(runID, err)
}

// callResult is what a finished call r of workflow returns. An abandoned
// run (kairod, ADR 0094) is told apart from a run whose result is no
// longer kept and from an ordinary failure, though it is trimmed and
// failed too: nothing is retried for it.
func callResult(workflow, runID, plan string, r RunInfo) (json.RawMessage, error) {
	if r.abandoned() {
		return nil, &CallError{RunID: runID, Action: calledAction(plan), Status: r.Status, Message: r.Error, Code: r.ErrorCode}
	}
	if r.trimmed {
		return nil, &ResultLostError{Workflow: workflow, Call: runID, Reason: ReasonNotKept}
	}
	if r.Status != "completed" {
		return nil, &CallError{RunID: runID, Action: calledAction(plan), Status: r.Status, Message: r.Error}
	}
	return r.Output, nil
}

// calledAction is the action a call's plan calls ("" for a wait).
func calledAction(plan string) string {
	a, _ := strings.CutPrefix(plan, planCall)
	if a == plan {
		return ""
	}
	return a
}

// Signal sends a signal to the first wait for it in workflow id that has
// not received one. A wait the workflow has not reached yet receives it
// when it does (ADR 0059): signals of one name go to its waits in order.
func (k *Kairo) Signal(ctx context.Context, id, name string, payload any) error {
	_, err := k.SendSignal(ctx, id, name, payload)
	return err
}

// ErrNotWaiting means SendSignal was asked not to send ahead and the
// workflow had no current wait for that signal (ADR 0064).
var ErrNotWaiting = errors.New("kairo: workflow is not waiting for the signal")

// SignalReceipt identifies the wait that accepted a signal. Index is the
// zero-based occurrence of WaitFor with that name. Early says this send
// created the wait before the workflow function reached it.
type SignalReceipt struct {
	RunID string
	Index int
	Early bool
}

type signalOpts struct {
	onlyIfWaiting bool
	id            string
	idSet         bool
}

// SignalOption configures SendSignal.
type SignalOption func(*signalOpts)

// OnlyIfWaiting makes SendSignal return ErrNotWaiting instead of keeping the
// signal for a future wait.
func OnlyIfWaiting() SignalOption { return func(o *signalOpts) { o.onlyIfWaiting = true } }

// SignalID reuses one logical signal identity after an ambiguous response.
// Callers retrying from another process must provide the same id (ADR 0071).
func SignalID(id string) SignalOption { return func(o *signalOpts) { o.id, o.idSet = id, true } }

// SendSignal atomically sends to the first wait for name and reports which
// one accepted it (ADR 0064, ADR 0071).
func (k *Kairo) SendSignal(ctx context.Context, id, name string, payload any, opts ...SignalOption) (SignalReceipt, error) {
	var receipt SignalReceipt
	o := signalOpts{}
	for _, opt := range opts {
		opt(&o)
	}
	if !o.idSet {
		var err error
		o.id, err = k.rt.random.id()
		if err != nil {
			return receipt, err
		}
	} else if o.id == "" || len(o.id) > 256 {
		return receipt, errors.New("kairo: signal id must be non-empty and at most 256 bytes")
	}
	if err := k.plan(planWait+name, waitRoot(name, 0), nil); err != nil {
		return receipt, err
	}
	for n := 0; ; n++ {
		runID := callID(id, planWait+name, "null", n)
		r, err := k.runs.get(ctx, runID)
		if errors.Is(err, ErrUnknownRun) {
			// Linearize "not present now" with a no-op event transaction. If
			// the workflow made the wait first, the signal is applied here.
			applied, early, applyErr := k.applySignal(ctx, runID, name, payload, o)
			if applyErr != nil {
				return receipt, applyErr
			}
			if applied {
				receipt = SignalReceipt{RunID: runID, Index: n, Early: early}
				break
			}
			if o.onlyIfWaiting {
				wf, wfErr := k.runs.get(ctx, id)
				if errors.Is(wfErr, ErrUnknownRun) || (wfErr == nil && wf.Plan != planWorkflow) {
					return receipt, fmt.Errorf("kairo: no workflow %s", id)
				}
				if wfErr != nil {
					return receipt, wfErr
				}
				return receipt, fmt.Errorf("workflow %s: %w: %s", id, ErrNotWaiting, name)
			}
			made, aheadErr := k.signalAhead(ctx, id, name, runID, payload, o.id)
			if aheadErr != nil {
				return receipt, aheadErr
			}
			if !made {
				n-- // a concurrent wait or signal made this number; inspect it
				continue
			}
			receipt = SignalReceipt{RunID: runID, Index: n, Early: true}
			break
		}
		if err != nil {
			return receipt, err
		}
		if r.Finished() {
			matched, early, matchErr := matchRecordedSignal(r.Output, payload, o)
			if matchErr != nil {
				return receipt, matchErr
			}
			if matched {
				receipt = SignalReceipt{RunID: runID, Index: n, Early: early}
				break
			}
			continue
		}
		applied, early, err := k.applySignal(ctx, runID, name, payload, o)
		if err != nil {
			return receipt, err
		}
		if applied {
			receipt = SignalReceipt{RunID: runID, Index: n, Early: early}
			break
		}
		// A concurrent signal, timeout or cancellation won. Try the next wait.
	}
	if k.mode == Suspend {
		if k.remote != nil {
			if _, err := k.remote.waitDone(ctx, receipt.RunID); err != nil {
				return SignalReceipt{}, err
			}
			if _, _, err := k.Tick(ctx); err != nil {
				return SignalReceipt{}, err
			}
			return receipt, nil
		}
		k.settle()
		if err := k.wakeUp(ctx); err != nil {
			return SignalReceipt{}, err
		}
	}
	return receipt, nil
}

func (k *Kairo) applySignal(ctx context.Context, runID, name string, payload any, o signalOpts) (bool, bool, error) {
	if k.remote != nil {
		res, err := k.remote.applySignal(ctx, runID, name, payload, o.id, o.onlyIfWaiting)
		return res.Applied, res.Early, err
	}
	// The wait's outcome keeps the logical signal ID, so a retry finds it
	// (ADR 0071; issue #102).
	applied, err := k.rt.signalApplied(ctx, runID, name, payload, signalMeta(o.id, false, o.onlyIfWaiting))
	return applied, false, err
}

// signalMeta is the "_kairo_signal" a wait's outcome keeps (ADR 0071).
func signalMeta(id string, early, onlyIfWaiting bool) json.RawMessage {
	b, _ := json.Marshal(struct {
		ID            string `json:"id"`
		Early         bool   `json:"early"`
		OnlyIfWaiting bool   `json:"only_if_waiting"`
	}{id, early, onlyIfWaiting})
	return b
}

func matchRecordedSignal(output json.RawMessage, payload any, o signalOpts) (bool, bool, error) {
	var out struct {
		Payload json.RawMessage `json:"payload"`
		Signal  *struct {
			ID            string `json:"id"`
			Early         bool   `json:"early"`
			OnlyIfWaiting bool   `json:"only_if_waiting"`
		} `json:"_kairo_signal"`
	}
	if json.Unmarshal(output, &out) != nil || out.Signal == nil || out.Signal.ID != o.id {
		return false, false, nil
	}
	want, err := json.Marshal(payload)
	if err != nil {
		return false, false, err
	}
	var a, b any
	if json.Unmarshal(out.Payload, &a) != nil || json.Unmarshal(want, &b) != nil || !reflect.DeepEqual(a, b) || out.Signal.OnlyIfWaiting != o.onlyIfWaiting {
		return false, false, fmt.Errorf("kairo: logical signal id %q conflicts with its recorded outcome", o.id)
	}
	return true, out.Signal.Early, nil
}

// signalAhead makes wait runID of workflow id, as the workflow will when
// it reaches it, with the signal applied in the same transaction.
func (k *Kairo) signalAhead(ctx context.Context, id, name, runID string, payload any, signalID string) (bool, error) {
	wf, err := k.runs.get(ctx, id)
	if errors.Is(err, ErrUnknownRun) || (err == nil && wf.Plan != planWorkflow) {
		return false, fmt.Errorf("kairo: no workflow %s", id)
	}
	if err != nil {
		return false, err
	}
	if wf.Finished() {
		return false, fmt.Errorf("kairo: workflow %s has finished", id)
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	spec := runSpec{parent: id, parentGen: wf.kairodGen}
	if k.remote == nil {
		// Made under the run of id now, and only under it (ADR 0097).
		if spec.parentGen, err = k.rt.ensureGeneration(ctx, id); err != nil {
			return false, err
		}
		if spec.parentGen == "" {
			return false, fmt.Errorf("kairo: no workflow %s", id) // removed meanwhile
		}
	}
	if k.remote != nil {
		spec.initialSignal = &remoteSignalRequest{Name: name, Payload: data, ID: signalID}
	} else {
		spec.then = []wasmcore.Event{{Kind: "signal", At: k.rt.now(), Name: name, Data: data, Meta: signalMeta(signalID, true, false)}}
	}
	if k.remote == nil {
		// Made with the request the wait's own is (ADR 0099); one there is
		// the wait's to check when the workflow reaches it.
		if spec.request, err = callRequest(planWait+name, json.RawMessage("null"), ""); err != nil {
			return false, err
		}
	}
	existing, err := k.runs.run(ctx, planWait+name, map[string]any{"in": nil}, runID, spec)
	return !existing, err
}

// waitRoot is a wait for signal name, with a timeout (ms; 0: none).
func waitRoot(name string, timeoutMs int64) map[string]any {
	root := map[string]any{"kind": "wait", "id": "w", "signal": name}
	if timeoutMs > 0 {
		root["timeout"] = strconv.FormatInt(timeoutMs, 10) + "ms"
	}
	return root
}

// Filter selects workflows for List: of Workflow, in Status, created in
// [Since, Until) (zero: unbounded), after the run After, at most Limit.
type Filter struct {
	Workflow, Status string
	Since, Until     time.Time
	After            string
	Limit            int
}

// List returns workflows started here or elsewhere (root runs: not child
// workflows, not calls), in the order they were created (ADR 0059).
func (k *Kairo) List(ctx context.Context, f Filter) ([]RunInfo, error) {
	if k.remote != nil {
		return k.remote.list(ctx, f)
	}
	lf := ListFilter{Workflow: f.Workflow, Status: f.Status, After: f.After, Limit: f.Limit}
	if !f.Since.IsZero() {
		lf.Since = f.Since.UnixMilli()
	}
	if !f.Until.IsZero() {
		lf.Until = f.Until.UnixMilli()
	}
	rows, err := k.rt.store.List(ctx, lf)
	if err != nil {
		return nil, err
	}
	out := make([]RunInfo, len(rows))
	for i := range rows {
		out[i] = info(&rows[i])
	}
	return out, nil
}

// Cancel cancels workflow id: the calls it waits for are cancelled with it.
// It returns only once the durable outcome is known. A workflow already
// cancelled is an idempotent success; one already completed or failed returns
// ErrRunSettled (ADR 0061).
func (k *Kairo) Cancel(ctx context.Context, id string) (retErr error) {
	// Stop this process's replay first, so a child cancellation cannot make
	// the function record a failure before the durable parent cancellation.
	k.mu.Lock()
	req := k.cancelReqs[id]
	created := req == nil
	if created {
		req = &cancelRequest{done: make(chan struct{})}
		k.cancelReqs[id] = req
	}
	for d := range k.driving {
		if d.id == id {
			d.cancelReq = req
			d.cancel()
			break
		}
	}
	k.mu.Unlock()
	settled := false
	if created {
		defer func() {
			req.ok = settled
			close(req.done)
			k.mu.Lock()
			if k.cancelReqs[id] == req {
				delete(k.cancelReqs, id)
			}
			k.mu.Unlock()
		}()
	}
	if err := k.cancelTree(ctx, id, ""); err != nil {
		return err
	}
	ri, err := k.runs.wait(ctx, id)
	if err != nil {
		return err
	}
	settled = true
	if ri.Status == "cancelled" {
		return nil
	}
	return fmt.Errorf("workflow %s is %s: %w", id, ri.Status, ErrRunSettled)
}

// cancelTree cancels workflow id as a tree: its unfinished descendants
// deepest first, then it, then what was made meanwhile (ADR 0062).
// Idempotent.
// gen: the generation of the run of id driven ("": the run of id now; ADR
// 0097).
func (k *Kairo) cancelTree(ctx context.Context, id, gen string) error {
	for {
		if err := k.settleDescendants(ctx, id, gen); err != nil {
			return err
		}
		err := k.cancelGen(ctx, id, gen)
		if errors.Is(err, errChildrenUnsettled) {
			continue
		}
		if err != nil {
			return err
		}
		break
	}
	return k.settleDescendants(ctx, id, gen)
}

// cancelGen cancels the run of id of generation gen ("": the run of id
// now), embedded (ADR 0097); on kairod, the run of id.
func (k *Kairo) cancelGen(ctx context.Context, id, gen string) error {
	return k.runs.cancelGen(ctx, id, gen)
}

// Get describes run id (a workflow or a call).
func (k *Kairo) Get(ctx context.Context, id string) (RunInfo, error) { return k.runs.get(ctx, id) }

// Children are the runs made by run id: a workflow's calls and child
// workflows (ADR 0058).
func (k *Kairo) Children(ctx context.Context, id string) ([]RunInfo, error) {
	if k.remote != nil {
		return k.remote.children(ctx, id)
	}
	rows, err := k.rt.store.Children(ctx, id)
	if err != nil {
		return nil, err
	}
	out := make([]RunInfo, len(rows))
	for i := range rows {
		out[i] = info(&rows[i])
	}
	return out, nil
}

// Resolve settles a call stopped for review (blocked: a real step whose
// outcome was unknown) with the output it had: it did take effect.
func (k *Kairo) Resolve(ctx context.Context, callID string, output any) error {
	if k.remote != nil {
		if err := k.remote.resolve(ctx, callID, output, ""); err != nil {
			return err
		}
		if k.mode == Suspend {
			_, _, err := k.Tick(ctx)
			return err
		}
		return nil
	}
	return k.rt.resolve(ctx, callID, output, "")
}

// ResolveFailed settles a call stopped for review as not done: it failed
// with msg.
func (k *Kairo) ResolveFailed(ctx context.Context, callID string, msg string) error {
	if msg == "" {
		msg = "resolved as failed"
	}
	if k.remote != nil {
		if err := k.remote.resolve(ctx, callID, nil, msg); err != nil {
			return err
		}
		if k.mode == Suspend {
			_, _, err := k.Tick(ctx)
			return err
		}
		return nil
	}
	return k.rt.resolve(ctx, callID, nil, msg)
}

// Subscribe delivers the live output (TaskContext.Emit) of run id and of
// every run under it, until stop is called or the process closes. Chunks a
// slow subscriber cannot take are dropped.
func (k *Kairo) Subscribe(id string) (chunks <-chan Chunk, stop func()) {
	return k.rt.subscribe(id, 256)
}

// Tick, in suspend mode, takes up due timers and steps whose process
// stopped, drives on the workflows whose calls settle, and returns once
// that is done, with when something is next to do (ok false: nothing).
func (k *Kairo) Tick(ctx context.Context) (next time.Time, ok bool, err error) {
	select {
	case <-ctx.Done():
		return time.Time{}, false, ctx.Err()
	case <-k.tickSlot:
	}
	defer func() { k.tickSlot <- struct{}{} }()
	if k.remote != nil {
		k.remote.clearDue(k.nowFn().UnixMilli())
		for {
			claim, _, claimErr := k.remote.claim(ctx, "", k.supportedWorkflows(), 0)
			if claimErr != nil {
				return time.Time{}, false, claimErr
			}
			if claim == nil {
				break
			}
			name, _, input, valid := workflowOf(claim.Run.Input)
			if !valid || k.drivable(claim.Run.RunID, claim.Run.Input) != nil {
				// Not driven here (of a call-id rule version not here, ADR
				// 0101): given back until something of it happens.
				_ = k.remote.release(context.Background(), *claim, false)
				continue
			}
			k.remote.hold(*claim)
			_, driveErr := k.runAs(ctx, name, input, claim.Run.RunID, claim.Run.Parent, nil, "", "", claim.Run.Generation, nil)
			if ctx.Err() != nil || errors.Is(driveErr, ErrStopped) {
				k.remote.drop(claim.Run.RunID)
				return time.Time{}, false, driveErr
			}
			if releaseErr := k.remote.release(context.Background(), *claim, retryDrive(driveErr)); releaseErr != nil {
				return time.Time{}, false, releaseErr
			}
			if driveErr != nil && !errors.Is(driveErr, ErrSuspended) && !retryWorkflow(driveErr) && !errors.Is(driveErr, errUnknownPlan) {
				return time.Time{}, false, driveErr
			}
		}
		at := k.remote.nextWake()
		if at == 0 {
			return time.Time{}, false, nil
		}
		next = time.UnixMilli(at)
		if k.mode == Suspend && k.wake != nil {
			if err := k.wake(next); err != nil {
				return time.Time{}, false, err
			}
		}
		return next, true, nil
	}
	if err := k.rt.tick(ctx); err != nil {
		return time.Time{}, false, err
	}
	k.settle()
	at, ok, err := k.rt.nextWake(ctx)
	if err != nil || !ok {
		return time.Time{}, false, err
	}
	if k.mode == Suspend && k.wake != nil {
		if err := k.wake(time.UnixMilli(at)); err != nil {
			return time.Time{}, false, err
		}
	}
	return time.UnixMilli(at), true, nil
}

// wakeUp, in suspend mode, tells Wake when something is next to do.
func (k *Kairo) wakeUp(ctx context.Context) error {
	if k.mode != Suspend || k.wake == nil {
		return nil
	}
	if k.remote != nil {
		if at := k.remote.nextWake(); at != 0 {
			return k.wake(time.UnixMilli(at))
		}
		return nil
	}
	at, ok, err := k.rt.nextWake(ctx)
	if err != nil || !ok {
		return err
	}
	return k.wake(time.UnixMilli(at))
}

// settle returns once the work started here and the workflows driven on
// are done.
func (k *Kairo) settle() {
	for {
		k.rt.idle()
		k.redriveMu.Lock()
		for k.redrivesN > 0 {
			k.redriveCond.Wait()
		}
		k.redriveMu.Unlock()
		k.rt.busyMu.Lock()
		idle := k.rt.busyN == 0
		k.rt.busyMu.Unlock()
		if idle {
			return
		}
	}
}

// wakeTree wakes, for a child its parent's replay has not reached, the
// drive that can reach it (ADR 0062, decision 1). In wait mode that is the
// root's: driving the child's parent (or the child) on its own would mark
// the child reached without its parent's replay (issue #193). In suspend
// mode each workflow of the tree is driven on its own, and its parent is.
func (k *Kairo) wakeTree(parent, root string) {
	if k.mode == Suspend {
		k.redrive(parent)
		return
	}
	k.wakeRoot(root)
}

// wakeRoot, in wait mode, drives root workflow id in the background, unless
// this process drives it already. As driveBackground, Close stops it and
// waits for it: a process closed while it read the root drives nothing
// (issue #193 review).
func (k *Kairo) wakeRoot(id string) {
	k.mu.Lock()
	if k.waking[id] || k.closing.Load() {
		k.mu.Unlock()
		return
	}
	k.waking[id] = true
	k.bgWG.Add(1)
	k.mu.Unlock()
	go func() {
		defer k.bgWG.Done()
		defer func() {
			k.mu.Lock()
			delete(k.waking, id)
			k.mu.Unlock()
		}()
		ri, err := k.runs.get(k.bgCtx, id)
		if err != nil || k.bgCtx.Err() != nil || ri.Plan != planWorkflow || ri.Finished() {
			return
		}
		gen := ri.generation
		if gen == "" && k.remote == nil {
			if gen, err = k.rt.ensureGeneration(k.bgCtx, id); err != nil {
				return
			}
		}
		name, _, input, ok := workflowOf(ri.Input)
		if !ok {
			return
		}
		// Driven here already: by this run's drive, not an earlier run's of
		// the id (ADR 0097).
		key := driveKey(id, gen)
		k.mu.Lock()
		if k.owned[key] || k.drivingIDs[key] > 0 || k.closing.Load() {
			k.mu.Unlock()
			return
		}
		k.owned[key] = true
		k.mu.Unlock()
		defer func() {
			k.mu.Lock()
			delete(k.owned, key)
			k.mu.Unlock()
		}()
		_, err = k.drive(k.bgCtx, id, gen, name, input, ri.Parent, 0)
		k.logDrive(id, err)
	}()
}

// driveKey keys what this process keeps of a drive of the run of id of
// generation gen (ADR 0097): a run of the id made again is another.
func driveKey(id, gen string) string { return id + "\x00" + gen }

// currentGen is the generation of the run of id now ("": none, or on
// kairod), given one first if it was made before generations (ADR 0097).
func (k *Kairo) currentGen(ctx context.Context, id string) (string, error) {
	if k.remote != nil {
		return "", nil
	}
	row, err := k.rt.store.Get(ctx, id)
	if err != nil || row == nil {
		return "", err
	}
	if row.Generation != "" {
		return row.Generation, nil
	}
	return k.rt.ensureGeneration(ctx, id)
}

// redrive, in suspend mode, drives workflow id on (again, if it is being
// driven now). As driveBackground, Close stops it and waits for it: nothing
// of it is written after Close returns (issue #273). A workflow function
// that does not return is left behind (callOrLeave).
func (k *Kairo) redrive(id string) {
	k.mu.Lock()
	if k.closing.Load() {
		k.mu.Unlock()
		return // nothing more is driven here (issue #116)
	}
	if k.redriving[id] {
		k.again[id] = true
		k.mu.Unlock()
		return
	}
	k.redriving[id] = true
	k.bgWG.Add(1)
	k.mu.Unlock()
	k.redriveMu.Lock()
	k.redrivesN++
	k.redriveMu.Unlock()
	go func() {
		defer k.bgWG.Done()
		defer func() {
			k.redriveMu.Lock()
			k.redrivesN--
			if k.redrivesN == 0 {
				k.redriveCond.Broadcast()
			}
			k.redriveMu.Unlock()
		}()
		for more := true; more; {
			k.mu.Lock()
			delete(k.again, id)
			k.mu.Unlock()
			driving := k.driveOn(id)
			// Ended, or asked again meanwhile, in one step: no request falls
			// between (issue #286). Driven here already, it goes on as that
			// drive ends (letDriveGo).
			k.mu.Lock()
			if driving != "" && k.drivingIDs[driving] > 0 {
				k.again[id] = true
				more = false
			} else {
				more = (driving != "" || k.again[id]) && !k.closing.Load()
			}
			if !more {
				delete(k.redriving, id)
			}
			k.mu.Unlock()
		}
	}()
}

// driveOn drives workflow id on, for redrive. If a drive of its run is here
// already, it does not: it returns that run's key (driveKey).
func (k *Kairo) driveOn(id string) (driving string) {
	ri, err := k.runs.get(k.bgCtx, id)
	if err != nil {
		return "" // what settled is in the store: a tick takes it up
	}
	if ri.Plan != planWorkflow || ri.Finished() {
		return ""
	}
	name, _, input, ok := workflowOf(ri.Input)
	if !ok {
		return ""
	}
	// Driven here already: by this run's drive, not an earlier run's of the
	// id (ADR 0097).
	gen := ri.generation
	if gen == "" && k.remote == nil {
		if gen, err = k.rt.ensureGeneration(k.bgCtx, id); err != nil {
			return ""
		}
	}
	k.mu.Lock()
	here := k.drivingIDs[driveKey(id, gen)] > 0
	k.mu.Unlock()
	if here {
		return driveKey(id, gen)
	}
	// Suspended again, failed (recorded), cancelled, of a version not here,
	// or driven elsewhere: that process sees that a run settled (ADR 0107).
	_, _ = k.drive(context.WithValue(k.bgCtx, leavable{}, true), id, gen, name, input, ri.Parent, 0)
	return ""
}

// Drain stops this process at the edges of its steps, before Close: no
// new step starts here (a workflow driven here stops at its next call, to
// go on where it is driven next; timers and sweeps are left to a tick
// here or elsewhere), and the steps already running run to their end and
// have their outcomes recorded. It returns once they have, or when ctx
// ends: Close then stops what still runs, as a process that stops (a real
// step then waits for review in the next process). Draining has begun when
// Drain returns, whatever ctx did; it may be called again to wait. After
// Drain, Close.
func (k *Kairo) Drain(ctx context.Context) (retErr error) {
	if k.rt.metrics != nil {
		started := time.Now()
		k.mu.Lock()
		drives := len(k.driving)
		k.mu.Unlock()
		tasks := 0
		if k.remote != nil {
			tasks = k.remote.inflight()
		} else {
			k.rt.mu.Lock()
			tasks = len(k.rt.running)
			k.rt.mu.Unlock()
		}
		k.rt.metrics.emit(Metric{Name: opmetrics.DrainStartingTasks, Kind: opmetrics.Histogram, Unit: "{task}", Value: float64(tasks)})
		k.rt.metrics.emit(Metric{Name: opmetrics.DrainStartingDrives, Kind: opmetrics.Histogram, Unit: "{drive}", Value: float64(drives)})
		defer func() {
			outcome := "failed"
			switch {
			case retErr == nil:
				outcome = "completed"
			case errors.Is(retErr, context.DeadlineExceeded):
				outcome = "timeout"
			case errors.Is(retErr, context.Canceled):
				outcome = "cancelled"
			case errors.Is(retErr, protocol.ErrDrainUnsupported):
				outcome = "unsupported"
			}
			labels := MetricLabels{Outcome: outcome}
			k.rt.metrics.emit(Metric{Name: opmetrics.Drain, Kind: opmetrics.Counter, Unit: "{event}", Value: 1, Labels: labels})
			k.rt.metrics.emit(Metric{Name: opmetrics.DrainDuration, Kind: opmetrics.Histogram, Unit: "s", Value: time.Since(started).Seconds(), Labels: labels})
		}()
	}
	k.draining.Store(true)
	if k.remote == nil {
		k.rt.draining.Store(true)
		k.rt.stopTimers()
	}
	k.mu.Lock()
	for d := range k.driving {
		d.cancel() // stops at its next call; its drive lease is handed over
	}
	k.mu.Unlock()
	if k.remote != nil {
		k.mu.Lock()
		drives := len(k.driving)
		k.mu.Unlock()
		k.rt.logger.Info("kairo: draining kairod worker", "worker_tasks", k.remote.inflight(), "workflow_drives", drives)
		if err := k.remote.drain(ctx); err != nil {
			k.rt.logger.Warn("kairo: draining kairod worker", "err", err)
			return err
		}
		for {
			k.mu.Lock()
			if len(k.driving) == 0 {
				k.mu.Unlock()
				k.rt.logger.Info("kairo: kairod worker drained")
				return nil
			}
			changed := k.driveChanged
			k.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-changed:
			}
		}
	}
	return k.rt.waitIdle(ctx)
}

// Close stops serving actions and driving workflows, as a process that
// stops does: the workflows it drove stay unfinished, to be resumed.
// The drive leases it held are left expired: another process takes them
// up at its next sweep or tick (ADR 0059).
// It returns once the workflows driven in the background and the steps
// running here have stopped: not to be called by one of them, nor by what
// observes them. An action's handler, and in wait mode a workflow function,
// that does not return though its context ended holds it. In suspend mode a
// workflow function is not waited for, only the calls it has under way: left
// behind, its later calls answer ErrStopped, and what it returns is dropped.
// A Run under way elsewhere is stopped, not waited for.
func (k *Kairo) Close() error {
	k.mu.Lock()
	k.closing.Store(true)
	k.mu.Unlock()
	if k.stopHook != nil {
		k.stopHook()
	}
	if k.sweepStop != nil {
		close(k.sweepStop)
	}
	k.bgCancel()
	if k.remote != nil {
		k.remote.stopStarts()
	}
	k.mu.Lock()
	for d := range k.driving {
		d.cancel()
	}
	k.mu.Unlock()
	k.rt.stop()
	k.bgWG.Wait()
	if k.remote != nil {
		k.remote.releaseAll()
	}
	err := k.rt.close()
	k.rt.metrics.close()
	return err
}

// MetricStats reports operational measurements dropped before export and
// measurements in batches whose sink failed.
func (k *Kairo) MetricStats() (dropped, failed uint64) { return k.rt.metrics.stats() }

// destination is the key an action's limits are counted by.
func destination(name string, a *actionDef) string {
	if d, ok := a.spec["destination"].(string); ok && d != "" {
		return d
	}
	return name
}

// limiter limits one runtime destination in this process (ADR 0059, 0077).
type limiter struct {
	mu          sync.Mutex
	changed     chan struct{}
	active      int
	concurrency int
	every       time.Duration
	next        time.Time
	wpm         float64
	weightCap   float64
	weight      float64
	weightAt    time.Time
	pauseUntil  time.Time
	declared    DestinationLimits
}

func (l *limiter) declare(v DestinationLimits) {
	l.mu.Lock()
	l.declared.Concurrency = stricter(l.declared.Concurrency, v.Concurrency)
	l.declared.RequestsPerMin = stricter(l.declared.RequestsPerMin, v.RequestsPerMin)
	l.declared.WeightPerMin = stricter(l.declared.WeightPerMin, v.WeightPerMin)
	l.declared.Shared = l.declared.Shared || v.Shared
	l.mu.Unlock()
}

func (l *limiter) resolve(v DestinationLimits) DestinationLimits {
	l.mu.Lock()
	defer l.mu.Unlock()
	v.Concurrency = stricter(l.declared.Concurrency, v.Concurrency)
	v.RequestsPerMin = stricter(l.declared.RequestsPerMin, v.RequestsPerMin)
	v.WeightPerMin = stricter(l.declared.WeightPerMin, v.WeightPerMin)
	v.Shared = v.Shared || l.declared.Shared
	return v
}

func (l *limiter) configure(v DestinationLimits, now time.Time) {
	l.concurrency = max(v.Concurrency, 0)
	if v.RequestsPerMin > 0 {
		l.every = time.Minute / time.Duration(v.RequestsPerMin)
	} else {
		l.every = 0
		l.next = time.Time{}
	}
	if v.WeightPerMin <= 0 {
		l.wpm, l.weightCap, l.weight = 0, 0, 0
		l.weightAt = now
		return
	}
	l.refill(now)
	wpm := float64(v.WeightPerMin) / float64(time.Minute/time.Millisecond)
	cap := max(1, float64(v.WeightPerMin)/6) // ten seconds of burst
	if l.wpm == 0 {
		l.weight = cap
	} else if l.weight > cap {
		l.weight = cap
	}
	l.wpm, l.weightCap, l.weightAt = wpm, cap, now
}

func (l *limiter) refill(now time.Time) {
	if l.wpm <= 0 {
		return
	}
	if l.weightAt.IsZero() {
		l.weightAt = now
		return
	}
	ms := float64(now.Sub(l.weightAt)) / float64(time.Millisecond)
	l.weight = min(l.weightCap, l.weight+ms*l.wpm)
	l.weightAt = now
}

func (l *limiter) wake() {
	if l.changed != nil {
		close(l.changed)
	}
	l.changed = make(chan struct{})
}

// tryAdmit is admit, if the step may start now.
func (l *limiter) tryAdmit(limits DestinationLimits) bool {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	limits.Concurrency = stricter(l.declared.Concurrency, limits.Concurrency)
	if !limits.Shared {
		limits.RequestsPerMin = stricter(l.declared.RequestsPerMin, limits.RequestsPerMin)
		limits.WeightPerMin = stricter(l.declared.WeightPerMin, limits.WeightPerMin)
	}
	l.configure(limits, now)
	at := now
	if l.pauseUntil.After(at) {
		at = l.pauseUntil
	}
	if l.next.After(at) {
		at = l.next
	}
	if l.wpm > 0 && l.weight < 0 {
		if weightAt := now.Add(durationFromMillis((-l.weight) / l.wpm)); weightAt.After(at) {
			at = weightAt
		}
	}
	if (l.concurrency > 0 && l.active >= l.concurrency) || at.After(now) {
		return false
	}
	l.active++
	if l.every > 0 {
		l.next = now.Add(l.every)
	}
	return true
}

func (l *limiter) admit(ctx context.Context, limits DestinationLimits) error {
	for {
		now := time.Now()
		l.mu.Lock()
		limits.Concurrency = stricter(l.declared.Concurrency, limits.Concurrency)
		if !limits.Shared {
			limits.RequestsPerMin = stricter(l.declared.RequestsPerMin, limits.RequestsPerMin)
			limits.WeightPerMin = stricter(l.declared.WeightPerMin, limits.WeightPerMin)
		}
		l.configure(limits, now)
		if l.changed == nil {
			l.changed = make(chan struct{})
		}
		at := now
		if l.pauseUntil.After(at) {
			at = l.pauseUntil
		}
		if l.next.After(at) {
			at = l.next
		}
		if l.wpm > 0 && l.weight < 0 {
			weightAt := now.Add(durationFromMillis((-l.weight) / l.wpm))
			if weightAt.After(at) {
				at = weightAt
			}
		}
		full := l.concurrency > 0 && l.active >= l.concurrency
		if !full && !at.After(now) {
			l.active++
			if l.every > 0 {
				l.next = now.Add(l.every)
			}
			l.mu.Unlock()
			return nil
		}
		changed := l.changed
		l.mu.Unlock()

		var timer *time.Timer
		var timerC <-chan time.Time
		if !full {
			timer = time.NewTimer(time.Until(at))
			timerC = timer.C
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return ctx.Err()
		case <-changed:
			if timer != nil {
				timer.Stop()
			}
		case <-timerC:
		}
	}
}

func (l *limiter) finish(weight int, retryAfter time.Duration) {
	now := time.Now()
	l.mu.Lock()
	l.refill(now)
	if weight > 0 && l.wpm > 0 {
		l.weight -= float64(weight)
	}
	if retryAfter > 0 {
		until := now.Add(retryAfter)
		if until.After(l.pauseUntil) {
			l.pauseUntil = until
		}
	}
	if l.active > 0 {
		l.active--
	}
	l.wake()
	l.mu.Unlock()
}

func (l *limiter) idleAfter(now time.Time) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refill(now)
	if l.active > 0 {
		return false, 0
	}
	after := max(l.pauseUntil.Sub(now), l.next.Sub(now))
	if l.wpm > 0 && l.weight < l.weightCap {
		after = max(after, durationFromMillis((l.weightCap-l.weight)/l.wpm))
	}
	return after <= 0, after
}

func durationFromMillis(ms float64) time.Duration {
	if ms <= 0 {
		return 0
	}
	maxMs := float64(math.MaxInt64) / float64(time.Millisecond)
	if ms >= maxMs {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(ms * float64(time.Millisecond))
}

func stricter(a, b int) int {
	if a <= 0 {
		return max(b, 0)
	}
	if b <= 0 {
		return a
	}
	return min(a, b)
}

// admit waits for a step's runtime destination and the process slot.
// admitNow is admit, without waiting: what gives back the slots of the real
// step c of runID if it passes its limits at once, or nil. Dynamic limits
// (DestinationLimits) and limits shared through the store are read outside
// the dispatch's transaction, so a step with them never passes at once.
func (k *Kairo) admitNow(runID string, c wasmcore.Command) func(*result) {
	k.mu.Lock()
	a := k.actions[c.Action]
	k.mu.Unlock()
	if a == nil {
		return func(*result) {} // no limits here: serve answers that there is no such action
	}
	if k.limitFor != nil {
		return nil
	}
	dest := c.Destination
	limits := DestinationLimits{Shared: a.shared, RequestsPerMin: a.rate, WeightPerMin: a.weight}
	k.mu.Lock()
	l := k.limits[dest]
	if l == nil {
		l = &limiter{}
		k.limits[dest] = l
	}
	k.mu.Unlock()
	l.declare(DestinationLimits{Concurrency: a.limit, RequestsPerMin: a.rate, WeightPerMin: a.weight, Shared: a.shared})
	limits = l.resolve(limits)
	if limits.Shared || !l.tryAdmit(limits) {
		return nil
	}
	if k.slots != nil {
		select {
		case k.slots <- struct{}{}:
		default:
			l.finish(0, 0)
			k.retireLimiter(dest, l)
			return nil
		}
	}
	slots := k.slots
	return func(res *result) {
		if slots != nil {
			<-slots
		}
		l.finish(res.Weight, time.Duration(res.RetryAfter)*time.Millisecond)
		k.retireLimiter(dest, l)
	}
}

func (k *Kairo) admit(ctx context.Context, dest string, a *actionDef) (finish func(*result), err error) {
	var held []chan struct{}
	releaseSlots := func() {
		for _, s := range held {
			<-s
		}
	}
	take := func(s chan struct{}) error {
		select {
		case s <- struct{}{}:
			held = append(held, s)
			return nil
		case <-ctx.Done():
			releaseSlots()
			return ctx.Err()
		}
	}
	limits := DestinationLimits{}
	if k.limitFor != nil {
		dynamic, e := k.limitFor(dest)
		if e != nil {
			return nil, e
		}
		limits = dynamic
	}
	limits.Shared = limits.Shared || a.shared
	limits.RequestsPerMin = stricter(limits.RequestsPerMin, a.rate)
	limits.WeightPerMin = stricter(limits.WeightPerMin, a.weight)
	k.mu.Lock()
	l := k.limits[dest]
	if l == nil {
		l = &limiter{}
		k.limits[dest] = l
	}
	k.mu.Unlock()
	l.declare(DestinationLimits{Concurrency: a.limit, RequestsPerMin: a.rate, WeightPerMin: a.weight, Shared: a.shared})
	limits = l.resolve(limits)
	sharedLimits := limits
	if limits.Shared {
		if k.remote != nil || k.rates == nil {
			return nil, errors.New("kairo: shared destination limits need an embedded runtime with a shared-rate Store")
		}
		if limits.RequestsPerMin < 0 || limits.WeightPerMin < 0 {
			return nil, errors.New("kairo: shared destination rates must be non-negative")
		}
		for {
			wait, e := k.rates.AdmitDestination(ctx, SharedRateRequest{Destination: dest,
				RequestsPerMin: limits.RequestsPerMin, WeightPerMin: limits.WeightPerMin})
			if e != nil {
				return nil, storeRetry(ctx, e)
			}
			if wait <= 0 {
				break
			}
			t := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				t.Stop()
				return nil, ctx.Err()
			case <-t.C:
			}
		}
		// The shared store owns request/weight state; only concurrency is local.
		limits.RequestsPerMin, limits.WeightPerMin = 0, 0
	}
	if err := l.admit(ctx, limits); err != nil {
		return nil, err
	}
	if k.slots != nil {
		if err := take(k.slots); err != nil {
			l.finish(0, 0)
			return nil, err
		}
	}
	return func(res *result) {
		releaseSlots()
		if limits.Shared {
			l.finish(0, 0)
			res.sharedRate = &SharedRateSettlement{Destination: dest, RequestsPerMin: sharedLimits.RequestsPerMin,
				WeightPerMin: sharedLimits.WeightPerMin, Weight: max(res.Weight, 0), RetryAfter: time.Duration(max(res.RetryAfter, 0)) * time.Millisecond}
		} else {
			l.finish(res.Weight, time.Duration(res.RetryAfter)*time.Millisecond)
		}
		k.retireLimiter(dest, l)
	}, nil
}

func (k *Kairo) retireLimiter(dest string, l *limiter) {
	idle, after := l.idleAfter(time.Now())
	if !idle && after > 0 {
		time.AfterFunc(after+time.Millisecond, func() { k.retireLimiter(dest, l) })
		return
	}
	if !idle {
		return
	}
	k.mu.Lock()
	if k.limits[dest] == l {
		if stillIdle, _ := l.idleAfter(time.Now()); stillIdle {
			delete(k.limits, dest)
		}
	}
	k.mu.Unlock()
}
