package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Where the embedded runtime keeps runs (ADR 0051): per run its state (the
// core's encoding), its input and its events (appended only), the timers
// armed and the leases of the steps running. The tables are the
// TypeScript and Python SDKs' (sdk/ts/src/store.ts): processes of any of
// them may share one database.

// RunRow is a run as stored.
type RunRow struct {
	ID     string
	Plan   string
	Hash   string
	State  []byte
	Input  json.RawMessage // nil: NULL
	Status string
	Output json.RawMessage // nil: NULL
	Error  string
	Seq    int64 // events recorded so far
	// CreationOrder is the store-local ordinal used by Children and List
	// (ADR 0083). Zero identifies a legacy row.
	CreationOrder int64
	CreatedAt     int64
	UpdatedAt     int64
	// Parent is the run that made this one (a workflow, of its calls):
	// kept and removed with it (ADR 0054). Empty: none.
	Parent string
	// Workflow names the workflow of a workflow run (empty for a call), and
	// Meta is what the application gave it when it started (ADR 0059).
	Workflow string
	Meta     json.RawMessage // nil: NULL
	// Generation tells this run apart from earlier runs of the same id
	// (ADR 0097): random, set when the run is made. Empty: a run made
	// before generations, given one before it goes on.
	Generation string
	// ParentGeneration is Parent's Generation when this run was made under
	// it (empty: no parent, or made before generations).
	ParentGeneration string
	// InputDigestVersion is the form of InputDigest (ADR 0099): 1, the
	// digest of the request the run was made for (its kind, name and
	// input), 64 lowercase hex digits; 0, a row of the form before it
	// (written by an SDK that knows neither column), with no digest, checked
	// by the input it keeps. Both are set when the run is made and never
	// changed: a row's later writes keep them, and nothing writes them back.
	InputDigestVersion int
	InputDigest        string // empty: NULL
}

const maxCreationOrder int64 = 1<<53 - 1

var errCreationOrderExhausted = errors.New("kairo: creation order exhausted")

// ListFilter selects root runs for List (ADR 0059): those of Workflow, in
// Status, created in [Since, Until) (unix ms; 0: unbounded), after the run
// After in creation order, at most Limit.
type ListFilter struct {
	Workflow, Status string
	Since, Until     int64
	After            string
	Limit            int
}

// TimerRow is an armed timer.
type TimerRow struct {
	Run   string
	Timer uint32
	Act   uint32
	At    int64
	// Generation is the run's that armed it (ADR 0097).
	Generation string
}

// LeaseRow is a step held by a process while it runs (ADR 0051). Act 0
// (no step has it) is a workflow's drive lease (ADR 0059): the process that
// runs the workflow's function, with a token in Attempt.
type LeaseRow struct {
	Run     string
	Act     uint32
	Attempt int32
	Owner   string
	Until   int64 // unix ms: past it, the owner is taken to have stopped
	// Generation is the run's the lease is for (ADR 0097).
	Generation string
}

// Changes is what a transaction on a run writes, computed from the row as
// read.
type Changes struct {
	Events []json.RawMessage
	Row    *RunRow
	// GuardParent atomically requires this run to be an unfinished workflow
	// before a new child row is written (ADR 0065).
	GuardParent string
	// GuardParentGeneration atomically requires the new child's parent
	// (Row.Parent) to be the run of this generation (ADR 0097): a workflow
	// driven for an earlier run of its id makes no child of the current one.
	GuardParentGeneration string
	// GuardTreeSettled requires every descendant to be finished before this
	// workflow's terminal state is written (ADR 0062, 0065).
	GuardTreeSettled bool
	SetTimers        []TimerRow
	// DeleteTimers: timers of Generation that are removed.
	DeleteTimers []uint32
	// Clear drops every timer and lease of the run (it ended).
	Clear bool
	// AdoptGeneration: Row gives a run made before generations its
	// generation (ADR 0097). Its timers and leases, and its children's
	// ParentGeneration, that have none take it in the same transaction:
	// kept while the run is (removed with it), they are its.
	AdoptGeneration bool
	// SetLeases are written over the leases there, of the same generation.
	// The drive lease (act 0) of another run than the one changed is
	// different: the run settled, and its parent is to be driven on (ADR
	// 0107). Not held (none, or its Owner empty), it is left with no Owner,
	// Attempt 0 and l.Until, or its own Until if earlier. Held, by whomever,
	// expired or not, only its Attempt changes, to l.Attempt: that drive, as
	// it ends, sees that a run settled meanwhile (EndDrive). So does each drive lease held on a
	// workflow above that parent, whose replay drives the parent within its
	// own. A store that locks rows locks these from the parent up, and
	// RenewLeases must not wait for one while it has others locked.
	SetLeases []LeaseRow
	// ReadBy, if set, is the drive lease (Run, Generation, Owner) of a
	// replay that is sure to read that the run settled. If that owner still
	// holds it, read in this transaction once the run's row is locked, the
	// parent's lease in SetLeases is left out, and Read set (ADR 0107): but
	// every other lease held on that parent and above it is noted as in
	// SetLeases, for its replay may have missed it. A
	// store that knows nothing of it writes the lease each time. The replay
	// of a process that took the lease over finds the run by WithRun, and so
	// waits for the transactions on it that did not see the lease move.
	ReadBy *LeaseRow
	// ReadNested: that parent is a child itself. Else ReadBy's is the only
	// lease there is to look at.
	ReadNested bool
	// Read is set by the store: ReadBy was found held.
	Read bool
	// EndLeases: steps (acts) whose leases end; their outcome is in. Only
	// leases of Generation end (ADR 0097).
	EndLeases []uint32
	// Generation is the run's the changes are for.
	Generation string
	// Notify: the run settled; tell the listeners at commit.
	Notify      bool
	SharedRates []SharedRateSettlement
}

// SharedRateRequest asks a store to admit one start against the shared
// request and actual-weight budgets of a destination (ADR 0078).
type SharedRateRequest struct {
	Destination    string
	RequestsPerMin int
	WeightPerMin   int
}

// SharedRateSettlement records what a completed action actually consumed.
// SQL stores apply it in the same transaction as the action's outcome.
type SharedRateSettlement struct {
	Destination    string
	RequestsPerMin int
	WeightPerMin   int
	Weight         int
	RetryAfter     time.Duration
}

// SharedRateStore is the optional Store capability used by shared
// destination limits. Implementations must apply Changes.SharedRates in the
// same transaction as the other Changes (ADR 0078).
type SharedRateStore interface {
	AdmitDestination(ctx context.Context, req SharedRateRequest) (wait time.Duration, err error)
	PruneDestinationRates(ctx context.Context, limit int) (int, error)
}

// TreeRun is a run of a tree and its events, as stored (TreeStore.Tree).
type TreeRun struct {
	Run RunRow
	// Events are the run's events in the order recorded (the core's
	// encoding).
	Events []json.RawMessage
}

// TreeStore is the optional Store capability Kairo.Progress reads with
// (ADR 0088). A store without it cannot give a run's progress.
type TreeStore interface {
	// Tree returns run id and every run under it (by Parent), each with its
	// events, read in one read-only transaction: the root first, then the
	// others in creation order (as Children orders them). nil, nil: no run
	// id. It writes nothing.
	Tree(ctx context.Context, id string) ([]TreeRun, error)
}

// ErrParentUnavailable means a run cannot safely be added to the requested
// parent's tree (ADR 0065).
var ErrParentUnavailable = errors.New("kairo: parent workflow is unavailable")

// ErrResumeExpired: on kairod, a workflow not known to have started within
// kairod's IdempotencyTTL is not resumed (not driven, and no new call made
// for it): a call it made may have finished and its record gone, and would
// run again. It started earlier (ADR 0105), or kairod's records hold no
// start time for it (ADR 0106); the error says which. The workflow is left
// running, stopped; it is not failed.
// Run in suspend mode gives it with ErrSuspended (ErrStopped otherwise).
var ErrResumeExpired = errors.New("kairo: the workflow is not known to have started within kairod's retention, and is not resumed")

// ResumeExpiredError is ErrResumeExpired for a workflow: its run's id. It
// names no call: which call's record is gone, if any, is not known.
type ResumeExpiredError struct {
	Workflow string
	why      string // kairod's answer: which of the cases it is
}

func (e *ResumeExpiredError) Error() string {
	s := fmt.Sprintf("kairo: workflow %s is not known to have started within kairod's retention (IdempotencyTTL): it is not resumed, "+
		"nor any new call made for it, so that no call whose record is gone runs again; it is not failed: cancel it to end it", e.Workflow)
	if e.why != "" {
		s += " (kairod: " + e.why + ")"
	}
	return s
}

func (e *ResumeExpiredError) Is(target error) bool { return target == ErrResumeExpired }

var errChildrenUnsettled = errors.New("kairo: children changed while settling the workflow")

// errStaleRun: work for an earlier run of an id, the id since used again
// by another run (ADR 0097). It changes nothing of the current run.
var errStaleRun = errors.New("kairo: the work is for an earlier run of the same id")

// errNotKept: the run of the generation a submission was answered with (on
// kairod, the generation kairod gave) is not there any more, and no run of
// its id is: it finished, and its result is no longer kept (its retention
// ended). Its result is lost (ResultLostError, ReasonNotKept). An id never
// answered for is ErrUnknownRun instead.
var errNotKept = errors.New("kairo: the run the submission was answered with is gone, its result no longer kept")

// checkParentGeneration: a child made for the parent run of generation gen
// (ADR 0097).
func checkParentGeneration(parent *RunRow, parentID, gen string) error {
	if gen == "" || (parent != nil && parent.Generation == gen) {
		return nil
	}
	return fmt.Errorf("%w: %s", errStaleRun, parentID)
}

func checkParent(parent *RunRow, parentID, childID string) error {
	var reason string
	switch {
	case parentID == childID:
		reason = "a run cannot be its own parent"
	case parent == nil:
		reason = "it does not exist"
	case parent.Plan != planWorkflow || parent.Workflow == "":
		reason = "it is not a workflow"
	case doneStatus[parent.Status]:
		reason = "it has finished"
	default:
		return nil
	}
	return fmt.Errorf("%w: %s: %s", ErrParentUnavailable, parentID, reason)
}

// Store keeps runs. WithRun locks a run's row (nil when absent), lets fn
// compute the changes and writes them, in one transaction. GuardParent and
// GuardTreeSettled are part of that transaction's contract (ADR 0065).
// Implementations must be safe for concurrent use. Open marks operation
// errors from custom stores with RetryWorkflow; errors returned by fn remain
// semantic errors.
type Store interface {
	Init(ctx context.Context) error
	WithRun(ctx context.Context, id string, fn func(row *RunRow) (*Changes, error)) error
	Get(ctx context.Context, id string) (*RunRow, error) // nil, nil: no such run
	// Children are the runs made by parent (ADR 0054's parent column).
	Children(ctx context.Context, parent string) ([]RunRow, error)
	DueTimers(ctx context.Context, now int64, limit int) ([]TimerRow, error)
	ExpiredLeases(ctx context.Context, now int64, limit int) ([]LeaseRow, error)
	// Recoverable returns this run's expired step leases and due timers. A
	// parent replay calls it when it reaches the same child again (ADR 0062).
	Recoverable(ctx context.Context, run string, now int64) ([]LeaseRow, []TimerRow, error)
	// RenewLeases has owner hold its leases until until: its steps', and the
	// drive leases (act 0) of the workflows in drives, those it drives now.
	// Another drive lease in its name nobody drives (its claim, or its end,
	// failed): it expires, and is taken up (ADR 0107).
	RenewLeases(ctx context.Context, owner string, until int64, drives []string) error
	// ExpireLeases ends owner's leases now (a process that knows its
	// earlier self stopped).
	ExpireLeases(ctx context.Context, owner string, now int64) error
	// HandOver gives a step's lease to l.Owner until l.Until (ADR 0052);
	// nothing if the lease is gone or is of another generation than
	// l.Generation (ADR 0097).
	HandOver(ctx context.Context, l LeaseRow) error
	// NextWake is when something is next to do: the earliest timer or
	// lease expiry (ADR 0053); ok false if neither.
	NextWake(ctx context.Context) (at int64, ok bool, err error)
	// RemoveFinished removes finished trees of runs (ADR 0054); at most
	// limit; returns how many.
	RemoveFinished(ctx context.Context, cutoff int64, limit int) (int, error)
	// ClaimDrive sets the drive lease l (act 0) unless another owner holds
	// it unexpired at now; ok says whether it did (ADR 0059). One of no owner
	// and Attempt 0 nobody holds (Changes.SetLeases). Only for the
	// run of l.Generation, checked in the same statement; a lease of
	// another generation is an earlier run's, and does not hold it (ADR
	// 0097).
	ClaimDrive(ctx context.Context, l LeaseRow, now int64) (ok bool, err error)
	// EndDrive ends the drive lease l (Run, Owner, Attempt: its token, and
	// Generation, all as held): it is removed, or (resume) left expired at
	// now, owned by none (renewals do not touch it), for a tick to take up.
	// If the owner holds it with another Attempt, a run settled during the
	// drive (Changes.SetLeases): it is left expired in either case, with
	// Attempt 0 (ADR 0107).
	EndDrive(ctx context.Context, l LeaseRow, now int64, resume bool) error
	// List returns root runs (no parent) in creation order (ADR 0059).
	List(ctx context.Context, f ListFilter) ([]RunRow, error)
	Close() error
}

// Notifier is implemented by stores that hear of runs settled in other
// processes (PostgreSQL's LISTEN/NOTIFY, sdk/go/pgnotify).
type Notifier interface {
	Listen(ctx context.Context, settled func(runID string)) (stop func(), err error)
}

// retryStore marks failures of Store operations for workflow replay (ADR
// 0063). Errors returned by WithRun's pure callback are Kairo semantic
// errors, not storage failures, and pass through unchanged.
type retryStore struct{ Store }

// storeRetry marks a failed Store operation for workflow replay. One that
// failed after its ctx ended failed for that: it returns ctx's error, not a
// mark. A driver need not wrap ctx's error in its own (pgx mid-write says
// "write failed: ... i/o timeout"), and a drive stopping with its process
// would otherwise be handed over to nobody for a lease period, so that the
// process of the same name, opened again, could not take it up (issue #178).
func storeRetry(ctx context.Context, err error) error {
	if err == nil || errors.Is(err, ErrParentUnavailable) || errors.Is(err, errChildrenUnsettled) || errors.Is(err, errStaleRun) || refused(err) || retryWorkflow(err) {
		return err
	}
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return RetryWorkflow(fmt.Errorf("kairo: store: %w", err))
}

func wrapStore(store Store) Store {
	r := retryStore{Store: store}
	if n, ok := store.(Notifier); ok {
		return retryNotifierStore{retryStore: r, notifier: n}
	}
	return r
}

func (s retryStore) Init(ctx context.Context) error { return storeRetry(ctx, s.Store.Init(ctx)) }
func (s retryStore) WithRun(ctx context.Context, id string, fn func(*RunRow) (*Changes, error)) error {
	var callbackErr error
	err := s.Store.WithRun(ctx, id, func(row *RunRow) (*Changes, error) {
		ch, err := fn(row)
		if err != nil {
			callbackErr = err
		}
		return ch, err
	})
	if callbackErr != nil {
		return err
	}
	return storeRetry(ctx, err)
}
func (s retryStore) Get(ctx context.Context, id string) (*RunRow, error) {
	r, err := s.Store.Get(ctx, id)
	return r, storeRetry(ctx, err)
}
func (s retryStore) Children(ctx context.Context, parent string) ([]RunRow, error) {
	r, err := s.Store.Children(ctx, parent)
	return r, storeRetry(ctx, err)
}
func (s retryStore) DueTimers(ctx context.Context, now int64, limit int) ([]TimerRow, error) {
	r, err := s.Store.DueTimers(ctx, now, limit)
	return r, storeRetry(ctx, err)
}
func (s retryStore) ExpiredLeases(ctx context.Context, now int64, limit int) ([]LeaseRow, error) {
	r, err := s.Store.ExpiredLeases(ctx, now, limit)
	return r, storeRetry(ctx, err)
}
func (s retryStore) Recoverable(ctx context.Context, run string, now int64) ([]LeaseRow, []TimerRow, error) {
	l, t, err := s.Store.Recoverable(ctx, run, now)
	return l, t, storeRetry(ctx, err)
}
func (s retryStore) RenewLeases(ctx context.Context, owner string, until int64, drives []string) error {
	return storeRetry(ctx, s.Store.RenewLeases(ctx, owner, until, drives))
}
func (s retryStore) ExpireLeases(ctx context.Context, owner string, now int64) error {
	return storeRetry(ctx, s.Store.ExpireLeases(ctx, owner, now))
}
func (s retryStore) HandOver(ctx context.Context, l LeaseRow) error {
	return storeRetry(ctx, s.Store.HandOver(ctx, l))
}
func (s retryStore) NextWake(ctx context.Context) (int64, bool, error) {
	at, ok, err := s.Store.NextWake(ctx)
	return at, ok, storeRetry(ctx, err)
}
func (s retryStore) RemoveFinished(ctx context.Context, cutoff int64, limit int) (int, error) {
	n, err := s.Store.RemoveFinished(ctx, cutoff, limit)
	return n, storeRetry(ctx, err)
}
func (s retryStore) ClaimDrive(ctx context.Context, l LeaseRow, now int64) (bool, error) {
	ok, err := s.Store.ClaimDrive(ctx, l, now)
	return ok, storeRetry(ctx, err)
}
func (s retryStore) EndDrive(ctx context.Context, l LeaseRow, now int64, resume bool) error {
	return storeRetry(ctx, s.Store.EndDrive(ctx, l, now, resume))
}
func (s retryStore) List(ctx context.Context, f ListFilter) ([]RunRow, error) {
	r, err := s.Store.List(ctx, f)
	return r, storeRetry(ctx, err)
}
func (s retryStore) Close() error { return storeRetry(context.Background(), s.Store.Close()) }

type retryNotifierStore struct {
	retryStore
	notifier Notifier
}

func (s retryNotifierStore) Listen(ctx context.Context, settled func(string)) (func(), error) {
	stop, err := s.notifier.Listen(ctx, settled)
	return stop, storeRetry(ctx, err)
}

var doneStatus = map[string]bool{"completed": true, "failed": true, "cancelled": true}

// settledStatus: a run that will not go on by itself (finished, or stopped
// for review).
func settledStatus(s string) bool { return doneStatus[s] || s == "blocked" }
