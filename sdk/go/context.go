package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Context is what a workflow function calls. It is a context.Context:
// done when the workflow is cancelled, and when it stops being driven here
// (the caller's context ends, the process closes). Only a cancel in kairo
// cancels its calls.
//
// A workflow must take the same path each time it runs again: read the
// clock and randomness through Now and Random, do I/O in actions, and run
// calls at once only through Parallel (not with goroutines of its own).
type Context struct {
	context.Context
	k  *Kairo
	id string
	// gen is the generation of the run of id driven (ADR 0097; embedded).
	gen string
	// drive is the drive the replay runs in: of the workflow, or, driven
	// within a replay of its parent, of that one (embedded).
	drive *driveHold
	// kairodGen: on kairod, the generation of the run driven, sent as the
	// parent generation of the runs it makes or reaches (ADR 0103).
	kairodGen string
	replay    *replayDrive
	// lane names a branch of Parallel: its calls' ids carry it, so that
	// branches running at once number their calls without racing.
	lane string
	mu   sync.Mutex
	seen map[string]int
	// parallels counts the Parallel calls made with this context: each
	// call's branches have lanes of their own.
	parallels int
	// root is the workflow's own Context (nil: this one): waits are
	// numbered across the workflow, not by lane, so that Signal finds
	// them.
	root *Context
	// cancelled reports whether the workflow (or one above it) was
	// cancelled in kairo.
	cancelled func() bool
	// div checks that this drive's replay keeps to its record before a
	// call with an effect is made (ADR 0084); nil in Replay.
	div *divergence
	// replayPass: this branch of Parallel started in a Replay before it had
	// stopped, so its first call is read even if a branch beside it stopped
	// the evaluation first (see replayDrive.call).
	replayPass atomic.Bool
	// calls are those the function has under way, if Close may leave it
	// behind (callOrLeave); nil otherwise.
	calls *callsUnderWay
}

// driveHold is a drive under way, and its lease (Run, Generation).
type driveHold struct {
	lease LeaseRow
	child bool // the workflow driven is a child
	mu    sync.Mutex
	// stopped: a call ended with the drive, its caller or the process, and
	// failed: with a transient error. The function may hide either: Parallel
	// answers ErrSuspended if a branch before that one waits (ADR 0107).
	stopped bool
	failed  error
}

// ended notes that a call, or a child workflow, ended with err.
func (d *driveHold) ended(err error) {
	if d == nil || err == nil || errors.Is(err, ErrSuspended) {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case retryDrive(err):
		d.failed = err
	case errors.Is(err, ErrStopped), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		d.stopped = true
	}
}

// hidden is what ended says; a function Close left behind may still add to it.
func (d *driveHold) hidden() (stopped bool, failed error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stopped, d.failed
}

// reach is the mark of a replay, in the drive, of a call or child workflow of
// workflow parent, of generation gen.
func (d *driveHold) reach(parent, gen string) *reachMark {
	if d == nil {
		return &reachMark{gen: gen}
	}
	return &reachMark{gen: gen, drive: d.lease, nested: d.child || d.lease.Run != parent}
}

// callsUnderWay counts the calls a workflow function has under way in the
// SDK, all its branches together, and its start, so that Close can wait for
// those and not for the function.
type callsUnderWay struct {
	mu      sync.Mutex
	started bool
	n       int
	none    sync.Cond // n is 0
	// leaving: the function is left behind once none is under way, or one
	// fails. left: it was, and makes no more.
	leaving, left bool
	// suspended: the last call answered ErrSuspended, outside Parallel (a
	// branch beside it may have more to do): the function has gone as far as
	// it can, and what it waits for drives it on.
	suspended bool
}

func newCallsUnderWay() *callsUnderWay {
	u := &callsUnderWay{n: 1}
	u.none.L = &u.mu
	return u
}

// start is the end of the function's start: what follows is the user's.
func (u *callsUnderWay) start() {
	if u == nil {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if !u.started {
		u.started = true
		u.done()
	}
}

// done is one less under way; u.mu is held.
func (u *callsUnderWay) done() {
	if u.n--; u.n == 0 {
		u.none.Signal()
	}
}

// begin counts a call, until end: false, and nothing counted, once the
// function is left behind.
func (u *callsUnderWay) begin() bool {
	if u == nil {
		return true
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.left {
		return false
	}
	u.n++
	u.suspended = false
	return true
}

// end is the end of a call made in lane, answered err.
func (u *callsUnderWay) end(lane string, err error) {
	if u == nil {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.suspended = lane == "" && errors.Is(err, ErrSuspended)
	u.left = u.left || u.leaving && err != nil
	u.done()
}

// leave returns once no call is under way, with no more to come: whether
// the function is suspended.
func (u *callsUnderWay) leave() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.leaving = true
	for u.n > 0 {
		u.none.Wait()
	}
	u.left = true
	return u.suspended
}

// keepsToRecord notes that the drive makes call id, and, for a call with
// an effect, checks first that the replay has not left its record (ADR
// 0084). Once it has, every call reports it.
func (c *Context) keepsToRecord(id string, effect bool) error {
	if c.div == nil {
		return nil
	}
	if err := c.div.diverged(); err != nil {
		return err
	}
	c.div.reach(id)
	if !effect {
		return nil
	}
	return c.div.check(c, c, id)
}

// refuse fixes err to the drive: a call or child workflow its replay
// reached was made for another request, or cannot be checked (ADR 0099).
// As a replay that left its record (ADR 0084), every later call, and the
// drive's end, report it, even if the workflow caught it: nothing more is
// made, and no outcome is recorded.
func (c *Context) refuse(err error) error {
	if c.div == nil {
		return err
	}
	return c.div.fix(err)
}

// lostCall is err, of call runID (an action's call, a wait or a child
// workflow), as this drive takes it. The call's run gone, another run of
// its id there now (errStaleRun), or its result no longer kept
// (ErrResultLost, or errNotKept: the run its submission was answered with
// not there any more), is the call's result lost, unless the run of the
// workflow driven is gone too (its drive is then of an earlier run: err).
// The call is not made again, and the workflow is not failed for it: as a
// replay that left its record (ADR 0084), the drive stops, every later call
// and its end reporting a ResultLostError of the call.
func (c *Context) lostCall(runID string, err error) error {
	if err == nil || retryWorkflow(err) {
		return err
	}
	reason := ReasonNotKept
	switch {
	case errors.Is(err, errStaleRun), errors.Is(err, errNotKept):
		if !errors.Is(err, errNotKept) {
			reason = ReasonRunReplaced // another run of its id there
		}
		if c.k.remote != nil {
			// On kairod: the call's result is another run's of its id, or
			// no longer kept (ADR 0103), unless the workflow's own run is
			// gone too.
			if c.kairodGen == "" {
				return err
			}
			own, gerr := c.k.runs.get(c, c.id)
			if errors.Is(gerr, ErrUnknownRun) || gerr == nil && own.kairodGen != c.kairodGen {
				return err
			}
			if gerr != nil {
				return gerr
			}
			break
		}
		if c.gen == "" {
			return err
		}
		if _, gerr := c.k.rt.getGen(c, c.id, c.gen); gerr != nil {
			if errors.Is(gerr, errStaleRun) {
				return err // the workflow's own run is gone
			}
			return gerr
		}
	case !errors.Is(err, ErrResultLost):
		return err
	default:
		if lost := (*ResultLostError)(nil); errors.As(err, &lost) && lost.Reason != "" {
			reason = lost.Reason // a child's own result lost
		}
	}
	return c.refuse(&ResultLostError{Workflow: c.id, Call: runID, Reason: reason})
}

// ID is the workflow's execution id.
func (c *Context) ID() string { return c.id }

// next is the run id of the next call of kind with input (canonical): the
// TypeScript and Python SDKs' rule (ADR 0049), with the lane inside
// Parallel.
func (c *Context) next(kind, canon string) string {
	if c.root != nil && strings.HasPrefix(kind, planWait) {
		// A wait, in a branch: numbered with the workflow's other waits,
		// in the order the workflow reaches them, as Signal numbers them.
		return c.root.next(kind, canon)
	}
	key := kind + "\x00" + canon
	c.mu.Lock()
	n := c.seen[key]
	c.seen[key] = n + 1
	c.mu.Unlock()
	if c.lane == "" {
		return callID(c.id, kind, canon, n)
	}
	id := callID(c.id, kind, canon, n)
	// <workflow>/<hash>.<lane>.<n>
	cut := len(id) - len(strconv.Itoa(n))
	return id[:cut] + c.lane + "." + strconv.Itoa(n)
}

func decode[T any](raw json.RawMessage) (T, error) {
	var v T
	if len(raw) == 0 || string(raw) == "null" {
		return v, nil
	}
	err := json.Unmarshal(raw, &v)
	return v, err
}

// CallOption configures one action call.
type CallOption func(*callOpts)

type callOpts struct{ destination string }

// CallDestination selects this call's runtime rate-limit destination
// (ADR 0077). It is part of the call's deterministic identity.
func CallDestination(destination string) CallOption {
	return func(o *callOpts) { o.destination = destination }
}

func callKind(action, destination string) string {
	kind := planCall + action
	if destination != "" {
		kind += "\x00destination:" + destination
	}
	return kind
}

// Call runs action with in, once, however often the workflow runs again.
func Call[O any](ctx *Context, action string, in any, opts ...CallOption) (_ O, err error) {
	if !ctx.calls.begin() {
		var zero O
		return zero, fmt.Errorf("call of %s: %w", action, ErrStopped)
	}
	defer func() { ctx.calls.end(ctx.lane, err); ctx.drive.ended(err) }()
	var o callOpts
	for _, option := range opts {
		option(&o)
	}
	// The input is made JSON once: its id, digest, row and handler all
	// have this text (ADR 0099).
	raw, err := json.Marshal(in)
	if err != nil {
		var zero O
		return zero, err
	}
	canon, err := canonicalText(raw)
	if err != nil {
		var zero O
		return zero, err
	}
	out, err := ctx.k.callRunTo(ctx, planCall+action, nil, raw, ctx.next(callKind(action, o.destination), canon), o.destination)
	if err != nil {
		var zero O
		return zero, err
	}
	return decode[O](out)
}

// WaitOption configures WaitFor.
type WaitOption func(*waitOpts)

type waitOpts struct{ timeout time.Duration }

// WaitTimeout ends the wait with ErrTimedOut if no signal comes within d
// (ADR 0059). It is kept in kairo: the process may stop meanwhile.
func WaitTimeout(d time.Duration) WaitOption { return func(o *waitOpts) { o.timeout = d } }

// WaitFor waits for signal name (Kairo.Signal) and returns its payload.
func WaitFor[P any](ctx *Context, name string, opts ...WaitOption) (_ P, err error) {
	var zero P
	if !ctx.calls.begin() {
		return zero, fmt.Errorf("wait for %s: %w", name, ErrStopped)
	}
	defer func() { ctx.calls.end(ctx.lane, err); ctx.drive.ended(err) }()
	var o waitOpts
	for _, f := range opts {
		f(&o)
	}
	// The timeout is the plan's, not the call's: its id is the same with
	// or without one, so a signal sent ahead finds it (ADR 0059).
	plan, root := planWait+name, waitRoot(name, 0)
	if ms := o.timeout.Milliseconds(); ms > 0 {
		plan, root = plan+"@"+strconv.FormatInt(ms, 10), waitRoot(name, ms)
	}
	out, err := ctx.k.callRun(ctx, plan, root, json.RawMessage("null"), ctx.next(planWait+name, "null"))
	if err != nil {
		return zero, err
	}
	var w struct {
		TimedOut bool            `json:"timed_out"`
		Payload  json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(out, &w); err != nil {
		return zero, err
	}
	if w.TimedOut {
		return zero, fmt.Errorf("wait for %s: %w", name, ErrTimedOut)
	}
	return decode[P](w.Payload)
}

// Sleep waits d, in kairo: the process may stop meanwhile.
func (c *Context) Sleep(d time.Duration) error {
	_, err := Call[any](c, builtinSleep, map[string]any{"ms": d.Milliseconds()})
	return err
}

// Now is the time, the same each time the workflow runs again.
func (c *Context) Now() (time.Time, error) {
	ms, err := Call[int64](c, builtinNow, nil)
	return time.UnixMilli(ms), err
}

// Random is a number in [0, 1), the same each time the workflow runs again.
func (c *Context) Random() (float64, error) { return Call[float64](c, builtinRand, nil) }

// Child runs workflow name as a child of this one: cancelled with it, kept
// and removed with it (ADR 0054).
func Child[O any](ctx *Context, name string, in any) (_ O, err error) {
	var zero O
	if !ctx.calls.begin() {
		return zero, fmt.Errorf("workflow %s: %w", name, ErrStopped)
	}
	defer func() { ctx.calls.end(ctx.lane, err); ctx.drive.ended(err) }()
	raw, err := json.Marshal(in)
	if err != nil {
		return zero, err
	}
	canon, err := canonicalText(raw) // of the text made once (ADR 0099)
	if err != nil {
		return zero, err
	}
	id := ctx.next("kairo.workflow/"+name, canon)
	var out json.RawMessage
	if ctx.replay != nil {
		var q *request
		if q, err = newRequest(requestWorkflow, name, nil, raw); err == nil {
			out, err = ctx.replay.call(ctx, id, "workflow", name, q, raw)
		}
	} else if err = ctx.keepsToRecord(id, true); err == nil {
		out, err = ctx.k.runChildAs(ctx, name, raw, id, ctx.id, ctx.parentGen(), ctx.drive, ctx.cancelled)
		if callRefused(err) && !retryWorkflow(err) {
			// The child reached was started for another request (ADR 0099),
			// is not a child of this run, or is not driven here by its
			// call-id rule (ADR 0101); one its own drive refused comes as a
			// retry of it, and is its.
			err = ctx.refuse(err)
		}
		err = ctx.lostCall(id, err)
	}
	if err != nil {
		return zero, err
	}
	return decode[O](out)
}

// Parallel runs fns at once and returns once all are done, with the first
// error (by position). Each fn gets a Context of its own branch: use it for
// the calls the branch makes.
func Parallel(ctx *Context, fns ...func(ctx *Context) error) error {
	errs := make([]error, len(fns))
	var wg sync.WaitGroup
	// The branches of each Parallel call have lanes of their own: p<i> for
	// the first (as before), p<i>@<k> for the k-th after it.
	ctx.mu.Lock()
	k := ctx.parallels
	ctx.parallels++
	ctx.mu.Unlock()
	root := ctx.root
	if root == nil {
		root = ctx
	}
	// Whether the Replay had stopped when Parallel began, decided once: a
	// branch started earlier in this loop may stop it before a later one is
	// made, and every branch began before it stopped.
	replayPass := ctx.replay != nil && !ctx.replay.stopped()
	for i, fn := range fns {
		lane := "p" + strconv.Itoa(i)
		if k > 0 {
			lane += "@" + strconv.Itoa(k)
		}
		if ctx.lane != "" {
			lane = ctx.lane + "." + lane
		}
		branch := &Context{Context: ctx.Context, k: ctx.k, id: ctx.id, gen: ctx.gen, drive: ctx.drive, kairodGen: ctx.kairodGen, replay: ctx.replay, lane: lane, seen: map[string]int{}, cancelled: ctx.cancelled, root: root, div: ctx.div, calls: ctx.calls}
		if replayPass {
			branch.replayPass.Store(true)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if p := recover(); p != nil {
					errs[i] = fmt.Errorf("kairo: parallel branch %d: %v", i, p)
				}
			}()
			errs[i] = fn(branch)
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// parentGen is the generation of the run driven, as the runs it makes or
// reaches name their parent's: embedded, the store's (ADR 0097); on kairod,
// kairod's (ADR 0103).
func (c *Context) parentGen() string {
	if c.k.remote != nil {
		return c.kairodGen
	}
	return c.gen
}
