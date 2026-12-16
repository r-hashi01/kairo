package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
)

// ReplayOutcome is how evaluation of a workflow from saved records ended.
type ReplayOutcome string

const (
	// ReplayCompleted means the workflow function returned normally.
	ReplayCompleted ReplayOutcome = "completed"
	// ReplayFailed means the workflow function returned an error or panicked.
	ReplayFailed ReplayOutcome = "failed"
	// ReplayBoundary means the function reached a call that could not be
	// reproduced from a saved terminal record.
	ReplayBoundary ReplayOutcome = "boundary"
)

// ReplayCall describes one call reached while replaying saved records.
// Status is the record's, or why the replay stopped at it: "missing",
// "trimmed", (ADR 0099) "mismatch" (it was made for another request) and
// "unverifiable" (its request cannot be checked), or (ADR 0101), of the
// workflow replayed itself, CallIDRuleUnknown (it started with a call-id
// rule version unknown here).
type ReplayCall struct {
	RunID  string          `json:"run_id"`
	Kind   string          `json:"kind"` // "call", "wait", or "workflow"
	Name   string          `json:"name"`
	Status string          `json:"status"`
	Input  json.RawMessage `json:"input,omitempty"`
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// ReplayResult is a read-only diagnostic evaluation. Run is the durable root
// and remains authoritative; Output and Err are only the local evaluation.
type ReplayResult struct {
	Run      RunInfo
	Calls    []ReplayCall
	Outcome  ReplayOutcome
	Output   json.RawMessage
	Err      error
	Boundary *ReplayCall
}

// ReplayBoundaryError reports the call where saved records stopped being
// sufficient to continue the diagnostic evaluation.
// Cause, if set, is why: ErrRequestMismatch, ErrRequestUnverifiable or
// ErrCallIDRule.
type ReplayBoundaryError struct {
	Call  ReplayCall
	Cause error
}

func (e *ReplayBoundaryError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("record-only replay stopped at %s (%s: %s): %v", e.Call.RunID, e.Call.Kind, e.Call.Status, e.Cause)
	}
	return fmt.Sprintf("record-only replay stopped at %s (%s: %s)", e.Call.RunID, e.Call.Kind, e.Call.Status)
}

func (e *ReplayBoundaryError) Unwrap() error { return e.Cause }

type replayDrive struct {
	k    *Kairo
	root string
	// rootGen is the generation of the run of root read first: the
	// records used are of that run only, not of one of the id made since
	// (ADR 0097, 0099).
	rootGen string

	mu       sync.Mutex
	calls    []ReplayCall
	boundary *ReplayCall
	cause    error // why it stopped at boundary, if refused (ADR 0099)
	fatal    error
}

// Replay evaluates an existing embedded code workflow from saved terminal
// call records. It does not acquire a drive, create or resume runs, execute
// actions or child workflows, or advance waits.
func (k *Kairo) Replay(ctx context.Context, id string) (ReplayResult, error) {
	if k.remote != nil {
		return ReplayResult{}, ErrNeedsEmbedded
	}
	ri, err := k.runs.getInput(ctx, id)
	if err != nil {
		return ReplayResult{}, err
	}
	if ri.Plan != planWorkflow {
		return ReplayResult{}, fmt.Errorf("kairo: run %s is not a code workflow", id)
	}
	name, version, in, ok := workflowOf(ri.Input)
	if !ok {
		return ReplayResult{}, fmt.Errorf("kairo: workflow %s has no saved workflow input", id)
	}
	var rule *CallIDRuleError
	if err := checkCallIDRule(id, ri.Input); errors.As(err, &rule) {
		// Its calls' ids are of a rule version unknown here (ADR 0101): the
		// evaluation stops at its start, before any call.
		start := ReplayCall{RunID: id, Kind: "workflow", Name: name, Status: rule.Kind, Input: in}
		boundary := start
		return ReplayResult{Run: ri, Calls: []ReplayCall{start}, Outcome: ReplayBoundary, Boundary: &boundary,
			Err: &ReplayBoundaryError{Call: start, Cause: err}}, nil
	}
	fn := k.fnFor(name, version)
	if fn == nil {
		return ReplayResult{}, notHere(name, version)
	}

	drive := &replayDrive{k: k, root: id, rootGen: ri.generation}
	c := &Context{Context: ctx, k: k, id: id, replay: drive, seen: map[string]int{}, cancelled: func() bool { return false }}
	value, localErr := callWorkflow(fn, c, in)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ReplayResult{}, ctxErr
	}

	drive.mu.Lock()
	calls := append([]ReplayCall(nil), drive.calls...)
	boundary := cloneReplayCall(drive.boundary)
	cause := drive.cause
	fatal := drive.fatal
	drive.mu.Unlock()
	if fatal != nil {
		return ReplayResult{}, fatal
	}
	result := ReplayResult{Run: ri, Calls: calls}
	if boundary != nil {
		result.Outcome = ReplayBoundary
		result.Boundary = boundary
		result.Err = &ReplayBoundaryError{Call: *boundary, Cause: cause}
		return result, nil
	}
	if localErr != nil {
		result.Outcome = ReplayFailed
		result.Err = localErr
		return result, nil
	}
	out, err := json.Marshal(value)
	if err != nil {
		result.Outcome = ReplayFailed
		result.Err = err
		return result, nil
	}
	result.Outcome = ReplayCompleted
	result.Output = out
	return result, nil
}

func cloneReplayCall(call *ReplayCall) *ReplayCall {
	if call == nil {
		return nil
	}
	copy := *call
	return &copy
}

func replayCallKind(plan string) (kind, name string) {
	if action, ok := strings.CutPrefix(plan, planCall); ok {
		return "call", action
	}
	if wait, ok := strings.CutPrefix(plan, planWait); ok {
		name, _, _ = strings.Cut(wait, "@")
		return "wait", name
	}
	return "call", plan
}

// call reaches the record of call id, made for request q with input (its
// JSON text). A record made for another request, or that cannot be
// checked, is not used: the evaluation stops at it (ADR 0099). Nothing is
// written.
func (d *replayDrive) call(ctx context.Context, id, kind, name string, q *request, input json.RawMessage) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// A branch of Parallel that began before the evaluation stopped reads its
	// first call, whenever the scheduler runs it: the calls reached in
	// parallel are all in the outcome, not those that happened to be read
	// before a branch beside them stopped.
	pass := false
	if c, ok := ctx.(*Context); ok {
		pass = c.replayPass.CompareAndSwap(true, false)
	}
	d.mu.Lock()
	boundary := cloneReplayCall(d.boundary)
	cause := d.cause
	d.mu.Unlock()
	if boundary != nil && !pass {
		return nil, &ReplayBoundaryError{Call: *boundary, Cause: cause}
	}
	row, err := d.k.rt.store.Get(ctx, id)
	if err != nil {
		d.setFatal(err)
		return nil, err
	}
	if row == nil {
		return nil, d.stop(ReplayCall{RunID: id, Kind: kind, Name: name, Status: "missing", Input: input}, nil)
	}
	ri := info(row)
	call := ReplayCall{RunID: id, Kind: kind, Name: name, Status: ri.Status, Input: input, Output: ri.Output, Error: ri.Error}
	if ri.Parent != d.root || row.ParentGeneration != d.rootGen {
		// Not a record of the run replayed: of another parent, or made
		// under another run of its id (one made again since it was read).
		call.Status = "missing"
		call.Output = nil
		call.Error = ""
		return nil, d.stop(call, nil)
	}
	if err := verifyRequest(id, row, q); err != nil {
		call.Status, call.Output, call.Error = "mismatch", nil, err.Error()
		if errors.Is(err, ErrRequestUnverifiable) {
			call.Status = "unverifiable"
		}
		return nil, d.stop(call, err)
	}
	if ri.trimmed {
		call.Status = "trimmed"
		call.Output = nil
		return nil, d.stop(call, nil)
	}
	if !ri.Finished() {
		return nil, d.stop(call, nil)
	}
	d.append(call)
	if kind == "workflow" {
		return done(id, ri)
	}
	if ri.Status != "completed" {
		return nil, &CallError{RunID: id, Action: calledAction(ri.Plan), Status: ri.Status, Message: ri.Error}
	}
	return ri.Output, nil
}

// stopped: the evaluation has stopped at a call.
func (d *replayDrive) stopped() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.boundary != nil
}

func (d *replayDrive) append(call ReplayCall) {
	d.mu.Lock()
	d.calls = append(d.calls, call)
	d.mu.Unlock()
}

func (d *replayDrive) stop(call ReplayCall, cause error) error {
	d.mu.Lock()
	d.calls = append(d.calls, call)
	if d.boundary == nil {
		copy := call
		d.boundary = &copy
		d.cause = cause
	}
	d.mu.Unlock()
	return &ReplayBoundaryError{Call: call, Cause: cause}
}

func (d *replayDrive) setFatal(err error) {
	d.mu.Lock()
	if d.fatal == nil {
		d.fatal = err
	}
	d.mu.Unlock()
}
