package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/ir"
	"github.com/r-hashi01/kairo/sched"
	"github.com/r-hashi01/kairo/task"
)

// Executor runs tasks in-process. It is called from a bounded pool of
// goroutines (per registration, not per run), never from a shard loop, so
// it may block on I/O. CPU-heavy work belongs in a separate worker process
// connected through the worker protocol.
//
// ctx is cancelled when the step is abandoned (timeout, run cancelled,
// sibling branch failed) or the engine stops (ADR 0026). Whatever the
// executor returns after that is ignored by the run.
type Executor interface {
	Execute(ctx context.Context, t *task.Task, emit func(chunk []byte)) task.Result
}

type ExecutorFunc func(ctx context.Context, t *task.Task, emit func([]byte)) task.Result

func (f ExecutorFunc) Execute(ctx context.Context, t *task.Task, emit func([]byte)) task.Result {
	return f(ctx, t, emit)
}

// RegisterExecutor serves actions with ex. Each task runs on a goroutine
// of its own while it is outstanding; how many at once is bounded by
// concurrency for this registration, and by the engine-wide budget of the
// resource the actions use (ADR 0039). concurrency <= 0: the budget alone.
func (e *Engine) RegisterExecutor(actions []string, concurrency int, ex Executor) {
	slots := e.execBudget(resourceOf(e.cfg.Registry, actions))
	if concurrency <= 0 || concurrency > cap(slots) {
		concurrency = cap(slots)
	}
	p := e.disp.NewPoller(actions, concurrency)
	e.execMu.Lock()
	e.pollers = append(e.pollers, p)
	e.execMu.Unlock()
	go func() {
		for {
			select {
			case <-e.stopped:
				return
			case dl := <-p.C:
				select {
				case slots <- struct{}{}:
				case <-e.stopped:
					return
				}
				go func() {
					defer func() { <-slots }()
					e.runTask(ex, dl)
					e.disp.Poll(p, 1)
				}()
			}
		}
	}()
}

// execBudget is the engine-wide semaphore of in-process tasks of resource.
func (e *Engine) execBudget(resource string) chan struct{} {
	e.execMu.Lock()
	defer e.execMu.Unlock()
	if e.budgets == nil {
		e.budgets = map[string]chan struct{}{}
	}
	b := e.budgets[resource]
	if b == nil {
		b = make(chan struct{}, budget(resource))
		e.budgets[resource] = b
	}
	return b
}

func (e *Engine) runTask(ex Executor, dl sched.Delivery) {
	t := dl.Task
	if dl.Ctx.Err() != nil {
		// Aborted before it started: its result would be ignored anyway.
		e.Complete(t, task.Result{Err: "aborted", Retryable: true})
		return
	}
	ctx := dl.Ctx
	in, err := e.ResolveInput(t.Input)
	if err != nil {
		e.Complete(t, task.Result{Err: "resolving input: " + err.Error(), Retryable: true})
		return
	}
	tt := *t
	tt.Input = in
	emit := func(chunk []byte) { e.publishChunk(t.RunID, t.StepID, chunk) }
	res := ex.Execute(ctx, &tt, emit)
	e.Complete(t, res)
}

// Complete reports a task's result. It is called on the executor's
// goroutine: moving a large output into the blob store happens here, off
// the shard loop.
func (e *Engine) Complete(t *task.Task, res task.Result) {
	weight := max(res.Weight, 0)
	retryAfter := time.Duration(0)
	if res.Retryable && !res.Unknown && res.RetryAfter > 0 {
		retryAfter = time.Duration(res.RetryAfter) * time.Millisecond
	}
	e.disp.Finish(t, sched.Outcome{Tokens: res.Tokens, Weight: weight, RateLimited: res.RateLimited,
		TimedOut: timedOut(res), RetryAfter: retryAfter})
	// Large parts are stored as blobs by the shard, once it knows the
	// result is for the run it has (storeResult): never into the group of
	// a run that is gone (ADR 0092).
	ev := e.resultEvent(t, res, false)
	e.shardFor(t.RunID).inbox.Push(msg{kind: mEvent, runID: t.RunID, ev: ev, fromTask: true, gen: runGen(t.Gen), task: t})
}

// Callback applies an authenticated async HTTP action outcome and answers
// only after the resulting decision is durable for the run's tier (ADR 0070).
// A retry after an ambiguous HTTP response is idempotent.
func (e *Engine) Callback(ctx context.Context, t *task.Task, res task.Result) error {
	ev := e.resultEvent(t, res, true)
	reply := make(chan error, 1)
	e.shardFor(t.RunID).inbox.Push(msg{kind: mCallback, runID: t.RunID, ev: ev, errReply: reply, fromTask: true, gen: runGen(t.Gen), task: t})
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-e.fenced:
		return ErrFenced // whether the outcome is durable is unknown
	case <-e.stopped:
		return e.closedErr()
	}
}

// resultEvent is the event of a task's result, its large parts not yet
// stored (see storeBlobs).
func (e *Engine) resultEvent(t *task.Task, res task.Result, callback bool) core.Event {
	ev := core.Event{Act: t.Act, Attempt: t.Attempt, Meta: res.Meta}
	if res.Pending {
		if t.Callback == nil || t.Callback.Until <= 0 {
			return core.Event{Kind: core.EvStepErr, Act: t.Act, Attempt: t.Attempt, Err: "async action did not receive a daemon callback", Retryable: true, Unknown: true, ErrType: "unsupported"}
		}
		ev.Kind, ev.Deadline = core.EvStepPending, t.Callback.Until
		return ev
	}
	okKind, errKind, waitKind := core.EvStepOK, core.EvStepErr, core.EvStepWait
	if callback {
		okKind, errKind, waitKind = core.EvCallbackOK, core.EvCallbackErr, core.EvCallbackWait
	}
	if res.Err != "" || res.Unknown {
		ev.Kind = errKind
		ev.Err = res.Err
		if ev.Err == "" {
			ev.Err = "outcome unknown"
		}
		ev.Retryable, ev.Unknown, ev.ErrType = res.Retryable, res.Unknown, res.ErrType
		if res.Retryable && !res.Unknown && res.RetryAfter > 0 {
			ev.RetryAfter = res.RetryAfter
		}
	} else {
		ev.Kind = okKind
		ev.Data = res.Output
		if res.Wait != nil {
			// Wait until the deadline, then end with this output (ADR 0045).
			ev.Kind, ev.Deadline, ev.Data = waitKind, res.Wait.Until, res.Wait.Output
		}
	}
	return ev
}

// hasLargeParts: ev carries metadata or an output to store as a blob.
func (e *Engine) hasLargeParts(ev core.Event) bool {
	return len(ev.Meta) > e.cfg.BlobThreshold || (len(ev.Data) > e.cfg.BlobThreshold && carriesOutput(ev.Kind))
}

func carriesOutput(k core.EventKind) bool {
	switch k {
	case core.EvStepOK, core.EvStepWait, core.EvCallbackOK, core.EvCallbackWait:
		return true
	}
	return false
}

// storeBlobs stores ev's large parts in the group of the run t was sent
// for, leaving references in ev (ADR 0024, ADR 0034). An output that
// cannot be stored is an error; metadata that cannot be is dropped. I/O:
// not from the shard loop.
func (e *Engine) storeBlobs(t *task.Task, ev core.Event) (core.Event, error) {
	if len(ev.Meta) > e.cfg.BlobThreshold {
		// Like a large output: the log keeps only a reference (ADR 0034).
		if key, err := e.putRunContent(t, ev.Meta); err == nil {
			ev.Meta, _ = json.Marshal(map[string]any{"$blob": key, "size": len(ev.Meta)})
		} else {
			log.Printf("kairo: run %s: storing step metadata: %v (dropped)", t.RunID, err)
			ev.Meta = nil
		}
	}
	if len(ev.Data) > e.cfg.BlobThreshold && carriesOutput(ev.Kind) {
		env, err := e.externalize(t, ev.Data)
		if err != nil {
			return ev, err
		}
		ev.Data = env
	}
	return ev, nil
}

// deleteBlobs drops a finished run's blobs (ADR 0024). Stores that cannot
// delete groups keep them. A failure must reach the caller: file-tier logs
// stay pinned until deletion is durable (ADR 0016).
func (e *Engine) deleteBlobs(runID string, gen runGen) error {
	g, ok := e.blobs.(blob.Grouper)
	if !ok {
		return nil
	}
	if kept, err := e.legacyPreserved(runID, gen); kept || err != nil {
		return err
	}
	if e.protects(storeBlobs, runGroup(runID, gen), true) {
		return nil // kept for another run with the same key (ADR 0096)
	}
	if err := g.DeleteGroup(runGroup(runID, gen)); err != nil {
		if errors.Is(err, blob.ErrNoGroups) {
			return nil
		}
		return err
	}
	return nil
}

// deleteSnap deletes a run's snapshot, unless it is kept for an abandoned
// run without a generation (legacySnapshotPreserved).
func (e *Engine) deleteSnap(runID string, gen runGen) error {
	if kept, err := e.legacySnapshotPreserved(runID, gen); kept || err != nil {
		return err
	}
	if e.protects(storeSnapshots, snapKey(runID, gen), false) {
		return nil // kept for another run with the same key (ADR 0096)
	}
	return e.snaps.Delete(snapKey(runID, gen))
}

// externalize stores out as a blob and returns the envelope that replaces
// it in the state: the reference plus the node's declared typed fields.
func (e *Engine) externalize(t *task.Task, out json.RawMessage) (json.RawMessage, error) {
	key, err := e.putRunContent(t, out)
	if err != nil {
		return nil, err
	}
	env := struct {
		Blob   string                     `json:"$blob"`
		Size   int                        `json:"size"`
		Fields map[string]json.RawMessage `json:"fields,omitempty"`
	}{Blob: key, Size: len(out)}
	spec := e.cfg.Registry.Lookup(t.Action)
	if t := bytes.TrimSpace(out); len(t) > 0 && t[0] == '[' {
		// A list short enough to be ports (ADR 0043): its length and its
		// dead ports are kept, so that the edges are decided without the
		// blob; a live port reads as a reference into it.
		var ports []json.RawMessage
		if json.Unmarshal(t, &ports) == nil && len(ports) <= ir.MaxPort+1 {
			env.Fields = map[string]json.RawMessage{"$ports": json.RawMessage(strconv.Itoa(len(ports)))}
			for i, p := range ports {
				if bytes.Equal(bytes.TrimSpace(p), []byte("null")) {
					env.Fields[strconv.Itoa(i)] = p
				}
			}
		}
	}
	if len(spec.Outputs) > 0 {
		var obj map[string]json.RawMessage
		if json.Unmarshal(out, &obj) == nil {
			for f, ft := range spec.Outputs {
				// Lists are kept whatever their size: the plan maps over them.
				if v, ok := obj[f]; ok && (len(v) <= 1024 || ft.Type == ir.FieldList) {
					if env.Fields == nil {
						env.Fields = map[string]json.RawMessage{}
					}
					env.Fields[f] = v
				}
			}
		}
	}
	return json.Marshal(env)
}

var blobMarker = []byte(`"$blob"`)

// ResolveInput replaces blob references in a task input by their content.
func (e *Engine) ResolveInput(in json.RawMessage) (json.RawMessage, error) {
	if !bytes.Contains(in, blobMarker) {
		return in, nil
	}
	var v any
	if err := json.Unmarshal(in, &v); err != nil {
		return nil, err
	}
	v, err := e.resolveValue(v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

func (e *Engine) resolveValue(v any) (any, error) {
	switch x := v.(type) {
	case map[string]any:
		if ref, ok := x["$blob"].(string); ok {
			data, err := e.blobs.Get(ref)
			if err != nil {
				return nil, err
			}
			var val any
			if err := json.Unmarshal(data, &val); err != nil {
				return nil, err
			}
			if path, _ := x["$path"].(string); path != "" {
				for _, seg := range strings.Split(path, ".") {
					switch c := val.(type) {
					case map[string]any:
						val = c[seg]
					case []any:
						// A port of a list of ports (ADR 0043).
						i, err := strconv.Atoi(seg)
						if err != nil || i < 0 || i >= len(c) {
							val = nil
						} else {
							val = c[i]
						}
					default:
						val = nil
					}
					if val == nil {
						break
					}
				}
			}
			return val, nil
		}
		for k, vv := range x {
			r, err := e.resolveValue(vv)
			if err != nil {
				return nil, err
			}
			x[k] = r
		}
	case []any:
		for i, vv := range x {
			r, err := e.resolveValue(vv)
			if err != nil {
				return nil, err
			}
			x[i] = r
		}
	}
	return v, nil
}

// timedOut reports a task that did not answer in time (ADR 0039: it lowers
// its destination's concurrency, as a refusal does).
func timedOut(res task.Result) bool {
	if res.Err == "" {
		return false
	}
	t := strings.ToLower(res.ErrType + " " + res.Err)
	return strings.Contains(t, "timeout") || strings.Contains(t, "timed out") || strings.Contains(t, "deadline exceeded")
}
