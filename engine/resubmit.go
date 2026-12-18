package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/internal/inputdigest"
	"github.com/r-hashi01/kairo/ir"
)

// A submission of an SDK plan's run with the id of a run there is checked
// against that run's start request before it changes it (ADR 0103): in the
// submit, by the request's kind, name, destination and the digest of its
// input (ADR 0099, 0102). Only a match joins the run, and only a match may
// wake it or reach it (an unreached child, ADR 0067), and only the
// generation checked. The check runs outside the shard loop, on the
// submitter's goroutine; what it changes is applied by the shard after it
// confirms the generation checked is still the run of the id.

// ErrRequestMismatch: a run of the id was started for another request.
// Nothing of the run changed.
var ErrRequestMismatch = errors.New("engine: the run was started for another request")

// RequestMismatchError says which run, and what of the request differs:
// "kind", "name", "destination", "input"; none when the run keeps only its
// digest (a finished run).
type RequestMismatchError struct {
	RunID   string
	Differs []string
}

func (e *RequestMismatchError) Error() string {
	if len(e.Differs) == 0 {
		return fmt.Sprintf("engine: run %s was started for another request (ADR 0103)", e.RunID)
	}
	return fmt.Sprintf("engine: run %s was started for another request: its %s differs (ADR 0103)", e.RunID, strings.Join(e.Differs, ", "))
}

func (e *RequestMismatchError) Is(target error) bool { return target == ErrRequestMismatch }

// ErrRequestUnverifiable: a run of the id exists, but a request cannot be
// checked against it. Nothing of the run changed.
var ErrRequestUnverifiable = errors.New("engine: the run's start request cannot be checked")

// RequestUnverifiableError says which run, and why.
type RequestUnverifiableError struct {
	RunID, Reason string
}

func (e *RequestUnverifiableError) Error() string {
	return fmt.Sprintf("engine: run %s cannot be checked against the request: %s (ADR 0103)", e.RunID, e.Reason)
}

func (e *RequestUnverifiableError) Is(target error) bool { return target == ErrRequestUnverifiable }

// testBeforeResume, if set by a test, runs between the check of a
// submission and the change it makes: the order of the two is set there.
var testBeforeResume func(id string)

// testBeforeAttach, if set by a test, runs between a submission's look for
// a finished run of its id and its attach to its parent: what happens there
// is found by its start.
var testBeforeAttach func(id string)

// errGenerationGone: the generation checked is no longer the run of the id.
var errGenerationGone = errors.New("engine: the run checked is gone")

// sdkPlan: a run of p is an SDK's, made for a request (ADR 0099).
func sdkPlan(p *ir.Plan) bool {
	_, _, ok := inputdigest.SDKPlan(p.Name)
	return ok
}

// subRequest is a submission's request and its digest.
type subRequest struct {
	q      inputdigest.Request
	digest string
	err    error // the submission cannot be read as the request of its plan
}

func requestOfSubmission(plan string, input []byte) subRequest {
	q, ok := inputdigest.RequestOf(plan, input)
	if !ok {
		return subRequest{err: errors.New("the request cannot be read")}
	}
	d, err := inputdigest.Digest(q.Kind, q.Name, q.Destination, q.Input)
	if err != nil {
		return subRequest{err: fmt.Errorf("the request has no canonical form: %w", err)}
	}
	return subRequest{q: q, digest: d}
}

// checkLive checks sub against a run not finished, by its start input.
func checkLive(id string, sub subRequest, plan string, input []byte) error {
	if sub.err != nil {
		return &RequestUnverifiableError{RunID: id, Reason: sub.err.Error()}
	}
	q, ok := inputdigest.RequestOf(plan, input)
	if !ok {
		return &RequestUnverifiableError{RunID: id, Reason: "its start input cannot be read"}
	}
	d, err := inputdigest.Digest(q.Kind, q.Name, q.Destination, q.Input)
	if err != nil {
		return &RequestUnverifiableError{RunID: id, Reason: "its start input has no canonical form: " + err.Error()}
	}
	if d == sub.digest {
		return nil
	}
	var differs []string
	if q.Kind != sub.q.Kind {
		differs = append(differs, "kind")
	}
	if q.Name != sub.q.Name {
		differs = append(differs, "name")
	}
	if (q.Destination == nil) != (sub.q.Destination == nil) || q.Destination != nil && *q.Destination != *sub.q.Destination {
		differs = append(differs, "destination")
	}
	if differs == nil {
		differs = append(differs, "input")
	} else if d2, err := inputdigest.Digest(q.Kind, q.Name, q.Destination, sub.q.Input); err != nil || d2 != d {
		differs = append(differs, "input")
	}
	return &RequestMismatchError{RunID: id, Differs: differs}
}

// checkFinished checks sub against a finished run, by the digest its marker
// keeps (ADR 0102).
func checkFinished(id string, sub subRequest, ri RunInfo) error {
	switch {
	case sub.err != nil:
		return &RequestUnverifiableError{RunID: id, Reason: sub.err.Error()}
	case ri.InputDigestVersion != inputDigestForm:
		return &RequestUnverifiableError{RunID: id, Reason: "it finished keeping no input digest"}
	case ri.InputDigest == "":
		return &RequestUnverifiableError{RunID: id, Reason: "its input digest is not known"}
	case ri.InputDigest == sub.digest:
		return nil
	}
	return &RequestMismatchError{RunID: id}
}

// foundOfMarker is the finished run en is the marker of: the digest it
// keeps, as RunInfo gives it; legacy when it is a marker before the digest,
// which keeps none and is not recorded as a graph run's (ADR 0102 decision
// 3, ADR 0104).
func foundOfMarker(en doneEntry) found {
	f := found{gen: en.answering(), finished: true, parent: en.parent, parentGen: en.parentGen,
		legacy: en.digest == nil && !en.graph}
	if en.digest != nil {
		en.digest.info(&f.digest)
	}
	return f
}

// finishedStatus: status is a finished run's.
func finishedStatus(status string) bool {
	switch status {
	case core.StatusCompleted.String(), core.StatusFailed.String(), core.StatusCancelled.String():
		return true
	}
	return false
}

// externalChild: a workflow run attached to its parent from outside (ADR
// 0065), by the mark of its start record.
func externalChild(plan string, input []byte) bool {
	if plan != inputdigest.PlanWorkflow {
		return false
	}
	r, ok := inputdigest.ReadStartRecord(input)
	return ok && r.ExternalParent
}

// found is a run of a submission's id, where Submit found it: finished
// (its record of finishing: no input, but its digest), or not (answered by
// its shard; read for the check).
type found struct {
	gen      runGen
	finished bool
	sdk      bool // not finished: the shard says it is an SDK plan's run
	// Finished: its parent, the generation of the parent run it was
	// attached to (zero: none recorded), and the digest its record keeps;
	// legacy: the record is a marker before the digest (ADR 0102, decision
	// 3).
	parent    string
	parentGen runGen
	digest    RunInfo
	legacy    bool
}

// answerExisting answers a submission that found a run of its id, on every
// path that finds one (finished, on a stopped lane, or by its shard), by
// one rule (ADR 0103): of the parent it names, of that parent's run there
// now if it names its generation; of the request the run was made for;
// and, matched and not finished, only then woken or reached, as the run
// checked. Graph runs are answered as before. again: the run checked is
// gone, and the submission is to be done again with what is there.
func (e *Engine) answerExisting(ctx context.Context, req SubmitRequest, p *ir.Plan, id string, f found) (SubmitResult, bool, error) {
	if f.finished {
		return e.answerFinished(id, req, p, f)
	}
	existing := SubmitResult{RunID: id, Existing: true, Generation: f.gen.public()}
	if !sdkPlan(p) && !f.sdk {
		return existing, false, nil
	}
	ri, err := e.GetInput(ctx, id)
	switch {
	case errors.Is(err, ErrUnknownRun), errors.Is(err, ErrKeptOutputUnverified):
		// Gone, or finished and forgotten meanwhile: asked again of what
		// is there.
		return SubmitResult{}, true, nil
	case ctx.Err() != nil:
		// Nothing changed: the caller may ask again.
		return SubmitResult{}, false, fmt.Errorf("%w: %w", ErrNotAccepted, ctx.Err())
	case err != nil:
		return SubmitResult{}, false, err
	}
	if ri.gen != f.gen {
		return SubmitResult{}, true, nil
	}
	if ri.Input == nil && !finishedStatus(ri.Status) {
		// Evicted, and its state could not be loaded now: nothing changed.
		return SubmitResult{}, false, fmt.Errorf("%w: run %s could not be loaded to check the request", ErrNotAccepted, id)
	}
	if ri.Input == nil {
		// Finished meanwhile, and kept but for its digest (ADR 0102).
		return e.answerFinished(id, req, p, found{gen: f.gen, finished: true, parent: ri.Parent, parentGen: ri.parentGen, digest: ri})
	}
	if err := checkLive(id, requestOfSubmission(p.Name, req.Input), ri.Plan, ri.Input); err != nil {
		return SubmitResult{}, false, err
	}
	// Reached only by the replay of its parent run (a submission naming
	// the parent, of its generation, checked by attach and startRun), or,
	// attached from outside, by an outside submission naming its parent or
	// none (decision 3).
	childExt := externalChild(ri.Plan, ri.Input)
	reach := childExt
	if req.Parent != "" {
		reach = externalChild(ri.Plan, req.Input) == childExt
	}
	if testBeforeResume != nil {
		testBeforeResume(id)
	}
	reply := make(chan error, 1)
	e.shardFor(id).inbox.Push(msg{kind: mResume, runID: id, gen: f.gen, reach: reach, drive: req.Drive, errReply: reply})
	// Matched: applied whatever the submitter does now, as attach is.
	select {
	case err := <-reply:
		if errors.Is(err, errGenerationGone) {
			return SubmitResult{}, true, nil
		}
		if err != nil {
			return SubmitResult{}, false, err
		}
	case <-e.fenced:
		return SubmitResult{}, false, ErrFenced
	case <-e.stopped:
		return SubmitResult{}, false, e.closedErr()
	}
	return existing, false, nil
}

// answerFinished answers a submission that found a finished run of its id,
// by its record (ADR 0103): of the parent it names, and of the parent run
// it was attached to if it names its generation (recorded; for a child
// that keeps none, the parent's run there now, as for one made before ADR
// 0103 not finished); of its request, by the digest it keeps (ADR 0102).
// A graph plan's submission that finds a graph run (or a run that keeps no
// digest) is answered as before.
func (e *Engine) answerFinished(id string, req SubmitRequest, p *ir.Plan, f found) (SubmitResult, bool, error) {
	if req.Parent != "" && req.Parent != f.parent {
		return SubmitResult{}, false, ErrParentUnavailable
	}
	if req.Parent != "" && req.ParentGen != "" {
		want, ok := f.parentGen, !f.parentGen.legacy()
		if !ok {
			want, ok = e.genNow(req.Parent)
		}
		if !ok || want.public() != req.ParentGen {
			return SubmitResult{}, false, ErrParentUnavailable
		}
	}
	if sdkPlan(p) || f.digest.InputDigestVersion != 0 {
		if err := checkFinishedRun(id, req, requestOfSubmission(p.Name, req.Input), f); err != nil {
			return SubmitResult{}, false, err
		}
	}
	return SubmitResult{RunID: id, Existing: true, Generation: f.gen.public()}, false, nil
}

// checkFinishedRun checks a submission's request against a finished run,
// by the digest it keeps (ADR 0102). A marker before the digest keeps none:
// the replay of the parent run takes its result as recorded; another
// submission is refused as unverifiable (ADR 0099, decision 6; ADR 0102,
// decision 3).
func checkFinishedRun(id string, req SubmitRequest, sub subRequest, f found) error {
	if f.legacy {
		if req.Parent != "" && !externalChild(inputdigest.PlanWorkflow, req.Input) {
			return nil
		}
		return &RequestUnverifiableError{RunID: id, Reason: "it finished before input digests, keeping none: read its result by its id"}
	}
	return checkFinished(id, sub, f.digest)
}

// genNow is the generation of the run of id there now: running, or
// finished and remembered. ok is false when there is none.
func (e *Engine) genNow(id string) (runGen, bool) {
	if g, ok := e.runGenOf(id); ok {
		return g, true
	}
	e.waitMu.Lock()
	ri, done := e.finished[id]
	e.waitMu.Unlock()
	if done {
		return ri.gen, !ri.gen.legacy()
	}
	if en, ok := e.marker(id); ok {
		g := en.answering()
		return g, !g.legacy()
	}
	return runGen{}, false
}

// resume applies a matched submission to generation gen of run id (shard
// loop): an unreached child it may reach is recovered; a workflow it
// drives, not left unreached, is made claimable.
func (s *shard) resume(m *msg) {
	r := s.runs[m.runID]
	if r == nil || r.gen != m.gen {
		m.errReply <- errGenerationGone
		return
	}
	if s.laneRefuses(r) {
		// Its lane stopped (ADR 0093): answered as it is, not changed.
		m.errReply <- nil
		return
	}
	if r.unreached && m.reach {
		r.unreached = false
		s.event(r, core.Event{Kind: core.EvRecover})
	}
	if m.drive && !r.unreached {
		s.driveReady(r.id)
	}
	m.errReply <- nil
}

// parentGenRefused: a submission naming parent run sent (zero: none sent)
// finds r, recorded as attached to another run of its parent (ADR 0103).
// One that keeps none is compared with the parent's run there now, by
// attach.
func parentGenRefused(r *run, sent runGen) bool {
	return !sent.legacy() && !r.parentGen.legacy() && sent != r.parentGen
}

// childRef is a child in its parent's index: of the parent run it was
// attached to (zero: not recorded, a child made before ADR 0103), and
// whether it finished.
type childRef struct {
	parentGen runGen
	done      bool
}

// of: the child is of the parent run of generation g. One that keeps no
// parent generation is of whatever run of its parent's id there is: it is
// not guessed (ADR 0103).
func (c childRef) of(g runGen) bool {
	return c.parentGen.legacy() || c.parentGen == g
}

// treeGen is the generation of the run of id whose children are listed:
// running, or finished and marked. known is false when there is none here.
func (s *shard) treeGen(id string) (runGen, bool) {
	if r := s.runs[id]; r != nil {
		return r.gen, true
	}
	if d := s.doneLog; d != nil {
		d.idx.mu.RLock()
		en, ok := d.idx.m[id]
		d.idx.mu.RUnlock()
		if ok && en.known {
			return en.run, true
		}
	}
	return runGen{}, false
}
