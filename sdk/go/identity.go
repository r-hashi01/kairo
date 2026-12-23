package kairo

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/r-hashi01/kairo/internal/inputdigest"
	"strings"
)

// A run keeps the request it was started with (ADR 0099): a run of an id
// that exists already is driven with its own definition and input, and a
// request that reaches it (a submission with the same id, a replay reaching
// a call or a child workflow it made) is checked with the run's start
// information first: its kind and name, and the digest of its input
// (inputDigest), kept with the run's row from when it is made.

// ErrRequestMismatch means a run of the id was started for another request:
// another workflow, action, wait or destination, or another input (compared
// without losing numbers). Nothing of the run changed (ADR 0099).
var ErrRequestMismatch = errors.New("kairo: the run was started for another request")

// RequestMismatchError says which run was started for another request, and
// what of it differs: "kind", "name", "destination", "input".
type RequestMismatchError struct {
	RunID   string
	Differs []string
}

func (e *RequestMismatchError) Error() string {
	return fmt.Sprintf("kairo: run %s was started for another request: its %s differs (ADR 0099)", e.RunID, strings.Join(e.Differs, ", "))
}

func (e *RequestMismatchError) Is(target error) bool { return target == ErrRequestMismatch }

// ErrRequestUnverifiable means a run of the id exists, but the request it
// was started with cannot be read to check another against it: its digest
// is malformed, or, a row written before the digest, its input cannot be
// read. Nothing of the run changed (ADR 0099). Get still reads it.
var ErrRequestUnverifiable = errors.New("kairo: the run's start request cannot be checked")

// RequestUnverifiableError says which run cannot be checked, and why.
type RequestUnverifiableError struct {
	RunID, Reason string
}

func (e *RequestUnverifiableError) Error() string {
	return fmt.Sprintf("kairo: run %s cannot be checked against the request: %s (ADR 0099)", e.RunID, e.Reason)
}

func (e *RequestUnverifiableError) Is(target error) bool { return target == ErrRequestUnverifiable }

// refused: a request a run of its id was not started for, or cannot be
// checked against; or a workflow run found that is not driven here, of a
// call-id rule version unknown here (ADR 0101).
func refused(err error) bool {
	return errors.Is(err, ErrRequestMismatch) || errors.Is(err, ErrRequestUnverifiable) || errors.Is(err, ErrCallIDRule)
}

// callRefused: a workflow's call (an action's call, a wait, a child
// workflow) refused at its submission: refused, the run of the call's id
// not of this workflow's run (ErrParentUnavailable), or the workflow past
// kairod's retention (ErrResumeExpired, ADR 0105). The drive stops at
// it, the workflow left running and the call not made again (ADR 0101).
// Only what the submission was told: no earlier call, or result lost, is
// assumed of the run there. A submission from outside a workflow (Run)
// refused is that caller's, as before.
func callRefused(err error) bool {
	return refused(err) || errors.Is(err, ErrParentUnavailable) || errors.Is(err, ErrResumeExpired)
}

// Kinds of request (ADR 0099): not the call ids' kinds.
const (
	requestWorkflow = inputdigest.KindWorkflow
	requestAction   = inputdigest.KindAction
	requestWait     = inputdigest.KindWait
)

// request is what a run is made for: its kind and name, an action call's
// destination (nil: none), and its input, canonical and digested.
type request struct {
	kind, name  string
	destination *string
	canon       string
	digest      string
}

// newRequest is the request of kind and name with the JSON text input. An
// input with no canonical form, or a request that is not Unicode text, is
// an error (inputError): it is not submitted or called (ADR 0099, decision
// 3).
func newRequest(kind, name string, destination *string, input []byte) (*request, error) {
	if err := checkRequest(kind, name, destination); err != nil {
		return nil, err
	}
	canon, err := canonicalInput(input)
	if err != nil {
		return nil, err
	}
	digest, err := digestOf(kind, name, destination, canon)
	if err != nil {
		return nil, err
	}
	return &request{kind: kind, name: name, destination: destination, canon: canon, digest: digest}, nil
}

// callRequest is the request of a call of plan (an action's or a wait's)
// with input text (the JSON text its row keeps as {"in"}, and its handler
// gets).
func callRequest(plan string, text json.RawMessage, destination string) (*request, error) {
	kind, name, ok := planRequest(plan)
	if !ok {
		return nil, fmt.Errorf("kairo: plan %s makes no call", plan)
	}
	var dest *string
	if destination != "" {
		dest = &destination
	}
	return newRequest(kind, name, dest, text)
}

// planRequest is the kind and name of a call of plan: an action's, or a
// wait's (its signal's name; its timeout is the plan's, not the call's).
func planRequest(plan string) (kind, name string, ok bool) {
	kind, name, ok = inputdigest.SDKPlan(plan)
	return kind, name, ok && kind != requestWorkflow
}

// rowRequest is the request row was made for, read from its plan and its
// input as kairod reads it (inputdigest.RequestOf, ADR 0102): kind, name,
// destination and the input's JSON text (readable false: the input cannot
// be read).
func rowRequest(row *RunRow) (kind, name string, destination *string, input json.RawMessage, readable bool) {
	if q, ok := inputdigest.RequestOf(row.Plan, row.Input); ok {
		return q.Kind, q.Name, q.Destination, q.Input, true
	}
	if row.Plan == planWorkflow {
		return requestWorkflow, row.Workflow, nil, nil, false
	}
	kind, name, ok := planRequest(row.Plan)
	if !ok {
		return "", row.Plan, nil, nil, false
	}
	return kind, name, nil, nil, false
}

// inputDigestVersion is the form of the digest a new row keeps
// (RunRow.InputDigestVersion): 0 is a row of the form before it.
const inputDigestVersion = 1

// wellFormedDigest: 64 lowercase hex digits, as inputDigest writes it.
func wellFormedDigest(d string) bool {
	if len(d) != 64 {
		return false
	}
	for i := 0; i < len(d); i++ {
		if c := d[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// verifyRequest checks request q against run row (runID), in the
// transaction that found it: nil if it was made for q (its version is not
// compared: it goes on with its own, ADR 0060). It writes nothing: a row is
// not given a digest, its form or a generation for being checked. By the
// row's form (InputDigestVersion) and digest:
//
//	0, none          a row of the form before the digest: checked by the
//	                 input it keeps, digested now (an embedded run keeps it
//	                 until its tree is removed, so no row is taken
//	                 unchecked); unverifiable if it cannot be read or has no
//	                 canonical form
//	0, a digest      unverifiable: the form before has none
//	1, well formed   checked by the digest
//	1, none or not   unverifiable
//	well formed
//	another form     unverifiable
//
// Another request is ErrRequestMismatch; unverifiable,
// ErrRequestUnverifiable.
func verifyRequest(runID string, row *RunRow, q *request) error {
	kind, name, dest, input, readable := rowRequest(row)
	var canon string
	switch {
	case row.InputDigestVersion == 0 && row.InputDigest == "":
		if !readable {
			return &RequestUnverifiableError{RunID: runID, Reason: "it keeps no input digest, and its input cannot be read"}
		}
		var err error
		if canon, err = canonicalInput(input); err != nil {
			return &RequestUnverifiableError{RunID: runID, Reason: "it keeps no input digest, and its input has no canonical form: " + err.Error()}
		}
	case row.InputDigestVersion == 0:
		return &RequestUnverifiableError{RunID: runID, Reason: "its row of the form before input digests has one"}
	case row.InputDigestVersion != inputDigestVersion:
		return &RequestUnverifiableError{RunID: runID, Reason: fmt.Sprintf("its input digest is of form %d, unknown here", row.InputDigestVersion)}
	case row.InputDigest == "":
		return &RequestUnverifiableError{RunID: runID, Reason: "its input digest is missing"}
	case !wellFormedDigest(row.InputDigest):
		return &RequestUnverifiableError{RunID: runID, Reason: "its input digest is malformed"}
	case row.InputDigest == q.digest:
		return nil // the digest is of the kind, name and destination too
	}
	var differs []string
	if kind != q.kind {
		differs = append(differs, "kind")
	}
	if name != q.name {
		differs = append(differs, "name")
	}
	if (dest == nil) != (q.destination == nil) || dest != nil && *dest != *q.destination {
		differs = append(differs, "destination")
	}
	if row.InputDigestVersion == 0 {
		if canon != q.canon {
			differs = append(differs, "input")
		}
	} else if d, err := digestOf(kind, name, dest, q.canon); err != nil || d != row.InputDigest {
		// q's input under the row's own request: another digest, another
		// input.
		differs = append(differs, "input")
	}
	if differs == nil && row.InputDigestVersion != 0 {
		// The digests differ, though nothing read from the row does: its
		// digest is not of the request its row reads as. Not joined.
		differs = append(differs, "input")
	}
	if differs == nil {
		return nil
	}
	return &RequestMismatchError{RunID: runID, Differs: differs}
}
