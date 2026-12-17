package inputdigest

import (
	"encoding/json"
	"strings"
)

// The plans of the SDKs' runs: a workflow written as code, a call of an
// action, a wait for a signal (ADR 0049).
const (
	PlanWorkflow = "kairo.workflow"
	PlanCall     = "kairo.call/"
	PlanWait     = "kairo.wait/"
)

// The kinds of request.
const (
	KindWorkflow = "workflow"
	KindAction   = "action"
	KindWait     = "wait"
)

// Request is what a run of an SDK's plan was made for: its kind, name,
// destination (an action's, or nil) and the JSON text of its input.
type Request struct {
	Kind        string
	Name        string
	Destination *string
	Input       json.RawMessage
}

// SDKPlan reports whether plan is one of the SDKs' (a run of it has a
// request), and its kind and name when it is a call's or a wait's: an
// action's, or a wait's signal (its timeout is the plan's, not the call's).
func SDKPlan(plan string) (kind, name string, ok bool) {
	if plan == PlanWorkflow {
		return KindWorkflow, "", true
	}
	if action, ok := strings.CutPrefix(plan, PlanCall); ok {
		return KindAction, action, true
	}
	if wait, ok := strings.CutPrefix(plan, PlanWait); ok {
		name, _, _ = strings.Cut(wait, "@")
		return KindWait, name, true
	}
	return "", "", false
}

// StartRecord is a workflow run's input, its start record: the workflow,
// its version ("": none), its input's JSON text, and whether it was
// attached to a parent from outside (ADR 0065).
type StartRecord struct {
	Workflow       string
	Version        string
	Input          json.RawMessage
	ExternalParent bool
}

// ReadStartRecord reads a workflow run's start record by its members'
// exact names, the last of a name twice, as JavaScript and Python read
// them: not as encoding/json fills a struct, matching a name whatever its
// case. ok is false without the workflow's name, or without its input:
// every start record holds its input, null when there is none (ADR 0102,
// decision 4). A version that is not a string is none, as in every SDK.
func ReadStartRecord(input []byte) (StartRecord, bool) {
	var m map[string]json.RawMessage
	if json.Unmarshal(input, &m) != nil || m == nil {
		return StartRecord{}, false
	}
	var r StartRecord
	in, ok := m["input"] // null: "null"; missing: not read
	if json.Unmarshal(m["workflow"], &r.Workflow) != nil || r.Workflow == "" || !ok {
		return StartRecord{}, false
	}
	r.Input = in
	_ = json.Unmarshal(m["version"], &r.Version)
	r.ExternalParent = string(m["external_parent"]) == "true"
	return r, true
}

// RequestOf is the request a run of plan with input (the run's input, as
// submitted) was made for. ok is false when plan is not an SDK's or input
// cannot be read:
//
//   - a workflow's input is its start record: {"workflow", "input"} with the
//     workflow's name, and its input, null when there is none; one without
//     its input cannot be read (ADR 0102, decision 4);
//   - a call's or a wait's is {"in", "destination"}; its input missing is
//     null (TypeScript's JSON.stringify drops an undefined one).
func RequestOf(plan string, input []byte) (Request, bool) {
	kind, name, ok := SDKPlan(plan)
	if !ok {
		return Request{}, false
	}
	if kind == KindWorkflow {
		r, ok := ReadStartRecord(input)
		if !ok {
			return Request{}, false
		}
		return Request{Kind: kind, Name: r.Workflow, Input: r.Input}, true
	}
	// Its members by their exact names, as a start record's (ReadStartRecord).
	var m map[string]json.RawMessage
	if json.Unmarshal(input, &m) != nil || m == nil {
		return Request{}, false
	}
	var destination *string
	if d, ok := m["destination"]; ok && json.Unmarshal(d, &destination) != nil {
		return Request{}, false
	}
	in, ok := m["in"]
	if !ok {
		in = json.RawMessage("null")
	}
	return Request{Kind: kind, Name: name, Destination: destination, Input: in}, true
}

// OfRun is the digest of the request a run of plan with input was made for
// (ADR 0102, decision 2): the one the SDK derives of it. ok is false when
// it has none: plan is not an SDK's, its input cannot be read, or has no
// canonical form.
func OfRun(plan string, input []byte) (digest string, ok bool) {
	q, ok := RequestOf(plan, input)
	if !ok {
		return "", false
	}
	d, err := Digest(q.Kind, q.Name, q.Destination, q.Input)
	return d, err == nil
}
