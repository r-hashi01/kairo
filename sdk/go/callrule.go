package kairo

import (
	"encoding/json"
	"errors"
	"fmt"
)

// A run keeps the call-id rule it started with (ADR 0101). Its start
// record (a workflow run's input: workflow, input, version, external
// parent) keeps the rule's version, call_id_rule; every SDK starts a new
// run with version 1: a call's id is of its input's JSON text, made once.
// A run without a version (started before it was kept) goes on by the
// rule of the SDK that drives it, as before: the Go SDK's is the JSON
// rule, the same as version 1. A run of a version unknown here is not
// driven. The version is read from the record as JSON, by its value: not
// from how the record is written.

// callIDRuleKey is the start record's key of the call-id rule's version.
const callIDRuleKey = "call_id_rule"

// callIDRuleVersion is the version of the call-id rule every new run starts
// with (ADR 0101, decision 1).
const callIDRuleVersion = 1

// CallIDRuleUnknown is the kind of CallIDRuleError, the same in every SDK
// (ADR 0101): the run started with a call-id rule version unknown here.
const CallIDRuleUnknown = "call_id_rule_unknown"

// ErrCallIDRule means a run is not driven or replayed here: it started
// with a call-id rule version this SDK does not know (ADR 0101, decision
// 2). Nothing of the run was written, and it is not failed: a drive stops
// before it makes anything; Replay stops at its start (ReplayBoundary).
// Its result can still be read (Get, Await).
var ErrCallIDRule = errors.New("kairo: the run's call-id rule version is unknown here")

// CallIDRuleError says which run is not driven here, and why: Kind is
// CallIDRuleUnknown.
type CallIDRuleError struct {
	RunID, Kind, Reason string
}

func (e *CallIDRuleError) Error() string {
	return fmt.Sprintf("kairo: run %s is not driven here (%s): %s (ADR 0101)", e.RunID, e.Kind, e.Reason)
}

func (e *CallIDRuleError) Is(target error) bool { return target == ErrCallIDRule }

// checkCallIDRule is nil if the Go SDK drives (or replays) run runID,
// whose start record is input: by its call_id_rule, read as JSON (ADR
// 0101, decisions 2 and 3):
//
//	no key           no version: the JSON rule, as before
//	the number 1     version 1: the JSON rule
//	anything else    CallIDRuleUnknown
//
// A record that is not a JSON object is not a start record: workflowOf
// tells.
func checkCallIDRule(runID string, input json.RawMessage) error {
	var record map[string]json.RawMessage
	if json.Unmarshal(input, &record) != nil {
		return nil
	}
	v, ok := record[callIDRuleKey]
	if !ok {
		return nil
	}
	var n any
	if json.Unmarshal(v, &n) == nil && n == any(float64(callIDRuleVersion)) {
		return nil
	}
	return &CallIDRuleError{RunID: runID, Kind: CallIDRuleUnknown, Reason: fmt.Sprintf("it started with call-id rule version %s, unknown here", v)}
}

// joinable is nil unless Run or Submit, which drive what they start or
// join, found ri, run id, unfinished and of a call-id rule version unknown
// here: refused at once, nothing written (ADR 0101). A finished run's
// result is read; Await and Get only read, and may wait.
func joinable(id string, ri RunInfo) error {
	if ri.Finished() {
		return nil
	}
	return checkCallIDRule(id, ri.Input)
}

// drivable is nil if this process may drive workflow run id, whose start
// record is input, by its call-id rule (ADR 0101). Not, it is observed as
// stuck: a process of an SDK that knows its version drives it.
func (k *Kairo) drivable(id string, input json.RawMessage) error {
	err := checkCallIDRule(id, input)
	k.rt.stuck(id, err)
	return err
}
