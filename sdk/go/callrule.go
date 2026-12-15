package kairo

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// A run keeps the call-id rule it started with (ADR 0100). Its start
// record (a workflow run's input: workflow, input, version, external
// parent) keeps the rule's version, call_id_rule; every SDK starts a new
// run with version 1: a call's id is of its input's JSON text, made once.
// A run started before the version was kept follows the rule of the SDK
// family that wrote its start record, read from the record's bytes as
// stored. The Go SDK has one rule only, the JSON rule (version 1, and the
// Go and Python SDKs' before it): it drives a run only by that rule, and
// refuses the others, before anything of the run is written.

// callIDRuleKey is the start record's key of the call-id rule's version.
const callIDRuleKey = "call_id_rule"

// callIDRuleVersion is the version of the call-id rule every new run starts
// with (ADR 0100, decision 1).
const callIDRuleVersion = 1

// Kinds of CallIDRuleError, the same in every SDK (ADR 0100).
const (
	// CallIDRuleUnsupported: the run's rule is not one this SDK has (a run
	// started without a version by the TypeScript SDK, whose old rule only
	// the TypeScript SDK has).
	CallIDRuleUnsupported = "call_id_rule_unsupported"
	// CallIDRuleUnknown: the run's rule cannot be told (a start record
	// without a version that no SDK's family is known to write), or is of a
	// version unknown here.
	CallIDRuleUnknown = "call_id_rule_unknown"
)

// ErrCallIDRule means a run is not driven or replayed here: the call-id
// rule it started with is not one this SDK has, or cannot be told (ADR
// 0100). Nothing of the run was written, and it is not failed: a drive
// stops before it makes anything, as one that left its record does (ADR
// 0084); Replay stops at its start (ReplayBoundary).
var ErrCallIDRule = errors.New("kairo: the run's call-id rule is not this SDK's")

// CallIDRuleError says which run is not driven here, and why: Kind is
// CallIDRuleUnsupported or CallIDRuleUnknown.
type CallIDRuleError struct {
	RunID, Kind, Reason string
}

func (e *CallIDRuleError) Error() string {
	return fmt.Sprintf("kairo: run %s is not driven here (%s): %s (ADR 0100)", e.RunID, e.Kind, e.Reason)
}

func (e *CallIDRuleError) Is(target error) bool { return target == ErrCallIDRule }

// SDK families that wrote start records without a rule version (the
// releases before ADR 0100, v0.1.0 to v0.6.1), by the bytes they begin
// with.
const (
	familyTypeScript = "typescript" // JSON.stringify: {"workflow":"
	familyPython     = "python"     // json.dumps: {"workflow": "
	familyGo         = "go"         // json.Marshal, keys sorted: {"external_parent": or {"input":, no space after
)

// goStart: raw begins as json.Marshal writes a start record (keys sorted,
// no space after the colon). A record read and written again (as
// PostgreSQL's JSONB does: keys reordered, a space after each colon) may
// begin with the same key, but a space follows its colon: not Go's.
func goStart(raw []byte) bool {
	for _, key := range [][]byte{[]byte(`{"external_parent":`), []byte(`{"input":`)} {
		if rest, ok := bytes.CutPrefix(raw, key); ok {
			return len(rest) > 0 && !isJSONSpace(rest[0])
		}
	}
	return false
}

func isJSONSpace(b byte) bool { return b == ' ' || b == '\t' || b == '\n' || b == '\r' }

// startFamily is the SDK family that wrote start record raw, one without a
// rule version, read from its bytes as stored: "" if no family is known to
// write them. raw must be the bytes the store keeps, not a record read and
// written again (keys and spaces would then be another's).
func startFamily(raw []byte) string {
	switch {
	case bytes.HasPrefix(raw, []byte(`{"workflow":"`)):
		return familyTypeScript
	case bytes.HasPrefix(raw, []byte(`{"workflow": "`)):
		return familyPython
	case goStart(raw):
		return familyGo
	}
	return ""
}

// checkCallIDRule is nil if the Go SDK drives (or replays) run runID, whose
// start record, as stored, is raw: if the run's rule is the JSON rule. By
// the record (ADR 0100, decision 5):
//
//	version 1                       the JSON rule
//	no version, Go or Python        the JSON rule
//	no version, TypeScript          CallIDRuleUnsupported
//	no version, family not known    CallIDRuleUnknown
//	another version                 CallIDRuleUnknown
//
// The version is the value written, 1, and no other text of it.
func checkCallIDRule(runID string, raw json.RawMessage) error {
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil {
		return &CallIDRuleError{RunID: runID, Kind: CallIDRuleUnknown, Reason: "its start record cannot be read: " + err.Error()}
	}
	if v, ok := keys[callIDRuleKey]; ok {
		if string(v) == "1" {
			return nil
		}
		return &CallIDRuleError{RunID: runID, Kind: CallIDRuleUnknown, Reason: fmt.Sprintf("it started with call-id rule version %s, unknown here", v)}
	}
	switch startFamily(raw) {
	case familyGo, familyPython:
		return nil
	case familyTypeScript:
		return &CallIDRuleError{RunID: runID, Kind: CallIDRuleUnsupported,
			Reason: "it started without a call-id rule version, by the TypeScript SDK, whose rule then only the TypeScript SDK has"}
	}
	return &CallIDRuleError{RunID: runID, Kind: CallIDRuleUnknown,
		Reason: "it started without a call-id rule version, and which SDK wrote its start record cannot be told"}
}

// drivable is nil if this process may drive workflow run id, as read
// (ri): embedded, by its call-id rule (ADR 0100). Not, it is observed as
// stuck: the run is another SDK's to drive, or none's.
func (k *Kairo) drivable(id string, ri RunInfo) error {
	if k.remote != nil {
		// kairod keeps the start record as it does (ADR 0099, stage 4).
		return nil
	}
	err := checkCallIDRule(id, ri.Input)
	k.rt.stuck(id, err)
	return err
}
