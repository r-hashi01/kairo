package kairo

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
)

// The rule's version is read from the start record as JSON, by its value
// (ADR 0101): without the key, a run goes on by the JSON rule, however its
// record is written; the number 1 is version 1; any other value (another
// number, text, null, a key of another case) is a version unknown here.
func TestCallIDRuleOfStartRecords(t *testing.T) {
	newRecord, err := json.Marshal(workflowInput("w", "v1", json.RawMessage(`{"a":1}`)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(newRecord, []byte(`{"call_id_rule":1,`)) {
		t.Fatalf("a new start record: %s", newRecord)
	}
	for _, tc := range []struct {
		raw     string
		unknown bool
	}{
		{string(newRecord), false},
		{`{"workflow":"w","input":null,"call_id_rule":1}`, false},
		{`{"workflow": "w", "input": null, "call_id_rule": 1.0}`, false},
		{`{"call_id_rule":1e0,"input":null,"workflow":"w"}`, false},
		// No version, written as each SDK wrote it, or read and written
		// again by a store: the JSON rule.
		{`{"workflow":"w","input":null}`, false},
		{`{"input":null,"workflow":"w"}`, false},
		{`{"workflow": "w", "input": null}`, false},
		{`{"input": null, "workflow": "w"}`, false},
		{`{"workflow":"w","input":null,"Call_Id_Rule":2}`, false},
		{`{"call_id_rule":2,"input":null,"workflow":"w"}`, true},
		{`{"call_id_rule":0,"input":null,"workflow":"w"}`, true},
		{`{"call_id_rule":-1,"input":null,"workflow":"w"}`, true},
		{`{"call_id_rule":"1","input":null,"workflow":"w"}`, true},
		{`{"call_id_rule":null,"input":null,"workflow":"w"}`, true},
		{`{"call_id_rule":true,"input":null,"workflow":"w"}`, true},
		{`{"call_id_rule":[1],"input":null,"workflow":"w"}`, true},
	} {
		err := checkCallIDRule("r", json.RawMessage(tc.raw))
		if !tc.unknown {
			if err != nil {
				t.Errorf("%s: %v", tc.raw, err)
			}
			continue
		}
		var r *CallIDRuleError
		if !errors.As(err, &r) || r.Kind != CallIDRuleUnknown || r.RunID != "r" || !errors.Is(err, ErrCallIDRule) {
			t.Errorf("%s: want %s, got %v", tc.raw, CallIDRuleUnknown, err)
		}
	}
}
