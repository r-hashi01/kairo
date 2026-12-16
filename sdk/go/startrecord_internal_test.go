package kairo

import (
	"encoding/json"
	"testing"

	"github.com/r-hashi01/kairo/internal/inputdigest"
)

// The SDK reads a start record as kairod reads it to derive its digest
// (ADR 0102): the same workflow and input, by the members' exact names.
func TestStartRecordIsReadAsKairodReadsIt(t *testing.T) {
	for _, in := range []string{
		`{"workflow":"pay","version":"v1","input":{"a":1}}`,
		`{"workflow":"pay","input":1,"Input":2}`,
		`{"workflow":"pay","Input":2}`,
		`{"Workflow":"pay","input":1}`,
		`{"workflow":"pay","input":1,"input":2}`,
		`{"workflow":"pay","input":null}`,
		`{"workflow":"pay"}`,
		`{"workflow":"pay","input":1,"version":2}`,
		`null`,
	} {
		name, _, got, ok := workflowOf(json.RawMessage(in))
		q, qok := inputdigest.RequestOf(planWorkflow, []byte(in))
		if ok != qok || name != q.Name || string(got) != string(q.Input) {
			t.Fatalf("%s: driven as %q %s (%v), digested as %q %s (%v)", in, name, got, ok, q.Name, q.Input, qok)
		}
	}
	for in, want := range map[string]bool{
		`{"workflow":"pay","input":1,"external_parent":true}`: true,
		`{"workflow":"pay","input":1,"External_Parent":true}`: false,
		`{"workflow":"pay","input":1,"external_parent":1}`:    false,
	} {
		if got := externallyAttached(json.RawMessage(in)); got != want {
			t.Fatalf("%s: attached from outside %v, want %v", in, got, want)
		}
	}
}
