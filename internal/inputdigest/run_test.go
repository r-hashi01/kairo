package inputdigest

import (
	"encoding/json"
	"testing"
)

// A run's request is read from its plan and its input by the members'
// exact names, as every SDK reads them.
func TestRequestOf(t *testing.T) {
	eu := "eu"
	for _, c := range []struct {
		plan, input string
		want        *Request
	}{
		{"kairo.workflow", `{"workflow":"pay","version":"v1","input":{"a":1}}`, &Request{Kind: KindWorkflow, Name: "pay", Input: json.RawMessage(`{"a":1}`)}},
		{"kairo.workflow", `{"workflow":"pay","input":null}`, &Request{Kind: KindWorkflow, Name: "pay", Input: json.RawMessage(`null`)}},
		{"kairo.workflow", `{"workflow":"pay","input":1,"Input":2}`, &Request{Kind: KindWorkflow, Name: "pay", Input: json.RawMessage(`1`)}},
		{"kairo.workflow", `{"workflow":"pay","input":1,"input":2}`, &Request{Kind: KindWorkflow, Name: "pay", Input: json.RawMessage(`2`)}},
		{"kairo.workflow", `{"workflow":"pay"}`, nil},
		{"kairo.workflow", `{"Workflow":"pay","input":1}`, nil},
		{"kairo.workflow", `{"workflow":1,"input":1}`, nil},
		{"kairo.workflow", `null`, nil},
		{"kairo.call/charge", `{"in":[1],"destination":"eu"}`, &Request{Kind: KindAction, Name: "charge", Destination: &eu, Input: json.RawMessage(`[1]`)}},
		{"kairo.call/charge", `{"In":[1]}`, &Request{Kind: KindAction, Name: "charge", Input: json.RawMessage(`null`)}},
		{"kairo.call/charge", `{"in":1,"destination":null}`, &Request{Kind: KindAction, Name: "charge", Input: json.RawMessage(`1`)}},
		{"kairo.call/charge", `{"in":1,"destination":2}`, nil},
		{"kairo.wait/approve@1h", `{}`, &Request{Kind: KindWait, Name: "approve", Input: json.RawMessage(`null`)}},
		{"five", `{"q":"x"}`, nil},
	} {
		got, ok := RequestOf(c.plan, []byte(c.input))
		if c.want == nil {
			if ok {
				t.Fatalf("%s %s: read as %+v", c.plan, c.input, got)
			}
			continue
		}
		same := ok && got.Kind == c.want.Kind && got.Name == c.want.Name && string(got.Input) == string(c.want.Input) &&
			(got.Destination == nil) == (c.want.Destination == nil) && (got.Destination == nil || *got.Destination == *c.want.Destination)
		if !same {
			t.Fatalf("%s %s: %+v %v, want %+v", c.plan, c.input, got, ok, *c.want)
		}
	}
}
