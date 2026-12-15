package kairo

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strings"
	"testing"
)

// startRecord is a line of sdk/testdata/start-records.jsonl: a start
// record (raw, its bytes as stored) that SDK sdk of release version wrote
// before ADR 0100, and the family of call-id rule it is of ("ts": the
// TypeScript SDK's old rule; "json": the JSON rule).
type startRecord struct {
	SDK, Version, Variant, Raw, Family string
}

func readStartRecords(t *testing.T) []startRecord {
	t.Helper()
	f, err := os.Open("../testdata/start-records.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []startRecord
	sc := bufio.NewScanner(f) // lines end at \n only: U+2028 and U+2029 are in strings
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		var r startRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatalf("line %d: %v", len(out)+1, err)
		}
		out = append(out, r)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// Every start record each release before ADR 0100 wrote is told to be of
// its SDK's family, from its bytes as stored: a TypeScript one is refused
// here (CallIDRuleUnsupported), a Go or Python one is driven by the JSON
// rule (ADR 0100, decision 5). Read and written again by a store that
// normalizes JSON (keys reordered, spaces), none can be told any more.
func TestStartRecordsOfEachRelease(t *testing.T) {
	records := readStartRecords(t)
	seen := map[string]bool{}
	for i, r := range records {
		seen[r.SDK] = true
		raw := json.RawMessage(r.Raw)
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(raw, &keys); err != nil {
			t.Fatalf("line %d: %v", i+1, err)
		}
		if _, ok := keys[callIDRuleKey]; ok {
			t.Fatalf("line %d (%s %s %s) has a rule version", i+1, r.SDK, r.Version, r.Variant)
		}
		want := map[string]string{"ts": familyTypeScript, "go": familyGo, "python": familyPython}[r.SDK]
		if got := startFamily(raw); got != want || (r.Family == "ts") != (want == familyTypeScript) {
			t.Fatalf("line %d (%s %s %s, %s): family %q, want %q", i+1, r.SDK, r.Version, r.Variant, r.Family, got, want)
		}
		err := checkCallIDRule("r", raw)
		switch r.Family {
		case "ts":
			wantRule(t, err, CallIDRuleUnsupported)
		case "json":
			if err != nil {
				t.Fatalf("line %d (%s %s %s): %v", i+1, r.SDK, r.Version, r.Variant, err)
			}
		default:
			t.Fatalf("line %d: family %q", i+1, r.Family)
		}
		if reread := jsonbText(t, raw); reread != r.Raw {
			if err := checkCallIDRule("r", json.RawMessage(reread)); !errors.Is(err, ErrCallIDRule) || err.(*CallIDRuleError).Kind != CallIDRuleUnknown {
				t.Fatalf("line %d (%s %s %s) read again as %s: %v", i+1, r.SDK, r.Version, r.Variant, reread, err)
			}
		}
	}
	if !seen["ts"] || !seen["go"] || !seen["python"] {
		t.Fatalf("records of %v only", seen)
	}
}

func wantRule(t *testing.T, err error, kind string) {
	t.Helper()
	var r *CallIDRuleError
	if !errors.Is(err, ErrCallIDRule) || !errors.As(err, &r) || r.Kind != kind || r.RunID != "r" {
		t.Fatalf("want %s, got %v", kind, err)
	}
}

// jsonbText is raw as PostgreSQL's JSONB gives it back: keys by length,
// then bytes; a space after each colon and comma.
func jsonbText(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	var write func(any)
	write = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			keys := make([]string, 0, len(x))
			for k := range x {
				keys = append(keys, k)
			}
			sort.Slice(keys, func(i, j int) bool {
				if len(keys[i]) != len(keys[j]) {
					return len(keys[i]) < len(keys[j])
				}
				return keys[i] < keys[j]
			})
			b.WriteByte('{')
			for i, k := range keys {
				if i > 0 {
					b.WriteString(", ")
				}
				kb, _ := json.Marshal(k)
				b.Write(kb)
				b.WriteString(": ")
				write(x[k])
			}
			b.WriteByte('}')
		case []any:
			b.WriteByte('[')
			for i, e := range x {
				if i > 0 {
					b.WriteString(", ")
				}
				write(e)
			}
			b.WriteByte(']')
		default:
			vb, _ := json.Marshal(x)
			b.Write(vb)
		}
	}
	write(v)
	return b.String()
}

// The rule's version is read as written: 1 is the JSON rule; any other
// value (another number, text, null) is a version unknown here. Without a
// version, a record no SDK is known to write cannot be told.
func TestCallIDRuleOfStartRecords(t *testing.T) {
	newRecord, err := json.Marshal(workflowInput("w", "v1", json.RawMessage(`{"a":1}`)))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		raw, kind string // kind "": driven by the JSON rule
	}{
		{string(newRecord), ""},
		{`{"workflow":"w","input":null,"call_id_rule":1}`, ""},
		{`{"workflow": "w", "input": null, "call_id_rule": 1}`, ""},
		{`{"call_id_rule":2,"input":null,"workflow":"w"}`, CallIDRuleUnknown},
		{`{"call_id_rule":0,"input":null,"workflow":"w"}`, CallIDRuleUnknown},
		{`{"call_id_rule":1.0,"input":null,"workflow":"w"}`, CallIDRuleUnknown},
		{`{"call_id_rule":"1","input":null,"workflow":"w"}`, CallIDRuleUnknown},
		{`{"call_id_rule":null,"input":null,"workflow":"w"}`, CallIDRuleUnknown},
		{`{"workflow":"w","input":null,"Call_Id_Rule":1}`, CallIDRuleUnsupported}, // not the key: TypeScript's, without a version
		{`{"workflow":"w","input":null}`, CallIDRuleUnsupported},
		{`{"input":null,"workflow":"w"}`, ""},
		{`{"external_parent":true,"input":null,"workflow":"w"}`, ""},
		{`{"workflow": "w", "input": null}`, ""},
		{`{"input": null, "workflow": "w"}`, CallIDRuleUnknown}, // read again (JSONB)
		{`{"input":	null,"workflow":"w"}`, CallIDRuleUnknown},
		{`{"external_parent": true, "input": null, "workflow": "w"}`, CallIDRuleUnknown},
		{` {"input":null,"workflow":"w"}`, CallIDRuleUnknown},
		{`{"version":"v1","workflow":"w","input":null}`, CallIDRuleUnknown},
		{`{"workflow" :"w","input":null}`, CallIDRuleUnknown},
		{`null`, CallIDRuleUnknown},
		{`not json`, CallIDRuleUnknown},
	} {
		err := checkCallIDRule("r", json.RawMessage(tc.raw))
		if tc.kind == "" {
			if err != nil {
				t.Errorf("%s: %v", tc.raw, err)
			}
			continue
		}
		var r *CallIDRuleError
		if !errors.As(err, &r) || r.Kind != tc.kind || !errors.Is(err, ErrCallIDRule) {
			t.Errorf("%s: want %s, got %v", tc.raw, tc.kind, err)
		}
	}
	if !bytes.HasPrefix(newRecord, []byte(`{"call_id_rule":1,`)) {
		t.Fatalf("a new start record: %s", newRecord)
	}
}
