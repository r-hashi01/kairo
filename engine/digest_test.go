package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/internal/inputdigest"
	"github.com/r-hashi01/kairo/ir"
	"github.com/r-hashi01/kairo/wal"
)

// A finished run of an SDK's plan keeps the digest of its start input
// (ADR 0102, decision 2): the one the SDK derives, whether it finished
// as usual or recovery wrote its marker after a crash, and the same in
// what Get and Wait answer at once and from its marker after a restart.
// Every answer for its id names the same generation (ADR 0099, decision 5).
func TestFinishedRunKeepsItsInputDigest(t *testing.T) {
	const plan = `{"name":"kairo.workflow","root":{"kind":"wait","id":"w","signal":"go"}}`
	in := json.RawMessage(`{"workflow":"pay","input":{"n":9007199254740993,"note":"$blob"}}`)
	want, err := inputdigest.Digest(inputdigest.KindWorkflow, "pay", nil, []byte(`{"n":9007199254740993,"note":"$blob"}`))
	if err != nil {
		t.Fatal(err)
	}
	ft := TierFile
	for _, c := range []struct {
		name     string
		doneLogs func(int) (wal.Sink, error) // nil: the data directory's
		keep     bool                        // its output kept with its marker (ADR 0050)
	}{
		{"its marker written when it finished", nil, false},
		{"its output kept and its marker written when it finished", nil, true},
		{"its marker written by recovery", func(int) (wal.Sink, error) {
			return failingSink{&wal.MemSink{Delay: func() { panic("unreachable") }}}, nil
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			e1 := newEngine(t, Config{Shards: 1, DataDir: dir, NoSync: true, DoneLogs: c.doneLogs})
			mustPlan(t, e1, plan)
			if err := e1.Start(); err != nil {
				t.Fatal(err)
			}
			first, err := e1.Submit(context.Background(), SubmitRequest{Plan: "kairo.workflow", Input: in, Tier: &ft, RunID: "x", KeepOutput: c.keep})
			if err != nil || first.Existing || first.Generation == "" {
				t.Fatalf("submitted: %+v %v", first, err)
			}
			check := func(how string, e *Engine, ri RunInfo, trimmed bool) {
				t.Helper()
				if ri.InputDigestVersion != 1 || ri.InputDigest != want || ri.Trimmed != trimmed || ri.Generation != first.Generation {
					t.Fatalf("%s: digest %d %q, trimmed %v, generation %q; want 1 %q, %v, %q", how, ri.InputDigestVersion, ri.InputDigest, ri.Trimmed, ri.Generation, want, trimmed, first.Generation)
				}
				again, err := e.Submit(context.Background(), SubmitRequest{Plan: "kairo.workflow", Input: in, Tier: &ft, RunID: "x", KeepOutput: c.keep})
				if err != nil || !again.Existing || again.Generation != first.Generation {
					t.Fatalf("%s: submitted again: %+v %v", how, again, err)
				}
			}
			running, err := e1.Submit(context.Background(), SubmitRequest{Plan: "kairo.workflow", Input: in, Tier: &ft, RunID: "x", KeepOutput: c.keep})
			if err != nil || !running.Existing || running.Generation != first.Generation {
				t.Fatalf("submitted while it runs: %+v %v", running, err)
			}
			if ri, err := e1.Get(context.Background(), "x"); err != nil || ri.InputDigestVersion != 0 || ri.InputDigest != "" {
				t.Fatalf("running: %+v %v", ri, err) // its input is what to check against
			}
			e1.Signal("x", "go", nil)
			check("Wait", e1, wait(t, e1, "x"), false)
			ri, err := e1.Get(context.Background(), "x")
			if err != nil {
				t.Fatal(err)
			}
			check("Get", e1, ri, false)
			if c.doneLogs != nil {
				waitFor(t, func() bool { return e1.Stats().FailedLogs == 1 })
			} else {
				// Its marker is this engine's, not recovery's.
				waitFor(t, func() bool { _, ok := e1.marker("x"); return ok })
			}
			e1.Close()

			e2 := newEngine(t, Config{Shards: 1, DataDir: dir, NoSync: true})
			defer e2.Close()
			mustPlan(t, e2, plan)
			if err := e2.Start(); err != nil {
				t.Fatal(err)
			}
			ri, err = e2.Get(context.Background(), "x")
			if err != nil {
				t.Fatal(err)
			}
			check("Get after a restart", e2, ri, !c.keep)
		})
	}
}

// What a finished run keeps of its input digest, by its plan and input,
// and the marker version it is written in (ADR 0102, decision 3): only a
// run of an SDK's plan's is version 8, with its digest or none.
func TestMarkerDigest(t *testing.T) {
	sum := func(kind, name string, dest *string, in string) string {
		d, err := inputdigest.Digest(kind, name, dest, []byte(in))
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	eu := "eu"
	for _, c := range []struct {
		name      string
		digest    runDigest
		abandoned bool
		version   byte
		want      string // the digest RunInfo gives ("": none)
		form      int
	}{
		{"a graph run", digestOfRun("five", []byte(`{"q":"x"}`)), false, markerVersionGen, "", 0},
		{"a graph run abandoned", digestAbandoned("five"), true, markerVersionAbandoned, "", 0},
		{"a workflow", digestOfRun("kairo.workflow", []byte(`{"workflow":"pay","version":"v1","input":{"a":1.0}}`)), false, markerVersion,
			sum("workflow", "pay", nil, `{"a":1}`), 1},
		{"a workflow with a null input", digestOfRun("kairo.workflow", []byte(`{"workflow":"pay","input":null}`)), false, markerVersion,
			sum("workflow", "pay", nil, `null`), 1},
		{"a call with a destination", digestOfRun("kairo.call/charge", []byte(`{"in":[1,2],"destination":"eu"}`)), false, markerVersion,
			sum("action", "charge", &eu, `[1,2]`), 1},
		{"a call without its input", digestOfRun("kairo.call/charge", []byte(`{}`)), false, markerVersion,
			sum("action", "charge", nil, `null`), 1},
		{"a wait with a timeout", digestOfRun("kairo.wait/approve@1h", []byte(`{"in":null}`)), false, markerVersion,
			sum("wait", "approve", nil, `null`), 1},
		{"a workflow without its input", digestOfRun("kairo.workflow", []byte(`{"workflow":"pay"}`)), false, markerVersion, "", 1},
		{"an input with no canonical form", digestOfRun("kairo.workflow", []byte(`{"workflow":"pay","input":{"a":1,"a":2}}`)), false, markerVersion, "", 1},
		{"a workflow abandoned", digestAbandoned("kairo.workflow"), true, markerVersion, "", 1},
	} {
		m := marker{runID: "r", at: 5, status: "completed", run: runGen{1}, known: true, creationOrder: 1, abandoned: c.abandoned, digest: c.digest}
		b := encodeMarker(nil, m)
		if b[0] != c.version {
			t.Fatalf("%s: version %d, want %d", c.name, b[0], c.version)
		}
		got, err := decodeMarker(b)
		if err != nil || got.digest != m.digest || got.abandoned != c.abandoned {
			t.Fatalf("%s: read back %+v %v", c.name, got, err)
		}
		var ri RunInfo
		if en := doneFromMarker(got, 1); en.digest != nil {
			en.digest.info(&ri)
		}
		if ri.InputDigestVersion != c.form || ri.InputDigest != c.want {
			t.Fatalf("%s: RunInfo digest %d %q, want %d %q", c.name, ri.InputDigestVersion, ri.InputDigest, c.form, c.want)
		}
	}
	// A version 8 marker cut short, or with a digest flag it does not
	// know, is malformed.
	m := marker{runID: "r", at: 5, status: "completed", run: runGen{1}, known: true, creationOrder: 1,
		digest: digestOfRun("kairo.call/charge", []byte(`{"in":1}`))}
	b := encodeMarker(nil, m)
	for _, bad := range [][]byte{b[:len(b)-1], append(append([]byte{}, b[:len(b)-33]...), 2)} {
		if _, err := decodeMarker(bad); err == nil {
			t.Fatalf("malformed marker read: %x", bad)
		}
	}
}

// The cost a finished run of an SDK's plan adds to the shard loop (ADR
// 0102): its start input normalized and hashed once. A graph run's is
// the plan name's check only.
func BenchmarkDigestOfRun(b *testing.B) {
	field := func(n int) string {
		s := make([]byte, n)
		for i := range s {
			s[i] = 'a' + byte(i%26)
		}
		return string(s)
	}
	for _, c := range []struct {
		name, plan, input string
	}{
		{"graph", "five", `{"q":"x"}`},
		{"workflow-100B", "kairo.workflow", `{"workflow":"pay","version":"v1","input":{"id":12345,"amount":9007199254740993,"note":"` + field(40) + `"}}`},
		{"workflow-1KiB", "kairo.workflow", `{"workflow":"pay","input":{"items":[` + strings.Repeat(`{"sku":"abc-123","qty":2,"price":19.99},`, 24) + `{}]}}`},
		{"call-64KiB", "kairo.call/llm", `{"in":{"prompt":"` + field(64<<10) + `"}}`},
	} {
		b.Run(c.name, func(b *testing.B) {
			in := []byte(c.input)
			b.SetBytes(int64(len(in)))
			b.ReportAllocs()
			for b.Loop() {
				digestOfRun(c.plan, in)
			}
		})
	}
}

// A run that finished answers with its digest at once, while its end is
// becoming durable: not as a finished run that keeps none (ADR 0102).
func TestFinishedRunAnswersItsDigestBeforeItsEndIsDurable(t *testing.T) {
	in := []byte(`{"workflow":"pay","input":{"a":1}}`)
	want, err := inputdigest.Digest(inputdigest.KindWorkflow, "pay", nil, []byte(`{"a":1}`))
	if err != nil {
		t.Fatal(err)
	}
	st := core.NewState("x")
	st.Input, st.Status = in, core.StatusCompleted
	r := &run{id: "x", plan: &ir.Plan{Name: "kairo.workflow"}, st: st, status: core.StatusCompleted}
	if ri := (&shard{}).info(r); ri.InputDigestVersion != 0 {
		t.Fatalf("running: %d %q", ri.InputDigestVersion, ri.InputDigest)
	}
	r.done = true // its end held until durable (shard.done)
	if ri := (&shard{}).info(r); ri.InputDigestVersion != 1 || ri.InputDigest != want {
		t.Fatalf("finished: %d %q, want 1 %q", ri.InputDigestVersion, ri.InputDigest, want)
	}
}

// A submission that finds a finished run answers with that run's
// generation, read with it: not none, when its marker expires between two
// reads (each read takes the time anew).
func TestSubmissionFindingAMarkerAnswersItsGeneration(t *testing.T) {
	gen := runGen{1}
	ms := int64(1999) // the marker is due until 2000; each reading of the clock is 1ms later
	e := &Engine{cfg: Config{IdempotencyTTL: time.Second, Now: func() time.Time { ms++; return time.UnixMilli(ms) }},
		shards: []*shard{{doneLog: &doneLog{idx: doneIndex{m: map[string]doneEntry{"x": {at: 1000, known: true, run: gen}}}}}}}
	r, err := e.submitID(context.Background(), SubmitRequest{}, &ir.Plan{Name: "graph"}, TierFile, "x", false)
	if err != nil || !r.Existing || r.Generation != gen.public() {
		t.Fatalf("submitted: %+v %v; want existing, generation %s", r, err, gen.public())
	}
}
