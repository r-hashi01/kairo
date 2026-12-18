package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/ir"
	opmetrics "github.com/r-hashi01/kairo/metrics"
	"github.com/r-hashi01/kairo/sched"
	"github.com/r-hashi01/kairo/wal"
)

func TestClaimWorkflowByRunID(t *testing.T) {
	measured := make(chan opmetrics.Measurement, 4)
	e, err := engine.New(engine.Config{Shards: 2, NoSync: true, Metrics: opmetrics.SinkFunc(func(batch []opmetrics.Measurement) error {
		for _, metric := range batch {
			measured <- metric
		}
		return nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	var def ir.Definition
	if err := json.Unmarshal([]byte(`{"name":"kairo.workflow","root":{"kind":"wait","id":"done","signal":"done"}}`), &def); err != nil {
		t.Fatal(err)
	}
	if _, err := e.RegisterPlan(&def); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Submit(context.Background(), engine.SubmitRequest{
		Plan: "kairo.workflow", RunID: "target", Drive: true,
		Input: json.RawMessage(`{"workflow":"orders","version":"1"}`),
	}); err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"run_id":"target","owner":"driver","lease_ms":60000,"workflows":{"orders":["1"]}}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/workflow-drives/claim", bytes.NewReader(body))
	w := httptest.NewRecorder()
	(&API{E: e}).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var got driveClaimResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Claim == nil || got.Claim.Run.RunID != "target" || got.Claim.Until <= time.Now().UnixMilli() {
		t.Fatalf("claim: %+v", got)
	}
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case metric := <-measured:
			if metric.Labels.Path != "direct" || metric.Labels.Outcome != "claimed" {
				t.Fatalf("claim measurement = %+v", metric)
			}
			seen[metric.Name] = true
		case <-time.After(time.Second):
			t.Fatalf("claim measurements = %v", seen)
		}
	}
	if !seen[opmetrics.WorkflowClaim] || !seen[opmetrics.WorkflowClaimDuration] {
		t.Fatalf("claim measurements = %v", seen)
	}
}

func TestStartAdmissionOverloadReturnsRetryAfterBeforeCreatingRun(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var releaseOnce sync.Once
	e, err := engine.New(engine.Config{
		Shards:      1,
		DefaultTier: engine.TierMemory,
		Admission:   sched.AdmissionConfig{MaxStarting: 1},
		Sinks: func(tier engine.Tier, _ int) (wal.Sink, error) {
			if tier != engine.TierMemory {
				return nil, nil
			}
			return &wal.MemSink{Delay: func() {
				once.Do(func() { close(entered) })
				<-release
			}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		releaseOnce.Do(func() { close(release) })
		e.Close()
	}()
	var def ir.Definition
	if err := json.Unmarshal([]byte(`{"name":"wait","root":{"kind":"wait","id":"w","signal":"go"}}`), &def); err != nil {
		t.Fatal(err)
	}
	if _, err := e.RegisterPlan(&def); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	h := (&API{E: e}).Handler()
	post := func(id, tenant string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"plan":"wait","run_id":%q,"tenant":%q}`, id, tenant)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/runs", bytes.NewBufferString(body)))
		return w
	}
	done := make(chan *httptest.ResponseRecorder, 5)
	go func() { done <- post("start-0", "A") }()
	<-entered
	for i := 1; i <= 4; i++ {
		i := i
		go func() { done <- post(fmt.Sprintf("start-%d", i), string(rune('A'+i%2))) }()
	}
	for deadline := time.Now().Add(5 * time.Second); ; {
		starts := e.Stats().Starts
		if len(starts) == 1 && starts[0].Queued == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("starts never queued: %+v", starts)
		}
		time.Sleep(time.Millisecond)
	}
	w := post("rejected", "C")
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" {
		t.Fatalf("status=%d Retry-After=%q body=%s", w.Code, w.Header().Get("Retry-After"), w.Body.String())
	}
	if _, err := e.Get(context.Background(), "rejected"); err == nil {
		t.Fatal("rejected run exists")
	}
	releaseOnce.Do(func() { close(release) })
	for range 5 {
		if w := <-done; w.Code != http.StatusCreated {
			t.Fatalf("admitted status=%d body=%s", w.Code, w.Body.String())
		}
	}
}

// A request refused because another kairod took over the storage is not
// the client's fault (ADR 0091).
func TestFencedIsUnavailable(t *testing.T) {
	w := httptest.NewRecorder()
	fail(w, http.StatusBadRequest, fmt.Errorf("submit: %w", engine.ErrFenced))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", w.Code)
	}
}

// GET /v1/preserved lists the data kept for abandoned runs, by the names
// that -delete-preserved takes.
func TestPreservedList(t *testing.T) {
	snaps := blob.NewMem()
	gen := "01" + strings.Repeat("0", 30)
	name := "x@file:" + gen
	record := `{"run_id":"x","tier":"file","generation":"` + gen + `","abandoned_at":1700000000000,"snapshot":"snap/x#` + gen + `","blobs":"run/x#` + gen + `","provable":true}`
	if err := snaps.Put("abandoned/"+name, []byte(record)); err != nil {
		t.Fatal(err)
	}
	n, err := engine.ParseAbandonRun(name)
	if err != nil {
		t.Fatal(err)
	}
	e, err := engine.New(engine.Config{Shards: 1, NoSync: true, Snapshots: snaps, Blobs: blob.NewMem(), ImportPreserved: []engine.AbandonRun{n}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	(&API{E: e}).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/preserved", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var got struct {
		Preserved []struct {
			Run          string `json:"run"`
			Provable     bool   `json:"provable"`
			RecordsInLog bool   `json:"records_in_log"`
		} `json:"preserved"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Preserved) != 1 || got.Preserved[0].Run != name || !got.Preserved[0].Provable || got.Preserved[0].RecordsInLog {
		t.Fatalf("listed %s", w.Body.String())
	}
}

// A run's input is given back as it was submitted (ADR 0060): it is never a
// blob reference, so nothing in it is resolved, and a number keeps every
// digit, whatever strings or objects named "$blob" it holds (ADR 0102).
func TestRunInputIsGivenAsSubmitted(t *testing.T) {
	e, err := engine.New(engine.Config{Shards: 1, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	var def ir.Definition
	if err := json.Unmarshal([]byte(`{"name":"kairo.workflow","root":{"kind":"wait","id":"done","signal":"done"}}`), &def); err != nil {
		t.Fatal(err)
	}
	if _, err := e.RegisterPlan(&def); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	for i, in := range []string{
		`{"workflow":"pay","input":{"n":9007199254740993,"note":"$blob"}}`,
		`{"workflow":"pay","input":{"n":9007199254740993,"ref":{"$blob":"sha256:none"}}}`,
	} {
		id := fmt.Sprintf("r%d", i)
		if _, err := e.Submit(context.Background(), engine.SubmitRequest{Plan: "kairo.workflow", RunID: id, Input: json.RawMessage(in)}); err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		(&API{E: e}).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/runs/"+id+"?input=true", nil))
		if w.Code != http.StatusOK {
			t.Fatalf("status %d: %s", w.Code, w.Body.String())
		}
		var got struct {
			Input json.RawMessage `json:"input"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if string(got.Input) != in {
			t.Fatalf("input given back as %s, submitted as %s", got.Input, in)
		}
	}
}

// kairod answers a submission with the generation of the run answering,
// and a finished run of an SDK's plan with its input digest (ADR 0099
// decision 5, ADR 0102).
func TestSubmissionGenerationAndFinishedInputDigest(t *testing.T) {
	e, err := engine.New(engine.Config{Shards: 1, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	var def ir.Definition
	if err := json.Unmarshal([]byte(`{"name":"kairo.workflow","root":{"kind":"wait","id":"done","signal":"done"}}`), &def); err != nil {
		t.Fatal(err)
	}
	if _, err := e.RegisterPlan(&def); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	h := (&API{E: e}).Handler()
	do := func(method, path, body string) map[string]any {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		if w.Code/100 != 2 {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
		var got map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	submit := `{"plan":"kairo.workflow","run_id":"r","input":{"workflow":"pay","input":{"n":1}}}`
	first := do(http.MethodPost, "/v1/runs", submit)
	gen, _ := first["generation"].(string)
	if gen == "" {
		t.Fatalf("submitted: %v", first)
	}
	if again := do(http.MethodPost, "/v1/runs", submit); again["generation"] != gen || again["existing"] != true {
		t.Fatalf("submitted again: %v", again)
	}
	do(http.MethodPost, "/v1/runs/r/signals/done", `null`)
	got := do(http.MethodGet, "/v1/runs/r/wait", "")
	if got["input_digest_version"] != float64(1) || got["input_digest"] == "" || got["input_digest"] == nil || got["generation"] != gen {
		t.Fatalf("finished: %v", got)
	}
	if again := do(http.MethodPost, "/v1/runs", submit); again["generation"] != gen || again["existing"] != true {
		t.Fatalf("submitted once finished: %v", again)
	}
}

// ADR 0103: a resubmission refused by the check of its request is 422,
// with a code the SDKs map and what differs; one naming a parent's
// generation is taken; kairod says it checks.
func TestResubmissionCheckOverHTTP(t *testing.T) {
	e, err := engine.New(engine.Config{Shards: 2, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	for _, js := range []string{
		`{"name":"kairo.workflow","root":{"kind":"wait","id":"done","signal":"done"}}`,
		`{"name":"kairo.call/act","root":{"kind":"wait","id":"hold","signal":"go"}}`,
	} {
		var def ir.Definition
		if err := json.Unmarshal([]byte(js), &def); err != nil {
			t.Fatal(err)
		}
		if _, err := e.RegisterPlan(&def); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	h := (&API{E: e}).Handler()
	call := func(method, path, body string) (int, map[string]any) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		var out map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out
	}
	code, out := call(http.MethodPost, "/v1/runs", `{"plan":"kairo.workflow","tenant":"t","run_id":"p","input":{"workflow":"p","input":null}}`)
	if code != http.StatusCreated {
		t.Fatalf("parent: %d %v", code, out)
	}
	gen, _ := out["generation"].(string)
	if code, out := call(http.MethodPost, "/v1/runs", `{"plan":"kairo.call/act","tenant":"t","run_id":"c","parent":"p","parent_gen":"`+gen+`","input":{"in":1}}`); code != http.StatusCreated {
		t.Fatalf("child: %d %v", code, out)
	}
	code, out = call(http.MethodPost, "/v1/runs", `{"plan":"kairo.call/act","tenant":"t","run_id":"c","parent":"p","parent_gen":"`+gen+`","input":{"in":2}}`)
	if differs, _ := out["differs"].([]any); code != http.StatusUnprocessableEntity || out["code"] != "request_mismatch" || out["run_id"] != "c" || len(differs) != 1 || differs[0] != "input" {
		t.Fatalf("another input: %d %v", code, out)
	}
	if code, out := call(http.MethodPost, "/v1/runs", `{"plan":"kairo.call/act","tenant":"t","run_id":"c","parent":"p","parent_gen":"00","input":{"in":1}}`); code != http.StatusBadRequest {
		t.Fatalf("a malformed parent generation: %d %v", code, out)
	}
	if code, out := call(http.MethodGet, "/v1/features", ""); code != http.StatusOK || out["resubmission_check"] != float64(1) {
		t.Fatalf("features: %d %v", code, out)
	}
}
