package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/ir"
	opmetrics "github.com/r-hashi01/kairo/metrics"
)

// A claim by id of a workflow past its retention is answered 422
// resume_expired, the workflow left running (ADR 0105), and measured as
// failed, one of the outcomes of ADR 0076: any other is dropped unseen.
func TestExpiredClaimIsMeasuredAsFailed(t *testing.T) {
	measured := make(chan opmetrics.Measurement, 16)
	var skew atomic.Int64
	e, err := engine.New(engine.Config{
		Shards: 1, NoSync: true, DataDir: t.TempDir(), DefaultTier: engine.TierFile,
		Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) },
		Metrics: opmetrics.SinkFunc(func(batch []opmetrics.Measurement) error {
			for _, m := range batch {
				if m.Name == opmetrics.WorkflowClaim || m.Name == opmetrics.WorkflowClaimDuration {
					measured <- m
				}
			}
			return nil
		}),
	})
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
	if _, err := e.Submit(t.Context(), engine.SubmitRequest{
		Plan: "kairo.workflow", RunID: "p", Drive: true,
		Input: json.RawMessage(`{"workflow":"orders","version":"1"}`),
	}); err != nil {
		t.Fatal(err)
	}

	skew.Store(int64(25 * time.Hour)) // past the default IdempotencyTTL
	w := httptest.NewRecorder()
	(&API{E: e}).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/workflow-drives/claim",
		strings.NewReader(`{"run_id":"p","owner":"driver","lease_ms":60000,"workflows":{"orders":["1"]}}`)))
	var body struct {
		Code  string `json:"code"`
		RunID string `json:"run_id"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusUnprocessableEntity || body.Code != "resume_expired" || body.RunID != "p" {
		t.Fatalf("claim past the retention: %d %s", w.Code, w.Body)
	}
	if ri, err := e.Get(t.Context(), "p"); err != nil || ri.Status != "running" {
		t.Fatalf("the workflow after its claim was refused: %+v %v", ri, err)
	}

	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case m := <-measured:
			if m.Labels.Path != "direct" || m.Labels.Outcome != "failed" || seen[m.Name] {
				t.Fatalf("claim measurement = %+v, seen %v", m, seen)
			}
			if m.Name == opmetrics.WorkflowClaim && m.Value != 1 {
				t.Fatalf("claims counted = %v, want 1", m.Value)
			}
			seen[m.Name] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("claim measurements = %v, want the counter and the duration", seen)
		}
	}
}
