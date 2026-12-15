package kairo

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A run kairod reports abandoned (ADR 0094) is told apart from a run whose
// result is no longer kept and from an ordinary failure, though kairod
// reports it trimmed and failed too.
func TestAbandonedRunIsToldApart(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/runs/abandoned":
			w.Write([]byte(`{"run_id":"abandoned","status":"failed","trimmed":true,"error_code":"run_abandoned","error":"its state could not be restored"}`))
		case "/v1/runs/trimmed":
			w.Write([]byte(`{"run_id":"trimmed","status":"failed","trimmed":true}`))
		case "/v1/runs/failed":
			w.Write([]byte(`{"run_id":"failed","status":"failed","error":"boom"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	m := &remote{url: srv.URL, client: srv.Client()}
	get := func(id string) RunInfo {
		t.Helper()
		ri, err := m.get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		return ri
	}

	ri := get("abandoned")
	if ri.ErrorCode != CodeRunAbandoned {
		t.Fatalf("RunInfo: %+v", ri)
	}
	_, err := callResult("w", "abandoned", planCall+"act", ri)
	var ce *CallError
	if !errors.Is(err, ErrRunAbandoned) || errors.Is(err, ErrResultLost) || !errors.As(err, &ce) || ce.Code != CodeRunAbandoned {
		t.Fatalf("call: %v", err)
	}
	if _, err := done("abandoned", ri); !errors.Is(err, ErrRunAbandoned) || errors.Is(err, ErrResultLost) {
		t.Fatalf("workflow: %v", err)
	}

	var lost *ResultLostError
	if _, err := callResult("w", "trimmed", planCall+"act", get("trimmed")); !errors.Is(err, ErrResultLost) || errors.Is(err, ErrRunAbandoned) ||
		!errors.As(err, &lost) || lost.Workflow != "w" || lost.Call != "trimmed" || lost.Reason != ReasonNotKept {
		t.Fatalf("a trimmed call: %v", err)
	}
	if _, err := callResult("w", "failed", planCall+"act", get("failed")); errors.Is(err, ErrRunAbandoned) || !errors.As(err, &ce) || ce.Code != "" {
		t.Fatalf("a failed call: %v", err)
	}
	if _, err := done("failed", get("failed")); errors.Is(err, ErrRunAbandoned) {
		t.Fatalf("a failed workflow: %v", err)
	}
}
