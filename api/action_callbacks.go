package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/httpaction"
	"github.com/r-hashi01/kairo/task"
)

// ActionCallbacks is the public, capability-authenticated callback surface.
// Its handler intentionally contains none of the control API routes (ADR 0070).
type ActionCallbacks struct {
	E            *engine.Engine
	Capabilities *httpaction.CallbackCapabilities
	MaxBodyBytes int64
}

func (a *ActionCallbacks) Handler() http.Handler {
	maxBody, err := httpaction.NormalizeMaxBody(a.MaxBodyBytes)
	if err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid callback body limit"})
		})
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/action-results/{capability}", func(w http.ResponseWriter, r *http.Request) {
		a.post(w, r, maxBody)
	})
	return mux
}

func (a *ActionCallbacks) post(w http.ResponseWriter, r *http.Request, maxBody int64) {
	answer := func(status int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	claims, err := a.Capabilities.Verify(r.PathValue("capability"))
	if err != nil {
		switch {
		case errors.Is(err, httpaction.ErrCapabilityExpired):
			answer(http.StatusGone, map[string]string{"error": "callback expired"})
		case errors.Is(err, httpaction.ErrCapabilityUnverified):
			// Issued before run generations: the run it was for cannot be
			// told (ADR 0092). Not this run's failure: the step's own
			// deadline and unknown-outcome rules settle it.
			answer(http.StatusNotFound, map[string]string{"error": "callback target generation cannot be verified"})
		default:
			answer(http.StatusUnauthorized, map[string]string{"error": "invalid callback capability"})
		}
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		answer(http.StatusRequestEntityTooLarge, map[string]string{"error": "callback body too large"})
		return
	}
	res, err := decodeCallbackResult(body)
	if err != nil {
		answer(http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := a.E.Callback(r.Context(), claims.Task(), res); err != nil {
		switch {
		case errors.Is(err, engine.ErrUnknownRun):
			answer(http.StatusNotFound, map[string]string{"error": "callback target not found"})
		case errors.Is(err, engine.ErrFenced) || errors.Is(err, engine.ErrClosed) || errors.Is(err, engine.ErrLaneFailed):
			// Taken over (ADR 0091): it may have been recorded. A retry is
			// idempotent (ADR 0070); the new owner answers it.
			answer(http.StatusServiceUnavailable, map[string]string{"error": "callback durability unknown: the storage was taken over"})
		case r.Context().Err() != nil:
			answer(http.StatusGatewayTimeout, map[string]string{"error": "callback durability unconfirmed"})
		default:
			answer(http.StatusInternalServerError, map[string]string{"error": "callback could not be recorded"})
		}
		return
	}
	answer(http.StatusOK, map[string]bool{"accepted": true})
}

func decodeCallbackResult(body []byte) (task.Result, error) {
	var fields map[string]json.RawMessage
	if len(body) == 0 || json.Unmarshal(body, &fields) != nil {
		return task.Result{}, errors.New("callback result must be a JSON object")
	}
	allowed := map[string]bool{"output": true, "error": true, "retryable": true, "error_type": true, "wait": true,
		"weight": true, "retry_after_ms": true}
	for key := range fields {
		if !allowed[key] {
			return task.Result{}, errors.New("callback result has an unknown field")
		}
	}
	_, output := fields["output"]
	_, failure := fields["error"]
	_, waiting := fields["wait"]
	if btoi(output)+btoi(failure)+btoi(waiting) != 1 {
		return task.Result{}, errors.New("callback result needs exactly one of output, error, or wait")
	}
	weight := 0
	if raw := fields["weight"]; raw != nil && (json.Unmarshal(raw, &weight) != nil || weight < 0) {
		return task.Result{}, errors.New("callback weight must be a non-negative integer")
	}
	if output {
		if fields["retryable"] != nil || fields["error_type"] != nil || fields["retry_after_ms"] != nil || !json.Valid(fields["output"]) {
			return task.Result{}, errors.New("invalid callback output")
		}
		return task.Result{Output: bytes.Clone(fields["output"]), Weight: weight}, nil
	}
	if failure {
		var out task.Result
		if json.Unmarshal(fields["error"], &out.Err) != nil || out.Err == "" {
			return task.Result{}, errors.New("callback error must be a non-empty string")
		}
		if raw := fields["retryable"]; raw != nil && json.Unmarshal(raw, &out.Retryable) != nil {
			return task.Result{}, errors.New("callback retryable must be boolean")
		}
		if raw := fields["error_type"]; raw != nil && json.Unmarshal(raw, &out.ErrType) != nil {
			return task.Result{}, errors.New("callback error_type must be a string")
		}
		if raw := fields["retry_after_ms"]; raw != nil {
			if json.Unmarshal(raw, &out.RetryAfter) != nil || out.RetryAfter < 0 {
				return task.Result{}, errors.New("callback retry_after_ms must be a non-negative integer")
			}
			if !out.Retryable {
				return task.Result{}, errors.New("callback retry_after_ms needs retryable")
			}
			out.RateLimited = out.RetryAfter > 0
		}
		out.Weight = weight
		return out, nil
	}
	if fields["retryable"] != nil || fields["error_type"] != nil || fields["retry_after_ms"] != nil {
		return task.Result{}, errors.New("callback wait cannot carry error fields")
	}
	var wait task.Wait
	if json.Unmarshal(fields["wait"], &wait) != nil || wait.Until <= 0 {
		return task.Result{}, errors.New("callback wait needs a positive until")
	}
	return task.Result{Wait: &wait, Weight: weight}, nil
}

func btoi(v bool) int {
	if v {
		return 1
	}
	return 0
}
