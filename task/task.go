// Package task defines what executors receive and what they report back.
// It is shared by the engine, the scheduler, the worker protocol and the
// built-in executors.
package task

import (
	"encoding/json"

	"github.com/r-hashi01/kairo/ir"
)

// Task is one command handed to an executor.
type Task struct {
	RunID       string          `json:"run_id"`
	StepID      string          `json:"step_id"`
	Act         uint32          `json:"act"`
	Attempt     int32           `json:"attempt"`
	IdemKey     string          `json:"idempotency_key"`
	Action      string          `json:"action"`
	Destination string          `json:"destination"`
	Tenant      string          `json:"tenant"`
	Effect      ir.Effect       `json:"effect"`
	Input       json.RawMessage `json:"input"`
	Params      json.RawMessage `json:"params,omitempty"`
	// EstTokens is the token estimate used for TPM accounting until the
	// executor reports actual usage.
	EstTokens int `json:"est_tokens,omitempty"`
	// EstWeight is a generic admission weight estimate (ADR 0077). When it
	// is zero, schedulers fall back to EstTokens for compatibility.
	EstWeight int `json:"est_weight,omitempty"`

	// HoldForIntent: a real step whose intent is recorded once it is
	// admitted, not before (ADR 0085). The dispatcher holds it, its credit
	// taken, until the engine says the intent is durable (Deliver).
	HoldForIntent bool `json:"-"`

	// Seq is assigned by the dispatcher for tracking outstanding tasks.
	Seq uint64 `json:"seq"`
	// Depth is the nesting depth of the run (ADR 0030). A worker that
	// starts a workflow from this task submits it with Depth+1.
	Depth int `json:"depth,omitempty"`
	// Deadline is the step timeout used inside the runtime. It is not sent
	// directly; a callback capability carries its own Until (ADR 0070).
	Deadline int64 `json:"-"`
	// Gen is the generation of the run the task was sent for (ADR 0092).
	// It stays in the process (the worker protocol does not carry it): a
	// result is matched with the task that was sent, and so with its run.
	Gen [16]byte `json:"-"`
	// Callback is present only after the worker and daemon negotiated async
	// HTTP action handoff for this action (ADR 0070).
	Callback *Callback `json:"callback,omitempty"`
}

// Key identifies a task attempt.
func (t *Task) Key() Key { return Key{RunID: t.RunID, Act: t.Act, Attempt: t.Attempt} }

type Key struct {
	RunID   string
	Act     uint32
	Attempt int32
}

// Result is what an executor reports.
type Result struct {
	RunID   string          `json:"run_id"`
	Act     uint32          `json:"act"`
	Attempt int32           `json:"attempt"`
	Output  json.RawMessage `json:"output,omitempty"`
	Err     string          `json:"error,omitempty"`
	// Retryable: a definite failure that may be retried (e.g. HTTP 429/5xx
	// where the request is known not to have taken effect).
	Retryable bool `json:"retryable,omitempty"`
	// Unknown: the outcome is not known (timeout, broken connection). Never
	// treated as success.
	Unknown bool `json:"unknown,omitempty"`
	// Tokens actually consumed, for TPM accounting.
	Tokens int `json:"tokens,omitempty"`
	// Weight is the actual generic admission weight. When it is zero,
	// runtimes fall back to Tokens for compatibility (ADR 0077).
	Weight int `json:"weight,omitempty"`
	// ErrType classifies a failure; it becomes error_type of a step that
	// fails into its on_error strategy (ADR 0030).
	ErrType string `json:"error_type,omitempty"`
	// Meta is passed through to the step's trace (ADR 0034): e.g. Dify's
	// process_data and execution metadata (token usage).
	Meta json.RawMessage `json:"meta,omitempty"`
	// RateLimited: the destination refused the task for its limits (an
	// HTTP 429, a provider's rate limit error). It lowers the destination's
	// concurrency (ADR 0039); it does not change the failure itself.
	RateLimited bool `json:"rate_limited,omitempty"`
	// RetryAfter is the minimum wait requested by a definite retryable
	// failure, in milliseconds (ADR 0077).
	RetryAfter int64 `json:"retry_after_ms,omitempty"`
	// Wait: the step waits until a deadline and then ends with an output
	// (ADR 0045). Not with Err or Output.
	Wait *Wait `json:"wait,omitempty"`
	// Pending says the same attempt was accepted by an external HTTP action
	// and will answer through Task.Callback (ADR 0070).
	Pending bool `json:"pending,omitempty"`
}

// Callback is the daemon-owned result destination of an async HTTP action.
type Callback struct {
	URL   string `json:"url"`
	Until int64  `json:"until"` // unix milliseconds
}

// Wait is a step's result that waits (ADR 0045).
type Wait struct {
	Until  int64           `json:"until"` // unix milliseconds
	Output json.RawMessage `json:"output,omitempty"`
}
