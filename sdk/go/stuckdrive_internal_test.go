package kairo

import (
	"errors"
	"fmt"
	"testing"
)

// What a drive's end asks of kairod: only an explicit RetryWorkflow or a
// transient error is a retry; what leaves the drive stuck is not, however
// it is wrapped (a child's own drive reaches its parent as a retry).
func TestStuckDriveIsNotRetried(t *testing.T) {
	stuck := map[string]error{
		"diverged":     &DivergedError{Workflow: "w"},
		"mismatch":     &RequestMismatchError{RunID: "w/1"},
		"unverifiable": &RequestUnverifiableError{RunID: "w/1"},
		"call-id rule": &CallIDRuleError{RunID: "w", Kind: CallIDRuleUnknown},
		"lost":         &ResultLostError{Workflow: "w", Call: "w/1", Reason: ReasonNotKept},
	}
	for name, err := range stuck {
		for how, wrapped := range map[string]error{
			"as is":        err,
			"in a retry":   RetryWorkflow(err),
			"in a child's": RetryWorkflow(fmt.Errorf("child: %w", RetryWorkflow(err))),
			"with context": fmt.Errorf("workflow w: %w", RetryWorkflow(err)),
		} {
			if retryDrive(wrapped) {
				t.Errorf("%s, %s: asked kairod for a retry", name, how)
			}
		}
	}
	for name, err := range map[string]error{
		"explicit":  RetryWorkflow(errors.New("try again")),
		"transient": RetryWorkflow(fmt.Errorf("kairo: store: %w", errors.New("busy"))),
		"nested":    fmt.Errorf("workflow w: %w", RetryWorkflow(errors.New("try again"))),
	} {
		if !retryDrive(err) {
			t.Errorf("%s: not asked for a retry", name)
		}
	}
	for name, err := range map[string]error{"none": nil, "plain": errors.New("boom"), "suspended": ErrSuspended} {
		if retryDrive(err) {
			t.Errorf("%s: asked for a retry", name)
		}
	}
}
