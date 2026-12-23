package kairo_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/r-hashi01/kairo/internal/conformance"
	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// goDriver operates the Go SDK on kairod for the shared runner
// (internal/conformance): it runs what the runner asks through the SDK's
// public API and reports what it observed, deciding nothing.
type goDriver struct {
	k       *kairo.Kairo
	mu      sync.Mutex
	effects map[string]int
	seen    []conformance.Outcome
}

func (d *goDriver) Start(ctx context.Context, url, sock string) error {
	k, err := kairo.Connect(ctx, url, sock, kairo.Options{Mode: kairo.Suspend})
	if err != nil {
		return err
	}
	d.k = k
	kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) {
		d.mu.Lock()
		d.effects[in]++
		d.mu.Unlock()
		return in, nil
	})
	kairo.Workflow(k, "parent", func(c *kairo.Context, _ any) (string, error) {
		out, err := kairo.Child[string](c, "echo", "x")
		d.mu.Lock()
		d.seen = append(d.seen, outcomeOf(out, err))
		d.mu.Unlock()
		if err != nil {
			return "", err
		}
		if _, err := kairo.WaitFor[string](c, "go"); err != nil {
			return "", err
		}
		return out, nil
	})
	return k.Start(ctx)
}

func outcomeOf(v string, err error) conformance.Outcome {
	if err == nil {
		return conformance.Outcome{Kind: "ok", Value: v}
	}
	o := conformance.Outcome{Kind: "error", Suspended: errors.Is(err, kairo.ErrSuspended), Detail: err.Error()}
	var lost *kairo.ResultLostError
	switch {
	case errors.As(err, &lost):
		o.Kind, o.Reason, o.Call = "lost", lost.Reason, lost.Call
		switch lost.Reason {
		case kairo.ReasonNotKept:
			o.Reason = "not-kept"
		case kairo.ReasonRunReplaced:
			o.Reason = "replaced"
		}
	case errors.Is(err, kairo.ErrRequestMismatch):
		o.Kind = "refused:request"
	case errors.Is(err, kairo.ErrParentUnavailable):
		o.Kind = "refused:parent"
	case errors.Is(err, kairo.ErrResumeExpired):
		o.Kind = "resume-expired"
	case o.Suspended:
		o.Kind = "suspended"
	}
	return o
}

func (d *goDriver) Run(ctx context.Context, name, id, input string) conformance.Outcome {
	var in any = input
	if name == "parent" {
		in = nil
	}
	out, err := kairo.Run[string](ctx, d.k, name, in, kairo.WithID(id))
	return outcomeOf(out, err)
}

func (d *goDriver) Signal(ctx context.Context, id, name, payload string) conformance.Outcome {
	if err := d.k.Signal(ctx, id, name, payload); err != nil {
		return outcomeOf("", err)
	}
	out, err := kairo.Run[string](ctx, d.k, "parent", nil, kairo.WithID(id))
	return outcomeOf(out, err)
}

func (d *goDriver) Effects() map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := map[string]int{}
	for k, v := range d.effects {
		out[k] = v
	}
	return out
}

func (d *goDriver) ChildSeen() []conformance.Outcome {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]conformance.Outcome(nil), d.seen...)
}

func (d *goDriver) Close() error { return d.k.Close() }

// The shared contract checks of what an SDK on kairod gives back
// (SdkResult.tla), on the Go SDK.
func TestConformanceSdkResult(t *testing.T) {
	conformance.SdkResult(t, "../..", func(t *testing.T) conformance.Driver {
		return &goDriver{effects: map[string]int{}}
	})
}
