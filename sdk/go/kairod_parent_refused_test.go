package kairo_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// ADR 0099, 0101: a workflow's child submission that kairod refuses for its
// parent (the run of the call's id is not of this workflow's run) stops the
// drive: the workflow is not failed for it, the call is not made again,
// run.stuck reports it, and Run tells both that it stopped and why. Only
// what the submission was told: a run of the id there before the parent
// ever called is refused for the parent. One that took it after the
// child's retention ended is not reached: the parent, past its own
// retention by then, is not resumed (ADR 0105), with the same stop.
func TestKairodChildRefusedForItsParentStops(t *testing.T) {
	for _, tc := range []string{"after-retention", "before-the-call"} {
		t.Run(tc, func(t *testing.T) {
			var skew atomic.Int64
			target, sock := kairodWithClock(t, &skew)
			hp := newHoldProxy(t, target)
			ctx := context.Background()
			var mu sync.Mutex
			ran := map[string]int{} // echo's function runs, by input
			stuck := map[string]int{}
			k, err := kairo.Connect(ctx, hp.URL, sock, kairo.Options{Mode: kairo.Suspend,
				Observe: func(o kairo.Observation) {
					if o.Kind == kairo.ObsRunStuck {
						mu.Lock()
						stuck[o.RunID]++
						mu.Unlock()
					}
				}})
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) {
				mu.Lock()
				ran[in]++
				mu.Unlock()
				return in, nil
			})
			kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) {
				out, err := kairo.Child[string](c, "echo", "x")
				if err != nil {
					return "", err
				}
				_, err = kairo.WaitFor[string](c, "go")
				return out, err
			})
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			childOf := func(parent string) string {
				hp.mu.Lock()
				defer hp.mu.Unlock()
				for _, b := range hp.posted {
					if b["parent"] == parent && b["plan"] == "kairo.workflow" {
						id, _ := b["run_id"].(string)
						return id
					}
				}
				t.Fatalf("no child of %s submitted", parent)
				return ""
			}
			first := func(id string) {
				t.Helper()
				if _, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID(id)); !errors.Is(err, kairo.ErrSuspended) {
					t.Fatalf("the first drive of %s: %v", id, err)
				}
			}
			switch tc {
			case "after-retention":
				first("wf")
				child := childOf("wf")
				if _, err := kairo.Run[string](ctx, k, "echo", "evict", kairo.WithID("other")); err != nil {
					t.Fatal(err)
				}
				skew.Add(int64(25 * time.Hour)) // the child's retention ends
				if out, err := kairo.Run[string](ctx, k, "echo", "other", kairo.WithID(child)); err != nil || out != "other" {
					t.Fatalf("a run of its own under the child's id: %q %v", out, err)
				}
				if err := k.Signal(ctx, "wf", "go", "s"); err != nil {
					t.Fatal(err)
				}
			case "before-the-call":
				// The child's id, as a call of wf would make it: learnt
				// from another workflow's (the call id does not name the
				// parent, only its place in it).
				first("probe")
				child := "wf/" + strings.TrimPrefix(childOf("probe"), "probe/")
				if out, err := kairo.Run[string](ctx, k, "echo", "other", kairo.WithID(child)); err != nil || out != "other" {
					t.Fatalf("a run of its own under the child's id: %q %v", out, err)
				}
			}
			mu.Lock()
			before := map[string]int{"x": ran["x"], "other": ran["other"]}
			stuckBefore := stuck["wf"] // a drive on the signal stops there as well
			mu.Unlock()
			_, err = kairo.Run[string](ctx, k, "w", nil, kairo.WithID("wf"))
			// After the child's retention, the parent is past its own too:
			// its resume is refused first (ADR 0105), before its child's
			// submission is.
			why := map[string]error{"after-retention": kairo.ErrResumeExpired, "before-the-call": kairo.ErrParentUnavailable}[tc]
			if !errors.Is(err, kairo.ErrSuspended) || !errors.Is(err, why) {
				t.Fatalf("Run gave %v: want it stopped (ErrSuspended), for %v", err, why)
			}
			if ri := getRaw(t, target, "wf"); ri["status"] != "running" {
				t.Fatalf("the workflow is %v: failed for its child refused", ri["status"])
			}
			mu.Lock()
			defer mu.Unlock()
			if ran["x"] != before["x"] || ran["other"] != before["other"] {
				t.Fatalf("a child's function ran: %v, %v before", ran, before)
			}
			if got := stuck["wf"] - stuckBefore; got != 1 {
				t.Fatalf("run.stuck of wf %d times for Run's drive, want 1", got)
			}
		})
	}
}
