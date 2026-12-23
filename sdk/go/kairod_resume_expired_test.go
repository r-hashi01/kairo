package kairo_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/engine"
	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// ADR 0105: on kairod, a workflow that started more than kairod's
// IdempotencyTTL ago is not resumed, and a call of it whose record is gone
// is not made again, the drive taken within the period or not: the real
// action of its child runs once. The workflow stops, running; Run tells
// both that it stopped and why; run.stuck reports it.
func TestKairodResumePastRetention(t *testing.T) {
	for _, tc := range []string{"resumed-after", "crosses-after-the-claim"} {
		t.Run(tc, func(t *testing.T) {
			const ttl = 10 * time.Second
			var skew atomic.Int64
			target, sock := startKairodWith(t, engine.Config{Shards: 1, RecentRuns: 1, IdempotencyTTL: ttl,
				Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }})
			hp := newHoldProxy(t, target)
			ctx := context.Background()
			var mu sync.Mutex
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
			var writes, children atomic.Int64
			kairo.Action(k, "write", kairo.Real, func(_ *kairo.TaskContext, s string) (string, error) {
				writes.Add(1)
				return s, nil
			})
			kairo.Workflow(k, "child", func(c *kairo.Context, s string) (string, error) {
				children.Add(1)
				return kairo.Call[string](c, "write", s)
			})
			kairo.Workflow(k, "parent", func(c *kairo.Context, s string) (string, error) {
				out, err := kairo.Child[string](c, "child", s)
				if err != nil {
					return "", err
				}
				_, err = kairo.WaitFor[string](c, "go")
				return out, err
			})
			kairo.Workflow(k, "echo", func(_ *kairo.Context, s string) (string, error) { return s, nil })
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := kairo.Run[string](ctx, k, "parent", "ok", kairo.WithID("p")); !errors.Is(err, kairo.ErrSuspended) {
				t.Fatalf("p's first drive: %v", err)
			}
			child := ""
			hp.mu.Lock()
			for _, b := range hp.posted {
				if b["parent"] == "p" && b["plan"] == "kairo.workflow" {
					child, _ = b["run_id"].(string)
				}
			}
			hp.mu.Unlock()
			if child == "" || writes.Load() != 1 || children.Load() != 1 {
				t.Fatalf("p's first drive: child %q, %d writes, %d children", child, writes.Load(), children.Load())
			}
			// Moved out of the recent runs: answered by their markers, which
			// expire with the retention.
			if _, err := kairo.Run[string](ctx, k, "echo", "x", kairo.WithID("fill")); err != nil {
				t.Fatal(err)
			}
			expire := func() {
				t.Helper()
				skew.Add(int64(ttl + time.Second))
				if ri := getRaw(t, target, child); ri["error"] == nil {
					t.Fatalf("the child's record is kept past the retention: %v", ri)
				}
			}
			var again error
			switch tc {
			case "resumed-after":
				expire()
				if err := k.Signal(ctx, "p", "go", "s"); err != nil && !errors.Is(err, kairo.ErrResumeExpired) {
					t.Fatalf("signal: %v", err)
				}
				_, again = kairo.Run[string](ctx, k, "parent", "ok", kairo.WithID("p"))
			case "crosses-after-the-claim":
				// The replay's submission of the child, held before it
				// reaches kairod: the drive is taken within the retention.
				held, release := hp.hold(true, submitted(child))
				defer release()
				done := make(chan error, 1)
				go func() {
					if err := k.Signal(ctx, "p", "go", "s"); err != nil {
						done <- err
						return
					}
					_, err := kairo.Run[string](ctx, k, "parent", "ok", kairo.WithID("p"))
					done <- err
				}()
				select {
				case <-held:
				case err := <-done:
					t.Fatalf("not held: %v", err)
				}
				expire()
				release()
				again = <-done
			}
			if writes.Load() != 1 || children.Load() != 1 {
				t.Fatalf("made again: %d writes, %d children's functions", writes.Load(), children.Load())
			}
			var re *kairo.ResumeExpiredError
			if !errors.Is(again, kairo.ErrSuspended) || !errors.As(again, &re) || re.Workflow != "p" {
				t.Fatalf("p's Run gave %v: want it stopped (ErrSuspended), resume expired for p", again)
			}
			if errors.Is(again, kairo.ErrResultLost) {
				t.Fatalf("p's Run gave a result lost: %v", again)
			}
			if ri := getRaw(t, target, "p"); ri["status"] != "running" {
				t.Fatalf("p is %v: failed for its resume refused", ri["status"])
			}
			mu.Lock()
			defer mu.Unlock()
			if stuck["p"] == 0 {
				t.Fatal("run.stuck not reported for p")
			}
		})
	}
}
