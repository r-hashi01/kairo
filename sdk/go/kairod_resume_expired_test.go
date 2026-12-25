package kairo_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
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
	for _, c := range []struct {
		tc   string
		mode kairo.Mode
	}{{"resumed-after", kairo.Suspend}, {"crosses-after-the-claim", kairo.Suspend}, {"resumed-after", kairo.Wait}, {"crosses-after-the-claim", kairo.Wait}} {
		tc, mode := c.tc, c.mode
		t.Run(fmt.Sprintf("%s/%s", tc, map[kairo.Mode]string{kairo.Suspend: "suspend", kairo.Wait: "wait"}[mode]), func(t *testing.T) {
			const ttl = 10 * time.Second
			var skew atomic.Int64
			target, sock := startKairodWith(t, engine.Config{Shards: 1, RecentRuns: 1, IdempotencyTTL: ttl,
				Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }})
			hp := newHoldProxy(t, target)
			ctx := context.Background()
			var mu sync.Mutex
			stuck := map[string][]string{}
			pStuck := make(chan struct{})
			var once sync.Once
			var writes, children atomic.Int64
			connect := func(mode kairo.Mode) *kairo.Kairo {
				t.Helper()
				k, err := kairo.Connect(ctx, hp.URL, sock, kairo.Options{Mode: mode,
					Observe: func(o kairo.Observation) {
						if o.Kind == kairo.ObsRunStuck {
							mu.Lock()
							stuck[o.RunID] = append(stuck[o.RunID], o.Error)
							mu.Unlock()
							if o.RunID == "p" {
								once.Do(func() { close(pStuck) })
							}
						}
					}})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { k.Close() })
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
				return k
			}
			// The first drive stops at the wait (Suspend); a process of the
			// mode tested resumes it, after the earlier one stopped.
			k := connect(kairo.Suspend)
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
			// resume resumes p in a process of the mode tested, started
			// after the earlier one stopped. Suspend: Run drives it here.
			// Wait: it is driven in the background, and its caller waits
			// for the result (Submit, then Await, as Run does); once its
			// drive is refused (run.stuck), the caller stops waiting and is
			// told it stopped (ADR 0101's stop), the workflow going on.
			resume := func(ctx context.Context) error {
				_, err := kairo.Run[string](ctx, k, "parent", "ok", kairo.WithID("p"))
				return err
			}
			// reconnect: the process of the mode tested replaces the earlier
			// one once p's signal is sent, so that no drive of it took p
			// before (a drive in wait mode waits for the signal in place,
			// without a replay). Signal replays p to find its wait: the
			// replay's submission of the child is the one held.
			reconnect := func() {}
			if mode != kairo.Suspend {
				reconnect = func() {
					k.Close()
					k = connect(mode)
				}
				resume = func(ctx context.Context) error {
					if _, err := k.Submit(ctx, "parent", "ok", kairo.WithID("p")); err != nil {
						return err
					}
					wctx, stop := context.WithCancel(ctx)
					defer stop()
					go func() {
						<-pStuck
						stop()
					}()
					_, err := kairo.Await[string](wctx, k, "p")
					return err
				}
			}
			var again error
			switch tc {
			case "resumed-after":
				expire()
				if err := k.Signal(ctx, "p", "go", "s"); err != nil && !errors.Is(err, kairo.ErrResumeExpired) {
					t.Fatalf("signal: %v", err)
				}
				reconnect()
				again = resume(ctx)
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
					reconnect()
					done <- resume(ctx)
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
			switch {
			case mode == kairo.Suspend && (!errors.Is(again, kairo.ErrSuspended) || !errors.As(again, &re) || re.Workflow != "p"):
				t.Fatalf("p's Run gave %v: want it stopped (ErrSuspended), resume expired for p", again)
			case mode == kairo.Wait && !errors.Is(again, kairo.ErrStopped):
				t.Fatalf("p's Run gave %v: want it stopped (ErrStopped)", again)
			}
			if errors.Is(again, kairo.ErrResultLost) {
				t.Fatalf("p's Run gave a result lost: %v", again)
			}
			if ri := getRaw(t, target, "p"); ri["status"] != "running" {
				t.Fatalf("p is %v: failed for its resume refused", ri["status"])
			}
			mu.Lock()
			defer mu.Unlock()
			// run.stuck tells why, whatever the mode's error says, with
			// kairod's reason: which of its cases it is (ADR 0106).
			why := (&kairo.ResumeExpiredError{Workflow: "p"}).Error()
			reported := false
			for _, e := range stuck["p"] {
				reported = reported || strings.Contains(e, why) && strings.Contains(e, "it started more than IdempotencyTTL ago")
			}
			if !reported {
				t.Fatalf("run.stuck not reported for p's resume refused: %q", stuck["p"])
			}
		})
	}
}
