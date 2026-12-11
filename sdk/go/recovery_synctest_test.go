//go:build qualification

package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// The unreached-child contract of ADR 0062 (wait mode, issue #193), decided
// step by step. Inside a synctest bubble, synctest.Wait returns once every
// other goroutine of the bubble is durably blocked (on a channel or a
// condition made in it, or asleep): the runtime has nothing left it can do
// now, however slowly it got there. Time moves only when the test sleeps.
// What Wait says is only that; what the runtime did is observed where it is
// settled, in the order it happened:
//
//   - held recovered: a store transaction on held's call that recorded its
//     lost attempt's unknown outcome (or a recover event) committed (a
//     replay reached held);
//   - held called: the body of held's handler, in the second process.
//
// The tree: root -> parent -> child -> held. Parent's guard is a signal it
// waits for, one per process ("guard-1", "guard-2"): closed, it blocks no
// handler and no step.

type syncLog struct {
	mu     sync.Mutex
	events []string
}

func (l *syncLog) add(e string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *syncLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// observedStore records, once the transaction committed, a recovery of
// held's call run: a step_err of an unknown outcome (the attempt a stopped
// process left), or a recover event.
type observedStore struct {
	*MemStore
	log *syncLog
	// slow, if set, is waited on after each read of the child workflow's
	// run: a channel made outside the bubble, so a goroutine blocked on it is
	// not durably blocked, and synctest.Wait waits for it (a slow store).
	slow chan struct{}
}

func (s *observedStore) Get(ctx context.Context, id string) (*RunRow, error) {
	row, err := s.MemStore.Get(ctx, id)
	if s.slow != nil && row != nil && row.Workflow == "child" {
		<-s.slow
	}
	return row, err
}

// childDelay is KAIRO_QUAL_CHILD_DELAY_MS: how long, in real time, each read
// of the child workflow's run takes (0: none).
func childDelay(t *testing.T) time.Duration {
	ms, _ := strconv.Atoi(os.Getenv("KAIRO_QUAL_CHILD_DELAY_MS"))
	return time.Duration(ms) * time.Millisecond
}

// slowTickets gives a ticket each d, in real time, from outside any bubble.
func slowTickets(t *testing.T, d time.Duration) chan struct{} {
	if d <= 0 {
		return nil
	}
	ch, stop := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		for {
			time.Sleep(d)
			select {
			case ch <- struct{}{}:
			case <-stop:
				return
			}
		}
	}()
	return ch
}

func (s *observedStore) WithRun(ctx context.Context, id string, fn func(row *RunRow) (*Changes, error)) error {
	recovered := false // in the last try of the transaction
	err := s.MemStore.WithRun(ctx, id, func(row *RunRow) (*Changes, error) {
		ch, err := fn(row)
		recovered = false
		if err == nil && ch != nil && row != nil && row.Plan == planCall+"held" {
			for _, raw := range ch.Events {
				var ev struct {
					Kind    string `json:"kind"`
					Unknown bool   `json:"unknown"`
				}
				if json.Unmarshal(raw, &ev) == nil && (ev.Kind == "recover" || (ev.Kind == "step_err" && ev.Unknown)) {
					recovered = true
				}
			}
		}
		return ch, err
	})
	if err == nil && recovered {
		s.log.add("held recovered")
	}
	return err
}

func TestSDKRecoveryQualificationUnreachedChildSynctest(t *testing.T) {
	for _, reach := range []bool{false, true} {
		name := "unreached"
		if reach {
			name = "reached"
		}
		t.Run(name, func(t *testing.T) {
			slow := slowTickets(t, childDelay(t)) // made outside the bubble
			synctest.Test(t, func(t *testing.T) { unreachedSynctest(t, reach, slow) })
		})
	}
}

func unreachedSynctest(t *testing.T, reach bool, slow chan struct{}) {
	ctx := context.Background()
	log := &syncLog{}
	store := &observedStore{MemStore: NewMemStore(), log: log, slow: slow}
	var heldCalls int
	running := make(chan struct{}) // held's handler body ran in the first process
	open := func(proc int) *Kairo {
		k, err := Open(ctx, Options{Store: store, Owner: "unreached-synctest"})
		if err != nil {
			t.Fatal(err)
		}
		Action(k, "held", Unprotected, func(tc *TaskContext, in string) (string, error) {
			if proc == 1 {
				close(running)
				<-tc.Done() // runs until the process closes
				return "", tc.Err()
			}
			log.add("held called")
			heldCalls++
			return "ok", nil
		}, MaxAttempts(5), Backoff(time.Millisecond))
		Workflow(k, "root", func(ctx *Context, in string) (string, error) { return Child[string](ctx, "parent", in) })
		Workflow(k, "parent", func(ctx *Context, in string) (string, error) {
			ok, err := WaitFor[bool](ctx, fmt.Sprintf("guard-%d", proc))
			if err != nil {
				return "", err
			}
			if !ok {
				return "", errors.New("parent went another way") // never reaches child
			}
			return Child[string](ctx, "child", in)
		})
		Workflow(k, "child", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "held", in) })
		if err := k.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return k
	}
	parentID := func(k *Kairo) string {
		kids, err := k.Children(ctx, "root")
		if err != nil || len(kids) != 1 {
			t.Fatalf("root's children %+v: %v", kids, err)
		}
		return kids[0].RunID
	}

	// The first process: the tree runs until held runs, then the process closes.
	k1 := open(1)
	// Closed once: here, or if the test fails first, on the way out, so that
	// no goroutine of it outlives the bubble.
	closeK1 := sync.OnceFunc(func() { k1.Close() })
	defer closeK1()
	if _, err := k1.Submit(ctx, "root", "x", WithID("root")); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	if err := k1.Signal(ctx, parentID(k1), "guard-1", true); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	select {
	case <-running: // the attempt the second process takes up did start
	default:
		t.Fatal("held's attempt never reached its handler in the first process")
	}
	closeK1()

	// The second process, same owner: it takes up what the first left. Its
	// recovery decides, and everything that sets off runs, before Wait returns.
	k2 := open(2)
	defer k2.Close()
	synctest.Wait()
	step := func(what string) {
		for _, e := range log.snapshot() {
			if e == "held recovered" || e == "held called" {
				t.Errorf("%s: %q happened while parent's guard was closed (a replay from the root had not reached child); in order: %v", what, e, log.snapshot())
				return
			}
		}
	}
	step("after the second process took up the tree")
	time.Sleep(time.Second) // any retry due: held's backoff is a millisecond
	synctest.Wait()
	step("after the backoff passed")
	if t.Failed() {
		return
	}

	log.add(fmt.Sprintf("parent's guard says %v", reach))
	if err := k2.Signal(ctx, parentID(k2), "guard-2", reach); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	time.Sleep(time.Second)
	synctest.Wait()
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	out, err := Await[string](wctx, k2, "root")
	got := log.snapshot()
	if reach {
		want := []string{"parent's guard says true", "held recovered", "held called"}
		if heldCalls != 1 || err != nil || out != "ok" || strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("reached: held ran %d times, root gave %q, %v; in order %v; want once, \"ok\", %v", heldCalls, out, err, got, want)
		}
		return
	}
	var werr *WorkflowError
	if heldCalls != 0 || !errors.As(err, &werr) || strings.Join(got, ",") != "parent's guard says false" {
		t.Fatalf("unreached: held ran %d times, root gave %q, %v; in order %v; want never, its failure", heldCalls, out, err, got)
	}
}
