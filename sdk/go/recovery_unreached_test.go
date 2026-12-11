//go:build qualification

package kairo

import (
	"context"
	"encoding/json"
	"errors"

	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The unreached-child contract of ADR 0062 (wait mode, issue #193), on the
// operations of scripts/qualification/tla/UnreachedChild.tla. The tree is
// root -> parent -> child, and child's action held. A first process runs it
// until held runs, and closes; a second one under the same owner takes it
// up. Each workflow's guard (root's, parent's) answers in the second process
// as the trace says, once the test lets it. The environment's operations are
// applied; the runtime's (drive, call) are what the implementation does, and
// are not:
//
//	init r p    the second process's guards will say r (root) and p (parent)
//	sweep       the second process opens and starts: it takes up what was
//	            lost; then root's replay waits at its guard
//	elapse      the time for held's backoff passes (unreachedWindow)
//	answer w    w's guard answers; its replay goes on, or w ends
//
// After each operation the contract holds: held is called only once root's
// and parent's guards both let the replay go on (it reached child from the
// root). At the end, held ran once and the tree completed if so, or never
// and the tree ended otherwise.

// unreachedWindow: how long elapse waits for held to be called. held's
// backoff is a millisecond; an implementation that drives child on its own
// calls it well within this.
const unreachedWindow = 300 * time.Millisecond

var unreachedGuards = []string{"root", "parent"}

type unreachedWorld struct {
	t        *testing.T
	ctx      context.Context
	mem      *MemStore
	k        *Kairo // the second process, once swept
	answer   map[string]bool
	answered map[string]bool
	held     atomic.Int32 // held's calls in the second process

	mu      sync.Mutex
	entered map[string]chan struct{} // a guard was asked, in the second process
	gates   map[string]chan struct{} // the test lets that guard answer
}

func newUnreachedWorld(t *testing.T) *unreachedWorld {
	w := &unreachedWorld{t: t, ctx: context.Background(), mem: NewMemStore(), answer: map[string]bool{},
		answered: map[string]bool{}, entered: map[string]chan struct{}{}, gates: map[string]chan struct{}{}}
	for _, g := range unreachedGuards {
		w.entered[g], w.gates[g] = make(chan struct{}), make(chan struct{})
	}
	t.Cleanup(func() {
		for _, g := range unreachedGuards {
			w.release(g)
		}
		if w.k != nil {
			w.k.Close()
		}
	})
	// The first process: root -> parent -> child -> held, stopped while held runs.
	running := make(chan struct{})
	var once sync.Once
	k1 := w.open(1, func() { once.Do(func() { close(running) }) })
	if _, err := k1.Submit(w.ctx, "root", "x", WithID("unreached")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-running:
	case <-time.After(10 * time.Second):
		t.Fatal("held never started in the first process")
	}
	k1.Close()
	return w
}

func (w *unreachedWorld) release(g string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.gates[g]:
	default:
		close(w.gates[g])
	}
}

// open is process proc of the tree; heldRuns tells the first one held runs.
func (w *unreachedWorld) open(proc int, heldRuns func()) *Kairo {
	k, err := Open(w.ctx, Options{Store: w.mem, Owner: "unreached-child"})
	if err != nil {
		w.t.Fatal(err)
	}
	Action(k, "held", Unprotected, func(tc *TaskContext, in string) (string, error) {
		if proc == 1 {
			heldRuns()
			<-tc.Done() // runs until the process closes
			return "", tc.Err()
		}
		w.held.Add(1)
		return "ok", nil
	}, MaxAttempts(5), Backoff(time.Millisecond))
	Action(k, "guard", Unprotected, func(tc *TaskContext, in string) (bool, error) {
		who, _, _ := strings.Cut(in, "/")
		if proc == 1 {
			return true, nil
		}
		w.mu.Lock()
		select {
		case <-w.entered[who]:
		default:
			close(w.entered[who])
		}
		w.mu.Unlock()
		select {
		case <-w.gates[who]:
		case <-tc.Done():
			return false, tc.Err()
		}
		return w.answer[who], nil
	})
	step := func(who, next string) func(*Context, string) (string, error) {
		return func(ctx *Context, in string) (string, error) {
			ok, err := Call[bool](ctx, "guard", who+"/"+strconv.Itoa(proc))
			if err != nil {
				return "", err
			}
			if !ok {
				return "", fmt.Errorf("%s went another way", who) // never reaches next
			}
			return Child[string](ctx, next, in)
		}
	}
	Workflow(k, "root", step("root", "parent"))
	Workflow(k, "parent", step("parent", "child"))
	Workflow(k, "child", func(ctx *Context, in string) (string, error) { return Call[string](ctx, "held", in) })
	if proc == 1 {
		if err := k.Start(w.ctx); err != nil {
			w.t.Fatal(err)
		}
	}
	return k
}

func (w *unreachedWorld) wait(what string, cond func() bool) error {
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			return fmt.Errorf("%s never happened", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
	return nil
}

func (w *unreachedWorld) asked(g string) bool {
	select {
	case <-w.entered[g]:
		return true
	default:
		return false
	}
}

func (w *unreachedWorld) rootDone() bool {
	ri, err := w.k.Get(w.ctx, "unreached")
	return err == nil && ri.Finished()
}

// waiting: the guard whose replay waits for its answer now, if any.
func (w *unreachedWorld) waiting() string {
	for _, g := range unreachedGuards {
		if w.asked(g) && !w.answered[g] {
			return g
		}
	}
	return ""
}

// allowed: a replay from the root reached child.
func (w *unreachedWorld) allowed() bool {
	return w.answered["root"] && w.answer["root"] && w.answered["parent"] && w.answer["parent"]
}

// apply runs an environment operation; runtime ones are not applied.
func (w *unreachedWorld) apply(op []any) error {
	switch op[0] {
	case "init":
		w.answer["root"], w.answer["parent"] = op[1].(bool), op[2].(bool)
	case "sweep":
		w.k = w.open(2, nil)
		if err := w.k.Start(w.ctx); err != nil {
			return err
		}
		return w.wait("root's guard asked", func() bool { return w.asked("root") })
	case "elapse":
		before := w.held.Load()
		deadline := time.Now().Add(unreachedWindow)
		for w.held.Load() == before && time.Now().Before(deadline) {
			time.Sleep(2 * time.Millisecond)
		}
	case "answer":
		g := op[1].(string)
		if g != w.waiting() {
			return fmt.Errorf("%s's guard is not waiting", g)
		}
		w.answered[g] = true
		w.release(g)
		switch {
		case !w.answer[g]:
			return w.wait(g+"'s end ending root", w.rootDone)
		case g == "root":
			return w.wait("parent's guard asked", func() bool { return w.asked("parent") })
		}
	case "drive", "call":
		// The runtime's own: what the model says the implementation does.
	default:
		return fmt.Errorf("unknown operation %v", op)
	}
	return nil
}

// guards says what each guard was told to say, and whether it has.
func (w *unreachedWorld) guards() string {
	var out []string
	for _, g := range unreachedGuards {
		state := "not answered"
		if w.answered[g] {
			state = "answered"
		}
		out = append(out, fmt.Sprintf("%s's guard says %v, %s", g, w.answer[g], state))
	}
	return strings.Join(out, "; ")
}

// contract: how held's calls break the contract so far, if they do.
func (w *unreachedWorld) contract() error {
	if n := w.held.Load(); n > 0 && !w.allowed() {
		return fmt.Errorf("held was called %d times before a replay from the root reached child (%s)", n, w.guards())
	}
	if n := w.held.Load(); n > 1 {
		return fmt.Errorf("held was called %d times", n)
	}
	return nil
}

// finish answers the guards still to answer, and checks how the tree ends.
func (w *unreachedWorld) finish() error {
	for !w.rootDone() {
		if g := w.waiting(); g != "" {
			if err := w.apply([]any{"answer", g}); err != nil {
				return err
			}
			if err := w.contract(); err != nil {
				return fmt.Errorf("answer %s (to end): %w", g, err)
			}
			continue
		}
		if err := w.wait("root's end", w.rootDone); err != nil {
			return err
		}
	}
	if err := w.contract(); err != nil {
		return fmt.Errorf("at the end: %w", err)
	}
	// The workflow's outcome is its result (its run ends either way).
	ctx, cancel := context.WithTimeout(w.ctx, 10*time.Second)
	defer cancel()
	out, err := Await[string](ctx, w.k, "unreached")
	if w.allowed() {
		if n := w.held.Load(); n != 1 || err != nil || out != "ok" {
			return fmt.Errorf("a replay from the root reached child: held ran %d times, root gave %q, %v; want once, \"ok\"", n, out, err)
		}
		return nil
	}
	var werr *WorkflowError
	if !errors.As(err, &werr) {
		return fmt.Errorf("root gave %q, %v, though its replay did not reach child; want its failure", out, err)
	}
	var walk func(id string) error
	walk = func(id string) error {
		kids, err := w.k.Children(w.ctx, id)
		if err != nil {
			return err
		}
		for _, c := range kids {
			if !c.Finished() {
				return fmt.Errorf("%s is %s after root ended", c.RunID, c.Status)
			}
			if err := walk(c.RunID); err != nil {
				return err
			}
		}
		return nil
	}
	return walk("unreached")
}

// run applies ops and checks the contract after each one, then finishes.
func (w *unreachedWorld) run(ops [][]any) error {
	for i, op := range ops {
		if err := w.apply(op); err != nil {
			return fmt.Errorf("step %d %v: %w", i+1, op, err)
		}
		if err := w.contract(); err != nil {
			return fmt.Errorf("step %d %v first broke the contract: %w", i+1, op, err)
		}
	}
	return w.finish()
}

func unreachedTraces(t *testing.T) []string {
	traces, err := filepath.Glob(filepath.Join("..", "..", "scripts", "qualification", "traces", "*-child-tlc.json"))
	if err != nil || len(traces) == 0 {
		t.Fatalf("no TLC traces: %v", err)
	}
	return traces
}

// The TLC traces (scripts/qualification/tlc-unreached-child.sh) and fixed
// seeds of the same operations, on the Go runtime.
func TestSDKRecoveryQualificationUnreachedChildContract(t *testing.T) {
	for _, file := range unreachedTraces(t) {
		t.Run(filepath.Base(file), func(t *testing.T) {
			b, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var ops [][]any
			if err := json.Unmarshal(b, &ops); err != nil {
				t.Fatal(err)
			}
			if err := newUnreachedWorld(t).run(ops); err != nil {
				t.Fatalf("SDK go, trace %s %v: %v", filepath.Base(file), ops, err)
			}
		})
	}
	t.Run("seeds", func(t *testing.T) {
		n := 8
		if v, err := strconv.Atoi(os.Getenv("KAIRO_UNREACHED_SEEDS")); err == nil {
			n = v
		}
		for seed := range n {
			rng := rand.New(rand.NewPCG(uint64(seed), 193))
			w := newUnreachedWorld(t)
			ops := [][]any{{"init", rng.IntN(2) == 0, rng.IntN(2) == 0}, {"sweep"}}
			var err error
			for i, op := range ops {
				if err = w.apply(op); err == nil {
					err = w.contract()
				}
				if err != nil {
					err = fmt.Errorf("step %d %v first broke the contract: %w", i+1, op, err)
					break
				}
			}
			// Then, until root ends: the backoff passes, or the guard waiting answers.
			for err == nil && len(ops) < 8 && !w.rootDone() {
				op := []any{"elapse"}
				if g := w.waiting(); g != "" && rng.IntN(2) == 0 {
					op = []any{"answer", g}
				}
				ops = append(ops, op)
				if err = w.apply(op); err == nil {
					err = w.contract()
				}
				if err != nil {
					err = fmt.Errorf("step %d %v first broke the contract: %w", len(ops), op, err)
				}
			}
			if err == nil {
				err = w.finish()
			}
			if err != nil {
				t.Fatalf("SDK go, seed %d, operations %v: %v", seed, ops, err)
			}
		}
	})
}
