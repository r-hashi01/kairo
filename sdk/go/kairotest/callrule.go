package kairotest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// A run keeps the call-id rule it started with (ADR 0101): a new run's
// start record keeps version 1. A run without a version goes on by the
// rule of the SDK that drives it, as before: the Go SDK's is the JSON
// rule, the same as version 1, however the record is written. A run of a
// version unknown here is not driven: nothing of it is written.

// isoDate is the ISO string of new Date(0): the JSON rule gives a value
// made JSON as a Date is the id of its ISO string.
const isoDate = "1970-01-01T00:00:00.000Z"

// date is a value made JSON as a Date is: its ISO string.
type date struct{}

func (date) MarshalJSON() ([]byte, error) { return []byte(strconv.Quote(isoDate)), nil }

// callIDOf is the run id of the n-th call of kind with input canon (its
// canonical text) that workflow makes (ADR 0049): sdk/go's callID.
func callIDOf(workflow, kind, canon string, n int) string {
	h := sha256.Sum256([]byte(kind + "\x00" + canon))
	return workflow + "/" + hex.EncodeToString(h[:])[:24] + "." + strconv.Itoa(n)
}

// Start records of workflow w with input null.
const (
	// Without a version, as the TypeScript, Go and Python SDKs wrote them
	// before ADR 0101, and as a store that normalizes JSON (PostgreSQL's
	// JSONB) gives one back.
	startTypeScript = `{"workflow":"w","input":null}`
	startGo         = `{"input":null,"workflow":"w"}`
	startPython     = `{"workflow": "w", "input": null}`
	startReread     = `{"input": null, "workflow": "w"}`
	// Of version 1, written by another.
	startVersion1 = `{"workflow": "w", "input": null, "call_id_rule": 1.0}`
	// Of versions unknown here.
	startVersion2    = `{"call_id_rule":2,"input":null,"workflow":"w"}`
	startVersionText = `{"call_id_rule":"1","input":null,"workflow":"w"}`
	startVersionNull = `{"call_id_rule":null,"input":null,"workflow":"w"}`
)

// Ways a template run's drive ends.
const (
	tmplStopped  = iota // stopped after its first call, to be driven again
	tmplWaiting         // waiting for signal "go" after it
	tmplFinished        // finished after it: "fin"
)

// template makes, on open's database, a run tmpl of workflow w whose drive
// made one call, of act with isoDate (the id of the first call of its
// text), and ended as end says: the tree plant writes again.
func template(t *testing.T, open Opener, tmpl string, end int) []kairo.TreeRun {
	t.Helper()
	ctx := context.Background()
	store := open()
	k, err := kairo.Open(ctx, kairo.Options{Store: store, Mode: kairo.Suspend, Lease: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	kairo.Action(k, "act", kairo.Real, func(_ *kairo.TaskContext, in string) (string, error) { return "did " + in, nil })
	kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
		if _, err := kairo.Call[string](ctx, "act", isoDate); err != nil {
			return "", err
		}
		switch end {
		case tmplWaiting:
			return kairo.WaitFor[string](ctx, "go")
		case tmplFinished:
			return "fin", nil
		}
		return "", kairo.RetryWorkflow(errors.New("stopped after the first call"))
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	out, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID(tmpl))
	if end == tmplFinished && (err != nil || out != "fin") || end != tmplFinished && !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("the template: %q, %v", out, err)
	}
	k.Close()
	tree, err := store.(kairo.TreeStore).Tree(ctx, tmpl)
	if n := map[int]int{tmplStopped: 2, tmplWaiting: 3, tmplFinished: 2}[end]; err != nil || len(tree) != n || tree[1].Run.Status != "completed" {
		t.Fatalf("the template's tree: %+v, %v", tree, err)
	}
	return tree
}

// plant writes tree's runs again, directly in store s, as run id (under
// parent, made under its run of parentGen, if given) whose start record is
// start, with no digests: as another SDK left it. The call recorded keeps
// its id: the first call of isoDate's text.
func plant(t *testing.T, s kairo.Store, tree []kairo.TreeRun, id, start, parent, parentGen string) {
	t.Helper()
	if cs, ok := s.(*checkedStore); ok {
		s = cs.Store
	}
	// As kairo.Open does before it writes: a SQLite store waits for another
	// connection's lock only once initialized (its busy_timeout, issue #251).
	if err := s.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	tmpl := tree[0].Run.ID
	rootGen := "planted-" + id
	for i, r := range tree {
		row := r.Run
		row.ID = id + strings.TrimPrefix(row.ID, tmpl)
		row.Generation = "planted-" + row.ID
		row.CreationOrder = 0
		row.InputDigestVersion, row.InputDigest = 0, ""
		if i == 0 {
			row.Input, row.Parent, row.ParentGeneration = []byte(start), parent, parentGen
		} else {
			row.Parent, row.ParentGeneration = id, rootGen
		}
		events := r.Events
		if err := s.WithRun(context.Background(), row.ID, func(before *kairo.RunRow) (*kairo.Changes, error) {
			if before != nil {
				return nil, errors.New("planted over a run")
			}
			return &kairo.Changes{Events: events, Row: &row, Generation: row.Generation}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// ruleRefused: err is a CallIDRuleError of run.
func ruleRefused(t *testing.T, what string, err error, run string) {
	t.Helper()
	var r *kairo.CallIDRuleError
	if !errors.Is(err, kairo.ErrCallIDRule) || !errors.As(err, &r) || r.RunID != run || r.Kind != kairo.CallIDRuleUnknown ||
		!strings.Contains(err.Error(), kairo.CallIDRuleUnknown) {
		t.Fatalf("%s: want %s of %s, got %v", what, kairo.CallIDRuleUnknown, run, err)
	}
}

// stuckOn collects the stuck runs observed: "<run id>: <error>".
type stuckOn struct {
	mu   sync.Mutex
	errs []string
}

func (s *stuckOn) observe(o kairo.Observation) {
	if o.Kind == kairo.ObsRunStuck {
		s.mu.Lock()
		s.errs = append(s.errs, o.RunID+": "+o.Error)
		s.mu.Unlock()
	}
}

// count is how many of the stuck runs observed have text.
func (s *stuckOn) count(text string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.errs {
		if strings.Contains(e, text) {
			n++
		}
	}
	return n
}

// A run of a call-id rule version unknown here is not driven, by any way
// the Go SDK drives or replays (ADR 0101, decision 2): Run and Submit
// refuse to join it at once, in wait mode too (Await waits for it),
// Replay stops at its start, a sweep that takes up its drive lease and a
// signal that settles what it waits for drive nothing; nothing of its tree
// is written (its drive lease neither), nothing is called, and it is not
// failed. A finished one's result is read.
func testCallIDRuleUnknown(t *testing.T, open Opener) {
	for _, tc := range []struct{ name, start string }{
		{"version 2", startVersion2},
		{"version as text", startVersionText},
		{"version null", startVersionNull},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			name := strings.ReplaceAll(tc.name, " ", "-")
			waiting := template(t, open, "tmpl-unknown-"+name, tmplWaiting)
			finished := template(t, open, "tmpl-unknown-fin-"+name, tmplFinished)
			c := newChecks()
			opened := checkedOpen(open, c)
			s := opened()
			id, fin := "unknown-"+name, "unknown-fin-"+name
			plant(t, s, waiting, id, tc.start, "", "")
			plant(t, s, finished, fin, tc.start, "", "")
			// A drive lease of a process that stopped, for a sweep to take
			// up.
			if ok, err := s.ClaimDrive(ctx, kairo.LeaseRow{Run: id, Attempt: 7, Owner: "gone", Until: 1, Generation: "planted-" + id}, 0); err != nil || !ok {
				t.Fatalf("the drive lease: %v %v", ok, err)
			}
			var stuck stuckOn
			k, err := kairo.Open(ctx, kairo.Options{Store: s, Mode: kairo.Suspend, Owner: "go-process", Observe: stuck.observe})
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			var acts, ran atomic.Int32
			kairo.Action(k, "act", kairo.Real, func(_ *kairo.TaskContext, in string) (string, error) {
				acts.Add(1)
				return "did " + in, nil
			})
			kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
				ran.Add(1)
				if _, err := kairo.Call[string](ctx, "act", isoDate); err != nil {
					return "", err
				}
				return kairo.WaitFor[string](ctx, "go")
			})
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			refusedHere := id + ": kairo: run " + id + " is not driven here (" + kairo.CallIDRuleUnknown
			before := c.treeOf(t, s, id)
			// Run and Submit drive what they join: refused at once, in
			// either mode. Await only reads: it waits.
			_, err = kairo.Run[string](ctx, k, "w", nil, kairo.WithID(id))
			ruleRefused(t, "Run", err, id)
			_, err = k.Submit(ctx, "w", nil, kairo.WithID(id))
			ruleRefused(t, "Submit", err, id)
			w, err := kairo.Open(ctx, kairo.Options{Store: opened(), Owner: "go-waiting", Observe: stuck.observe})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			kairo.Workflow(w, "w", func(ctx *kairo.Context, _ any) (string, error) {
				ran.Add(1)
				return "", nil
			})
			if err := w.Start(ctx); err != nil {
				t.Fatal(err)
			}
			wctx, cancel := context.WithTimeout(ctx, 10*time.Second) // a bound only: refused at once
			_, err = kairo.Run[string](wctx, w, "w", nil, kairo.WithID(id))
			ruleRefused(t, "Run (wait mode)", err, id)
			_, err = w.Submit(wctx, "w", nil, kairo.WithID(id))
			ruleRefused(t, "Submit (wait mode)", err, id)
			cancel()
			actx, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := kairo.Await[string](actx, w, id); !errors.Is(err, kairo.ErrStopped) {
				t.Fatalf("Await (wait mode): %v", err)
			}
			res, err := k.Replay(ctx, id)
			if err != nil || res.Outcome != kairo.ReplayBoundary || res.Boundary == nil || res.Boundary.RunID != id ||
				res.Boundary.Status != kairo.CallIDRuleUnknown || len(res.Calls) != 1 {
				t.Fatalf("Replay: %+v, %v", res, err)
			}
			ruleRefused(t, "Replay", res.Err, id)
			// A sweep takes the expired drive lease up: the drive it begins
			// is refused before it claims the lease.
			seen := stuck.count(refusedHere)
			if _, _, err := k.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, func() bool { return stuck.count(refusedHere) > seen })
			if after := c.treeOf(t, s, id); !reflect.DeepEqual(before, after) {
				t.Fatalf("the run changed:\nbefore %+v\nafter  %+v", before, after)
			}
			// The wait it waits for settles (a signal is not a drive: the
			// wait takes it): the drive it wakes runs nothing.
			seen = stuck.count(refusedHere)
			if err := k.Signal(ctx, id, "go", "now"); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, func() bool { return stuck.count(refusedHere) > seen })
			if ran.Load() != 0 || acts.Load() != 0 {
				t.Fatalf("driven: %d drives, %d calls", ran.Load(), acts.Load())
			}
			if info, err := k.Get(ctx, id); err != nil || info.Finished() {
				t.Fatalf("the run: %+v, %v", info, err)
			}
			// A finished run's result is read, not driven.
			if out, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID(fin)); err != nil || out != "fin" {
				t.Fatalf("Run of the finished run: %q, %v", out, err)
			}
			if out, err := kairo.Await[string](ctx, k, fin); err != nil || out != "fin" {
				t.Fatalf("Await of the finished run: %q, %v", out, err)
			}
			if ran.Load() != 0 {
				t.Fatalf("driven: %d drives", ran.Load())
			}
			c.verify(t)
		})
	}
}

// A child workflow is judged by its own start record, not its parent's: a
// parent's replay that reaches a child of a version unknown here stops
// (ADR 0084's way), writing nothing of the child, and the parent is not
// failed (ADR 0101, decision 2).
func testCallIDRuleOfAChild(t *testing.T, open Opener) {
	ctx := context.Background()
	tree := template(t, open, "tmpl-child", tmplStopped)
	parent := "p-unknown"
	c := newChecks()
	s := checkedOpen(open, c)()
	var now atomic.Int64
	now.Store(time.Now().UnixMilli())
	var stuck stuckOn
	k, err := kairo.Open(ctx, kairo.Options{Store: s, Mode: kairo.Suspend, Lease: time.Minute, Observe: stuck.observe,
		Now: func() time.Time { return time.UnixMilli(now.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var acts, ran, drives atomic.Int32
	kairo.Action(k, "act", kairo.Real, func(_ *kairo.TaskContext, in string) (string, error) {
		acts.Add(1)
		return "did " + in, nil
	})
	kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
		ran.Add(1)
		return kairo.Call[string](ctx, "act", isoDate)
	})
	kairo.Workflow(k, "p", func(ctx *kairo.Context, _ any) (string, error) {
		if drives.Add(1) == 1 {
			return "", kairo.RetryWorkflow(errors.New("drive me again"))
		}
		return kairo.Child[string](ctx, "w", nil)
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := kairo.Run[string](ctx, k, "p", nil, kairo.WithID(parent)); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("the first drive: %v", err)
	}
	p, err := s.Get(ctx, parent)
	if err != nil || p == nil {
		t.Fatalf("the parent: %v", err)
	}
	child := callIDOf(parent, "kairo.workflow/w", "null", 0)
	plant(t, s, tree, child, startVersion2, parent, p.Generation)
	before := c.treeOf(t, s, child)
	now.Add(2 * time.Minute.Milliseconds())
	_, err = kairo.Run[string](ctx, k, "p", nil, kairo.WithID(parent))
	// Run's drive stops, or one a sweep began first (its lease expired)
	// does, and Run's finds it driven elsewhere.
	if !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("the parent's drive: %v", err)
	}
	if errors.Is(err, kairo.ErrCallIDRule) {
		ruleRefused(t, "the parent's drive", err, child)
	}
	waitUntil(t, func() bool {
		return stuck.count(parent+": kairo: run "+child+" is not driven here ("+kairo.CallIDRuleUnknown) > 0
	})
	if after := c.treeOf(t, s, child); !reflect.DeepEqual(before, after) {
		t.Fatalf("the child changed:\nbefore %+v\nafter  %+v", before, after)
	}
	if info, err := k.Get(ctx, parent); err != nil || info.Finished() {
		t.Fatalf("the parent: %+v, %v", info, err)
	}
	if ran.Load() != 0 || acts.Load() != 0 {
		t.Fatalf("the child was driven: %d drives, %d calls", ran.Load(), acts.Load())
	}
	c.verify(t)
}

// A run without a version, however its start record is written, and one
// of version 1, go on by the JSON rule (ADR 0101, decisions 1 and 3): the
// call recorded (the first call of isoDate's text) is taken for a value
// made JSON as isoDate, not made again, and the next one is made.
func testCallIDRuleOfJSONRuns(t *testing.T, open Opener) {
	for _, tc := range []struct{ name, start string }{
		{"typescript", startTypeScript},
		{"go", startGo},
		{"python", startPython},
		{"reread", startReread},
		{"version 1", startVersion1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tree := template(t, open, "tmpl-json-"+tc.name, tmplStopped)
			s := open()
			id := "json-" + strings.ReplaceAll(tc.name, " ", "-")
			plant(t, s, tree, id, tc.start, "", "")
			k, err := kairo.Open(ctx, kairo.Options{Store: s, Mode: kairo.Suspend})
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			calls := &counts{m: map[string]int{}}
			kairo.Action(k, "act", kairo.Real, func(_ *kairo.TaskContext, in string) (string, error) {
				calls.add(in)
				return "did " + in, nil
			})
			kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
				a, err := kairo.Call[string](ctx, "act", date{}) // the JSON rule: isoDate's id
				if err != nil {
					return "", err
				}
				b, err := kairo.Call[string](ctx, "act", "next")
				return a + "|" + b, err
			})
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			out, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID(id))
			if err != nil || out != "did "+isoDate+"|did next" {
				t.Fatalf("Run: %q, %v", out, err)
			}
			if calls.get(isoDate) != 0 || calls.get("next") != 1 {
				t.Fatalf("calls %v", calls.m)
			}
			res, err := k.Replay(ctx, id)
			if err != nil || res.Outcome != kairo.ReplayCompleted || string(res.Output) != strconv.Quote(out) {
				t.Fatalf("Replay: %+v, %v", res, err)
			}
		})
	}
}

// Every workflow run the Go SDK makes keeps version 1 in its start record
// (ADR 0101, decision 1): one submitted, a child, one attached from
// outside.
func testCallIDRuleOfNewRuns(t *testing.T, open Opener) {
	ctx := context.Background()
	s := open()
	k, err := kairo.Open(ctx, kairo.Options{Store: s, Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	kairo.Workflow(k, "w", func(ctx *kairo.Context, in string) (string, error) { return "w " + in, nil })
	kairo.Workflow(k, "p", func(ctx *kairo.Context, _ any) (string, error) {
		if _, err := kairo.Child[string](ctx, "w", "child"); err != nil {
			return "", err
		}
		return kairo.WaitFor[string](ctx, "go")
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if out, err := kairo.Run[string](ctx, k, "w", "top", kairo.WithID("new-top")); err != nil || out != "w top" {
		t.Fatalf("Run: %q, %v", out, err)
	}
	if _, err := kairo.Run[string](ctx, k, "p", nil, kairo.WithID("new-p")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("the parent: %v", err)
	}
	if _, err := k.Submit(ctx, "w", "attached", kairo.WithID("new-attached"), kairo.Parent("new-p")); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"new-top", callIDOf("new-p", "kairo.workflow/w", `"child"`, 0), "new-attached", "new-p"} {
		row, err := s.Get(ctx, id)
		if err != nil || row == nil || !strings.HasPrefix(string(row.Input), `{"call_id_rule":1,`) {
			t.Fatalf("run %s keeps %v, %v", id, row, err)
		}
	}
}

// swapStore reads the run of id, once armed, as another run of the id (of
// another generation): the run the drive made is gone.
type swapStore struct {
	kairo.Store
	id atomic.Value // string
}

func (s *swapStore) Get(ctx context.Context, id string) (*kairo.RunRow, error) {
	row, err := s.Store.Get(ctx, id)
	if row != nil {
		if armed, _ := s.id.Load().(string); armed == id {
			r := *row
			r.Generation = "another"
			return &r, err
		}
	}
	return row, err
}

// A call's result lost (its run gone, another of its id there) is told
// apart from the workflow's (ADR 0099): its error, and the run.stuck
// observed, name the workflow, the call, why, and that the call is not
// made again. The workflow is not failed for it, and the call is not made
// again: the workflow is driven again once a lease period, and reported
// stuck once each time, no more.
func testCallResultLost(t *testing.T, open Opener) {
	ctx := context.Background()
	var now atomic.Int64
	now.Store(time.Now().UnixMilli())
	s := &swapStore{Store: open()}
	var stuck stuckOn
	k, err := kairo.Open(ctx, kairo.Options{Store: s, Mode: kairo.Suspend, Lease: time.Minute, Observe: stuck.observe,
		Now: func() time.Time { return time.UnixMilli(now.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	call := callIDOf("lost", "kairo.call/act", `"x"`, 0)
	var acts atomic.Int32
	kairo.Action(k, "act", kairo.Real, func(_ *kairo.TaskContext, in string) (string, error) {
		acts.Add(1)
		s.id.Store(call) // the call's run is gone once it has run
		return "did " + in, nil
	})
	kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
		return kairo.Call[string](ctx, "act", "x") // the workflow gives the error up as its own
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	text := "kairo: the result of call " + call + " of workflow lost is lost: " + kairo.ReasonRunReplaced +
		"; the workflow is not failed for it, and the call is not made again automatically"
	_, err = kairo.Run[string](ctx, k, "w", nil, kairo.WithID("lost"))
	var lost *kairo.ResultLostError
	if !errors.Is(err, kairo.ErrSuspended) || !errors.Is(err, kairo.ErrResultLost) || !errors.As(err, &lost) ||
		lost.Call != call || lost.Workflow != "lost" || lost.Reason != kairo.ReasonRunReplaced || !strings.Contains(err.Error(), text) {
		t.Fatalf("the drive that made the call: %v", err)
	}
	if n := stuck.count("lost: " + text); n != 1 {
		t.Fatalf("reported stuck %d times: %v", n, stuck.errs)
	}
	// Not driven again before its lease period ends.
	if _, _, err := k.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for period := 2; period <= 3; period++ {
		now.Add(2 * time.Minute.Milliseconds())
		if _, _, err := k.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, func() bool { return stuck.count("lost: "+text) >= period })
		// Driven once a period: a tick within it drives it no more.
		if _, _, err := k.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		stuck.mu.Lock()
		all := len(stuck.errs)
		stuck.mu.Unlock()
		if n := stuck.count("lost: " + text); n != period || all != period {
			t.Fatalf("period %d: reported stuck %d times (%d in all): %v", period, n, all, stuck.errs)
		}
		if info, err := k.Get(ctx, "lost"); err != nil || info.Finished() {
			t.Fatalf("period %d: the workflow: %+v, %v", period, info, err)
		}
		if acts.Load() != 1 {
			t.Fatalf("period %d: the call was made %d times", period, acts.Load())
		}
	}
	// Cancelled (the README's way on), it ends, and is driven no more.
	if err := k.Cancel(ctx, "lost"); err != nil {
		t.Fatal(err)
	}
	if info, err := k.Get(ctx, "lost"); err != nil || info.Status != "cancelled" {
		t.Fatalf("the workflow cancelled: %+v, %v", info, err)
	}
	now.Add(2 * time.Minute.Milliseconds())
	if _, _, err := k.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := stuck.count("lost: " + text); n != 3 || acts.Load() != 1 {
		t.Fatalf("after Cancel: reported stuck %d times, the call made %d times", n, acts.Load())
	}
}
