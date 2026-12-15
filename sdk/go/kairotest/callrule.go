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

// A run keeps the call-id rule it started with (ADR 0100): a new run's
// start record keeps version 1; a run started before the version was kept
// follows the rule of the SDK family that wrote its start record. The Go
// SDK has the JSON rule only: it drives a run of version 1, or one Go or
// Python started before, and refuses, writing nothing, one TypeScript
// started before (its old rule) and one whose rule cannot be told.

// isoDate is the ISO string of new Date(0): the TypeScript SDK's old rule
// gave a Date the id of {}, the JSON rule gives it its ISO string's.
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

// Start records as each SDK wrote them before ADR 0100 (v0.1.0 to v0.6.1,
// sdk/testdata/start-records.jsonl), and others.
const (
	startTypeScript = `{"workflow":"w","input":null}`
	startGo         = `{"input":null,"workflow":"w"}`
	startPython     = `{"workflow": "w", "input": null}`
	startVersion1   = `{"call_id_rule":1,"input":null,"workflow":"w"}`
	// startReread is TypeScript's read and written again by a store that
	// normalizes JSON (PostgreSQL's JSONB: keys reordered, spaces): which
	// SDK wrote it can no longer be told.
	startReread   = `{"input": null, "workflow": "w"}`
	startVersion2 = `{"call_id_rule":2,"input":null,"workflow":"w"}`
	startVersionS = `{"call_id_rule":"1","input":null,"workflow":"w"}`
)

// template makes, on open's database, a run tmpl of workflow w whose drive
// made one call, of act with isoDate (the id of the first call of its
// text), and stopped, or (wait) went on to wait for signal "go": the tree
// plant writes again.
func template(t *testing.T, open Opener, tmpl string, wait bool) []kairo.TreeRun {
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
		if wait {
			return kairo.WaitFor[string](ctx, "go")
		}
		return "", kairo.RetryWorkflow(errors.New("stopped after the first call"))
	})
	if err := k.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID(tmpl)); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("the template: %v", err)
	}
	k.Close()
	tree, err := store.(kairo.TreeStore).Tree(ctx, tmpl)
	if n := map[bool]int{false: 2, true: 3}[wait]; err != nil || len(tree) != n || tree[1].Run.Status != "completed" {
		t.Fatalf("the template's tree: %+v, %v", tree, err)
	}
	return tree
}

// plant writes tree's runs again, directly in store s, as run id (under
// parent, made under its run of parentGen, if given) whose start record is
// start, with no digests: as an SDK before ADR 0100 left it. The call
// recorded keeps its id: the first call of isoDate's text.
func plant(t *testing.T, s kairo.Store, tree []kairo.TreeRun, id, start, parent, parentGen string) {
	t.Helper()
	plantRows(t, s, tree, id, start, parent, parentGen, true)
}

// plantRows is plant; without generations (gens false), as an SDK before
// ADR 0097 left its rows.
func plantRows(t *testing.T, s kairo.Store, tree []kairo.TreeRun, id, start, parent, parentGen string, gens bool) {
	t.Helper()
	if cs, ok := s.(*checkedStore); ok {
		s = cs.Store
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
		if !gens {
			row.Generation, row.ParentGeneration = "", ""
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

// ruleRefused: err is a CallIDRuleError of run, of kind.
func ruleRefused(t *testing.T, what string, err error, run, kind string) {
	t.Helper()
	var r *kairo.CallIDRuleError
	if !errors.Is(err, kairo.ErrCallIDRule) || !errors.As(err, &r) || r.RunID != run || r.Kind != kind || !strings.Contains(err.Error(), kind) {
		t.Fatalf("%s: want %s of %s, got %v", what, kind, run, err)
	}
}

// stuckOn collects the stuck runs' errors observed.
type stuckOn struct {
	mu   sync.Mutex
	errs []string
}

func (s *stuckOn) observe(o kairo.Observation) {
	if o.Kind == kairo.ObsRunStuck {
		s.mu.Lock()
		s.errs = append(s.errs, o.Error)
		s.mu.Unlock()
	}
}

func (s *stuckOn) saw(text string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.errs {
		if strings.Contains(e, text) {
			return true
		}
	}
	return false
}

// A run that started without a rule version by TypeScript, with a Date and
// the same date's ISO string called in parallel and only the ISO string's
// call recorded (under the old rule's id: the Date's took {}'s), and a run
// whose rule cannot be told, are refused by every way the Go SDK drives or
// replays: nothing of their trees is written, nothing is called, and the
// workflow is not failed (ADR 0100, decisions 3 and 5).
func testCallIDRuleRefusals(t *testing.T, open Opener) {
	for _, tc := range []struct {
		name, start, kind string
	}{
		{"typescript", startTypeScript, kairo.CallIDRuleUnsupported},
		{"reread", startReread, kairo.CallIDRuleUnknown},
		{"version 2", startVersion2, kairo.CallIDRuleUnknown},
		{"version as text", startVersionS, kairo.CallIDRuleUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tree := template(t, open, "tmpl-refused-"+tc.name, true)
			c := newChecks()
			opened := checkedOpen(open, c)
			s := opened()
			id := "refused-" + strings.ReplaceAll(tc.name, " ", "-")
			plant(t, s, tree, id, tc.start, "", "")
			// A drive lease of a process that stopped, for a sweep to take
			// up.
			gen := "planted-" + id
			if ok, err := s.ClaimDrive(ctx, kairo.LeaseRow{Run: id, Attempt: 7, Owner: "gone", Until: 1, Generation: gen}, 0); err != nil || !ok {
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
				var a, b string
				err := kairo.Parallel(ctx, func(ctx *kairo.Context) (err error) {
					a, err = kairo.Call[string](ctx, "act", date{})
					return err
				}, func(ctx *kairo.Context) (err error) {
					b, err = kairo.Call[string](ctx, "act", isoDate)
					return err
				})
				return a + "|" + b, err
			})
			if err := k.Start(ctx); err != nil {
				t.Fatal(err)
			}
			before := c.treeOf(t, s, id)
			_, err = kairo.Run[string](ctx, k, "w", nil, kairo.WithID(id))
			ruleRefused(t, "Run", err, id, tc.kind)
			_, err = k.Submit(ctx, "w", nil, kairo.WithID(id))
			ruleRefused(t, "Submit", err, id, tc.kind)
			res, err := k.Replay(ctx, id)
			if err != nil || res.Outcome != kairo.ReplayBoundary || res.Boundary == nil || res.Boundary.RunID != id || res.Boundary.Status != tc.kind {
				t.Fatalf("Replay: %+v, %v", res, err)
			}
			ruleRefused(t, "Replay", res.Err, id, tc.kind)
			// Run, Submit and Replay wrote nothing of its tree, the drive lease
			// of the process that stopped too.
			if after := c.treeOf(t, s, id); !reflect.DeepEqual(before, after) {
				t.Fatalf("the run changed:\nbefore %+v\nafter  %+v", before, after)
			}
			// In wait mode too: refused, not waited for. Its sweep, as it starts,
			// and the Tick below take the drive up: not claimed, only put off.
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
			wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			_, err = kairo.Run[string](wctx, w, "w", nil, kairo.WithID(id))
			cancel()
			ruleRefused(t, "Run (wait mode)", err, id, tc.kind)
			if _, _, err := k.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			if !stuck.saw(tc.kind) {
				t.Fatalf("the sweep did not report the run stuck: %v", stuck.errs)
			}
			after := c.treeOf(t, s, id)
			if !reflect.DeepEqual(withoutDrive(before), withoutDrive(after)) {
				t.Fatalf("the sweep changed the run:\nbefore %+v\nafter  %+v", before, after)
			}
			// Put off a lease period: a sweep does not take it up again at
			// once (the next wake of a serverless process is not now).
			putOff(t, after, gen, 1)
			// The wait it waits for settles (a signal is not a drive: the
			// wait takes it), and the settlement leases the workflow to this
			// process to be driven on (ADR 0059): the drive it wakes runs
			// nothing.
			stuck.mu.Lock()
			stuck.errs = nil
			stuck.mu.Unlock()
			if err := k.Signal(ctx, id, "go", "now"); err != nil {
				t.Fatal(err)
			}
			if !stuck.saw(tc.kind) {
				t.Fatalf("the drive the signal woke did not report the run stuck: %v", stuck.errs)
			}
			if ran.Load() != 0 || acts.Load() != 0 {
				t.Fatalf("driven: %d drives, %d calls", ran.Load(), acts.Load())
			}
			if info, err := k.Get(ctx, id); err != nil || info.Finished() {
				t.Fatalf("the run: %+v, %v", info, err)
			}
			if len(c.refused()) == 0 {
				t.Fatal("no refusal was checked")
			}
			c.verify(t)
		})
	}
}

// putOff: st's drive lease is the one of the process that stopped
// (attempt 7), not taken by a process here; put off past until, if given.
func putOff(t *testing.T, st treeState, gen string, until int64) {
	t.Helper()
	found := false
	for _, l := range st.Leases {
		if l.Act != 0 {
			continue
		}
		found = true
		if l.Owner == "go-process" || l.Owner == "go-waiting" || l.Generation != gen || l.Attempt != 7 || until > 0 && l.Until <= until {
			t.Fatalf("the drive lease: %+v", l)
		}
	}
	if !found {
		t.Fatal("the drive lease is gone")
	}
}

// A child workflow is judged by its own start record, not its parent's:
// a parent's replay that reaches a child that TypeScript started without
// a rule version stops (ADR 0084's way), writing nothing of the child, and
// the parent is not failed (ADR 0100, decision 2).
func testCallIDRuleOfAChild(t *testing.T, open Opener) {
	for _, tc := range []struct{ name, start, kind string }{
		{"typescript", startTypeScript, kairo.CallIDRuleUnsupported},
		{"reread", startReread, kairo.CallIDRuleUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tree := template(t, open, "tmpl-child-"+tc.name, false)
			parent := "p-" + tc.name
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
			plant(t, s, tree, child, tc.start, parent, p.Generation)
			before := c.treeOf(t, s, child)
			now.Add(2 * time.Minute.Milliseconds())
			_, err = kairo.Run[string](ctx, k, "p", nil, kairo.WithID(parent))
			// Run's drive stops, or one a sweep began first (its lease
			// expired) does, and Run's finds it driven elsewhere.
			if !errors.Is(err, kairo.ErrSuspended) {
				t.Fatalf("the parent's drive: %v", err)
			}
			if errors.Is(err, kairo.ErrCallIDRule) {
				ruleRefused(t, "the parent's drive", err, child, tc.kind)
			}
			waitUntil(t, func() bool { return stuck.saw(child) && stuck.saw(tc.kind) })
			if after := c.treeOf(t, s, child); !reflect.DeepEqual(before, after) {
				t.Fatalf("the child changed:\nbefore %+v\nafter  %+v", before, after)
			}
			if info, err := k.Get(ctx, parent); err != nil || info.Finished() {
				t.Fatalf("the parent: %+v, %v", info, err)
			}
			if ran.Load() != 0 || acts.Load() != 0 {
				t.Fatalf("the child was driven: %d drives, %d calls", ran.Load(), acts.Load())
			}
			if len(c.refused()) == 0 {
				t.Fatal("no refusal was checked")
			}
			c.verify(t)
		})
	}
}

// A run started without a version by Go or Python, and one of version 1,
// go on by the JSON rule: the call recorded (the first call of isoDate's
// text) is taken, not made again, and the next one is made (ADR 0100).
func testCallIDRuleOfJSONRuns(t *testing.T, open Opener) {
	for _, tc := range []struct{ name, start string }{
		{"go", startGo},
		{"python", startPython},
		{"version 1", startVersion1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tree := template(t, open, "tmpl-json-"+tc.name, false)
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
// (ADR 0100, decision 1): one submitted, a child, one attached from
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
// apart from the workflow's (ADR 0100's review): its error names the call
// and the workflow; the workflow is not failed for it, and the call is not
// made again, however often the workflow is driven again.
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
	_, err = kairo.Run[string](ctx, k, "w", nil, kairo.WithID("lost"))
	var lost *kairo.ResultLostError
	if !errors.Is(err, kairo.ErrSuspended) || !errors.Is(err, kairo.ErrResultLost) || !errors.As(err, &lost) || lost.Call != call || lost.Workflow != "lost" ||
		!strings.Contains(err.Error(), call) || !strings.Contains(err.Error(), "workflow lost") {
		t.Fatalf("the drive that made the call: %v", err)
	}
	if info, err := k.Get(ctx, "lost"); err != nil || info.Finished() || acts.Load() != 1 {
		t.Fatalf("the workflow: %+v, %v; the call made %d times", info, err, acts.Load())
	}
	for drive := 2; drive <= 3; drive++ {
		now.Add(2 * time.Minute.Milliseconds())
		stuck.mu.Lock()
		stuck.errs = nil
		stuck.mu.Unlock()
		_, err := kairo.Run[string](ctx, k, "w", nil, kairo.WithID("lost"))
		// Run's drive stops at the call, or one a sweep began first (the
		// lease given up expired) does, and Run's finds it driven
		// elsewhere: which drive reached the call is told by what it
		// reports, not by counts.
		if !errors.Is(err, kairo.ErrSuspended) {
			t.Fatalf("drive %d: %v", drive, err)
		}
		var lost *kairo.ResultLostError
		if errors.Is(err, kairo.ErrResultLost) && (!errors.As(err, &lost) || lost.Call != call || lost.Workflow != "lost" ||
			!strings.Contains(err.Error(), call) || !strings.Contains(err.Error(), "workflow lost")) {
			t.Fatalf("drive %d: %v", drive, err)
		}
		waitUntil(t, func() bool {
			return stuck.saw("call " + call + " of workflow lost: its run is gone, or its result is no longer kept")
		})
		if info, err := k.Get(ctx, "lost"); err != nil || info.Finished() {
			t.Fatalf("drive %d: the workflow: %+v, %v", drive, info, err)
		}
		if acts.Load() != 1 {
			t.Fatalf("drive %d: the call was made %d times", drive, acts.Load())
		}
	}
}

// expireLeases writes leases of a process that stopped, expired, without
// generation (as an SDK before ADR 0097 left them): the drive lease of
// workflow run id (drive), and the step lease of its call recorded.
func expireLeases(t *testing.T, s kairo.Store, id string, drive bool) {
	t.Helper()
	if cs, ok := s.(*checkedStore); ok {
		s = cs.Store
	}
	leases := map[string]kairo.LeaseRow{callIDOf(id, "kairo.call/act", strconv.Quote(isoDate), 0): {Act: 1, Attempt: 1}}
	if drive {
		leases[id] = kairo.LeaseRow{Act: 0, Attempt: 7}
	}
	for run, l := range leases {
		l.Run, l.Owner, l.Until = run, "gone", 1
		if err := s.WithRun(context.Background(), run, func(*kairo.RunRow) (*kairo.Changes, error) {
			return &kairo.Changes{SetLeases: []kairo.LeaseRow{l}}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// A run made before generations (ADR 0097) that this SDK does not drive by
// its call-id rule is given no generation by the ways a drive is begun
// here without a request: a sweep that takes up its drive lease or its
// call's step lease, the drive of the root woken in wait mode (wakeRoot),
// the workflow driven on in suspend mode (redrive). Its rule is read
// first, and nothing of its tree is written, but the put-off of its drive
// lease (ADR 0100).
func testCallIDRuleOfRunsWithoutGeneration(t *testing.T, open Opener) {
	for _, path := range []string{"sweep", "redrive", "wakeRoot"} {
		for _, tc := range []struct{ name, start, kind string }{
			{"typescript", startTypeScript, kairo.CallIDRuleUnsupported},
			{"reread", startReread, kairo.CallIDRuleUnknown},
			{"version 2", startVersion2, kairo.CallIDRuleUnknown},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				name := path + "-" + strings.ReplaceAll(tc.name, " ", "-")
				tree := template(t, open, "tmpl-nogen-"+name, false)
				c := newChecks()
				s := checkedOpen(open, c)()
				id := "nogen-" + name
				plantRows(t, s, tree, id, tc.start, "", "", false)
				// The sweep takes up the drive lease; the others, a call's
				// step lease, which wakes the drive that reaches the call.
				expireLeases(t, s, id, path == "sweep")
				before := c.treeOf(t, s, id)
				var stuck stuckOn
				mode := kairo.Suspend
				if path == "wakeRoot" {
					mode = kairo.Wait // its sweep, as it starts
				}
				k, err := kairo.Open(ctx, kairo.Options{Store: s, Mode: mode, Owner: "go-process", Observe: stuck.observe})
				if err != nil {
					t.Fatal(err)
				}
				defer k.Close()
				var ran atomic.Int32
				kairo.Action(k, "act", kairo.Real, func(_ *kairo.TaskContext, in string) (string, error) { return "did " + in, nil })
				kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
					ran.Add(1)
					return kairo.Call[string](ctx, "act", isoDate)
				})
				if err := k.Start(ctx); err != nil {
					t.Fatal(err)
				}
				if mode == kairo.Suspend {
					if _, _, err := k.Tick(ctx); err != nil {
						t.Fatal(err)
					}
				}
				waitUntil(t, func() bool { return stuck.saw("run " + id + " is not driven here (" + tc.kind) })
				after := c.treeOf(t, s, id)
				if path == "sweep" {
					// The drive lease is put off a lease period (not
					// claimed, its generation not given); nothing else.
					for _, l := range after.Leases {
						if l.Act == 0 && (l.Owner == "go-process" || l.Generation != "" || l.Attempt != 7 || l.Until <= 1) {
							t.Fatalf("the drive lease: %+v", l)
						}
					}
					before, after = withoutDrive(before), withoutDrive(after)
				}
				if !reflect.DeepEqual(before, after) {
					t.Fatalf("the run changed:\nbefore %+v\nafter  %+v", before, after)
				}
				for _, r := range after.Runs {
					if r.Generation != "" || r.ParentGeneration != "" {
						t.Fatalf("run %s was given a generation: %+v", r.ID, r)
					}
				}
				if ran.Load() != 0 {
					t.Fatalf("driven %d times", ran.Load())
				}
			})
		}
	}
}
