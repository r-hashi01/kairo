package kairotest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// A run keeps the request it started with (ADR 0099): it is driven with
// its own input, a request that reaches it (a submission with its id, a
// replay reaching a call or a child) is checked with its start information,
// and one refused changes nothing of the store.

// big1 and big2 are two integers the call ids' float64 canonical form does
// not tell apart (ADR 0049); the input digest does (ADR 0099, decision 3).
const (
	big1 int64 = 9007199254740992
	big2 int64 = 9007199254740993
)

// treeState is what the store keeps of a run's tree, read through the
// Store: every row (all its columns), its events, timers and leases (the
// drive's too).
type treeState struct {
	Runs   []kairo.RunRow
	Events map[string][]string
	Timers []kairo.TimerRow
	Leases []kairo.LeaseRow
}

// checks serializes the store's writes of every process of one database
// (each wrapped in a checkedStore), so that what a transaction did is what
// changed between the snapshots taken around it.
type checks struct {
	mu sync.Mutex
	// rewrite, if set, gives a new row the digest and its form an older or
	// a broken writer would (legacy: a row written before ADR 0099). A
	// refused transaction is one of a request (ADR 0099), or of a run not
	// driven here by its call-id rule (ADR 0100).
	rewrite  func(row *kairo.RunRow)
	refusals []string             // the refused transactions, by run id
	failures []string             // refused transactions that changed something
	after    map[string]treeState // the last refusal's snapshot, by root
	reached  map[string]int       // transactions on a run, by id, that found it
}

func newChecks() *checks { return &checks{after: map[string]treeState{}, reached: map[string]int{}} }

func (c *checks) refused() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.refusals)
}

func (c *checks) found(id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reached[id]
}

func (c *checks) setRewrite(f func(*kairo.RunRow)) {
	c.mu.Lock()
	c.rewrite = f
	c.mu.Unlock()
}

// lastRefusal is the snapshot of root's tree when its last refused
// transaction ended.
func (c *checks) lastRefusal(root string) (treeState, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.after[root]
	return s, ok
}

func (c *checks) verify(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.failures) > 0 {
		t.Fatalf("refused transactions changed the store:\n%s", strings.Join(c.failures, "\n"))
	}
}

// checkedStore is a process's store, its writes serialized by checks: a
// transaction whose function refused a request (ADR 0099) is compared, the
// state of the run's whole tree before it and after it, to be the same.
type checkedStore struct {
	kairo.Store
	c *checks
}

func (s *checkedStore) WithRun(ctx context.Context, id string, fn func(*kairo.RunRow) (*kairo.Changes, error)) error {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	root := rootOf(ctx, s.Store, id)
	before := snapshotTree(ctx, s.Store, root)
	var refusal error
	err := s.Store.WithRun(ctx, id, func(row *kairo.RunRow) (*kairo.Changes, error) {
		ch, err := fn(row)
		if errors.Is(err, kairo.ErrRequestMismatch) || errors.Is(err, kairo.ErrRequestUnverifiable) || errors.Is(err, kairo.ErrCallIDRule) {
			refusal = err
		}
		if row != nil {
			s.c.reached[id]++
		}
		if err == nil && ch != nil && ch.Row != nil && row == nil && s.c.rewrite != nil {
			s.c.rewrite(ch.Row)
		}
		return ch, err
	})
	if refusal != nil {
		after := snapshotTree(ctx, s.Store, root)
		s.c.refusals = append(s.c.refusals, id)
		s.c.after[root] = after
		if !reflect.DeepEqual(before, after) {
			s.c.failures = append(s.c.failures, fmt.Sprintf("%s (%v):\nbefore %+v\nafter  %+v", id, refusal, before, after))
		}
	}
	return err
}

// The store's other writes, serialized with the transactions.
func (s *checkedStore) RenewLeases(ctx context.Context, owner string, until int64) error {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	return s.Store.RenewLeases(ctx, owner, until)
}

func (s *checkedStore) ExpireLeases(ctx context.Context, owner string, now int64) error {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	return s.Store.ExpireLeases(ctx, owner, now)
}

func (s *checkedStore) HandOver(ctx context.Context, l kairo.LeaseRow) error {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	return s.Store.HandOver(ctx, l)
}

func (s *checkedStore) RemoveFinished(ctx context.Context, cutoff int64, limit int) (int, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	return s.Store.RemoveFinished(ctx, cutoff, limit)
}

func (s *checkedStore) ClaimDrive(ctx context.Context, l kairo.LeaseRow, now int64) (bool, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	return s.Store.ClaimDrive(ctx, l, now)
}

func (s *checkedStore) EndDrive(ctx context.Context, l kairo.LeaseRow, now int64, resume bool) error {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	return s.Store.EndDrive(ctx, l, now, resume)
}

// rootOf is the root of id's tree (id itself if there is no run of it).
func rootOf(ctx context.Context, s kairo.Store, id string) string {
	for {
		row, err := s.Get(ctx, id)
		if err != nil || row == nil || row.Parent == "" {
			return id
		}
		id = row.Parent
	}
}

// snapshotTree reads root's tree through store s: its rows and events
// (TreeStore), and the timers and leases of its runs.
func snapshotTree(ctx context.Context, s kairo.Store, root string) treeState {
	st := treeState{Events: map[string][]string{}}
	runs := map[string]bool{root: true}
	if ts, ok := s.(kairo.TreeStore); ok {
		tree, err := ts.Tree(ctx, root)
		if err != nil {
			panic(err)
		}
		for _, r := range tree {
			st.Runs = append(st.Runs, r.Run)
			runs[r.Run.ID] = true
			for _, e := range r.Events {
				st.Events[r.Run.ID] = append(st.Events[r.Run.ID], string(e))
			}
		}
	} else {
		panic("kairotest: the store does not read trees")
	}
	sort.Slice(st.Runs, func(i, j int) bool { return st.Runs[i].ID < st.Runs[j].ID })
	timers, err := s.DueTimers(ctx, math.MaxInt64, math.MaxInt32)
	if err != nil {
		panic(err)
	}
	for _, t := range timers {
		if runs[t.Run] {
			st.Timers = append(st.Timers, t)
		}
	}
	sort.Slice(st.Timers, func(i, j int) bool {
		return st.Timers[i].Run < st.Timers[j].Run || st.Timers[i].Run == st.Timers[j].Run && st.Timers[i].Timer < st.Timers[j].Timer
	})
	leases, err := s.ExpiredLeases(ctx, math.MaxInt64, math.MaxInt32)
	if err != nil {
		panic(err)
	}
	for _, l := range leases {
		if runs[l.Run] {
			st.Leases = append(st.Leases, l)
		}
	}
	sort.Slice(st.Leases, func(i, j int) bool {
		return st.Leases[i].Run < st.Leases[j].Run || st.Leases[i].Run == st.Leases[j].Run && st.Leases[i].Act < st.Leases[j].Act
	})
	return st
}

// withoutDrive is st without its drive leases (act 0).
func withoutDrive(st treeState) treeState {
	st.Leases = slices.DeleteFunc(slices.Clone(st.Leases), func(l kairo.LeaseRow) bool { return l.Act == 0 })
	return st
}

// checkedOpen opens processes on one database whose writes c checks.
func checkedOpen(open Opener, c *checks) func() kairo.Store {
	return func() kairo.Store {
		s := open()
		if _, ok := s.(kairo.TreeStore); !ok {
			panic("kairotest: the store does not read trees")
		}
		return &checkedStore{Store: s, c: c}
	}
}

// treeOf reads id's tree through a checked store (its writes held still).
func (c *checks) treeOf(t *testing.T, s kairo.Store, root string) treeState {
	t.Helper()
	cs := s.(*checkedStore)
	c.mu.Lock()
	defer c.mu.Unlock()
	return snapshotTree(context.Background(), cs.Store, root)
}

func mismatchOn(t *testing.T, err error, run string, differs ...string) {
	t.Helper()
	var m *kairo.RequestMismatchError
	if !errors.As(err, &m) || !errors.Is(err, kairo.ErrRequestMismatch) || m.RunID != run || !slices.Equal(m.Differs, differs) {
		t.Fatalf("want a mismatch of %s in %v: %v", run, differs, err)
	}
}

func digested(t *testing.T, s kairo.Store, root string) {
	t.Helper()
	tree, err := s.(*checkedStore).Store.(kairo.TreeStore).Tree(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range tree {
		if r.Run.InputDigestVersion != 1 || len(r.Run.InputDigest) != 64 || strings.Trim(r.Run.InputDigest, "0123456789abcdef") != "" {
			t.Fatalf("run %s (%s) keeps no digest: %q", r.Run.ID, r.Run.Plan, r.Run.InputDigest)
		}
	}
}

// Submissions of one id at once, each with another input: one makes the
// run; each of the others is checked with it, in the transaction that
// found it, and refused (ADR 0099, decision 2). The run keeps the input it
// was made with.
func testConcurrentSubmissions(t *testing.T, open Opener) {
	c := newChecks()
	opened := checkedOpen(open, c)
	const n = 6
	var ks []*kairo.Kairo
	for range 2 {
		k, err := kairo.Open(context.Background(), kairo.Options{Store: opened()})
		if err != nil {
			t.Fatal(err)
		}
		defer k.Close()
		kairo.Workflow(k, "hold", func(ctx *kairo.Context, in string) (string, error) {
			p, err := kairo.WaitFor[string](ctx, "go")
			return in + p, err
		})
		if err := k.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		ks = append(ks, k)
	}
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, errs[i] = ks[i%2].Submit(context.Background(), "hold", fmt.Sprintf("in-%d", i), kairo.WithID("same"))
		}()
	}
	close(start)
	wg.Wait()
	winner := -1
	for i, err := range errs {
		if err == nil {
			if winner >= 0 {
				t.Fatalf("both %d and %d submitted: %v", winner, i, errs)
			}
			winner = i
			continue
		}
		mismatchOn(t, err, "same", "input")
	}
	if winner < 0 {
		t.Fatalf("none submitted: %v", errs)
	}
	if got := len(c.refused()); got < n-1 {
		t.Fatalf("%d refused transactions, want at least %d", got, n-1)
	}
	c.verify(t)
	want := fmt.Sprintf("in-%d", winner)
	if _, err := ks[1-winner%2].Submit(context.Background(), "hold", want, kairo.WithID("same")); err != nil {
		t.Fatalf("the winner's request again: %v", err)
	}
	// Through the process that drives it (no notifier between the two).
	if err := ks[winner%2].Signal(context.Background(), "same", "go", "!"); err != nil {
		t.Fatal(err)
	}
	if out, err := kairo.Await[string](context.Background(), ks[winner%2], "same"); err != nil || out != want+"!" {
		t.Fatalf("the run: %q, %v", out, err)
	}
	digested(t, opened(), "same")
}

// A run waiting for an approval its input needs: a submission of its id
// with another input is refused and changes nothing; one of the same input
// through a process whose current version needs no approval joins it, and
// the run goes on with its own version and input, still waiting. The
// approval is not skipped (#211; ADR 0099, decision 1).
func testApprovalIsNotSkipped(t *testing.T, open Opener) {
	c := newChecks()
	opened := checkedOpen(open, c)
	var paid atomic.Int32
	approval := func(ctx *kairo.Context, in string) (string, error) {
		if in == "approval-required" {
			if _, err := kairo.WaitFor[string](ctx, "approve"); err != nil {
				return "", err
			}
		}
		paid.Add(1)
		return "v1:" + in, nil
	}
	s1 := opened()
	k1, err := kairo.Open(context.Background(), kairo.Options{Store: s1, Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k1.Close()
	kairo.Workflow(k1, "pay", approval, kairo.WorkflowVersion("v1"))
	if err := k1.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	// A process of v2 (no approval), that still drives v1's runs.
	k2, err := kairo.Open(context.Background(), kairo.Options{Store: opened(), Mode: kairo.Suspend})
	if err != nil {
		t.Fatal(err)
	}
	defer k2.Close()
	kairo.Workflow(k2, "pay", approval, kairo.WorkflowVersion("v1"), kairo.Draining())
	kairo.Workflow(k2, "pay", func(_ *kairo.Context, in string) (string, error) {
		paid.Add(1)
		return "v2:" + in, nil
	}, kairo.WorkflowVersion("v2"))
	if err := k2.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := kairo.Run[string](ctx, k1, "pay", "approval-required", kairo.WithID("r")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("the run: %v", err)
	}
	for _, k := range []*kairo.Kairo{k1, k2} {
		before := c.treeOf(t, s1, "r")
		_, err := kairo.Run[string](ctx, k, "pay", "other", kairo.WithID("r"))
		mismatchOn(t, err, "r", "input")
		if after := c.treeOf(t, s1, "r"); !reflect.DeepEqual(before, after) {
			t.Fatalf("a refused submission changed the run:\nbefore %+v\nafter  %+v", before, after)
		}
	}
	// The same input, through v2: joins, driven by v1 with its input.
	if _, err := kairo.Run[string](ctx, k2, "pay", "approval-required", kairo.WithID("r")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("joining through v2: %v", err)
	}
	if ri, err := k2.Get(ctx, "r"); err != nil || ri.Status != "running" || ri.Version != "v1" || paid.Load() != 0 {
		t.Fatalf("the run after joining: %+v %v, paid %d", ri, err, paid.Load())
	}
	if err := k1.Signal(ctx, "r", "approve", "yes"); err != nil {
		t.Fatal(err)
	}
	// The approval drives it on (in k1); then its result is the run's.
	waitUntil(t, func() bool { ri, err := k1.Get(ctx, "r"); return err == nil && ri.Finished() })
	if out, err := kairo.Run[string](ctx, k2, "pay", "approval-required", kairo.WithID("r")); err != nil || out != "v1:approval-required" {
		t.Fatalf("after the approval: %q, %v", out, err)
	}
	if paid.Load() != 1 {
		t.Fatalf("paid %d times", paid.Load())
	}
	if len(c.refused()) != 2 {
		t.Fatalf("refused: %v", c.refused())
	}
	c.verify(t)
	digested(t, s1, "r")
}

// 9007199254740992 and 9007199254740993 are one call id (its canonical
// form is float64's), but two requests (ADR 0099, decision 3): a
// submission with the other is refused, one with the same value written
// otherwise joins.
func testCallIDCollision(t *testing.T, open Opener) {
	c := newChecks()
	opened := checkedOpen(open, c)
	k, err := kairo.Open(context.Background(), kairo.Options{Store: opened()})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	paid := &counts{m: map[string]int{}}
	kairo.Action(k, "pay", kairo.Real, func(_ *kairo.TaskContext, amount json.Number) (string, error) {
		paid.add(amount.String())
		return "paid " + amount.String(), nil
	})
	kairo.Workflow(k, "order", func(ctx *kairo.Context, amount json.Number) (string, error) {
		return kairo.Call[string](ctx, "pay", amount)
	})
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if out, err := kairo.Run[string](ctx, k, "order", big1, kairo.WithID("o")); err != nil || out != "paid 9007199254740992" {
		t.Fatalf("the run: %q, %v", out, err)
	}
	_, err = kairo.Run[string](ctx, k, "order", big2, kairo.WithID("o"))
	mismatchOn(t, err, "o", "input")
	for _, same := range []any{big1, json.RawMessage(`9.007199254740992e15`), json.RawMessage(`9007199254740992.000`)} {
		if out, err := kairo.Run[string](ctx, k, "order", same, kairo.WithID("o")); err != nil || out != "paid 9007199254740992" {
			t.Fatalf("%v again: %q, %v", same, out, err)
		}
	}
	if len(paid.m) != 1 || paid.get("9007199254740992") != 1 {
		t.Fatalf("paid %v", paid.m)
	}
	c.verify(t)
	digested(t, opened(), "o")
}

// replayedOn is replayed on a checked store: the returned func waits until
// the drive of id was handed over, calls then, and moves the clock past
// the lease.
func replayedOn(t *testing.T, store kairo.Store, observe func(kairo.Observation)) (*kairo.Kairo, *onceStore, func(id string, then func())) {
	t.Helper()
	const lease = 50 * time.Millisecond
	var now atomic.Int64
	now.Store(time.Now().UnixMilli())
	s := &onceStore{Store: store}
	k, err := kairo.Open(context.Background(), kairo.Options{Store: s, Lease: lease, Observe: observe,
		Now: func() time.Time { return time.UnixMilli(now.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { k.Close() })
	return k, s, func(id string, then func()) {
		t.Helper()
		waitUntil(t, func() bool { return s.handedOver(id) })
		s.handed.Delete(id)
		if then != nil {
			then()
		}
		now.Add(2 * lease.Milliseconds())
	}
}

// A replay reaching a call or a child workflow made for another request
// (here a workflow that reads its amount from outside its record, the
// replay with the other integer of one call id) neither goes on with it
// nor uses its result: the drive stops, as one that left its record, with
// nothing made; the workflow is not failed, and goes on once its replay
// asks for what was made (ADR 0084, 0099). Rows written before the digest
// (legacy) are checked by the input they keep; a digest that is malformed
// cannot be checked, and stops the drive too.
func testReachedRequestIsChecked(t *testing.T, open Opener) {
	for _, tc := range []struct {
		name    string
		child   bool
		rewrite func(*kairo.RunRow)
		replay  int64  // the amount of the replay that is refused
		stuck   string // what the refusal says
	}{
		{name: "call", replay: big2, stuck: "started for another request: its input differs"},
		{name: "child", child: true, replay: big2, stuck: "started for another request: its input differs"},
		{name: "legacy-call", rewrite: legacy, replay: big2, stuck: "started for another request: its input differs"},
		{name: "legacy-child", child: true, rewrite: legacy, replay: big2, stuck: "started for another request: its input differs"},
		// Malformed: the same amount cannot be checked either.
		{name: "malformed-call", rewrite: malformedCalls, replay: big1, stuck: "its input digest is malformed"},
		{name: "malformed-child", child: true, rewrite: malformedCalls, replay: big1, stuck: "its input digest is malformed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := "reach-" + tc.name
			c := newChecks()
			c.setRewrite(tc.rewrite)
			var stuck atomic.Value
			store := checkedOpen(open, c)()
			k, _, expire := replayedOn(t, store, func(o kairo.Observation) {
				if o.Kind == kairo.ObsRunStuck {
					stuck.Store(o.Error)
				}
			})
			paid := &counts{m: map[string]int{}}
			kairo.Action(k, "pay", kairo.Real, func(_ *kairo.TaskContext, amount json.Number) (string, error) {
				paid.add(amount.String())
				return "paid " + amount.String(), nil
			})
			kairo.Workflow(k, "kid", func(ctx *kairo.Context, amount json.Number) (string, error) {
				return kairo.Call[string](ctx, "pay", amount)
			})
			var amount atomic.Int64
			amount.Store(big1)
			var drives atomic.Int32
			kairo.Workflow(k, "w", func(ctx *kairo.Context, _ any) (string, error) {
				var out string
				var err error
				if tc.child {
					out, err = kairo.Child[string](ctx, "kid", amount.Load())
				} else {
					out, err = kairo.Call[string](ctx, "pay", amount.Load())
				}
				_ = err // even caught, it stops
				if drives.Add(1) == 1 {
					return "", kairo.RetryWorkflow(errors.New("replay me"))
				}
				return out, err
			})
			if err := k.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			res := make(chan error, 1)
			var out string
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				var err error
				out, err = kairo.Run[string](ctx, k, "w", nil, kairo.WithID(id))
				res <- err
			}()
			expire(id, func() { amount.Store(tc.replay) })
			waitUntil(t, func() bool { e, _ := stuck.Load().(string); return e != "" })
			waitUntil(t, func() bool { return len(c.refused()) > 0 })
			// The drive stops: once it is handed over, nothing of the tree
			// changed since the refusal but its drive lease.
			expire(id, func() {
				refusal, ok := c.lastRefusal(id)
				if !ok {
					t.Fatal("no refusal of the tree")
				}
				if now := c.treeOf(t, store, id); !reflect.DeepEqual(withoutDrive(refusal), withoutDrive(now)) {
					t.Fatalf("the stopped drive changed the tree:\nat the refusal %+v\nnow %+v", refusal, now)
				}
				if e := stuck.Load().(string); !strings.Contains(e, tc.stuck) {
					t.Fatalf("stuck with %s", e)
				}
				if info, err := k.Get(context.Background(), id); err != nil || info.Finished() {
					t.Fatalf("the stopped workflow: %+v %v", info, err)
				}
				if len(paid.m) != 1 || paid.get("9007199254740992") != 1 {
					t.Fatalf("paid %v", paid.m)
				}
				c.setRewrite(nil)
				amount.Store(big1) // the replay asks for what was made
			})
			if tc.rewrite != nil && tc.replay == big1 {
				// What cannot be checked stays so: the workflow is left to
				// be cancelled.
				if err := k.Cancel(context.Background(), id); err != nil {
					t.Fatal(err)
				}
				if err := <-res; !errors.Is(err, kairo.ErrCancelled) {
					t.Fatalf("the workflow: %q, %v", out, err)
				}
			} else if err := <-res; err != nil || out != "paid 9007199254740992" {
				t.Fatalf("the workflow: %q, %v", out, err)
			}
			// Written again and again since, its rows keep the form and
			// digest they were made with.
			if tc.rewrite != nil {
				formsKept(t, store, id, tc.rewrite)
			} else {
				digested(t, store, id)
			}
			if len(paid.m) != 1 || paid.get("9007199254740992") != 1 {
				t.Fatalf("paid %v", paid.m)
			}
			c.verify(t)
		})
	}
}

// legacy writes a row as an SDK before ADR 0099 does: form 0, no digest.
func legacy(r *kairo.RunRow) { r.InputDigestVersion, r.InputDigest = 0, "" }

// form writes a row with the digest's form and digest given.
func form(version int, digest string) func(*kairo.RunRow) {
	return func(r *kairo.RunRow) { r.InputDigestVersion, r.InputDigest = version, digest }
}

// malformedCalls breaks the digest of the rows a workflow's drive makes
// (its calls and children), not of the workflow submitted.
func malformedCalls(r *kairo.RunRow) {
	if r.Parent != "" {
		r.InputDigest = "not-a-digest"
	}
}

// formsKept: the rows of root's tree keep the form and digest they were
// made with, however often they were written since (ADR 0099): a row of
// the form before is not given one.
func formsKept(t *testing.T, s kairo.Store, root string, made func(*kairo.RunRow)) {
	t.Helper()
	tree, err := s.(*checkedStore).Store.(kairo.TreeStore).Tree(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range tree {
		want := r.Run
		made(&want)
		if r.Run.InputDigestVersion != want.InputDigestVersion || r.Run.InputDigest != want.InputDigest {
			t.Fatalf("run %s (%s, %d events): form %d digest %q", r.Run.ID, r.Run.Plan, r.Run.Seq, r.Run.InputDigestVersion, r.Run.InputDigest)
		}
	}
}

// A run of an id whose earlier run's tree was removed is another: a
// submission is checked with the run there now (ADR 0097, 0099).
func testGenerationsSwap(t *testing.T, open Opener) {
	c := newChecks()
	opened := checkedOpen(open, c)
	var skew atomic.Int64
	k, err := kairo.Open(context.Background(), kairo.Options{Store: opened(), KeepFinished: time.Minute,
		Now: func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) { return "echo " + in, nil })
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if out, err := kairo.Run[string](ctx, k, "echo", "first", kairo.WithID("g")); err != nil || out != "echo first" {
		t.Fatalf("run 1: %q, %v", out, err)
	}
	first, err := opened().Get(ctx, "g")
	if err != nil || first == nil {
		t.Fatalf("run 1: %+v %v", first, err)
	}
	skew.Store(int64(2 * time.Minute))
	if _, _, err := k.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Get(ctx, "g"); !errors.Is(err, kairo.ErrUnknownRun) {
		t.Fatalf("run 1 was not removed: %v", err)
	}
	if out, err := kairo.Run[string](ctx, k, "echo", "second", kairo.WithID("g")); err != nil || out != "echo second" {
		t.Fatalf("run 2: %q, %v", out, err)
	}
	second, err := opened().Get(ctx, "g")
	if err != nil || second == nil || second.Generation == first.Generation || second.InputDigest == first.InputDigest {
		t.Fatalf("run 2: %+v (run 1 %+v) %v", second, first, err)
	}
	_, err = kairo.Run[string](ctx, k, "echo", "first", kairo.WithID("g"))
	mismatchOn(t, err, "g", "input")
	if out, err := kairo.Run[string](ctx, k, "echo", "second", kairo.WithID("g")); err != nil || out != "echo second" {
		t.Fatalf("run 2 again: %q, %v", out, err)
	}
	c.verify(t)
}

// A real call that finished is not made again by a replay in another
// process after this one stopped: its record is checked (by its digest, or
// a row written before the digest by the input it keeps), and its result
// used (ADR 0050, 0099).
func testConfirmedResultReused(t *testing.T, open Opener) {
	for _, old := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", old), func(t *testing.T) {
			id := fmt.Sprintf("reuse-%v", old)
			c := newChecks()
			if old {
				c.setRewrite(legacy)
			}
			opened := checkedOpen(open, c)
			paid := &counts{m: map[string]int{}}
			var payID atomic.Value
			define := func(k *kairo.Kairo) {
				kairo.Action(k, "pay", kairo.Real, func(tc *kairo.TaskContext, amount json.Number) (string, error) {
					paid.add(amount.String())
					payID.Store(tc.RunID)
					return "paid " + amount.String(), nil
				})
				kairo.Workflow(k, "order", func(ctx *kairo.Context, amount json.Number) (string, error) {
					r, err := kairo.Call[string](ctx, "pay", amount)
					if err != nil {
						return "", err
					}
					ok, err := kairo.WaitFor[string](ctx, "go")
					return r + " " + ok, err
				})
			}
			k1, err := kairo.Open(context.Background(), kairo.Options{Store: opened(), Owner: "p1"})
			if err != nil {
				t.Fatal(err)
			}
			define(k1)
			if err := k1.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := k1.Submit(context.Background(), "order", big2, kairo.WithID(id)); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, func() bool {
				kids, err := k1.Children(context.Background(), id)
				if err != nil {
					t.Fatal(err)
				}
				return slices.ContainsFunc(kids, func(r kairo.RunInfo) bool { return r.Plan == "kairo.wait/go" })
			})
			k1.Close()
			c.setRewrite(nil) // the process after: of this SDK
			pay, _ := payID.Load().(string)
			before := c.found(pay)
			var stuck atomic.Value
			k2, err := kairo.Open(context.Background(), kairo.Options{Store: opened(), Owner: "p1", Observe: func(o kairo.Observation) {
				if o.Kind == kairo.ObsRunStuck {
					stuck.Store(o.Error)
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer k2.Close()
			define(k2)
			if err := k2.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := k2.Signal(context.Background(), id, "go", "ok"); err != nil {
				t.Fatal(err)
			}
			// It finishes, or its replay stops (refused): not waited for.
			waitUntil(t, func() bool {
				ri, err := k2.Get(context.Background(), id)
				return err == nil && ri.Finished() || stuck.Load() != nil
			})
			if e := stuck.Load(); e != nil {
				t.Fatalf("the replay stopped: %v", e)
			}
			if out, err := kairo.Await[string](context.Background(), k2, id); err != nil || out != "paid 9007199254740993 ok" {
				t.Fatalf("the replay: %q, %v", out, err)
			}
			if c.found(pay) <= before {
				t.Fatalf("the replay did not reach the call %s", pay)
			}
			if len(paid.m) != 1 || paid.get("9007199254740993") != 1 {
				t.Fatalf("paid %v", paid.m)
			}
			if len(c.refused()) != 0 {
				t.Fatalf("refused %v", c.refused())
			}
			if old {
				// Finished by this SDK: still rows of the form before.
				formsKept(t, opened(), id, legacy)
			} else {
				digested(t, opened(), id)
			}
		})
	}
}

// A run made before the digest (by an older SDK) is checked by the input
// it keeps: a submission of the same request joins it, one of another is
// refused; a digest that is malformed cannot be checked (ADR 0099).
func testRowsWithoutDigest(t *testing.T, open Opener) {
	for _, tc := range []struct {
		name    string
		rewrite func(*kairo.RunRow)
	}{
		{"legacy", legacy},
		{"form 1 without a digest", form(1, "")},
		{"form 1 malformed", form(1, strings.Repeat("Z", 64))},
		{"form 0 with a digest", form(0, strings.Repeat("a", 64))},
		{"unknown form", form(2, strings.Repeat("a", 64))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := "old-" + strings.ReplaceAll(tc.name, " ", "-")
			c := newChecks()
			c.setRewrite(tc.rewrite)
			opened := checkedOpen(open, c)
			s := opened()
			k, err := kairo.Open(context.Background(), kairo.Options{Store: s, Mode: kairo.Suspend})
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			kairo.Workflow(k, "hold", func(ctx *kairo.Context, in map[string]any) (string, error) {
				return kairo.WaitFor[string](ctx, "go")
			})
			if err := k.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			in := map[string]any{"b": 1, "a": json.RawMessage(`[1.50, "x"]`)}
			if _, err := k.Submit(ctx, "hold", in, kairo.WithID(id)); err != nil {
				t.Fatal(err)
			}
			c.setRewrite(nil)
			formsKept(t, s, id, tc.rewrite)
			// The same request, written otherwise.
			same := json.RawMessage("{\"a\":[15e-1,\"\\u0078\"],\"b\":1.0}")
			var before treeState
			if tc.name == "legacy" {
				if _, err := kairo.Run[string](ctx, k, "hold", same, kairo.WithID(id)); !errors.Is(err, kairo.ErrSuspended) {
					t.Fatalf("the same request: %v", err)
				}
				before = c.treeOf(t, s, id)
				_, err = kairo.Run[string](ctx, k, "hold", map[string]any{"a": 1, "b": 1}, kairo.WithID(id))
				mismatchOn(t, err, id, "input")
				// Joined, driven, and written since: still of the form
				// before, its digest not written back.
				formsKept(t, s, id, tc.rewrite)
			} else {
				before = c.treeOf(t, s, id)
				_, err = kairo.Run[string](ctx, k, "hold", same, kairo.WithID(id))
				var u *kairo.RequestUnverifiableError
				if !errors.As(err, &u) || !errors.Is(err, kairo.ErrRequestUnverifiable) || u.RunID != id {
					t.Fatalf("the same request: %v", err)
				}
			}
			if after := c.treeOf(t, s, id); !reflect.DeepEqual(before, after) {
				t.Fatalf("the run changed:\nbefore %+v\nafter  %+v", before, after)
			}
			if _, err := k.Get(ctx, id); err != nil {
				t.Fatalf("Get: %v", err) // it is still read
			}
			c.verify(t)
		})
	}
}

// A submission that joins a run with the same input written otherwise does
// not drive it with its own text: the run goes on with the JSON text of
// its start, whoever drives it (ADR 0099, decision 1).
func testDrivenWithItsOwnInput(t *testing.T, open Opener) {
	var now atomic.Int64
	now.Store(time.Now().UnixMilli())
	k, err := kairo.Open(context.Background(), kairo.Options{Store: open(), Mode: kairo.Suspend, Lease: time.Minute,
		Now: func() time.Time { return time.UnixMilli(now.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var drives atomic.Int32
	var mu sync.Mutex
	var inputs []string // what each drive was given
	kairo.Workflow(k, "raw", func(_ *kairo.Context, in json.RawMessage) (string, error) {
		mu.Lock()
		inputs = append(inputs, string(in))
		mu.Unlock()
		if drives.Add(1) == 1 {
			return "", kairo.RetryWorkflow(errors.New("drive me again"))
		}
		return string(in), nil
	})
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	started := json.RawMessage("{\"n\":1.0,\"s\":\"\\u0041\"}")
	if _, err := kairo.Run[string](ctx, k, "raw", started, kairo.WithID("own")); !errors.Is(err, kairo.ErrSuspended) {
		t.Fatalf("the first drive: %v", err)
	}
	now.Add(2 * time.Minute.Milliseconds()) // its lease, given up, expires
	out, err := kairo.Run[string](ctx, k, "raw", json.RawMessage(`{"s":"A","n":1}`), kairo.WithID("own"))
	// Every drive after the first is of the run's own input; one more may
	// have begun meanwhile (the retry the first asked for).
	if err != nil || out != string(started) || drives.Load() < 2 {
		t.Fatalf("driven by the submission that joined: %q (%d drives), %v", out, drives.Load(), err)
	}
	mu.Lock()
	defer mu.Unlock()
	for i, in := range inputs {
		if in != string(started) {
			t.Fatalf("drive %d was given %s, not the start input %s", i+1, in, started)
		}
	}
}

// submissionKey marks the context of the submission a hookStore watches.
// Other work of the process (a background drive, a wake on a settled run)
// reads the run too, with contexts of its own, and must not be taken for
// it: the submission may have read its own run's result before such a
// read replaces the run (#219's CI).
type submissionKey struct{}

// hookStore runs then once, once armed: right after the first transaction
// on id that found a run of it, or (afterRead) right after the read of id
// that follows that transaction; both by the submission (submissionKey).
type hookStore struct {
	kairo.Store
	id        string
	afterRead bool
	armed     atomic.Bool
	found     atomic.Bool
	then      func()
}

func (s *hookStore) WithRun(ctx context.Context, id string, fn func(*kairo.RunRow) (*kairo.Changes, error)) error {
	found := false
	err := s.Store.WithRun(ctx, id, func(row *kairo.RunRow) (*kairo.Changes, error) {
		found = row != nil
		return fn(row)
	})
	if err == nil && found && id == s.id && s.armed.Load() && ctx.Value(submissionKey{}) != nil {
		if !s.afterRead && s.armed.CompareAndSwap(true, false) {
			s.then()
		}
		s.found.Store(true)
	}
	return err
}

func (s *hookStore) Get(ctx context.Context, id string) (*kairo.RunRow, error) {
	row, err := s.Store.Get(ctx, id)
	if id == s.id && s.afterRead && s.found.Load() && ctx.Value(submissionKey{}) != nil && s.armed.CompareAndSwap(true, false) {
		s.then()
	}
	return row, err
}

// A submission checked with a finished run is given that run's result, or
// none: if, right after its check, the run's tree is removed and another
// run of the id finishes with another input, Run does not return that
// run's result (ADR 0097, 0099): the run it was checked with finished, and
// its result is no longer kept (ErrResultLost).
func testResultIsOfTheRunChecked(t *testing.T, open Opener) {
	for _, tc := range []struct {
		mode      kairo.Mode
		afterRead bool // replaced after the check and the read that Run makes then
	}{{kairo.Wait, false}, {kairo.Suspend, false}, {kairo.Wait, true}, {kairo.Suspend, true}} {
		mode := tc.mode
		name := map[kairo.Mode]string{kairo.Wait: "wait", kairo.Suspend: "suspend"}[mode]
		if tc.afterRead {
			name += "-after-read"
		}
		t.Run(name, func(t *testing.T) {
			id := "checked-" + name
			ctx := context.Background()
			hooked := &hookStore{Store: open(), id: id, afterRead: tc.afterRead}
			define := func(store kairo.Store) *kairo.Kairo {
				k, err := kairo.Open(ctx, kairo.Options{Store: store, Mode: mode})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { k.Close() })
				kairo.Workflow(k, "echo", func(_ *kairo.Context, in string) (string, error) { return "echo " + in, nil })
				if err := k.Start(ctx); err != nil {
					t.Fatal(err)
				}
				return k
			}
			k := define(hooked)
			other := define(open())
			if out, err := kairo.Run[string](ctx, k, "echo", "first", kairo.WithID(id)); err != nil || out != "echo first" {
				t.Fatalf("run 1: %q, %v", out, err)
			}
			hooked.then = func() {
				// Run 1's tree removed; run 2 of the id, of another input,
				// made and finished by another process.
				if _, err := hooked.Store.RemoveFinished(ctx, time.Now().Add(time.Hour).UnixMilli(), 100); err != nil {
					t.Error(err)
				}
				if out, err := kairo.Run[string](ctx, other, "echo", "second", kairo.WithID(id)); err != nil || out != "echo second" {
					t.Errorf("run 2: %q, %v", out, err)
				}
			}
			hooked.armed.Store(true)
			out, err := kairo.Run[string](context.WithValue(ctx, submissionKey{}, true), k, "echo", "first", kairo.WithID(id))
			var lost *kairo.ResultLostError
			if !errors.Is(err, kairo.ErrResultLost) || !errors.As(err, &lost) || lost.Workflow != id || lost.Call != "" {
				// The workflow's own result lost, not a call's (ADR 0100's
				// review).
				t.Fatalf("the submission checked with run 1: %q, %v", out, err)
			}
			if hooked.armed.Load() {
				t.Fatal("the run was not replaced")
			}
		})
	}
}
