package kairotest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// ADR 0107: a workflow whose call settled is driven on, whatever drives it
// as it settles, and whichever process stops or loses its drive lease.

var driveOnTests = map[string]func(*testing.T, Opener){
	"DriveOnAfterASignal":                   testDriveOnAfterASignal,
	"DriveOnAfterATimer":                    testDriveOnAfterATimer,
	"DriveOnAfterAStop":                     testDriveOnAfterAStop,
	"DriveOnAfterAChildAndAStop":            testDriveOnAfterAChildAndAStop,
	"DriveOnAfterARetry":                    testDriveOnAfterARetry,
	"DriveOnAcrossProcesses":                testDriveOnAcrossProcesses,
	"DriveOnAcrossProcessesInAChild":        testDriveOnAcrossProcessesInAChild,
	"DriveOnAfterALostLease":                testDriveOnAfterALostLease,
	"DriveOnAfterALostCommit":               testDriveOnAfterALostCommit,
	"DriveOnAfterALostClaim":                testDriveOnAfterALostClaim,
	"DriveOnAfterALostStart":                testDriveOnAfterALostStart,
	"DriveOnAfterADrain":                    testDriveOnAfterADrain,
	"DriveOnAfterACallerLeft":               testDriveOnAfterACallerLeft,
	"DriveOnAfterAFailedRead":               testDriveOnAfterAFailedRead,
	"DriveOnAfterTwoDrivesInOne":            testDriveOnAfterTwoDrivesInOne,
	"DriveEndsInABusyProcess":               testDriveEndsInABusyProcess,
	"DriveOnAfterHalvesOfAChild":            testDriveOnAfterHalvesOfAChild,
	"DriveOnAfterHalvesOfAChildParentFirst": testDriveOnAfterHalvesOfAChildParentFirst,
	"DriveLeaseIsRenewedBeforeStart":        testDriveLeaseIsRenewedBeforeStart,
	"DriveLeaseIsRenewed":                   testDriveLeaseIsRenewed,
	"DriveOnAfterALeaseNotDriven":           testDriveOnAfterALeaseNotDriven,
	"DriveOnExternalChildAfterALostClaim":   testDriveOnExternalChildAfterALostClaim,
	"DriveOnExternalChild":                  testDriveOnExternalChild,
	"DriveOnExternalChildAfterAStop":        testDriveOnExternalChildAfterAStop,
	"DriveOnExternalChildAfterAnError":      testDriveOnExternalChildAfterAnError,
	"ExpiredExternalDriveIsEnded":           testExpiredExternalDriveIsEnded,
	"DriveOnWithoutTheWorkflow":             testDriveOnWithoutTheWorkflow,
	"DriveOnAfterAFailedEnd":                testDriveOnAfterAFailedEnd,
	"ExpiredChildDriveIsEnded":              testExpiredChildDriveIsEnded,
	"StepsOfADriveWriteNoDriveLease":        testStepsOfADriveWriteNoDriveLease,
	"SettledRunLeavesTheParentsLease":       testSettledRunLeavesTheParentsLease,
}

const driveLease = time.Minute

var errLost = errors.New("the store's answer was lost")

// driveWorld is one database, the processes on it, and their clock.
type driveWorld struct {
	t    *testing.T
	open Opener
	look kairo.Store // the test's own
	skew atomic.Int64
	runs counts   // of the step's handler, and of the workflow by process
	end  []func() // before a process closes: what its steps wait for
}

func newDriveWorld(t *testing.T, open Opener) *driveWorld {
	return &driveWorld{t: t, open: open, look: open(), runs: counts{m: map[string]int{}}}
}

func (w *driveWorld) now() time.Time            { return time.Now().Add(time.Duration(w.skew.Load())) }
func (w *driveWorld) pass(d time.Duration)      { w.skew.Add(int64(d)) }
func (w *driveWorld) leases() []kairo.LeaseRow  { return w.leasesBy(1 << 60) }
func (w *driveWorld) expired() []kairo.LeaseRow { return w.leasesBy(w.now().UnixMilli()) }
func (w *driveWorld) leasesBy(at int64) (drives []kairo.LeaseRow) {
	w.t.Helper()
	ls, err := w.look.ExpiredLeases(context.Background(), at, 100)
	if err != nil {
		w.t.Fatal(err)
	}
	for _, l := range ls {
		if l.Act == 0 {
			drives = append(drives, l)
		}
	}
	return drives
}

// process is a process named owner with what def defines, on a store of its
// own that the test can hold.
func (w *driveWorld) process(owner string, def func(k *kairo.Kairo)) (*kairo.Kairo, *heldStore) {
	w.t.Helper()
	s := &heldStore{Store: w.open()}
	k, err := kairo.Open(context.Background(), kairo.Options{Store: s, Mode: kairo.Suspend, Owner: owner, Lease: driveLease, Now: w.now})
	if err != nil {
		w.t.Fatal(err)
	}
	def(k)
	if err := k.Start(context.Background()); err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(func() {
		for _, f := range w.end {
			f()
		}
		s.letAllGo()
		k.Close()
	})
	return k, s
}

func (w *driveWorld) completed(id string) bool {
	w.t.Helper()
	row, err := w.look.Get(context.Background(), id)
	if err != nil || row == nil {
		w.t.Fatalf("%s: %v %v", id, row, err)
	}
	return row.Status == "completed"
}

// goesOn: workflow id completes with no tick and no Run.
func (w *driveWorld) goesOn(id string) {
	w.t.Helper()
	waitUntilOr(w.t, func() bool { return w.completed(id) }, func() string { return fmt.Sprintf("%s was not driven on: %+v", id, w.leases()) })
}

// tickedOn: workflow id completes by what ticks of k find, a lease period
// having passed.
func (w *driveWorld) tickedOn(k *kairo.Kairo, id string) {
	w.t.Helper()
	w.pass(2 * driveLease)
	for range 4 {
		if _, _, err := k.Tick(context.Background()); err != nil {
			w.t.Fatal(err)
		}
		if w.completed(id) {
			return
		}
	}
	w.t.Fatalf("no tick drives %s on: %+v", id, w.leases())
}

// heldStore holds the first operation a hold matches, once it is done, and
// fails all from then on if it died.
type heldStore struct {
	kairo.Store
	mu      sync.Mutex
	holds   []*storeHold // not hit yet
	all     []*storeHold
	dead    atomic.Bool
	failEnd atomic.Int32 // EndDrive fails this many times
	ends    atomic.Int32
	// loseClaim: the next claim made is answered with an error.
	loseClaim atomic.Bool
	// parents counts the drive leases a run that settled left its parent.
	parents atomic.Int32
}

type storeHold struct {
	match func(op string, row *kairo.RunRow) bool
	die   bool
	lose  bool // the operation is done, and its answer lost
	held  chan struct{}
	letGo chan struct{}
	once  sync.Once
}

func (h *storeHold) release() { h.once.Do(func() { close(h.letGo) }) }

// hold holds the first op ("get" or "commit" of a run, as read or written)
// that match says.
func (s *heldStore) hold(match func(op string, row *kairo.RunRow) bool) *storeHold {
	h := &storeHold{match: match, held: make(chan struct{}), letGo: make(chan struct{})}
	s.mu.Lock()
	s.holds, s.all = append(s.holds, h), append(s.all, h)
	s.mu.Unlock()
	return h
}

// dieAt is hold, the process dying there.
func (s *heldStore) dieAt(match func(op string, row *kairo.RunRow) bool) *storeHold {
	h := s.hold(match)
	h.die = true
	return h
}

// loseAt has the first op that match says fail once it is done.
func (s *heldStore) loseAt(match func(op string, row *kairo.RunRow) bool) {
	h := s.hold(match)
	h.lose = true
	h.release()
}

func (s *heldStore) letAllGo() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range s.all {
		h.release()
	}
	s.holds = nil
}

func (s *heldStore) at(op string, row *kairo.RunRow) error {
	if row == nil {
		return s.err()
	}
	s.mu.Lock()
	var hit *storeHold
	for i, h := range s.holds {
		if h.match(op, row) {
			hit, s.holds = h, slices.Delete(s.holds, i, i+1)
			break
		}
	}
	s.mu.Unlock()
	if hit != nil {
		if hit.die {
			s.dead.Store(true)
		}
		close(hit.held)
		<-hit.letGo
		if hit.lose {
			return errLost
		}
	}
	return s.err()
}

func (s *heldStore) err() error {
	if s.dead.Load() {
		return errDead
	}
	return nil
}

func (s *heldStore) Get(ctx context.Context, id string) (*kairo.RunRow, error) {
	if err := s.err(); err != nil {
		return nil, err
	}
	row, err := s.Store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return row, s.at("get", row)
}

func (s *heldStore) WithRun(ctx context.Context, id string, fn func(*kairo.RunRow) (*kairo.Changes, error)) error {
	if err := s.err(); err != nil {
		return err
	}
	var wrote *kairo.Changes
	if err := s.Store.WithRun(ctx, id, func(row *kairo.RunRow) (*kairo.Changes, error) {
		ch, err := fn(row)
		wrote = ch
		return ch, err
	}); err != nil {
		return err
	}
	if wrote == nil {
		return s.err()
	}
	for _, l := range wrote.SetLeases {
		if l.Act == 0 && l.Run != id && !wrote.Read {
			s.parents.Add(1)
		}
	}
	return s.at("commit", wrote.Row)
}

func (s *heldStore) ClaimDrive(ctx context.Context, l kairo.LeaseRow, now int64) (bool, error) {
	if err := s.err(); err != nil {
		return false, err
	}
	ok, err := s.Store.ClaimDrive(ctx, l, now)
	if err == nil && ok && s.loseClaim.CompareAndSwap(true, false) {
		return false, errLost
	}
	return ok, err
}

func (s *heldStore) EndDrive(ctx context.Context, l kairo.LeaseRow, now int64, resume bool) error {
	if err := s.err(); err != nil {
		return err
	}
	s.ends.Add(1)
	if s.failEnd.Add(-1) >= 0 {
		return errors.New("the store failed")
	}
	return s.Store.EndDrive(ctx, l, now, resume)
}

func (s *heldStore) HandOver(ctx context.Context, l kairo.LeaseRow) error {
	if err := s.err(); err != nil {
		return err
	}
	return s.Store.HandOver(ctx, l)
}

func (s *heldStore) RenewLeases(ctx context.Context, owner string, until int64, drives []string) error {
	if err := s.err(); err != nil {
		return err
	}
	return s.Store.RenewLeases(ctx, owner, until, drives)
}

func settledRow(r *kairo.RunRow) bool { return r.Status != "running" }

// callOf matches op on the run of a call or child workflow named name.
func callOf(name, op string, settled bool) func(string, *kairo.RunRow) bool {
	return func(o string, r *kairo.RunRow) bool {
		return o == op && r.Parent != "" && (strings.Contains(r.Plan, name) || r.Workflow == name) && settledRow(r) == settled
	}
}

// run starts workflow name as id in the background; the channel gives what
// Run returned.
func (w *driveWorld) run(k *kairo.Kairo, name, id string) chan error {
	res := make(chan error, 1)
	go func() {
		_, err := kairo.Run[string](context.Background(), k, name, nil, kairo.WithID(id))
		res <- err
	}()
	return res
}

func suspends(t *testing.T, res chan error) {
	t.Helper()
	select {
	case err := <-res:
		if !errors.Is(err, kairo.ErrSuspended) {
			t.Fatalf("want suspended: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the drive did not end")
	}
}

func waits(name string) func(*kairo.Kairo) {
	return func(k *kairo.Kairo) {
		kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) { return kairo.WaitFor[string](c, name) })
	}
}

// The signal settles the wait after the replay of the application's own Run
// read it: the request to drive on comes during that drive.
func testDriveOnAfterASignal(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	k, s := w.process("p", waits("go"))
	read := s.hold(callOf("go", "get", false))
	res := w.run(k, "w", "w1")
	reaches(t, "the replay's read", read.held)
	if err := k.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	read.release()
	suspends(t, res)
	w.goesOn("w1")
}

func testDriveOnAfterATimer(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	k, s := w.process("p", func(k *kairo.Kairo) {
		kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) { return "slept", c.Sleep(time.Hour) })
	})
	read := s.hold(func(op string, r *kairo.RunRow) bool { return op == "get" && r.Parent == "w1" && !settledRow(r) })
	res := w.run(k, "w", "w1")
	reaches(t, "the replay's read", read.held)
	w.pass(2 * time.Hour)
	if _, _, err := k.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	read.release()
	suspends(t, res)
	w.goesOn("w1")
}

// The process stops once the signal's transaction committed, and the drive
// has ended: nothing in it drives on.
func testDriveOnAfterAStop(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	k, s := w.process("p", waits("go"))
	read := s.hold(callOf("go", "get", false))
	signalled := s.hold(callOf("go", "commit", true))
	res := w.run(k, "w", "w1")
	reaches(t, "the replay's read", read.held)
	go func() { _ = k.Signal(context.Background(), "w1", "go", "s") }()
	reaches(t, "the signal's commit", signalled.held)
	read.release()
	suspends(t, res)
	s.dead.Store(true)
	next, _ := w.process("q", waits("go"))
	w.tickedOn(next, "w1")
}

// The child workflow, driven on its own, finishes; the process stops.
func testDriveOnAfterAChildAndAStop(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def := func(k *kairo.Kairo) {
		kairo.Workflow(k, "kid", func(c *kairo.Context, _ any) (string, error) { return kairo.WaitFor[string](c, "go") })
		kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) { return kairo.Child[string](c, "kid", nil) })
	}
	k, s := w.process("p", def)
	suspends(t, w.run(k, "w", "w1"))
	kids, err := k.Children(context.Background(), "w1")
	if err != nil || len(kids) != 1 {
		t.Fatalf("children: %v %v", kids, err)
	}
	died := s.dieAt(callOf("kid", "commit", true))
	go func() { _ = k.Signal(context.Background(), kids[0].RunID, "go", "s") }()
	reaches(t, "the child's end", died.held)
	next, _ := w.process("q", def)
	w.tickedOn(next, "w1")
}

// A step's second attempt settles it after the replay read it between the
// two: that replay does not read the outcome.
func testDriveOnAfterARetry(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def := func(k *kairo.Kairo) {
		kairo.Action(k, "step", kairo.Unprotected, func(*kairo.TaskContext, any) (string, error) {
			w.runs.add("step")
			if w.runs.get("step") == 1 {
				return "", kairo.Retryable(errors.New("again"))
			}
			return "done", nil
		}, kairo.MaxAttempts(3), kairo.Backoff(driveLease/2))
		kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) { return kairo.Call[string](c, "step", nil) })
	}
	k, s := w.process("p", def)
	read := s.hold(callOf("step", "get", false))
	res := w.run(k, "w", "w1")
	reaches(t, "the replay's read", read.held)
	// Past the backoff, within the drive's lease. The timer that p set for the
	// backoff itself comes later than the test waits.
	w.pass(driveLease * 3 / 4)
	if _, _, err := k.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return w.runs.get("step") == 2 })
	waitUntil(t, func() bool {
		calls, err := k.Children(context.Background(), "w1")
		return err == nil && len(calls) == 1 && calls[0].Status == "completed"
	})
	read.release()
	suspends(t, res)
	w.goesOn("w1")
	if n := w.runs.get("step"); n != 2 {
		t.Fatalf("the step ran %d times", n)
	}
}

// waitAndStep defines w: at once a wait for "go", and a step that runs until
// let go, begun once the replay has read the wait. within: the two are of a
// child workflow.
func (w *driveWorld) waitAndStep(within bool) (def func(owner string) func(*kairo.Kairo), stepLetGo func(), running chan struct{}) {
	running, letGo := make(chan struct{}), make(chan struct{})
	var once, began sync.Once
	var first atomic.Bool
	first.Store(true)
	stepLetGo = func() { once.Do(func() { close(letGo) }) }
	w.end = append(w.end, stepLetGo)
	return func(owner string) func(*kairo.Kairo) {
		return func(k *kairo.Kairo) {
			kairo.Action(k, "step", kairo.Real, func(*kairo.TaskContext, any) (string, error) {
				w.runs.add("step")
				began.Do(func() { close(running) })
				<-letGo
				return "stepped", nil
			})
			both := func(c *kairo.Context, _ any) (string, error) {
				w.runs.add("w at " + owner)
				mine, waited := first.Swap(false), make(chan struct{})
				err := kairo.Parallel(c, func(c *kairo.Context) error {
					defer close(waited)
					_, err := kairo.WaitFor[string](c, "go")
					return err
				}, func(c *kairo.Context) error {
					if mine {
						<-waited
					}
					_, err := kairo.Call[string](c, "step", nil)
					return err
				})
				return "both", err
			}
			if !within {
				kairo.Workflow(k, "w", both)
				return
			}
			kairo.Workflow(k, "both", both)
			kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) { return kairo.Child[string](c, "both", nil) })
		}
	}, stepLetGo, running
}

// A signal comes to another process while this one drives the workflow, its
// replay past the wait: that process does not take the lease, nor drive.
func testDriveOnAcrossProcesses(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, stepLetGo, running := w.waitAndStep(false)
	p, _ := w.process("p", def("p"))
	q, _ := w.process("q", def("q"))
	res := w.run(p, "w", "w1")
	reaches(t, "the step", running)
	before := w.leases()
	if err := q.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	after := w.leases()
	if len(before) != 1 || len(after) != 1 || after[0].Owner != "p" || after[0].Until != before[0].Until || after[0].Attempt == before[0].Attempt {
		t.Fatalf("the drive lease, before and after the signal: %+v, %+v", before, after)
	}
	if n := w.runs.get("w at q"); n != 0 {
		t.Fatalf("q drove the workflow p drives, %d times", n)
	}
	stepLetGo()
	suspends(t, res)
	w.waitForEnd("p")
	w.tickedOn(q, "w1")
	if n := w.runs.get("step"); n != 1 {
		t.Fatalf("the step ran %d times", n)
	}
}

// waitForEnd returns once no drive of process owner holds a lease.
func (w *driveWorld) waitForEnd(owner string) {
	w.t.Helper()
	waitUntilOr(w.t, func() bool {
		for _, l := range w.leases() {
			if l.Owner == owner {
				return false
			}
		}
		return true
	}, func() string { return fmt.Sprintf("%s still drives: %+v", owner, w.leases()) })
}

// The same, the wait and the step being a child workflow's, replayed within
// the drive of its parent. The process the signal came to drives the child
// alone, and reads the step unfinished: each replay misses one of the two.
func testDriveOnAcrossProcessesInAChild(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, stepLetGo, running := w.waitAndStep(true)
	p, _ := w.process("p", def("p"))
	q, _ := w.process("q", def("q"))
	res := w.run(p, "w", "w1")
	reaches(t, "the step", running)
	kids, err := p.Children(context.Background(), "w1")
	if err != nil || len(kids) != 1 {
		t.Fatalf("children: %v %v", kids, err)
	}
	if err := q.Signal(context.Background(), kids[0].RunID, "go", "s"); err != nil {
		t.Fatal(err)
	}
	stepLetGo()
	suspends(t, res)
	w.waitForEnd("p")
	w.tickedOn(q, "w1")
	if n := w.runs.get("step"); n != 1 {
		t.Fatalf("the step ran %d times", n)
	}
}

// The process that runs the step lost its drive lease, and knows nothing of
// it: the one that took it over read the step unfinished, and suspended.
func testDriveOnAfterALostLease(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, stepLetGo, running := w.waitAndStep(false)
	p, ps := w.process("p", def("p"))
	q, _ := w.process("q", def("q"))
	w.run(p, "w", "w1")
	reaches(t, "the step", running)
	if err := q.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	// Only the drive lease is over: the step's was written later, and is
	// renewed apart.
	l := w.leases()[0]
	l.Until = w.now().UnixMilli() - 1
	if err := w.look.HandOver(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	if _, _, err := q.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n, ls := w.runs.get("w at q"), w.leases(); n == 0 || len(ls) != 0 {
		t.Fatalf("q took the drive over %d times, and left %+v", n, ls)
	}
	// p dies as its step has settled: nothing in it drives on.
	died := ps.dieAt(callOf("step", "commit", true))
	stepLetGo()
	reaches(t, "the step's outcome", died.held)
	w.tickedOn(q, "w1")
	if n := w.runs.get("step"); n != 1 {
		t.Fatalf("the step ran %d times", n)
	}
}

// A child workflow started from outside is not driven for a lease that only
// expired (ADR 0065), but for a run that settled during its drive it is.
func testDriveOnExternalChild(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, stepLetGo, running := w.waitAndStep(false)
	defs := func(owner string) func(*kairo.Kairo) {
		return func(k *kairo.Kairo) {
			def(owner)(k)
			kairo.Workflow(k, "root", func(c *kairo.Context, _ any) (string, error) { return kairo.WaitFor[string](c, "end") })
		}
	}
	p, _ := w.process("p", defs("p"))
	q, _ := w.process("q", defs("q"))
	suspends(t, w.run(p, "root", "root1"))
	res := make(chan error, 1)
	go func() {
		_, err := kairo.Run[string](context.Background(), p, "w", nil, kairo.WithID("w1"), kairo.Parent("root1"))
		res <- err
	}()
	reaches(t, "the step", running)
	if err := q.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	stepLetGo()
	suspends(t, res)
	w.waitForEnd("p")
	w.tickedOn(q, "w1")
}

// The process the signal came to cannot drive the workflow: it keeps no
// lease that others would wait for.
func testDriveOnWithoutTheWorkflow(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	p, _ := w.process("p", waits("go"))
	suspends(t, w.run(p, "w", "w1"))
	other, _ := w.process("other", func(k *kairo.Kairo) {
		kairo.Workflow(k, "x", func(*kairo.Context, any) (string, error) { return "", nil })
	})
	if err := other.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	w.tickedOnBeside("other", p, "w1")
}

// A drive lease the store did not end is ended later: until it expired, no
// other process would drive the workflow on.
func testDriveOnAfterAFailedEnd(t *testing.T, open Opener) {
	s := &heldStore{Store: open()}
	k, err := kairo.Open(context.Background(), kairo.Options{Store: s, Mode: kairo.Suspend, Owner: "p", Lease: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	waits("go")(k)
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	w := newDriveWorld(t, open)
	s.failEnd.Store(1)
	suspends(t, w.run(k, "w", "w1"))
	waitUntilOr(t, func() bool { return len(w.leases()) == 0 }, func() string { return fmt.Sprintf("left: %+v", w.leases()) })
	// More than twice if the lease, a short one, expired and a sweep took it up.
	if n := s.ends.Load(); n < 2 {
		t.Fatalf("the drive was ended %d times", n)
	}
}

// tickedOnBeside is tickedOn, while process owner lives, drives other
// workflows, and renews its leases.
func (w *driveWorld) tickedOnBeside(owner string, k *kairo.Kairo, id string) {
	w.t.Helper()
	if err := w.look.RenewLeases(context.Background(), owner, w.now().Add(100*driveLease).UnixMilli(), []string{"another"}); err != nil {
		w.t.Fatal(err)
	}
	w.tickedOn(k, id)
}

// A workflow that waits is suspended whatever else its process runs, and holds
// no lease that would keep another process from driving it on.
func testDriveEndsInABusyProcess(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	running, letGo := make(chan struct{}), make(chan struct{})
	stepLetGo := sync.OnceFunc(func() { close(letGo) })
	w.end = append(w.end, stepLetGo)
	p, _ := w.process("p", func(k *kairo.Kairo) {
		waits("go")(k)
		kairo.Action(k, "long", kairo.Real, func(*kairo.TaskContext, any) (string, error) {
			close(running)
			<-letGo
			return "", nil
		})
		kairo.Workflow(k, "busy", func(c *kairo.Context, _ any) (string, error) { return kairo.Call[string](c, "long", nil) })
	})
	q, _ := w.process("q", waits("go"))
	busy := w.run(p, "busy", "b1")
	reaches(t, "the step of the other workflow", running)
	suspends(t, w.run(p, "w", "w1"))
	if err := q.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	w.goesOn("w1")
	stepLetGo()
	if err := <-busy; err != nil {
		t.Fatal(err)
	}
}

// Two processes replay one child workflow, each under a lease of its own: q
// drives the child, which got a signal, and p its parent, run again. Each runs
// one of its two steps, and reads the other's while it runs. No replay reads
// both, and no process stops. The child's drive ends before the step of the
// parent's settles: only what its own step left tells the parent's.
func testDriveOnAfterHalvesOfAChild(t *testing.T, open Opener) {
	driveOnAfterHalvesOfAChild(t, open, false)
}

// The same, the parent's drive ending first.
func testDriveOnAfterHalvesOfAChildParentFirst(t *testing.T, open Opener) {
	driveOnAfterHalvesOfAChild(t, open, true)
}

func driveOnAfterHalvesOfAChild(t *testing.T, open Opener, parentFirst bool) {
	w := newDriveWorld(t, open)
	type gate struct {
		once sync.Once
		c    chan struct{}
	}
	gates := map[string]*gate{}
	for _, g := range []string{"x", "y", "p left x", "q left y", "end x", "end y"} {
		gates[g] = &gate{c: make(chan struct{})}
	}
	pass := func(g string) { gates[g].once.Do(func() { close(gates[g].c) }) }
	w.end = append(w.end, func() {
		for g := range gates {
			pass(g)
		}
	})
	def := func(owner string) func(*kairo.Kairo) {
		return func(k *kairo.Kairo) {
			for _, step := range []string{"x", "y"} {
				kairo.Action(k, step, kairo.Real, func(*kairo.TaskContext, any) (string, error) {
					w.runs.add(step)
					pass(step)
					<-gates["end "+step].c
					return "", nil
				})
			}
			// The step of the other process is reached once it runs there.
			step := func(name, by string) func(*kairo.Context) error {
				return func(c *kairo.Context) error {
					if owner != by {
						<-gates[name].c
					}
					_, err := kairo.Call[string](c, name, nil)
					if owner != by {
						pass(owner + " left " + name)
					}
					return err
				}
			}
			kairo.Workflow(k, "kid", func(c *kairo.Context, _ any) (string, error) {
				if _, err := kairo.WaitFor[string](c, "begin"); err != nil {
					return "", err
				}
				return "", kairo.Parallel(c, step("x", "q"), step("y", "p"))
			})
			kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) { return kairo.Child[string](c, "kid", nil) })
		}
	}
	p, _ := w.process("p", def("p"))
	q, _ := w.process("q", def("q"))
	suspends(t, w.run(p, "w", "w1"))
	kids, err := p.Children(context.Background(), "w1")
	if err != nil || len(kids) != 1 {
		t.Fatalf("children: %v %v", kids, err)
	}
	sent := make(chan error, 1)
	go func() { sent <- q.Signal(context.Background(), kids[0].RunID, "begin", "s") }() // returns once q drove the child
	reaches(t, "the step q runs", gates["x"].c)
	res := w.run(p, "w", "w1")
	reaches(t, "p's read of q's step", gates["p left x"].c)
	reaches(t, "q's read of p's step", gates["q left y"].c)
	parentEnds := func() {
		pass("end y")
		suspends(t, res)
	}
	if parentFirst {
		parentEnds()
	}
	pass("end x")
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	w.waitForEnd("q")
	if !parentFirst {
		parentEnds()
	}
	w.tickedOn(p, "w1")
	if x, y := w.runs.get("x"), w.runs.get("y"); x != 1 || y != 1 {
		t.Fatalf("the steps ran %d and %d times", x, y)
	}
}

// A process that runs a workflow before Start renews its lease all the same.
func testDriveLeaseIsRenewedBeforeStart(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	k, err := kairo.Open(context.Background(), kairo.Options{Store: open(), Mode: kairo.Suspend, Owner: "p", Lease: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	running, letGo := make(chan struct{}), make(chan struct{})
	end := sync.OnceFunc(func() { close(letGo) })
	defer end()
	kairo.Workflow(k, "w", func(*kairo.Context, any) (string, error) {
		close(running)
		<-letGo
		return "", nil
	})
	res := w.run(k, "w", "w1")
	reaches(t, "the workflow", running)
	first := w.leases()
	waitUntil(t, func() bool {
		ls := w.leases()
		return len(first) == 1 && len(ls) == 1 && ls[0].Until > first[0].Until
	})
	end()
	if err := <-res; err != nil {
		t.Fatal(err)
	}
}

// The lease of a workflow is renewed as long as it is driven.
func testDriveLeaseIsRenewed(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, stepLetGo, running := w.waitAndStep(false)
	k, err := kairo.Open(context.Background(), kairo.Options{Store: open(), Mode: kairo.Suspend, Owner: "p", Lease: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	defer stepLetGo()
	def("p")(k)
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	w.run(k, "w", "w1")
	reaches(t, "the step", running)
	first := w.leases()
	waitUntil(t, func() bool {
		ls := w.leases()
		return len(first) == 1 && len(ls) == 1 && ls[0].Until > first[0].Until
	})
}

// A process holds the drive lease of a workflow it does not drive (another of
// its name died with it, say) and is busy with another: it does not renew it.
func testDriveOnAfterALeaseNotDriven(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	letGo, running := make(chan struct{}), make(chan struct{})
	process := func(owner string, def func(*kairo.Kairo)) *kairo.Kairo {
		k, err := kairo.Open(context.Background(), kairo.Options{Store: open(), Mode: kairo.Suspend, Owner: owner, Lease: 300 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		def(k)
		if err := k.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		return k
	}
	p := process("p", func(k *kairo.Kairo) {
		kairo.Action(k, "long", kairo.Real, func(*kairo.TaskContext, any) (string, error) {
			close(running)
			<-letGo
			return "", nil
		})
		kairo.Workflow(k, "busy", func(c *kairo.Context, _ any) (string, error) { return kairo.Call[string](c, "long", nil) })
	})
	defer p.Close()
	defer close(letGo)
	q := process("q", waits("go"))
	defer q.Close()
	suspends(t, w.run(q, "w", "w1"))
	w.run(p, "busy", "b1")
	reaches(t, "the step of the other workflow", running)
	row, err := w.look.Get(context.Background(), "w1")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	if ok, err := w.look.ClaimDrive(context.Background(), kairo.LeaseRow{Run: "w1", Attempt: 7, Owner: "p", Until: now + 300, Generation: row.Generation}, now); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := q.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	waitUntilOr(t, func() bool {
		if _, _, err := q.Tick(context.Background()); err != nil {
			t.Fatal(err)
		}
		return w.completed("w1")
	}, func() string { return fmt.Sprintf("w1 was not driven on: %+v", w.leases()) })
}

// The signal is committed, but the process it came to does not hear so. It
// lives, and does not drive the workflow on.
func testDriveOnAfterALostCommit(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	p, ps := w.process("p", waits("go"))
	q, _ := w.process("q", waits("go"))
	suspends(t, w.run(p, "w", "w1"))
	ps.loseAt(callOf("go", "commit", true))
	if err := p.Signal(context.Background(), "w1", "go", "s"); !errors.Is(err, errLost) {
		t.Fatalf("the signal: %v", err)
	}
	w.tickedOnBeside("p", q, "w1")
}

// A process claims the workflow without hearing so: it does not drive it, nor
// keep it from the others.
func testDriveOnAfterALostClaim(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	p, ps := w.process("p", waits("go"))
	q, _ := w.process("q", waits("go"))
	suspends(t, w.run(p, "w", "w1"))
	ps.loseClaim.Store(true)
	if err := <-w.run(p, "w", "w1"); err == nil || ps.loseClaim.Load() {
		t.Fatalf("run again: %v", err)
	}
	if err := q.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	w.tickedOnBeside("p", q, "w1")
}

// The same of the start itself, which leases the workflow to its process.
func testDriveOnAfterALostStart(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def := func(k *kairo.Kairo) {
		kairo.Workflow(k, "w", func(*kairo.Context, any) (string, error) { return "done", nil })
	}
	p, ps := w.process("p", def)
	q, _ := w.process("q", def)
	for _, lost := range []string{"commit", "get"} { // and what it looks up then
		ps.loseAt(func(op string, r *kairo.RunRow) bool { return op == lost && r.ID == "w1" })
	}
	if err := <-w.run(p, "w", "w1"); !errors.Is(err, errLost) {
		t.Fatalf("the start: %v", err)
	}
	w.tickedOnBeside("p", q, "w1")
}

// asks defines w: it waits for "approved", and beside that, once that branch
// is suspended, runs step, then asks for the approval.
func (w *driveWorld) asks() (def func(*kairo.Kairo), stepLetGo func(), running chan struct{}) {
	running, letGo := make(chan struct{}), make(chan struct{})
	stepLetGo = sync.OnceFunc(func() { close(letGo) })
	began := sync.OnceFunc(func() { close(running) })
	w.end = append(w.end, stepLetGo)
	return func(k *kairo.Kairo) {
		kairo.Action(k, "step", kairo.Real, func(*kairo.TaskContext, any) (string, error) {
			w.runs.add("step")
			began()
			<-letGo
			return "stepped", nil
		})
		kairo.Action(k, "ask", kairo.Real, func(*kairo.TaskContext, any) (string, error) {
			w.runs.add("ask")
			return "asked", nil
		})
		kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) {
			waited := make(chan struct{})
			return "done", kairo.Parallel(c, func(c *kairo.Context) error {
				defer close(waited)
				_, err := kairo.WaitFor[string](c, "approved")
				return err
			}, func(c *kairo.Context) error {
				<-waited
				if _, err := kairo.Call[string](c, "step", nil); err != nil {
					return err
				}
				_, err := kairo.Call[string](c, "ask", nil)
				return err
			})
		})
	}, stepLetGo, running
}

// asked: the approval is asked for, once, by what ticks of k find.
func (w *driveWorld) asked(k *kairo.Kairo) {
	w.t.Helper()
	w.pass(2 * driveLease)
	for range 4 {
		if _, _, err := k.Tick(context.Background()); err != nil {
			w.t.Fatal(err)
		}
	}
	if step, ask := w.runs.get("step"), w.runs.get("ask"); step != 1 || ask != 1 {
		w.t.Fatalf("the step ran %d times, and the approval was asked for %d times: %+v", step, ask, w.leases())
	}
}

// The process drains as the step runs: the branch beside the wait stops
// there, and the function answers that it waits.
func testDriveOnAfterADrain(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, stepLetGo, running := w.asks()
	p, ps := w.process("p", def)
	res := w.run(p, "w", "w1")
	reaches(t, "the step", running)
	settled := ps.hold(callOf("step", "commit", true))
	stepLetGo()
	reaches(t, "the step's outcome", settled.held)
	begun, cancel := context.WithCancel(context.Background())
	cancel()
	_ = p.Drain(begun) // draining, once it returns
	settled.release()
	if err := p.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-res
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	q, _ := w.process("q", def)
	w.asked(q)
}

// Who ran the workflow leaves as the step ends. The process goes on, and so
// does the workflow, with no tick.
func testDriveOnAfterACallerLeft(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, stepLetGo, running := w.asks()
	p, ps := w.process("p", def)
	ctx, leave := context.WithCancel(context.Background())
	res := make(chan error, 1)
	go func() {
		_, err := kairo.Run[string](ctx, p, "w", nil, kairo.WithID("w1"))
		res <- err
	}()
	reaches(t, "the step", running)
	settled := ps.hold(callOf("step", "commit", true))
	stepLetGo()
	reaches(t, "the step's outcome", settled.held)
	leave()
	settled.release()
	<-res
	waitUntilOr(t, func() bool { return w.runs.get("ask") == 1 }, func() string { return fmt.Sprintf("not asked: %+v", w.leases()) })
	if n := w.runs.get("step"); n != 1 {
		t.Fatalf("the step ran %d times", n)
	}
}

// The step's outcome, left for the replay to read, is not read.
func testDriveOnAfterAFailedRead(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, stepLetGo, running := w.asks()
	p, ps := w.process("p", def)
	res := w.run(p, "w", "w1")
	reaches(t, "the step", running)
	ps.loseAt(callOf("step", "get", true))
	stepLetGo()
	suspends(t, res)
	w.asked(p)
}

// Two drives of one run at once in one process, the lease the later one's.
// Each reads one of two steps between its attempts, and the outcome of the
// other: none reads both.
func testDriveOnAfterTwoDrivesInOne(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	letGo, others := make(chan struct{}), [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	stepsLetGo := sync.OnceFunc(func() { close(letGo) })
	w.end = append(w.end, stepsLetGo)
	var drives atomic.Int32
	p, ps := w.process("p", func(k *kairo.Kairo) {
		for _, name := range []string{"x", "y"} {
			kairo.Action(k, name, kairo.Unprotected, func(*kairo.TaskContext, any) (string, error) {
				w.runs.add(name)
				if w.runs.get(name) == 1 {
					return "", kairo.Retryable(errors.New("again"))
				}
				<-letGo
				return "done", nil
			}, kairo.MaxAttempts(3), kairo.Backoff(driveLease/2))
		}
		kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) {
			n := int(drives.Add(1)) - 1
			call := func(i int, name string) func(*kairo.Context) error {
				return func(c *kairo.Context) error {
					if n < 2 && n != i {
						<-others[n]
					}
					_, err := kairo.Call[string](c, name, nil)
					return err
				}
			}
			return "done", kairo.Parallel(c, call(0, "x"), call(1, "y"))
		})
	})
	var res [2]chan error
	var missed, reads [2]*storeHold
	for i, name := range []string{"x", "y"} {
		missed[i] = ps.hold(callOf(name, "get", false))
		res[i] = w.run(p, "w", "w1")
		reaches(t, "the read of "+name, missed[i].held)
	}
	w.pass(driveLease * 3 / 4) // past the backoffs, within the lease
	ticked := make(chan error, 1)
	go func() { _, _, err := p.Tick(context.Background()); ticked <- err }() // it waits for the steps
	waitUntil(t, func() bool { return w.runs.get("x") == 2 && w.runs.get("y") == 2 })
	for i, name := range []string{"y", "x"} {
		reads[i] = ps.hold(callOf(name, "get", false))
		close(others[i])
		reaches(t, "the find of "+name, reads[i].held)
		reads[i].release()
	}
	stepsLetGo()
	waitUntil(t, func() bool {
		calls, err := p.Children(context.Background(), "w1")
		return err == nil && len(calls) == 2 && calls[0].Status == "completed" && calls[1].Status == "completed"
	})
	for _, i := range []int{1, 0} { // the later one first: the lease is its
		missed[i].release()
		suspends(t, res[i])
	}
	if err := <-ticked; err != nil {
		t.Fatal(err)
	}
	w.tickedOn(p, "w1")
	if x, y := w.runs.get("x"), w.runs.get("y"); x != 2 || y != 2 {
		t.Fatalf("the steps ran %d and %d times", x, y)
	}
}

// external runs w, that waits for "go", as w1 under a workflow that does not
// call it (ADR 0065).
func (w *driveWorld) external() (def func(*kairo.Kairo), run func(*kairo.Kairo)) {
	return func(k *kairo.Kairo) {
			waits("go")(k)
			kairo.Workflow(k, "root", func(c *kairo.Context, _ any) (string, error) {
				w.runs.add("root")
				return kairo.WaitFor[string](c, "end")
			})
		}, func(k *kairo.Kairo) {
			w.t.Helper()
			suspends(w.t, w.run(k, "root", "root1"))
			if _, err := kairo.Run[string](context.Background(), k, "w", nil, kairo.WithID("w1"), kairo.Parent("root1")); !errors.Is(err, kairo.ErrSuspended) {
				w.t.Fatal(err)
			}
		}
}

// The process stops as it has the signal of a child started from outside,
// which nobody drives then: a tick drives it on.
func testDriveOnExternalChildAfterAStop(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, run := w.external()
	p, ps := w.process("p", def)
	q, _ := w.process("q", def)
	run(p)
	died := ps.dieAt(callOf("go", "commit", true))
	go func() { _ = p.Signal(context.Background(), "w1", "go", "s") }()
	reaches(t, "the signal's commit", died.held)
	w.tickedOn(q, "w1")
}

// The store fails as such a child is driven on: it is driven again, by this
// process.
func testDriveOnExternalChildAfterAnError(t *testing.T, open Opener) {
	driveOnExternalChildAfter(t, open, func(s *heldStore) { s.loseAt(callOf("go", "get", true)) })
}

// The same, the claim made without the process hearing so.
func testDriveOnExternalChildAfterALostClaim(t *testing.T, open Opener) {
	driveOnExternalChildAfter(t, open, func(s *heldStore) { s.loseClaim.Store(true) })
}

func driveOnExternalChildAfter(t *testing.T, open Opener, lose func(*heldStore)) {
	w := newDriveWorld(t, open)
	def, run := w.external()
	s := &heldStore{Store: open()}
	k, err := kairo.Open(context.Background(), kairo.Options{Store: s, Mode: kairo.Suspend, Owner: "p", Lease: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	def(k)
	if err := k.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	run(k)
	lose(s)
	if err := k.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	w.goesOn("w1")
}

// The lease of such a child that only expired is ended by the first tick, its
// parent not replayed for it.
func testExpiredExternalDriveIsEnded(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def, run := w.external()
	p, _ := w.process("p", def)
	run(p)
	row, err := w.look.Get(context.Background(), "w1")
	if err != nil {
		t.Fatal(err)
	}
	now := w.now().UnixMilli()
	if ok, err := w.look.ClaimDrive(context.Background(), kairo.LeaseRow{Run: "w1", Attempt: 7, Owner: "gone", Until: now - 1, Generation: row.Generation}, now); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, _, err := p.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ls := w.leases(); len(ls) != 0 || w.runs.get("root") != 1 {
		t.Fatalf("left %+v, the parent driven %d times", ls, w.runs.get("root"))
	}
}

// The drive lease of a child workflow whose process stopped is ended by the
// replay of its parent that reaches it: it does not call for ticks for ever.
func testExpiredChildDriveIsEnded(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	def := func(k *kairo.Kairo) {
		kairo.Workflow(k, "kid", func(c *kairo.Context, _ any) (string, error) {
			w.runs.add("kid")
			if _, err := kairo.WaitFor[string](c, "one"); err != nil {
				return "", err
			}
			return kairo.WaitFor[string](c, "two")
		})
		kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) { return kairo.Child[string](c, "kid", nil) })
	}
	k, s := w.process("p", def)
	suspends(t, w.run(k, "w", "w1"))
	kids, err := k.Children(context.Background(), "w1")
	if err != nil || len(kids) != 1 {
		t.Fatalf("children: %v %v", kids, err)
	}
	died := s.dieAt(callOf("one", "commit", true))
	go func() { _ = k.Signal(context.Background(), kids[0].RunID, "one", "s") }()
	reaches(t, "the signal's commit", died.held)
	next, _ := w.process("q", def)
	w.pass(2 * driveLease)
	for range 3 {
		if _, _, err := next.Tick(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if ls := w.leases(); len(ls) != 0 {
		t.Fatalf("left after ticks: %+v", ls)
	}
	n := w.runs.get("kid")
	if _, _, err := next.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if again := w.runs.get("kid"); again != n || n < 2 {
		t.Fatalf("the child was replayed %d times, then %d", n, again)
	}
	if err := next.Signal(context.Background(), kids[0].RunID, "two", "s"); err != nil {
		t.Fatal(err)
	}
	w.goesOn("w1")
}

// A drive reads the outcomes of the steps it runs, its child workflows' too:
// they write no drive lease, and ask for no other drive.
func testStepsOfADriveWriteNoDriveLease(t *testing.T, open Opener) {
	w := newDriveWorld(t, open)
	k, s := w.process("p", func(k *kairo.Kairo) {
		kairo.Action(k, "step", kairo.Real, func(*kairo.TaskContext, any) (string, error) { return "done", nil })
		steps := func(c *kairo.Context) error {
			if _, err := kairo.Call[string](c, "step", 1); err != nil {
				return err
			}
			return kairo.Parallel(c, func(c *kairo.Context) error {
				_, err := kairo.Call[string](c, "step", 2)
				return err
			}, func(c *kairo.Context) error {
				_, err := kairo.Call[string](c, "step", 3)
				return err
			})
		}
		kairo.Workflow(k, "kid", func(c *kairo.Context, _ any) (string, error) { return "", steps(c) })
		kairo.Workflow(k, "w", func(c *kairo.Context, _ any) (string, error) {
			w.runs.add("w")
			if err := steps(c); err != nil {
				return "", err
			}
			if _, err := kairo.Child[string](c, "kid", nil); err != nil {
				return "", err
			}
			return kairo.WaitFor[string](c, "go")
		})
	})
	suspends(t, w.run(k, "w", "w1"))
	if n, ls := s.parents.Load(), w.leases(); n != 0 || len(ls) != 0 || w.runs.get("w") != 1 {
		t.Fatalf("%d drive leases written by its calls, left %+v, driven %d times", n, ls, w.runs.get("w"))
	}
	// The signal comes after the drive: one lease, one more drive.
	if err := k.Signal(context.Background(), "w1", "go", "s"); err != nil {
		t.Fatal(err)
	}
	w.goesOn("w1")
	if n := s.parents.Load(); n != 1 || w.runs.get("w") != 2 {
		t.Fatalf("%d drive leases written, driven %d times", n, w.runs.get("w"))
	}
}

// The store's part, each rule by itself.
func testSettledRunLeavesTheParentsLease(t *testing.T, open Opener) {
	ctx := context.Background()
	s := open()
	if err := s.Init(ctx); err != nil {
		t.Fatal(err)
	}
	put := func(id, parent string, ch kairo.Changes) *kairo.Changes {
		t.Helper()
		if err := s.WithRun(ctx, id, func(*kairo.RunRow) (*kairo.Changes, error) {
			ch.Row = &kairo.RunRow{ID: id, Plan: "p", Hash: "h", State: []byte{1}, Status: "running", Parent: parent, Workflow: "w", Generation: "g"}
			ch.Generation = "g"
			return &ch, nil
		}); err != nil {
			t.Fatal(err)
		}
		return &ch
	}
	put("top", "", kairo.Changes{})
	put("mid", "top", kairo.Changes{})
	put("call", "mid", kairo.Changes{})
	lease := func(run, owner string, attempt int32, until int64) kairo.LeaseRow {
		return kairo.LeaseRow{Run: run, Attempt: attempt, Owner: owner, Until: until, Generation: "g"}
	}
	settle := func(attempt int32, until int64, readBy *kairo.LeaseRow) bool { // as a call of mid, itself a child
		t.Helper()
		return put("call", "mid", kairo.Changes{SetLeases: []kairo.LeaseRow{lease("mid", "", attempt, until)}, ReadBy: readBy, ReadNested: true}).Read
	}
	held := func(want ...kairo.LeaseRow) {
		t.Helper()
		ls, err := s.ExpiredLeases(ctx, 1<<60, 100)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]kairo.LeaseRow{}
		for _, l := range ls {
			got[l.Run] = l
		}
		if len(got) != len(want) {
			t.Fatalf("leases %+v, want %+v", ls, want)
		}
		for _, l := range want {
			if got[l.Run] != l {
				t.Fatalf("lease %+v, want %+v", got[l.Run], l)
			}
		}
	}
	claim := func(l kairo.LeaseRow, now int64, want bool) {
		t.Helper()
		if ok, err := s.ClaimDrive(ctx, l, now); err != nil || ok != want {
			t.Fatalf("claim %+v at %d: %v %v", l, now, ok, err)
		}
	}
	end := func(l kairo.LeaseRow, resume bool) {
		t.Helper()
		if err := s.EndDrive(ctx, l, 101, resume); err != nil {
			t.Fatal(err)
		}
	}
	// None there: left for whoever takes it up, now or once expired.
	settle(1, 500, nil)
	held(lease("mid", "", 0, 500))
	settle(2, 450, nil)
	held(lease("mid", "", 0, 450))
	claim(lease("mid", "p", 3, 500), 100, true)
	// Held, by whomever and expired or not, it is so still; its token tells,
	// and that of the one held above it.
	settle(4, 600, nil)
	held(lease("mid", "p", 4, 500))
	claim(lease("top", "q", 5, 50), 100, true)
	settle(6, 600, nil)
	held(lease("mid", "p", 6, 500), lease("top", "q", 6, 50))
	// Read by the replay under a lease its owner holds: that one is not
	// noted, any other held is, for the replay under it may have missed it.
	under := lease("mid", "p", 0, 0)
	if !settle(7, 600, &under) {
		t.Fatal("not read under a lease held")
	}
	held(lease("mid", "p", 6, 500), lease("top", "q", 7, 50))
	under = lease("top", "q", 0, 0)
	if !settle(8, 600, &under) {
		t.Fatal("not read under a lease held")
	}
	held(lease("mid", "p", 8, 500), lease("top", "q", 7, 50))
	under = lease("top", "p", 0, 0)
	if settle(7, 600, &under) {
		t.Fatal("read under a lease lost")
	}
	held(lease("mid", "p", 7, 500), lease("top", "q", 7, 50))
	// Ended: kept, expired and owned by none, if a run settled meanwhile.
	end(lease("mid", "p", 6, 0), false)
	held(lease("mid", "", 0, 100), lease("top", "q", 7, 50))
	end(lease("top", "p", 7, 0), false) // not its owner
	held(lease("mid", "", 0, 100), lease("top", "q", 7, 50))
	end(lease("top", "q", 7, 0), false)
	held(lease("mid", "", 0, 100))
	// Held, it is claimed by its owner only; expired, by any.
	claim(lease("mid", "r", 8, 200), 100, true)
	claim(lease("mid", "p", 8, 600), 100, false)
	claim(lease("mid", "p", 9, 600), 201, true)
	held(lease("mid", "p", 9, 600))
	end(lease("mid", "p", 9, 0), true)
	held(lease("mid", "", 9, 100))
	claim(lease("mid", "q", 10, 600), 101, true)
	end(lease("mid", "q", 10, 0), false)
	held()
	// Left to nobody, it is not put off by what settles after.
	settle(1, 500, nil)
	settle(2, 800, nil)
	held(lease("mid", "", 0, 500))
	// Renewed only for the workflows its owner drives.
	claim(lease("mid", "p", 3, 500), 100, true)
	claim(lease("top", "p", 3, 500), 100, true)
	if err := s.RenewLeases(ctx, "p", 900, []string{"mid"}); err != nil {
		t.Fatal(err)
	}
	held(lease("mid", "p", 3, 900), lease("top", "p", 3, 500))
	end(lease("mid", "p", 3, 0), false)
	end(lease("top", "p", 3, 0), false)
	// Handed to none to be driven later (ADR 0063): not before.
	claim(lease("mid", "p", 11, 600), 100, true)
	l := lease("mid", "", 11, 700)
	if err := s.HandOver(ctx, l); err != nil {
		t.Fatal(err)
	}
	claim(lease("mid", "q", 12, 900), 650, false)
	claim(lease("mid", "q", 12, 900), 701, true)
}
