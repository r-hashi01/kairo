//go:build qualification

package kairo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// The run identity model (scripts/qualification/tla/SdkRunIdentity.tla,
// ADR 0097 and 0099) on the embedded Go runtime, in wait mode, on one
// MemStore shared by two processes: A, whose current version of W is v1,
// and B, whose current version is v2 (each drives the other's runs too, its
// other version Draining). W at v1 waits for an approval when its input is
// big; at v2, or for a small input, it does not; then it calls P (a real
// action, "pay") with its input, and completes with P's result. Its input
// is a JSON number: big1 9007199254740992, big2 9007199254740993 (one call
// id, two digests), small 1.
//
// The model's operations are applied as these SDK operations:
//
//	begin g      the drive of run g (blocked at its start) goes on: to the
//	             approval wait, or to the gate before P
//	approve g    the approval signal is sent to run g
//	reach g      the drive of run g calls P (made, found and checked, or
//	             refused); a found P that is done completes W at once, else
//	             the drive waits for P, then at a gate (wait-p)
//	wait-p g     past that gate: W completes with P's result
//	complete h   the handler of P's call row h (the h-th made) returns
//	submit s     s submits W with id "w" and its request (the version's
//	             process: v1 A, v2 B). Embedded, the submission and the
//	             check of the run it finds are one transaction (ADR 0099,
//	             decision 2): it happens here, and joins, is refused, or
//	             makes the run
//	check s      what s's transaction decided is recorded (nothing runs)
//	return s     s takes its result as Run does (runResult, of the run its
//	             start made or joined): Run is start, the drive in the
//	             background, then runResult, and the model's operations
//	             may come between the two (a cancel, a remove, another
//	             run of the id). A result tells the run it is of (W's
//	             output carries its generation); ErrCancelled is run 1's
//	             (the only one cancelled); ErrResultLost is no result
//	foreign      another process makes a P call row at P's call id, under
//	             run 1, with big2 (as a replay of W with another input
//	             would: the call-id collision); its handler runs
//	corrupt k    the digest of the finished P call row in slot k is lost:
//	             the row's form is still 1, its digest NULL
//	restart      both processes close and open again (drives stop; only
//	             with no handler out: one out would be left for review, a
//	             real step's unknown outcome, not going on as the model's)
//	resume g     the drive run g's closed process left is taken up: a sweep
//	             of A, past the lease ended at its close
//	cancel       run 1 is cancelled (A.Cancel)
//	remove       its finished tree is removed (the store's RemoveFinished,
//	             past KeepFinished)
//
// The model's rules are the decided ones, and its facts are observed in the
// store and at the SDK's edges: a join or a refusal is what Submit
// returned, with the generation its transaction found; a refusal changed
// nothing if the whole store, the drives and the handlers are as before
// it; a read is the P record a reach found, taken if the drive went on
// with it, changed if its row, events, timers or leases changed; a payment
// is a handler's start, with its call row's parent generation and whether
// that run's approval wait had completed (read in the store); an outcome
// applied is a P row of the slot that changed status. After each step the
// four invariants (StartInfoKept, ResubmissionConsistent, GenerationsApart,
// ConfirmedResultReused) are checked on them, as the TLA judges its facts,
// and the SDK's state (W's row, each live run's drive) is checked to be
// the model's, so that what the model enables next is what the SDK can do.
//
// The embedded runtime is a refinement of the model, and the replay says
// where:
//
//   - A record keeps its input until its tree is removed: a restart does
//     not lose it, and a P row without digest is checked by its input.
//   - A submission and its check are one transaction: what a submitter
//     finds is what it is checked with (GenerationsApart's first fact holds
//     by construction; kairod's generation check between the two, SameGen,
//     is stage 4's). Generations still swap between the check and the
//     result (return): the result is that of the run checked, or none.
//   - LegacyStart: run 1 and P are rows of the form before the digest
//     (form 0, no digest) that keep their input; the replay checks P by it.
//     kairod's done marker without input, where the legacy exception takes
//     its result unchecked (LegacyException), is stage 4's.
//
// The traces of scripts/qualification/tlc-sdk-identity.sh: the two
// Completes are positive (a replay after a restart reuses P's result and W
// completes); each no-* is the counterexample of an implementation without
// one rule, replayed on this one, whose invariants must hold. Those whose
// counterexample leans on kairod (NoKeepDigest: a done P's input lost at a
// restart; NoSameGen*: a check between the send and the read of another
// generation; NoLegacyException: a done marker without input) replay here
// as the embedded runtime runs them, and show its invariants; the contract
// they break is kairod's, stage 4. NoKeepStart's last step (reach 1) is
// not enabled by the decided rules: the run waits for its approval.

const modelRunID = "w"

var modelInputs = map[string]string{"big1": "9007199254740992", "big2": "9007199254740993", "small": "1"}

func modelCanon(in string) string {
	if in == "small" {
		return "small"
	}
	return "big"
}

// ---- the model (SdkRunIdentity.tla, the decided rules, embedded) ----

type mReq struct{ ver, in string }

type mRun struct {
	gen         int
	status      string // none running done cancelled
	ver, in, dg string
}

type mCall struct {
	cg, pgen int
	status   string // none out done
	orig     string
	dg       string // the input it tells; "lost"; "" for a legacy row
	legacy   bool
}

type mDrive struct{ pc, ver, in string }

type mSub struct {
	st      string // ready created submitted joined rejected returned lost
	verdict string
	seen    int
	ver     string
}

type idModel struct {
	w                           mRun
	calls                       map[string]mCall
	approved                    map[int]bool
	handlers                    map[int]string // cg -> slot
	drives                      map[int]mDrive
	subs                        map[string]mSub
	foreign, corrupt, restarted bool
	startOf                     map[int]mReq
	lastGen, nextCg             int
	reused                      bool
}

func newIDModel(legacy bool) *idModel {
	m := &idModel{w: mRun{gen: 1, status: "running", ver: "v1", in: "big1", dg: "big1"},
		calls: map[string]mCall{"big": {status: "none"}, "small": {status: "none"}}, approved: map[int]bool{},
		handlers: map[int]string{}, drives: map[int]mDrive{1: {pc: "begin", ver: "v1", in: "big1"}, 2: {pc: "none"}},
		subs: map[string]mSub{"s2": {st: "ready"}, "s3": {st: "ready"}}, startOf: map[int]mReq{1: {"v1", "big1"}},
		lastGen: 1, nextCg: 1}
	if legacy {
		m.w.dg = ""
		m.calls["big"] = mCall{cg: 1, pgen: 1, status: "done", orig: "big1", legacy: true}
		m.approved[1] = true
		m.nextCg = 2
		m.drives[1] = mDrive{pc: "idle", ver: "v1", in: "big1"}
		m.restarted = true
	}
	return m
}

func (m *idModel) live(g int) bool      { return m.w.gen == g && m.w.status == "running" }
func needsApproval(ver, in string) bool { return ver == "v1" && modelCanon(in) == "big" }

// verdict of a replay of input in reaching record r: the embedded runtime
// checks a legacy row by the input it keeps.
func (r mCall) verdict(in string) string {
	switch {
	case r.dg == "lost":
		return "unverifiable"
	case r.legacy:
		if r.orig == in {
			return "match"
		}
		return "mismatch"
	case r.dg == in:
		return "match"
	}
	return "mismatch"
}

// enabled is whether op is enabled in the model (and, for restart, in the
// SDK: no handler out).
func (m *idModel) enabled(op []any) bool {
	name := op[0].(string)
	arg := func(i int) any { return op[i] }
	gen := func() int { return int(arg(1).(float64)) }
	switch name {
	case "begin":
		return m.live(gen()) && m.drives[gen()].pc == "begin"
	case "approve":
		return m.live(gen()) && m.drives[gen()].pc == "approval"
	case "reach":
		return m.live(gen()) && m.drives[gen()].pc == "at-p"
	case "wait-p":
		g := gen()
		return m.live(g) && m.drives[g].pc == "waiting-p" && m.calls[modelCanon(m.drives[g].in)].status == "done"
	case "resume":
		return m.live(gen()) && m.drives[gen()].pc == "idle"
	case "complete":
		_, ok := m.handlers[int(arg(1).(float64))]
		return ok
	case "submit":
		if m.subs[arg(1).(string)].st != "ready" {
			return false
		}
		return m.w.gen != 0 || m.lastGen < 2
	case "check":
		return m.subs[arg(1).(string)].st == "submitted"
	case "return":
		sb := m.subs[arg(1).(string)]
		return (sb.st == "created" || sb.st == "joined") &&
			(m.w.status == "done" || m.w.status == "cancelled" || m.w.gen != sb.seen)
	case "foreign":
		return !m.foreign && m.w.status == "running" && m.calls["big"].status == "none"
	case "corrupt":
		c := m.calls[arg(1).(string)]
		return !m.corrupt && c.status == "done" && !c.legacy
	case "restart":
		return !m.restarted && len(m.handlers) == 0
	case "cancel":
		return m.w.gen == 1 && m.w.status == "running"
	case "remove":
		return m.w.gen != 0 && (m.w.status == "cancelled" || m.w.status == "done")
	}
	return false
}

// ---- the SDK ----

// idStore is the shared MemStore, telling the processes of runs settled
// in one another (as pgnotify does), and the generation each transaction
// on W's row found.
type idStore struct {
	*MemStore
	mu        sync.Mutex
	listeners []func(string)
	found     []string // the generations of W's row the transactions found ("": none)
}

func (s *idStore) Listen(_ context.Context, settled func(string)) (func(), error) {
	s.mu.Lock()
	s.listeners = append(s.listeners, settled)
	i := len(s.listeners) - 1
	s.mu.Unlock()
	return func() { s.mu.Lock(); s.listeners[i] = nil; s.mu.Unlock() }, nil
}

func (s *idStore) WithRun(ctx context.Context, id string, fn func(*RunRow) (*Changes, error)) error {
	var notify bool
	err := s.MemStore.WithRun(ctx, id, func(row *RunRow) (*Changes, error) {
		if id == modelRunID {
			g := ""
			if row != nil {
				g = row.Generation
			}
			s.mu.Lock()
			s.found = append(s.found, g)
			s.mu.Unlock()
		}
		ch, err := fn(row)
		notify = err == nil && ch != nil && ch.Notify
		return ch, err
	})
	if err == nil && notify {
		s.mu.Lock()
		ls := slices.Clone(s.listeners)
		s.mu.Unlock()
		for _, l := range ls {
			if l != nil {
				go l(id)
			}
		}
	}
	return err
}

func (s *idStore) foundSince(n int) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.found[n:])
}

func (s *idStore) nFound() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.found)
}

// idDrive is one drive of W: the function, from its start.
type idDrive struct {
	k           *Kairo
	gen         string
	version, in string
	state       string // begin approval at-p calling after-p done refused gone
	callErr     error
	gates       map[string]chan struct{}
}

type idPay struct {
	row, wgen, in, ver string
	approved           bool
}

type idWorld struct {
	t     *testing.T
	ctx   context.Context
	store *idStore
	a, b  *Kairo
	m     *idModel

	mu       sync.Mutex
	drives   []*idDrive
	handlers map[string]chan struct{} // by call row generation
	pays     []idPay
	genOf    map[string]int // W row generation -> model gen
	cgGen    map[int]string // model cg -> call row generation
	foreign  map[string]bool
	regsAt   int               // the drives registered before it are of closed processes
	subGen   map[string]string // the generation each submitter's start made or joined
	facts    idFacts
}

func (w *idWorld) slot(k string) string {
	canon, err := canonical(json.Number(modelInputs[map[string]string{"big": "big1", "small": "small"}[k]]))
	if err != nil {
		w.t.Fatal(err)
	}
	return callID(modelRunID, planCall+"pay", canon, 0)
}

func (w *idWorld) open(owner, current, other string) *Kairo {
	k, err := Open(w.ctx, Options{Store: w.store, Owner: owner, KeepFinished: time.Minute, Lease: time.Hour})
	if err != nil {
		w.t.Fatal(err)
	}
	Action(k, "pay", Real, func(tc *TaskContext, in json.Number) (string, error) {
		gate := w.paying(tc.RunID, in.String())
		<-gate // its effect goes on: a close does not stop it
		return "paid " + in.String(), nil
	})
	Workflow(k, "W", w.fn("v1"), append([]WorkflowOption{WorkflowVersion("v1")}, draining(current != "v1")...)...)
	Workflow(k, "W", w.fn("v2"), append([]WorkflowOption{WorkflowVersion("v2")}, draining(current != "v2")...)...)
	if err := k.Start(w.ctx); err != nil {
		w.t.Fatal(err)
	}
	_ = other
	return k
}

func draining(d bool) []WorkflowOption {
	if d {
		return []WorkflowOption{Draining()}
	}
	return nil
}

func (w *idWorld) process(ver string) *Kairo {
	if ver == "v2" {
		return w.b
	}
	return w.a
}

// paying records a payment: P's call row, the generation of the run it is
// under, and whether that run's approval had completed.
func (w *idWorld) paying(callRun, in string) chan struct{} {
	row, err := w.store.Get(w.ctx, callRun)
	if err != nil || row == nil {
		w.t.Errorf("the pay row %s: %+v %v", callRun, row, err)
		return make(chan struct{})
	}
	approved := false
	kids, _ := w.store.Children(w.ctx, modelRunID)
	for _, r := range kids {
		if strings.HasPrefix(r.Plan, planWait+"approve") && r.ParentGeneration == row.ParentGeneration && r.Status == "completed" {
			approved = true
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	ver := ""
	for _, d := range slices.Backward(w.drives) {
		if d.gen == row.ParentGeneration {
			ver = d.version
			break
		}
	}
	w.pays = append(w.pays, idPay{row: row.Generation, wgen: row.ParentGeneration, in: in, ver: ver, approved: approved})
	gate := make(chan struct{})
	w.handlers[row.Generation] = gate
	return gate
}

func (w *idWorld) fn(version string) func(*Context, json.Number) (string, error) {
	return func(ctx *Context, in json.Number) (string, error) {
		d := &idDrive{k: ctx.k, gen: ctx.gen, version: version, in: in.String(), state: "begin",
			gates: map[string]chan struct{}{"begin": make(chan struct{}), "reach": make(chan struct{}), "wait-p": make(chan struct{})}}
		w.mu.Lock()
		w.drives = append(w.drives, d)
		w.mu.Unlock()
		pass := func(gate, state string) error {
			w.set(d, state)
			select {
			case <-d.gates[gate]:
				return nil
			case <-ctx.Done():
				w.set(d, "gone")
				return ctx.Err()
			}
		}
		if err := pass("begin", "begin"); err != nil {
			return "", err
		}
		if version == "v1" && in.String() != "1" {
			w.set(d, "approval")
			if _, err := WaitFor[string](ctx, "approve"); err != nil {
				w.set(d, "gone")
				return "", err
			}
		}
		if err := pass("reach", "at-p"); err != nil {
			return "", err
		}
		w.set(d, "calling")
		r, err := Call[string](ctx, "pay", in)
		if err != nil {
			w.mu.Lock()
			d.callErr = err
			d.state = "gone"
			if refused(err) {
				d.state = "refused"
			}
			w.mu.Unlock()
			return "", err
		}
		if err := pass("wait-p", "after-p"); err != nil {
			return "", err
		}
		w.set(d, "done")
		return r + "@" + ctx.gen, nil // the result tells the run it is of
	}
}

func (w *idWorld) set(d *idDrive, state string) {
	w.mu.Lock()
	d.state = state
	w.mu.Unlock()
}

// current is the last drive of model run g since the last restart (nil:
// none).
func (w *idWorld) current(g int) *idDrive {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := len(w.drives) - 1; i >= w.regsAt; i-- {
		if w.genOf[w.drives[i].gen] == g {
			return w.drives[i]
		}
	}
	return nil
}

func (w *idWorld) state(d *idDrive) string {
	if d == nil {
		return "none"
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return d.state
}

func (w *idWorld) release(d *idDrive, gate string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-d.gates[gate]:
	default:
		close(d.gates[gate])
	}
}

func (w *idWorld) wRow() *RunRow {
	row, err := w.store.Get(w.ctx, modelRunID)
	if err != nil {
		w.t.Fatal(err)
	}
	return row
}

// storeState is the whole store.
type storeState struct {
	runs   map[string]RunRow
	events map[string]int
	timers map[string]map[uint32]TimerRow
	leases map[string]map[uint32]LeaseRow
}

func (w *idWorld) snapshot() storeState {
	m := w.store.MemStore
	m.mu.Lock()
	defer m.mu.Unlock()
	st := storeState{runs: map[string]RunRow{}, events: map[string]int{}, timers: map[string]map[uint32]TimerRow{}, leases: map[string]map[uint32]LeaseRow{}}
	for id, r := range m.runs {
		st.runs[id] = *copyRow(r)
		st.events[id] = len(m.events[id])
		st.timers[id] = maps.Clone(m.timers[id])
		st.leases[id] = maps.Clone(m.leases[id])
	}
	return st
}

// record is what the store keeps of call run id.
func (st storeState) record(id string) any {
	r, ok := st.runs[id]
	return []any{ok, r, st.events[id], st.timers[id], st.leases[id]}
}

func (w *idWorld) nDrives() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.drives)
}

func (w *idWorld) handlersOut() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	for g, ch := range w.handlers {
		select {
		case <-ch:
		default:
			out = append(out, g)
		}
	}
	slices.Sort(out)
	return out
}

func newIDWorld(t *testing.T, legacy bool) *idWorld {
	w := &idWorld{t: t, ctx: context.Background(), store: &idStore{MemStore: NewMemStore()}, m: newIDModel(false),
		handlers: map[string]chan struct{}{}, genOf: map[string]int{}, subGen: map[string]string{}, cgGen: map[int]string{}, foreign: map[string]bool{}}
	w.a = w.open("a", "v1", "v2")
	w.b = w.open("b", "v2", "v1")
	if _, err := w.a.Submit(w.ctx, "W", json.Number(modelInputs["big1"]), WithID(modelRunID)); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	w.genOf[w.wRow().Generation] = 1
	if legacy {
		// Run 1 ran before the digest: approved, P made and done. Its rows
		// are of the form before (form 0, no digest, their input kept);
		// then the processes are upgraded: they restart.
		for _, op := range [][]any{{"begin", 1.0}, {"approve", 1.0}, {"reach", 1.0}, {"complete", 1.0}} {
			w.mustStep(op)
		}
		m := w.store.MemStore
		m.mu.Lock()
		for _, r := range m.runs {
			r.InputDigestVersion, r.InputDigest = 0, ""
		}
		m.mu.Unlock()
		w.restart()
		pays := w.pays
		w.m = newIDModel(true)
		w.pays = pays
		w.checkInvariants("legacy start")
	}
	w.checkSDK("init")
	return w
}

func (w *idWorld) mustStep(op []any) {
	w.t.Helper()
	if !w.m.enabled(op) {
		w.t.Fatalf("%v: not enabled", op)
	}
	if err := w.step(op); err != nil {
		w.t.Fatalf("%v: %v", op, err)
	}
}

func (w *idWorld) restart() {
	w.a.Close()
	w.b.Close()
	synctest.Wait()
	w.mu.Lock()
	w.regsAt = len(w.drives)
	w.mu.Unlock()
	w.a = w.open("a", "v1", "v2")
	w.b = w.open("b", "v2", "v1")
	synctest.Wait()
}

func (w *idWorld) end() {
	w.mu.Lock()
	for _, ch := range w.handlers {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
	for _, d := range w.drives {
		for _, ch := range d.gates {
			select {
			case <-ch:
			default:
				close(ch)
			}
		}
	}
	w.mu.Unlock()
	synctest.Wait()
	w.a.Close()
	w.b.Close()
}

// ---- facts and invariants ----

type idRead struct {
	g             int
	din           string
	pgen          int
	tells, legacy bool
	rin, orig     string
	took, changed bool
}

// facts observed so far
type idFacts struct {
	joins []struct {
		seen, checked int
		in            string
	}
	refusals []struct {
		seen, checked int
		in            string
		changed       bool
	}
	reads   []idRead
	applies []struct{ of, to int }
	returns []struct{ of, from int }
}

// modelIn is the model's name of an SDK input.
func modelIn(sdk string) string {
	for k, v := range modelInputs {
		if v == sdk {
			return k
		}
	}
	return "?" + sdk
}

func (w *idWorld) checkInvariants(op string) {
	w.t.Helper()
	m := w.m
	w.mu.Lock()
	pays := slices.Clone(w.pays)
	drives := slices.Clone(w.drives)
	w.mu.Unlock()
	// StartInfoKept: every drive is of its run's start version and input;
	// every payment (not the foreign run's) too, and once approved if its
	// start needs it.
	for _, d := range drives {
		g := w.genOf[d.gen]
		if s := m.startOf[g]; d.version != s.ver || modelIn(d.in) != s.in {
			w.t.Fatalf("%s: StartInfoKept: a drive of run %d with %s %s, started with %+v", op, g, d.version, d.in, s)
		}
	}
	perGen := map[int]int{}
	for _, p := range pays {
		if w.foreign[p.row] {
			continue
		}
		g := w.genOf[p.wgen]
		s := m.startOf[g]
		if modelIn(p.in) != s.in || p.ver != s.ver || needsApproval(s.ver, s.in) && !p.approved {
			w.t.Fatalf("%s: StartInfoKept: run %d (started %+v) paid %+v", op, g, s, p)
		}
		// ConfirmedResultReused: once.
		if perGen[g]++; perGen[g] > 1 {
			w.t.Fatalf("%s: ConfirmedResultReused: run %d paid twice: %+v", op, g, pays)
		}
	}
	f := w.facts
	for _, j := range f.joins {
		// ResubmissionConsistent, GenerationsApart.
		if m.startOf[j.seen].in != j.in || j.checked != j.seen {
			w.t.Fatalf("%s: a join %+v of run %d started with %+v", op, j, j.seen, m.startOf[j.seen])
		}
	}
	for _, r := range f.refusals {
		if r.checked == r.seen && m.startOf[r.seen].in == r.in || r.changed {
			w.t.Fatalf("%s: ResubmissionConsistent: refusal %+v (run started with %+v)", op, r, m.startOf[r.seen])
		}
	}
	for _, x := range f.reads {
		takeable := x.tells && x.orig == x.din || x.legacy && x.rin == x.din
		owed := x.pgen == x.g && x.orig == x.din && (x.tells || x.legacy)
		switch {
		case x.took && !takeable:
			w.t.Fatalf("%s: ResubmissionConsistent: took %+v", op, x)
		case !x.took && x.changed:
			w.t.Fatalf("%s: ResubmissionConsistent: changed a record not taken %+v", op, x)
		case x.took && x.pgen != x.g:
			w.t.Fatalf("%s: GenerationsApart: took another run's call %+v", op, x)
		case owed && !x.took:
			w.t.Fatalf("%s: ConfirmedResultReused: stopped at its own call %+v", op, x)
		}
	}
	for _, a := range f.applies {
		if a.of != a.to {
			w.t.Fatalf("%s: GenerationsApart: an outcome of call %d applied to call %d", op, a.of, a.to)
		}
	}
	for _, r := range f.returns {
		if r.from != r.of {
			w.t.Fatalf("%s: GenerationsApart: a submitter of run %d was given run %d's result", op, r.of, r.from)
		}
	}
}

// checkSDK: the SDK's state is the model's. A stopped drive is none after
// a restart: its lease, handed to nobody for a lease period (an hour), is
// not taken up within the test.
func (w *idWorld) checkSDK(op string) {
	w.t.Helper()
	m := w.m
	row := w.wRow()
	if m.w.gen == 0 {
		if row != nil {
			w.t.Fatalf("%s: W's row is there: %+v", op, row)
		}
		return
	}
	status := map[string]string{"running": "running", "done": "completed", "cancelled": "cancelled"}[m.w.status]
	if row == nil || w.genOf[row.Generation] != m.w.gen || row.Status != status {
		w.t.Fatalf("%s: W's row %+v, the model's %+v", op, row, m.w)
	}
	if !m.live(m.w.gen) {
		return
	}
	g := m.w.gen
	got := w.state(w.current(g))
	want := map[string][]string{"begin": {"begin"}, "approval": {"approval"}, "at-p": {"at-p"}, "waiting-p": {"calling", "after-p"},
		"stopped": {"refused", "none"}, "idle": {"none", "begin"}, "none": {"none"}}[m.drives[g].pc]
	if !slices.Contains(want, got) {
		w.t.Fatalf("%s: the drive of run %d is %s, the model's %s", op, g, got, m.drives[g].pc)
	}
}

// ---- the steps ----

func (w *idWorld) step(op []any) error {
	name := op[0].(string)
	m := w.m
	gen := func() int { return int(op[1].(float64)) }
	switch name {
	case "begin":
		g := gen()
		d := w.current(g)
		if d == nil {
			return fmt.Errorf("no drive of run %d", g)
		}
		w.release(d, "begin")
		dr := m.drives[g]
		if needsApproval(dr.ver, dr.in) && !m.approved[g] {
			dr.pc = "approval"
		} else {
			dr.pc = "at-p"
		}
		m.drives[g] = dr
	case "approve":
		g := gen()
		d := w.current(g)
		if err := d.k.Signal(w.ctx, modelRunID, "approve", "ok"); err != nil {
			return err
		}
		m.approved[g] = true
		dr := m.drives[g]
		dr.pc = "at-p"
		m.drives[g] = dr
	case "reach":
		return w.reach(gen())
	case "wait-p":
		g := gen()
		w.release(w.current(g), "wait-p")
		m.w.status = "done"
		dr := m.drives[g]
		dr.pc = "done"
		m.drives[g] = dr
	case "resume":
		// The sweep of A, past the lease its closed process ended.
		time.Sleep(time.Millisecond)
		if err := w.a.rt.tick(w.ctx); err != nil {
			return err
		}
		g := gen()
		m.drives[g] = mDrive{pc: "begin", ver: m.w.ver, in: m.w.in}
	case "complete":
		return w.complete(gen())
	case "submit":
		return w.submit(op[1].(string), op[2].(string), op[3].(string))
	case "check":
		s := m.subs[op[1].(string)]
		s.st = map[string]string{"match": "joined"}[s.verdict]
		if s.st == "" {
			s.st = "rejected"
		}
		m.subs[op[1].(string)] = s
	case "return":
		return w.giveResult(op[1].(string))
	case "foreign":
		return w.foreignRun()
	case "corrupt":
		k := op[1].(string)
		mem := w.store.MemStore
		mem.mu.Lock()
		r := mem.runs[w.slot(k)]
		if r == nil || r.InputDigestVersion != 1 {
			mem.mu.Unlock()
			return fmt.Errorf("corrupt %s: %+v", k, r)
		}
		r.InputDigest = "" // lost: form 1, NULL
		mem.mu.Unlock()
		c := m.calls[k]
		c.dg = "lost"
		m.calls[k] = c
		m.corrupt = true
	case "restart":
		w.restart()
		m.restarted = true
		for g, d := range m.drives {
			if slices.Contains([]string{"begin", "approval", "at-p", "waiting-p"}, d.pc) {
				d.pc = "idle"
				m.drives[g] = d
			}
		}
	case "cancel":
		if err := w.a.Cancel(w.ctx, modelRunID); err != nil {
			return err
		}
		m.w.status = "cancelled"
	case "remove":
		time.Sleep(2 * time.Minute)
		if _, err := w.store.RemoveFinished(w.ctx, time.Now().UnixMilli()-time.Minute.Milliseconds(), 100); err != nil {
			return err
		}
		for k, c := range m.calls {
			if c.pgen == m.w.gen {
				m.calls[k] = mCall{status: "none"}
			}
		}
		m.w = mRun{status: "none"}
	default:
		return fmt.Errorf("unknown operation %v", op)
	}
	synctest.Wait()
	return nil
}

func (w *idWorld) reach(g int) error {
	m := w.m
	d := w.current(g)
	dr := m.drives[g]
	k := modelCanon(dr.in)
	r := m.calls[k]
	id := w.slot(k)
	before := w.snapshot()
	verdict := ""
	if r.status != "none" {
		verdict = r.verdict(dr.in)
		if verdict == "match" && r.status == "done" {
			w.release(d, "wait-p") // used at once: W completes
		}
	}
	w.release(d, "reach")
	synctest.Wait()
	after := w.snapshot()
	state := w.state(d)
	if r.status == "none" {
		// Made: the payment goes out.
		row, ok := after.runs[id]
		if !ok || state != "calling" {
			return fmt.Errorf("P was not made: %s, %+v", state, row)
		}
		w.cgGen[m.nextCg] = row.Generation
		m.calls[k] = mCall{cg: m.nextCg, pgen: g, status: "out", orig: dr.in, dg: dr.in}
		m.handlers[m.nextCg] = k
		m.nextCg++
		dr.pc = "waiting-p"
		m.drives[g] = dr
		return nil
	}
	// Found: a read of the record.
	rowBefore := before.runs[id]
	took := state != "refused"
	x := idRead{g: g, din: dr.in, pgen: w.genOf[rowBefore.ParentGeneration], orig: r.orig, took: took,
		changed: !reflect.DeepEqual(before.record(id), after.record(id))}
	x.legacy = rowBefore.InputDigestVersion == 0 && rowBefore.InputDigest == ""
	if q, err := callRequest(planCall+"pay", json.RawMessage(modelInputs[r.orig]), ""); err == nil {
		x.tells = rowBefore.InputDigestVersion == 1 && rowBefore.InputDigest == q.digest
	}
	if _, _, _, in, ok := rowRequest(&rowBefore); ok {
		x.rin = modelIn(string(in))
	}
	w.facts.reads = append(w.facts.reads, x)
	switch {
	case verdict == "match" && r.status == "done":
		if state != "done" {
			return fmt.Errorf("took a done P but the drive is %s", state)
		}
		m.w.status = "done"
		dr.pc = "done"
		m.reused = m.reused || m.restarted
	case verdict == "match":
		if state != "calling" {
			return fmt.Errorf("took P out but the drive is %s", state)
		}
		dr.pc = "waiting-p"
	default:
		if state != "refused" {
			return fmt.Errorf("P %s, but the drive is %s", verdict, state)
		}
		want := ErrRequestMismatch
		if verdict == "unverifiable" {
			want = ErrRequestUnverifiable
		}
		if !errors.Is(d.callErr, want) {
			return fmt.Errorf("P %s: %v", verdict, d.callErr)
		}
		dr.pc = "stopped"
	}
	m.drives[g] = dr
	return nil
}

func (w *idWorld) complete(cg int) error {
	m := w.m
	k := m.handlers[cg]
	id := w.slot(k)
	before := w.snapshot()
	w.mu.Lock()
	gate := w.handlers[w.cgGen[cg]]
	w.mu.Unlock()
	if gate == nil {
		return fmt.Errorf("no handler of call %d", cg)
	}
	close(gate)
	synctest.Wait()
	after := w.snapshot()
	delete(m.handlers, cg)
	b, a := before.runs[id], after.runs[id]
	if a.Status != b.Status && a.Status == "completed" {
		to := 0
		for c, g := range w.cgGen {
			if g == a.Generation {
				to = c
			}
		}
		w.facts.applies = append(w.facts.applies, struct{ of, to int }{cg, to})
	}
	r := m.calls[k]
	if r.status == "out" && r.cg == cg {
		r.status = "done"
		m.calls[k] = r
		if m.w.status == "running" && a.Status != "completed" {
			return fmt.Errorf("P %d was not completed: %+v", cg, a)
		}
	} else if a.Status != b.Status {
		return fmt.Errorf("the outcome of call %d changed P %+v (was %+v)", cg, a, b)
	}
	return nil
}

func (w *idWorld) submit(s, ver, in string) error {
	m := w.m
	k := w.process(ver)
	before, drives, handlers, n := w.snapshot(), w.nDrives(), w.handlersOut(), w.store.nFound()
	// What Run does up to its result (wait mode): start (the submission and
	// its check, one transaction), and the drive in the background. Its
	// result is taken at return.
	id, token, raw, parent, gen, err := k.start(w.ctx, "W", json.Number(modelInputs[in]), []RunOption{WithID(modelRunID)})
	if err == nil {
		k.driveBackground(id, gen, "W", raw, parent, token)
		w.subGen[s] = gen
	}
	synctest.Wait()
	found := w.store.foundSince(n)
	if m.w.gen == 0 {
		if err != nil {
			return err
		}
		g := m.lastGen + 1
		m.lastGen = g
		w.genOf[w.wRow().Generation] = g
		m.w = mRun{gen: g, status: "running", ver: ver, in: in, dg: in}
		m.startOf[g] = mReq{ver, in}
		m.drives[g] = mDrive{pc: "begin", ver: ver, in: in}
		m.subs[s] = mSub{st: "created", seen: g, ver: ver}
		return nil
	}
	// The transaction found W's row: seen, and checked, in one.
	if len(found) == 0 || found[0] == "" {
		return fmt.Errorf("the submission found no run: %v", found)
	}
	seen := w.genOf[found[0]]
	verdict := "mismatch"
	if m.w.in == in {
		verdict = "match"
	}
	m.subs[s] = mSub{st: "submitted", verdict: verdict, seen: seen, ver: ver}
	if err == nil && w.genOf[gen] != seen {
		return fmt.Errorf("joined run %d, found run %d", w.genOf[gen], seen)
	}
	if verdict == "match" {
		if err != nil {
			return fmt.Errorf("the same input was refused: %v", err)
		}
		w.facts.joins = append(w.facts.joins, struct {
			seen, checked int
			in            string
		}{seen, seen, in})
		return nil
	}
	if !errors.Is(err, ErrRequestMismatch) {
		return fmt.Errorf("another input: %v", err)
	}
	changed := !reflect.DeepEqual(before, w.snapshot()) || w.nDrives() != drives || !slices.Equal(handlers, w.handlersOut())
	w.facts.refusals = append(w.facts.refusals, struct {
		seen, checked int
		in            string
		changed       bool
	}{seen, seen, in, changed})
	return nil
}

// giveResult: submitter s is given its Run's result (runResult, what Run
// returns in wait mode), by the process of its version now.
func (w *idWorld) giveResult(s string) error {
	m := w.m
	sb := m.subs[s]
	same := m.w.gen == sb.seen
	// The model gives the result now (the run there has finished, or is
	// another): Run returns without any other step. One still waiting once
	// every goroutine is blocked waits for something the model does not do.
	type given struct {
		res json.RawMessage
		err error
	}
	done := make(chan given, 1)
	k := w.process(sb.ver)
	go func() {
		res, err := k.runResult(w.ctx, modelRunID, w.subGen[s])
		done <- given{res, err}
	}()
	synctest.Wait()
	var g given
	select {
	case g = <-done:
	default:
		return fmt.Errorf("the submitter of run %d is not given a result, though run %d is there (%s)", sb.seen, m.w.gen, m.w.status)
	}
	res, err := g.res, g.err
	from := 0
	switch {
	case err == nil:
		var out string
		if jerr := json.Unmarshal(res, &out); jerr != nil {
			return jerr
		}
		_, gen, _ := strings.Cut(out, "@")
		from = w.genOf[gen]
	case errors.Is(err, ErrCancelled):
		from = 1 // only run 1 is cancelled
	case errors.Is(err, ErrResultLost):
	default:
		return fmt.Errorf("the result: %v", err)
	}
	if from == 0 {
		if same {
			return fmt.Errorf("run %d is there, but its result was lost: %v", sb.seen, err)
		}
		sb.st = "lost"
		m.subs[s] = sb
		return nil
	}
	if !same {
		// The model gives an error: the run of seen is gone.
		w.facts.returns = append(w.facts.returns, struct{ of, from int }{sb.seen, from})
		return fmt.Errorf("GenerationsApart: the submitter of run %d was given run %d's result", sb.seen, from)
	}
	w.facts.returns = append(w.facts.returns, struct{ of, from int }{sb.seen, from})
	sb.st = "returned"
	m.subs[s] = sb
	return nil
}

func (w *idWorld) foreignRun() error {
	m := w.m
	row := w.wRow()
	q, err := callRequest(planCall+"pay", json.RawMessage(modelInputs["big2"]), "")
	if err != nil {
		return err
	}
	if _, err := w.a.rt.run(w.ctx, planCall+"pay", map[string]any{"in": json.Number(modelInputs["big2"])}, w.slot("big"),
		runSpec{parent: modelRunID, parentGen: row.Generation, request: q}); err != nil {
		return err
	}
	synctest.Wait()
	call, err := w.store.Get(w.ctx, w.slot("big"))
	if err != nil || call == nil {
		return fmt.Errorf("the foreign call: %+v %v", call, err)
	}
	w.mu.Lock()
	w.foreign[call.Generation] = true
	w.mu.Unlock()
	w.cgGen[m.nextCg] = call.Generation
	m.calls["big"] = mCall{cg: m.nextCg, pgen: m.w.gen, status: "out", orig: "big2", dg: "big2"}
	m.handlers[m.nextCg] = "big"
	m.nextCg++
	m.foreign = true
	return nil
}

// apply runs op if enabled: ok, it ran (and the checks held).
func (w *idWorld) apply(op []any) (bool, error) {
	if !w.m.enabled(op) {
		return false, nil
	}
	if err := w.step(op); err != nil {
		return true, err
	}
	name := fmt.Sprint(op...)
	w.checkInvariants(name)
	w.checkSDK(name)
	return true, nil
}

// The traces of scripts/qualification/tlc-sdk-identity.sh, each required,
// with how many of their steps the decided rules enable (all, but
// NoKeepStart's: its run waits for the approval its start input needs).
var identityTraces = []struct {
	file   string
	legacy bool // LegacyStart
	steps  int  // -1: all
}{
	{"sdk-identity-completes.json", false, -1},
	{"sdk-identity-completes-legacy.json", true, -1},
	{"sdk-identity-no-keep-start.json", false, 3},
	{"sdk-identity-no-check-resubmit.json", false, -1},
	{"sdk-identity-no-lossless.json", false, -1},
	{"sdk-identity-no-version-only-joins.json", false, -1},
	{"sdk-identity-no-refuse-leaves-run.json", false, -1},
	{"sdk-identity-no-check-call.json", false, -1},
	{"sdk-identity-no-keep-digest.json", false, -1},
	{"sdk-identity-no-same-gen.json", false, -1},
	{"sdk-identity-no-same-gen-always.json", false, -1},
	{"sdk-identity-no-same-gen-always-same-input.json", false, -1},
	{"sdk-identity-no-lost-is-unverifiable.json", false, -1},
	{"sdk-identity-no-lost-is-unverifiable-own.json", false, -1},
	{"sdk-identity-no-legacy-by-format.json", false, -1},
	{"sdk-identity-no-legacy-exception.json", true, -1},
	{"sdk-identity-no-stop-unverifiable.json", false, -1},
	{"sdk-identity-no-stop-unverifiable-foreign.json", false, -1},
	{"sdk-identity-no-check-gen.json", false, -1},
	{"sdk-identity-no-check-return-gen.json", false, -1},
	{"sdk-identity-no-check-return-gen-same-input.json", false, -1},
}

func TestSDKIdentityQualificationModel(t *testing.T) {
	dir := filepath.Join("..", "testdata", "models", "identity")
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(identityTraces) {
		t.Fatalf("%d traces in %s, %d replayed here", len(files), dir, len(identityTraces))
	}
	for _, tr := range identityTraces {
		t.Run(tr.file, func(t *testing.T) {
			b, err := os.ReadFile(filepath.Join(dir, tr.file))
			if err != nil {
				t.Fatalf("the TLC trace %s is required: %v", tr.file, err)
			}
			var ops [][]any
			if err := json.Unmarshal(b, &ops); err != nil || len(ops) == 0 {
				t.Fatalf("the TLC trace %s: %d operations, %v", tr.file, len(ops), err)
			}
			steps := tr.steps
			if steps < 0 {
				steps = len(ops)
			}
			synctest.Test(t, func(t *testing.T) {
				w := newIDWorld(t, tr.legacy)
				defer w.end()
				for i, op := range ops {
					ok, err := w.apply(op)
					if err != nil {
						t.Fatalf("%v: %v", op, err)
					}
					if !ok {
						if i != steps {
							t.Fatalf("%v (step %d): not enabled; %d steps were to be", op, i+1, steps)
						}
						t.Logf("%v (step %d): not enabled by the decided rules (drive of run 1: %s)", op, i+1, w.m.drives[1].pc)
						return
					}
				}
				if steps != len(ops) {
					t.Fatalf("all %d steps ran; %d were to be", len(ops), steps)
				}
				if strings.Contains(tr.file, "completes") {
					// The positive witness: a replay after a restart took the
					// finished payment's result, and W completed with it.
					if !w.m.reused || w.wRow().Status != "completed" {
						t.Fatalf("W did not complete by reusing P: reused %v, %+v", w.m.reused, w.wRow())
					}
				}
			})
		})
	}
	t.Run("seeds", func(t *testing.T) {
		n := 30
		if v, err := strconv.Atoi(os.Getenv("KAIRO_MODEL_SEEDS")); err == nil {
			n = v
		}
		var ops [][]any
		for _, g := range []float64{1, 2} {
			for _, o := range []string{"begin", "approve", "reach", "wait-p", "resume", "complete"} {
				ops = append(ops, []any{o, g})
			}
		}
		for _, s := range []string{"s2", "s3"} {
			for _, q := range [][2]string{{"v1", "big1"}, {"v2", "big1"}, {"v1", "big2"}, {"v1", "small"}} {
				ops = append(ops, []any{"submit", s, q[0], q[1]})
			}
			ops = append(ops, []any{"check", s}, []any{"return", s})
		}
		ops = append(ops, []any{"complete", 3.0}, []any{"foreign"}, []any{"corrupt", "big"}, []any{"corrupt", "small"},
			[]any{"restart"}, []any{"cancel"}, []any{"remove"})
		steps := 0
		for seed := range n {
			legacy := seed%5 == 4
			rng := rand.New(rand.NewPCG(uint64(seed), 0x99))
			synctest.Test(t, func(t *testing.T) {
				w := newIDWorld(t, legacy)
				defer w.end()
				var done []string
				for tries := 0; tries < 200 && len(done) < 14; tries++ {
					op := ops[rng.IntN(len(ops))]
					// Operations the model does not enable are skipped, as a
					// generator over enabled steps would.
					ok, err := w.apply(op)
					if err != nil {
						t.Fatalf("seed %d (legacy %v) after %s: %v: %v", seed, legacy, strings.Join(done, ", "), op, err)
					}
					if ok {
						done = append(done, fmt.Sprint(op...))
						steps++
					}
				}
			})
		}
		t.Logf("%d seeds, %d steps", n, steps)
	})
}
