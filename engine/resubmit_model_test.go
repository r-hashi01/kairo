//go:build qualification

package engine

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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/internal/inputdigest"
	"github.com/r-hashi01/kairo/wal"
)

// Which submissions of a child's id reach it
// (scripts/qualification/tla/SdkResubmitReach.tla, ADR 0103), on kairod's
// engine: the traces of scripts/qualification/tlc-sdk-resubmit-reach.sh
// (sdk/testdata/models/resubmit) replayed, and the model's operations drawn
// at random with fixed seeds (KAIRO_MODEL_SEEDS, default 30).
//
// W (id "w") is a kairo.workflow run; its child C (id "c") is a
// kairo.workflow run too, as only a workflow's start record carries the
// external mark (ADR 0065). Their start records are {"workflow","input"}:
// W's input "x" or "y", C's "a" or "b", C's with "external_parent": true
// when an outside submitter names its parent. One engine on one shard, on
// storage that outlives it (newSharedStorage), with Config.RecentRuns 2.
// The model's operations are applied as these:
//
//	init d cs        W submitted (Drive); C, if cs is not none, submitted as
//	                 the replay of W's run makes it (Parent, ParentGen, no
//	                 mark), and finished if done; W parked (claimed and
//	                 released without retry) if d is. LegacyChild: W's
//	                 first run cancelled and removed, a second made; C's
//	                 start record written without a parent generation, as a
//	                 kairod before ADR 0103 wrote it; the engine opened again
//	                 and C reached by its replay of the second run
//	submit-w i       Submit of W's id with request i (Drive)
//	submit-e x m i   Submit of C's id with request i by outside submitter x:
//	                 named, Parent "w", ParentGen W's generation there now
//	                 (none sent with OldOutside) and the external mark;
//	                 omitted, neither
//	reach g          Submit of C's id with request "a" by the drive of W's
//	                 run g: Parent "w", ParentGen that run's generation (none
//	                 sent if g is in OldGens), no mark
//	return x         the run x made or joined, read (Get): lost if another
//	                 generation (or none) is there, its result if finished
//	claim g          ClaimWorkflow of W by run g's drive
//	park g, stop g   ReleaseWorkflow without retry (refused once its lease
//	                 is gone)
//	after g          C read: done, of the generation g's reach made or
//	                 joined, and g's lease held (RenewWorkflow): W finished
//	                 (FinishWorkflow); else released, as park
//	call-done        C finished (FinishWorkflow)
//	restart          the engine closed and opened again
//	cancel           the tree cancelled: C (CancelTree) if running, then W
//	remove           the clock moved past IdempotencyTTL, and two other
//	                 runs finished, so that W and C are not among the recent
//	                 runs: their ids are free
//	new-gen          Submit of W's id with "x": its second run
//
// Every step is checked against a reference: the model's rules in Go
// (rsModel), test-only, with the rule ADR 0103 adopts (Draft65:
// ParentCheck "gen", MakeChecksGen, ByOrigin, OmittedReachesExternal,
// ReturnChecksGen, Genless "id", Legacy "current"). After each step the
// state read from the engine (W and C: generation, status, request, mark,
// recorded parent run, unreached; W's drive; W's children while C runs or
// is none) and the facts
// observed at its edges (each submission's verdict and the generation it
// found, the children made and the parent run each was recorded under,
// the reaches: C unreached before a submission and not after, W unparked
// by one, the results returned and taken) must be the reference's, and
// the invariants of the configuration (ChildGoesOnOnlyWhenReached65,
// ChildMadeUnderItsParent, GenerationsApart; their InScope forms with
// OldGens) must hold on what the engine did.
//
// The engine refines the model in two places:
//
//   - A submission's parent is checked before its request (attach,
//     startRun, answerFinished); the model checks the request first. Both
//     refuse, changing nothing, and both verdicts are true; the reference
//     says the engine's (rsRule.parentFirst).
//   - A run's check and the change it makes are not one step: what is
//     changed is the generation checked, else the submission is checked
//     again (resume, ADR 0103 decision 2). The seeds draw "across": W's
//     submission whose check is followed, before its change, by the
//     cancel, removal and remaking of W (testBeforeResume). The reference
//     applies them first: the submission must find, and change, the run
//     made again.
//
// Not compared: the model's "pend" (a wake of a claimed W; the engine does
// not show it until the claim is released, which the state check then
// sees). Not drawn: "nogen" (Genless "refuse" was not adopted), and a
// child outliving its parent's run (the model's cancel ends the tree), so
// startRun's and laneStart's parentGenRefused are not reached here; the
// unit tests of resubmit_test.go cover them.
const (
	rsWID = "w"
	rsCID = "c"
)

const rsGatePlan = `{"name":"gate","root":{"kind":"wait","id":"w","signal":"go"}}`

// ---- the reference: SdkResubmitReach.tla in Go ----

type rsRule struct {
	parentCheck            string // "none", "id", "gen"
	makeChecksGen          bool
	byOrigin               bool
	omittedReachesExternal bool
	legacy                 string  // "current", "id", "noreach"
	oldGens                [3]bool // by W's generation
	oldOutside             bool
	legacyChild            bool
	parentFirst            bool // kairod's order of the checks (see above)
}

// rsDraft65 is the rule ADR 0103 adopts.
func rsDraft65() rsRule {
	return rsRule{parentCheck: "gen", makeChecksGen: true, byOrigin: true, omittedReachesExternal: true, legacy: "current"}
}

type rsWRun struct {
	gen    int
	status string // none running done cancelled
	sin    string
	drive  string // none ready parked claimed claimed+
}

type rsCRun struct {
	k                   int
	status, sin         string
	ext                 bool
	pg                  int
	unreached, inflight bool
}

type rsSub struct {
	st, t, in, par string
	pgen, tgen     int
	ext            bool
	who            string
	seen           int
}

type rsDrive struct {
	pc    string // none begin at stop
	k     int
	lease bool
}

type rsChange struct {
	x    int
	t    string
	n    int
	kind string // unpark reach
}

type rsVerdict struct {
	x    int
	out  string // match request parent
	k    int
	live bool
}

type rsEffect struct{ k, by int }

type rsMade struct {
	k, meant, under int
	sent            bool
}

type rsReturn struct{ x, of, from int }

type rsTaken struct{ g, of, from int }

// rsView is what the invariants judge: the runs, the truth (each C's
// request, who made it and for which parent run), the submissions, and the
// facts. The reference keeps one; the replay builds one from the engine.
type rsView struct {
	w         rsWRun
	c         rsCRun
	drv       [3]rsDrive
	subs      [6]rsSub
	startC    [3]string
	originC   [3]string
	madeUnder [3]int
	changes   map[rsChange]bool
	verdicts  map[rsVerdict]bool
	effects   map[rsEffect]bool
	made      map[rsMade]bool
	returns   map[rsReturn]bool
	taken     map[rsTaken]bool
}

var (
	rsNoW     = rsWRun{status: "none", sin: "none", drive: "none"}
	rsNoC     = rsCRun{status: "none", sin: "none"}
	rsNoSub   = rsSub{st: "idle", t: "none", in: "none", par: "none", who: "none"}
	rsNoDrive = rsDrive{pc: "none"}
)

func newRSView() rsView {
	v := rsView{w: rsNoW, c: rsNoC, changes: map[rsChange]bool{}, verdicts: map[rsVerdict]bool{},
		effects: map[rsEffect]bool{}, made: map[rsMade]bool{}, returns: map[rsReturn]bool{}, taken: map[rsTaken]bool{}}
	for i := range v.drv {
		v.drv[i] = rsNoDrive
	}
	for i := range v.subs {
		v.subs[i] = rsNoSub
	}
	for k := range v.startC {
		v.startC[k], v.originC[k] = "none", "none"
	}
	return v
}

func (v rsView) clone() rsView {
	v.changes, v.verdicts, v.effects = maps.Clone(v.changes), maps.Clone(v.verdicts), maps.Clone(v.effects)
	v.made, v.returns, v.taken = maps.Clone(v.made), maps.Clone(v.returns), maps.Clone(v.taken)
	return v
}

// observable is v as the engine shows it: a wake of a claimed W is not
// seen until its claim is released; a finished C is neither unreached nor
// in flight.
func (v rsView) observable() rsView {
	v = v.clone()
	if v.w.drive == "claimed+" {
		v.w.drive = "claimed"
	}
	if v.c.status != "running" {
		v.c.unreached, v.c.inflight = false, false
	}
	return v
}

type rsModel struct {
	rsView
	rule                 rsRule
	lastGen, lastK       int
	nextR                int
	restarted, cancelled bool
}

func newRSModel(rule rsRule, d, cs string) (*rsModel, bool) {
	if d != "ready" && d != "parked" {
		return nil, false
	}
	switch cs {
	case "running", "done":
	case "none":
		if rule.legacyChild {
			return nil, false
		}
	default:
		return nil, false
	}
	m := &rsModel{rsView: newRSView(), rule: rule, nextR: 4}
	g0 := 1
	if rule.legacyChild {
		g0 = 2
	}
	m.w = rsWRun{gen: g0, status: "running", sin: "x", drive: d}
	if cs != "none" {
		pg := g0
		if rule.legacyChild {
			pg = 0
		}
		m.c = rsCRun{k: 1, status: cs, sin: "a", pg: pg, inflight: cs == "running"}
		m.lastK = 1
		m.startC[1], m.originC[1], m.madeUnder[1] = "a", "replay", g0
	}
	m.lastGen = g0
	if rule.legacyChild {
		m.drv[1] = rsDrive{pc: "begin"}
	}
	return m, true
}

func (m *rsModel) clone() *rsModel {
	c := *m
	c.rsView = m.rsView.clone()
	return &c
}

func (m *rsModel) live(g int) bool { return m.w.gen == g && m.w.status == "running" }

func rsWoken(d string) string {
	switch d {
	case "parked":
		return "ready"
	case "claimed":
		return "claimed+"
	}
	return d
}

func rsReleased(d string) string {
	if d == "claimed+" {
		return "ready"
	}
	return "parked"
}

func (m *rsModel) wakeW(x int) {
	if m.w.drive == "parked" {
		m.changes[rsChange{x, "W", m.w.gen, "unpark"}] = true
	}
	m.w.drive = rsWoken(m.w.drive)
}

func (m *rsModel) reachC(x int) {
	if m.c.unreached && m.c.status == "running" {
		m.c.unreached, m.c.inflight = false, true
		m.changes[rsChange{x, "C", m.c.k, "reach"}] = true
		m.effects[rsEffect{m.c.k, x}] = true
	}
}

// childFound is ChildFound: submission x of C's id, request q, found C.
func (m *rsModel) childFound(x int, q rsSub) {
	r := m.rule
	named := q.par == "w"
	match := m.c.sin == q.in
	var genOK bool
	switch {
	case r.parentCheck != "gen":
		genOK = true
	case m.c.pg == 0 && r.legacy == "current":
		genOK = q.pgen == 0 || q.pgen == m.w.gen
	case m.c.pg == 0, q.pgen == 0:
		genOK = true
	default:
		genOK = q.pgen == m.c.pg
	}
	legacyOK := !(r.parentCheck == "gen" && m.c.pg == 0 && r.legacy == "noreach")
	originOK := !r.byOrigin || m.c.ext == q.ext
	var reach bool
	if named {
		reach = genOK && originOK && legacyOK
	} else {
		reach = r.parentCheck == "none" || r.omittedReachesExternal && m.c.ext
	}
	out := "match"
	switch {
	case r.parentFirst && named && !genOK:
		out = "parent"
	case !match:
		out = "request"
	case named && !genOK:
		out = "parent"
	}
	q.st, q.seen = "refused", m.c.k
	if out == "match" {
		q.st = "joined"
	}
	m.subs[x] = q
	m.verdicts[rsVerdict{x, out, m.c.k, false}] = true
	if out == "match" && reach {
		m.reachC(x)
	}
}

// childMake is ChildMake: submission x of C's id, request q, no C there.
func (m *rsModel) childMake(x int, q rsSub) bool {
	if m.lastK >= 2 {
		return false
	}
	r := m.rule
	if m.w.status == "running" && (!r.makeChecksGen || q.pgen == 0 || m.w.gen == q.pgen) {
		k := m.lastK + 1
		m.c = rsCRun{k: k, status: "running", sin: q.in, ext: q.ext, pg: m.w.gen, inflight: true}
		m.lastK = k
		m.startC[k], m.originC[k], m.madeUnder[k] = q.in, "external", q.tgen
		if q.who == "drive" {
			m.originC[k] = "replay"
		}
		m.made[rsMade{k, q.tgen, m.w.gen, q.pgen != 0}] = true
		m.effects[rsEffect{k, 0}] = true
		q.st, q.seen = "created", k
		m.subs[x] = q
		return true
	}
	q.st = "refused"
	m.subs[x] = q
	m.verdicts[rsVerdict{x, "parent", 0, m.live(q.tgen)}] = true
	return true
}

func (m *rsModel) release(g int) {
	if m.live(g) && m.drv[g].lease {
		m.w.drive = rsReleased(m.w.drive)
	}
	m.drv[g] = rsNoDrive
}

// step applies op if the model enables it.
func (m *rsModel) step(op []any) bool {
	name := op[0].(string)
	switch name {
	case "submit-w":
		in := op[1].(string)
		if m.subs[1].st != "idle" || m.w.gen == 0 {
			return false
		}
		match := m.w.sin == in
		sb := rsNoSub
		sb.t, sb.in, sb.who, sb.seen, sb.st = "W", in, "out", m.w.gen, "refused"
		out := "request"
		if match {
			sb.st, out = "joined", "match"
		}
		m.subs[1] = sb
		m.verdicts[rsVerdict{1, out, m.w.gen, false}] = true
		if match {
			m.wakeW(1)
		}
	case "submit-e":
		x, mode, in := rsInt(op[1]), op[2].(string), op[3].(string)
		if m.subs[x].st != "idle" || x == 3 && m.subs[2].st == "idle" {
			return false
		}
		named := mode == "named"
		q := rsNoSub
		q.t, q.in, q.ext, q.who = "C", in, named, "out"
		if named {
			q.par, q.tgen = "w", m.w.gen
			if !m.rule.oldOutside {
				q.pgen = m.w.gen
			}
		}
		if m.c.status == "none" {
			return named && m.childMake(x, q)
		}
		m.childFound(x, q)
	case "return":
		x := rsInt(op[1])
		sb := m.subs[x]
		if sb.st != "joined" && sb.st != "created" {
			return false
		}
		cur, fin := m.c.k, m.c.status == "done" || m.c.status == "cancelled"
		if sb.t == "W" {
			cur, fin = m.w.gen, m.w.status == "done" || m.w.status == "cancelled"
		}
		switch {
		case cur != sb.seen:
			m.subs[x].st = "lost"
		case fin:
			m.subs[x].st = "returned"
			m.returns[rsReturn{x, sb.seen, cur}] = true
		default:
			return false
		}
	case "claim":
		g := rsInt(op[1])
		if !m.live(g) || m.w.drive != "ready" || m.drv[g].pc != "none" {
			return false
		}
		m.w.drive = "claimed"
		m.drv[g] = rsDrive{pc: "begin", lease: true}
	case "park":
		g := rsInt(op[1])
		if m.drv[g].pc != "begin" {
			return false
		}
		m.release(g)
	case "reach":
		g := rsInt(op[1])
		if m.drv[g].pc != "begin" || m.nextR > 5 {
			return false
		}
		x := m.nextR
		q := rsNoSub
		q.t, q.in, q.par, q.tgen, q.who = "C", "a", "w", g, "drive"
		if !m.rule.oldGens[g] {
			q.pgen = g
		}
		if m.c.status == "none" {
			if !m.childMake(x, q) {
				return false
			}
		} else {
			m.childFound(x, q)
		}
		m.drv[g].pc, m.drv[g].k = "stop", m.subs[x].seen
		if st := m.subs[x].st; st == "joined" || st == "created" {
			m.drv[g].pc = "at"
		}
		m.nextR++
	case "after":
		g := rsInt(op[1])
		d := m.drv[g]
		if d.pc != "at" {
			return false
		}
		if m.live(g) && d.lease && m.c.status == "done" && m.c.k == d.k {
			m.w.status, m.w.drive = "done", "none"
			m.drv[g] = rsNoDrive
			m.taken[rsTaken{g, d.k, m.c.k}] = true
		} else {
			m.release(g)
		}
	case "stop":
		g := rsInt(op[1])
		if m.drv[g].pc != "stop" {
			return false
		}
		m.release(g)
	case "call-done":
		if m.c.status != "running" || !m.c.inflight {
			return false
		}
		m.c.status, m.c.inflight = "done", false
		if m.w.status == "running" {
			m.w.drive = rsWoken(m.w.drive)
		}
	case "restart":
		if m.restarted {
			return false
		}
		m.restarted = true
		if m.w.status == "running" {
			m.w.drive = "ready"
		}
		if m.c.status == "running" {
			m.c.unreached, m.c.inflight = true, false
		}
		for g := range m.drv {
			m.drv[g].lease = false
		}
	case "cancel":
		if m.cancelled || m.w.gen != 1 || m.w.status != "running" {
			return false
		}
		m.cancelled = true
		m.w.status, m.w.drive = "cancelled", "none"
		if m.c.status == "running" {
			m.c.status, m.c.inflight, m.c.unreached = "cancelled", false, false
		}
	case "remove":
		if m.w.gen == 0 || m.w.status != "done" && m.w.status != "cancelled" {
			return false
		}
		m.w, m.c = rsNoW, rsNoC
	case "new-gen":
		if m.w.gen != 0 || m.lastGen >= 2 {
			return false
		}
		m.w = rsWRun{gen: 2, status: "running", sin: "x", drive: "ready"}
		m.lastGen = 2
	default:
		panic("unknown operation " + name)
	}
	return true
}

func rsInt(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	}
	panic(fmt.Sprintf("not a number: %v", v))
}

// ---- the invariants and witnesses, on a view ----

func (v *rsView) refused(x int) bool {
	for vd := range v.verdicts {
		if vd.x == x && vd.out != "match" {
			return true
		}
	}
	return false
}

func (v *rsView) joined(x int) bool {
	for vd := range v.verdicts {
		if vd.x == x && vd.out == "match" {
			return true
		}
	}
	return false
}

func (v *rsView) legitReach(x, k int) bool {
	s := v.subs[x]
	if s.in != v.startC[k] || v.refused(x) {
		return false
	}
	if v.originC[k] == "replay" {
		return s.who == "drive" && s.tgen == v.madeUnder[k]
	}
	return s.who == "out" && s.par == "w" && s.tgen == v.madeUnder[k]
}

func (v *rsView) legitReach65(x, k int) bool {
	s := v.subs[x]
	return v.legitReach(x, k) ||
		s.in == v.startC[k] && !v.refused(x) && v.originC[k] == "external" && s.who == "out" && s.par == "none"
}

func (v *rsView) childInScope(k int) bool {
	for m := range v.made {
		if m.k == k && !m.sent {
			return false
		}
	}
	return true
}

func (v *rsView) takenOf(k int) bool {
	for t := range v.taken {
		if t.of == k {
			return true
		}
	}
	return false
}

// holds says whether invariant inv of SdkResubmitReach.tla holds on v (a
// witness "Not..." holds until what it names happened).
func (v *rsView) holds(inv string) bool {
	switch inv {
	case "ChildGoesOnOnlyWhenReached65", "ChildGoesOnOnlyWhenReached65InScope":
		for e := range v.effects {
			if e.by == 0 {
				continue
			}
			if inv == "ChildGoesOnOnlyWhenReached65InScope" {
				s := v.subs[e.by]
				if !(s.par == "none" || s.pgen != 0) || !v.childInScope(e.k) {
					continue
				}
			}
			if !v.legitReach65(e.by, e.k) {
				return false
			}
		}
		return true
	case "ChildMadeUnderItsParent", "ChildMadeUnderItsParentInScope":
		for m := range v.made {
			if (m.sent || inv == "ChildMadeUnderItsParent") && m.meant != m.under {
				return false
			}
		}
		return true
	case "GenerationsApart":
		for ch := range v.changes {
			if ch.n != v.subs[ch.x].seen {
				return false
			}
		}
		for r := range v.returns {
			if r.from != r.of {
				return false
			}
		}
		for t := range v.taken {
			if t.from != t.of {
				return false
			}
		}
		return true
	}
	for ch := range v.changes {
		s := v.subs[ch.x]
		var happened bool
		switch inv {
		case "NotWokenAndCompleted":
			happened = ch.kind == "unpark" && ch.t == "W" && v.joined(ch.x) && v.w.gen == ch.n && v.w.status == "done"
		case "NotReachedAndCompleted":
			happened = ch.kind == "reach" && s.who == "drive" && v.originC[ch.n] == "replay" &&
				v.c.k == ch.n && v.c.status == "done" && v.w.status == "done" && v.takenOf(ch.n)
		case "NotOldReachedAndCompleted":
			happened = ch.kind == "reach" && s.who == "drive" && s.pgen == 0 &&
				v.c.k == ch.n && v.c.status == "done" && v.w.status == "done" && v.takenOf(ch.n)
		case "NotExternalReachedAndCompleted":
			happened = ch.kind == "reach" && s.who == "out" && s.par == "w" && v.originC[ch.n] == "external" &&
				v.c.k == ch.n && v.c.status == "done" && v.returns[rsReturn{ch.x, ch.n, ch.n}]
		case "NotOmittedReachedExternal":
			happened = ch.kind == "reach" && s.par == "none" && v.originC[ch.n] == "external" &&
				v.c.k == ch.n && v.c.status == "done"
		default:
			panic("unknown invariant " + inv)
		}
		if happened {
			return false
		}
	}
	return true
}

// rsSafety is the safety invariants a configuration's rule holds.
func rsSafety(r rsRule) []string {
	if r.oldGens != [3]bool{} || r.oldOutside {
		return []string{"ChildGoesOnOnlyWhenReached65InScope", "ChildMadeUnderItsParentInScope", "GenerationsApart"}
	}
	return []string{"ChildGoesOnOnlyWhenReached65", "ChildMadeUnderItsParent", "GenerationsApart"}
}

// ---- the engine ----

type rsWorld struct {
	t      *testing.T
	st     *sharedStorage
	e      *Engine
	m      *rsModel  // the reference
	v      rsView    // what the engine did
	wGens  [3]string // W's generations, by the model's
	cGens  [3]string // C's, by the model's k
	cInfo  [3]rsCRun // each C's request, mark and parent run, read when made
	tokens [3]string // each drive's claim
	lastK  int
	nextR  int
	others int    // runs finished to make W and C no longer recent
	prefix string // what came before, for the messages
	last   string // the step being checked
	stats  map[string]int
}

func rsWorkflowInput(in string) json.RawMessage {
	return json.RawMessage(`{"workflow":"wf","input":"` + in + `"}`)
}

func rsChildInput(in string, ext bool) json.RawMessage {
	if ext {
		return json.RawMessage(`{"workflow":"child","input":"` + in + `","external_parent":true}`)
	}
	return json.RawMessage(`{"workflow":"child","input":"` + in + `"}`)
}

func (w *rsWorld) open() {
	cfg := w.st.config()
	cfg.RecentRuns = 2
	e := newEngine(w.t, cfg)
	mustPlan(w.t, e, workflowPlan)
	mustPlan(w.t, e, rsGatePlan)
	if err := e.Start(); err != nil {
		w.t.Fatal(err)
	}
	w.e = e
}

func (w *rsWorld) submit(id string, input json.RawMessage, parent, parentGen string, drive bool) (SubmitResult, error) {
	ft := TierFile
	return w.e.Submit(context.Background(), SubmitRequest{Plan: "kairo.workflow", RunID: id, Input: input, Tenant: "t", Tier: &ft,
		Parent: parent, ParentGen: parentGen, Drive: drive})
}

func (w *rsWorld) mustSubmit(id string, input json.RawMessage, parent, parentGen string, drive bool) SubmitResult {
	w.t.Helper()
	res, err := w.submit(id, input, parent, parentGen, drive)
	if err != nil {
		w.t.Fatalf("submit %s: %v", id, err)
	}
	return res
}

func (w *rsWorld) finish(id string) {
	w.t.Helper()
	if err := w.e.FinishWorkflow(context.Background(), id, json.RawMessage(`"r"`)); err != nil {
		w.t.Fatalf("finish %s: %v", id, err)
	}
	wait(w.t, w.e, id)
}

func (w *rsWorld) cancelTree(id string) {
	w.t.Helper()
	if err := w.e.CancelTree(context.Background(), id, "cancelled"); err != nil {
		w.t.Fatalf("cancel %s: %v", id, err)
	}
	wait(w.t, w.e, id)
}

// forget moves the clock past IdempotencyTTL and finishes two other runs:
// W and C are no longer among the recent runs, and their markers expired.
func (w *rsWorld) forget() {
	w.t.Helper()
	w.st.skew.Add(int64(25 * time.Hour))
	ft := TierFile
	for range 2 {
		id := "other-" + strconv.Itoa(w.others)
		w.others++
		if _, err := w.e.Submit(context.Background(), SubmitRequest{Plan: "gate", RunID: id, Tenant: "t", Tier: &ft}); err != nil {
			w.t.Fatal(err)
		}
		w.e.Signal(id, "go", json.RawMessage("1"))
		wait(w.t, w.e, id)
	}
}

func (w *rsWorld) claim(g int, owner string) (string, error) {
	c, ok, err := w.e.ClaimWorkflow(context.Background(), rsWID, owner, 1000*time.Hour)
	switch {
	case err != nil:
		return "", err
	case !ok:
		return "", errors.New("W could not be claimed")
	case c.Run.Generation != w.wGens[g]:
		return "", fmt.Errorf("claimed W's generation %s, not run %d's", c.Run.Generation, g)
	}
	return c.Token, nil
}

func rsOwner(g int) string { return "drive-" + strconv.Itoa(g) }

// newRSWorld sets the model's initial state up on an engine.
func newRSWorld(t *testing.T, rule rsRule, d, cs string) *rsWorld {
	t.Helper()
	m, ok := newRSModel(rule, d, cs)
	if !ok {
		t.Fatalf("no initial state %s %s", d, cs)
	}
	w := &rsWorld{t: t, st: newSharedStorage(), m: m, v: newRSView(), nextR: 4, stats: map[string]int{}}
	w.open()
	t.Cleanup(func() { w.e.Close() })
	if !rule.legacyChild {
		w.wGens[1] = w.mustSubmit(rsWID, rsWorkflowInput("x"), "", "", true).Generation
		if cs != "none" {
			res := w.mustSubmit(rsCID, rsChildInput("a", false), rsWID, w.wGens[1], false)
			w.cGens[1], w.lastK = res.Generation, 1
			w.cInfo[1] = rsCRun{sin: "a", pg: 1}
		}
	} else {
		w.wGens[1] = w.mustSubmit(rsWID, rsWorkflowInput("x"), "", "", true).Generation
		w.cancelTree(rsWID)
		w.forget()
		w.wGens[2] = w.mustSubmit(rsWID, rsWorkflowInput("x"), "", "", true).Generation
		p, err := w.e.planForSubmit(inputdigest.PlanWorkflow)
		if err != nil {
			t.Fatal(err)
		}
		w.e.Close()
		// C, as a kairod before ADR 0103 wrote it: no parent generation.
		g, err := newRunGen()
		if err != nil {
			t.Fatal(err)
		}
		rec := encodeStart(nil, &startMeta{RunID: rsCID, Gen: g, Parent: rsWID, Plan: p.Name, PlanHash: p.Hash, Tenant: "t", Tier: TierFile})
		if rec[0] != recStartV2 {
			t.Fatalf("a child without a parent generation is written as before ADR 0103: %d", rec[0])
		}
		ev := encodeEvent(nil, rsCID, &core.Event{Kind: core.EvStart, At: w.st.config().Now().UnixMilli(), Data: rsChildInput("a", false)})
		for _, r := range [][]byte{rec, ev} {
			if err := w.st.sink("file-0").Append(wal.Frame(nil, r)); err != nil {
				t.Fatal(err)
			}
		}
		w.open()
		w.cGens[1], w.lastK = g.public(), 1
		w.cInfo[1] = rsCRun{sin: "a"}
		if !unreached(t, w.e, rsCID) {
			t.Fatal("C is reached by the restart")
		}
		w.mustSubmit(rsCID, rsChildInput("a", false), rsWID, w.wGens[2], false)
		if unreached(t, w.e, rsCID) {
			t.Fatal("C is not reached by its replay of W's run there")
		}
	}
	if cs == "done" {
		w.finish(rsCID)
	}
	if d == "parked" {
		g := m.w.gen
		token, err := w.claim(g, "setup")
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := w.e.ReleaseWorkflow(context.Background(), rsWID, "setup", token, false); err != nil || !ok {
			t.Fatalf("W not parked: %v %v", ok, err)
		}
	}
	if cs != "none" {
		w.v.startC[1], w.v.originC[1], w.v.madeUnder[1] = "a", "replay", m.w.gen
	}
	if rule.legacyChild {
		w.v.drv[1] = rsDrive{pc: "begin"}
	}
	w.last = fmt.Sprintf("init %s %s", d, cs)
	w.observe()
	w.compare()
	return w
}

func (w *rsWorld) gen(gens [3]string, g, what string) int {
	for i := 1; i < len(gens); i++ {
		if gens[i] != "" && gens[i] == g {
			return i
		}
	}
	w.t.Fatalf("%s: %s's generation %q is none of %q", w.last, what, g, gens)
	return 0
}

func (w *rsWorld) parentGen(g runGen) int {
	if g.legacy() {
		return 0
	}
	return w.gen(w.wGens, g.public(), "C's parent run")
}

func rsStatus(s string) string {
	switch s {
	case "running":
		return "running"
	case "completed":
		return "done"
	case "cancelled":
		return "cancelled"
	}
	return "?" + s
}

// get reads run id; ok is false when there is none.
func (w *rsWorld) get(id string) (RunInfo, bool) {
	ri, err := w.e.Get(context.Background(), id)
	if errors.Is(err, ErrUnknownRun) {
		return RunInfo{}, false
	}
	if err != nil {
		w.t.Fatalf("%s: get %s: %v", w.last, id, err)
	}
	return ri, true
}

// startInput reads a running run's request and mark.
func (w *rsWorld) startInput(id string) (string, bool) {
	ri, err := w.e.GetInput(context.Background(), id)
	if err != nil {
		w.t.Fatalf("%s: the input of %s: %v", w.last, id, err)
	}
	r, ok := inputdigest.ReadStartRecord(ri.Input)
	var in string
	if !ok || json.Unmarshal(r.Input, &in) != nil {
		w.t.Fatalf("%s: the start record of %s: %s", w.last, id, ri.Input)
	}
	return in, r.ExternalParent
}

// observe reads W, its drive and C from the engine into w.v.
func (w *rsWorld) observe() {
	w.t.Helper()
	ctx := context.Background()
	w.v.w = rsNoW
	if ri, ok := w.get(rsWID); ok {
		w.v.w.gen = w.gen(w.wGens, ri.Generation, "W")
		w.v.w.status, w.v.w.sin = rsStatus(ri.Status), "x"
		if w.v.w.status == "running" {
			w.v.w.sin, _ = w.startInput(rsWID)
			cands, err := w.e.DriveCandidates(ctx)
			if err != nil {
				w.t.Fatal(err)
			}
			w.v.w.drive = "?"
			for _, cd := range cands {
				if cd.Run.RunID != rsWID {
					continue
				}
				switch {
				case cd.Until > 0:
					w.v.w.drive = "claimed"
				case cd.Ready:
					w.v.w.drive = "ready"
				default:
					w.v.w.drive = "parked"
				}
			}
		}
	}
	w.v.c = rsNoC
	if ri, ok := w.get(rsCID); ok {
		k := w.gen(w.cGens, ri.Generation, "C")
		w.v.c = w.cInfo[k]
		w.v.c.k, w.v.c.status = k, rsStatus(ri.Status)
		if w.v.c.status == "running" {
			w.v.c.sin, w.v.c.ext = w.startInput(rsCID)
			w.v.c.pg = w.parentGen(ri.parentGen)
			w.v.c.unreached, w.v.c.inflight = ri.unreached, !ri.unreached
		}
	}
}

// compare checks what the engine did against the reference, and the
// invariants on what it did.
func (w *rsWorld) compare() {
	w.t.Helper()
	want := w.m.observable()
	if !reflect.DeepEqual(want, w.v) {
		w.t.Fatalf("after %s the engine is not the model:\n engine %+v\n  model %+v", w.last, w.v, want)
	}
	// W's children: C while it runs, none without C. A finished child is
	// not compared: after a restart, Children leaves it out once an earlier
	// run of the parent's id finished (its marker; not ADR 0103's).
	if w.v.w.status == "running" && (w.v.c.status == "running" || w.v.c.status == "none") {
		kids, err := w.e.Children(context.Background(), rsWID)
		if err != nil {
			w.t.Fatal(err)
		}
		var ids []string
		for _, k := range kids {
			ids = append(ids, k.RunID)
		}
		want := ""
		if w.v.c.status != "none" {
			want = rsCID
		}
		if got := strings.Join(ids, ","); got != want {
			w.t.Fatalf("after %s W's children are %q; C is %s", w.last, got, w.v.c.status)
		}
	}
	for _, inv := range rsSafety(w.m.rule) {
		if !w.v.holds(inv) {
			w.t.Fatalf("after %s the engine breaks %s: %+v", w.last, inv, w.v)
		}
	}
}

// release hands g's claim back without retry. The engine takes it only
// while g's run is there and its lease held, as the model's Release.
func (w *rsWorld) release(g int) {
	w.t.Helper()
	want := w.v.w.gen == g && w.v.w.status == "running" && w.tokens[g] != ""
	ok := false
	if w.tokens[g] != "" {
		var err error
		ok, err = w.e.ReleaseWorkflow(context.Background(), rsWID, rsOwner(g), w.tokens[g], false)
		if err != nil {
			w.t.Fatal(err)
		}
	}
	if ok != want {
		w.t.Fatalf("%s: the release of run %d's claim taken %v, want %v", w.last, g, ok, want)
	}
	w.tokens[g] = ""
	w.v.drv[g] = rsNoDrive
}

// submitC submits C's id as x with q, and records what the engine did.
func (w *rsWorld) submitC(x int, q rsSub) {
	w.t.Helper()
	pre := w.v
	parent, parentGen := "", ""
	if q.par == "w" {
		parent = rsWID
		if q.pgen != 0 {
			parentGen = w.wGens[q.pgen]
		}
	}
	res, err := w.submit(rsCID, rsChildInput(q.in, q.ext), parent, parentGen, false)
	switch {
	case err == nil && !res.Existing:
		k := w.lastK + 1
		w.lastK, w.cGens[k] = k, res.Generation
		ri, ok := w.get(rsCID)
		if !ok || ri.Generation != res.Generation {
			w.t.Fatalf("%s: C made, not there: %+v", w.last, ri)
		}
		pg := w.parentGen(ri.parentGen)
		w.cInfo[k] = rsCRun{sin: q.in, ext: q.ext, pg: pg}
		w.v.startC[k], w.v.originC[k], w.v.madeUnder[k] = q.in, "external", q.tgen
		if q.who == "drive" {
			w.v.originC[k] = "replay"
		}
		w.v.made[rsMade{k, q.tgen, pg, q.pgen != 0}] = true
		w.v.effects[rsEffect{k, 0}] = true
		q.st, q.seen = "created", k
		w.stats["created"]++
	case err == nil:
		q.st, q.seen = "joined", w.gen(w.cGens, res.Generation, "C joined")
		w.v.verdicts[rsVerdict{x, "match", q.seen, false}] = true
		w.stats["joined"]++
	case errors.Is(err, ErrParentUnavailable):
		q.st = "refused"
		if pre.c.status == "none" {
			w.v.verdicts[rsVerdict{x, "parent", 0, pre.w.gen == q.tgen && pre.w.status == "running"}] = true
		} else {
			q.seen = pre.c.k
			w.v.verdicts[rsVerdict{x, "parent", pre.c.k, false}] = true
		}
		w.stats["refused: parent"]++
	case errors.Is(err, ErrRequestMismatch):
		q.st, q.seen = "refused", pre.c.k
		w.v.verdicts[rsVerdict{x, "request", pre.c.k, false}] = true
		w.stats["refused: request"]++
	default:
		w.t.Fatalf("%s: %+v %v", w.last, res, err)
	}
	w.v.subs[x] = q
	w.observe()
	if pre.c.status == "running" && pre.c.unreached && w.v.c.k == pre.c.k && w.v.c.status == "running" && !w.v.c.unreached {
		w.v.changes[rsChange{x, "C", pre.c.k, "reach"}] = true
		w.v.effects[rsEffect{pre.c.k, x}] = true
		w.stats["reached"]++
	} else if pre.c.status == "running" && pre.c.unreached && q.st == "joined" {
		w.stats["joined, left unreached"]++
	}
}

// submitW submits W's id with request in. inner, if any, is applied
// between the check of the submission and the change it makes.
func (w *rsWorld) submitW(in string, inner [][]any) {
	w.t.Helper()
	pre := w.v.w
	fired := false
	if inner != nil {
		testBeforeResume = func(id string) {
			if id != rsWID || fired {
				return
			}
			fired = true
			for _, op := range inner {
				if !w.apply(op) {
					w.t.Fatalf("across: %v not enabled", op)
				}
			}
			pre = w.v.w
		}
		defer func() { testBeforeResume = nil }()
	}
	res, err := w.submit(rsWID, rsWorkflowInput(in), "", "", true)
	if inner != nil && !fired {
		w.t.Fatalf("across: W's submission was not checked before it changed W: %+v %v", res, err)
	}
	sb := rsNoSub
	sb.t, sb.in, sb.who = "W", in, "out"
	switch {
	case err == nil && res.Existing:
		sb.st, sb.seen = "joined", w.gen(w.wGens, res.Generation, "W joined")
		w.v.verdicts[rsVerdict{1, "match", sb.seen, false}] = true
	case errors.Is(err, ErrRequestMismatch):
		sb.st, sb.seen = "refused", pre.gen
		w.v.verdicts[rsVerdict{1, "request", pre.gen, false}] = true
	default:
		w.t.Fatalf("%s: %+v %v", w.last, res, err)
	}
	w.v.subs[1] = sb
	w.observe()
	if pre.drive == "parked" && w.v.w.drive == "ready" {
		w.v.changes[rsChange{1, "W", w.v.w.gen, "unpark"}] = true
		w.stats["unparked"]++
	}
}

// exec applies op to the engine, recording what it did in w.v.
func (w *rsWorld) exec(op []any) {
	w.t.Helper()
	ctx := context.Background()
	switch op[0].(string) {
	case "submit-w":
		w.submitW(op[1].(string), nil)
	case "submit-e":
		x, named, in := rsInt(op[1]), op[2].(string) == "named", op[3].(string)
		q := rsNoSub
		q.t, q.in, q.ext, q.who = "C", in, named, "out"
		if named {
			q.par, q.tgen = "w", w.v.w.gen
			if !w.m.rule.oldOutside {
				q.pgen = w.v.w.gen
			}
		}
		w.submitC(x, q)
	case "reach":
		g := rsInt(op[1])
		x := w.nextR
		w.nextR++
		q := rsNoSub
		q.t, q.in, q.par, q.tgen, q.who = "C", "a", "w", g, "drive"
		if !w.m.rule.oldGens[g] {
			q.pgen = g
		}
		w.submitC(x, q)
		w.v.drv[g].pc, w.v.drv[g].k = "stop", w.v.subs[x].seen
		if st := w.v.subs[x].st; st == "joined" || st == "created" {
			w.v.drv[g].pc = "at"
		}
	case "return":
		x := rsInt(op[1])
		sb := w.v.subs[x]
		id, gens := rsCID, w.cGens
		if sb.t == "W" {
			id, gens = rsWID, w.wGens
		}
		cur, fin := 0, false
		if ri, ok := w.get(id); ok {
			cur = w.gen(gens, ri.Generation, id)
			fin = ri.Status == "completed" || ri.Status == "cancelled"
		}
		switch {
		case cur != sb.seen:
			w.v.subs[x].st = "lost"
		case fin:
			w.v.subs[x].st = "returned"
			w.v.returns[rsReturn{x, sb.seen, cur}] = true
		default:
			w.t.Fatalf("%s: run %d not finished", w.last, sb.seen)
		}
	case "claim":
		g := rsInt(op[1])
		token, err := w.claim(g, rsOwner(g))
		if err != nil {
			w.t.Fatalf("%s: %v", w.last, err)
		}
		w.tokens[g] = token
		w.v.drv[g] = rsDrive{pc: "begin", lease: true}
	case "park", "stop":
		w.release(rsInt(op[1]))
	case "after":
		g := rsInt(op[1])
		d := w.v.drv[g]
		lease := false
		if w.tokens[g] != "" {
			_, ok, err := w.e.RenewWorkflow(ctx, rsWID, rsOwner(g), w.tokens[g], 1000*time.Hour)
			if err != nil {
				w.t.Fatal(err)
			}
			lease = ok
		}
		ri, there := w.get(rsCID)
		done := there && ri.Status == "completed" && ri.Generation == w.cGens[d.k]
		if lease && w.v.w.gen == g && w.v.w.status == "running" && done {
			w.finish(rsWID)
			w.tokens[g] = ""
			w.v.drv[g] = rsNoDrive
			w.v.taken[rsTaken{g, d.k, w.gen(w.cGens, ri.Generation, "C taken")}] = true
			w.stats["W completed"]++
		} else {
			w.release(g)
		}
	case "call-done":
		w.finish(rsCID)
	case "restart":
		w.e.Close()
		w.open()
		for g := range w.tokens {
			w.tokens[g] = ""
			w.v.drv[g].lease = false
		}
	case "cancel":
		if w.v.c.status == "running" {
			w.cancelTree(rsCID)
		}
		w.cancelTree(rsWID)
	case "remove":
		w.forget()
	case "new-gen":
		res := w.mustSubmit(rsWID, rsWorkflowInput("x"), "", "", true)
		if res.Existing {
			w.t.Fatalf("%s: W's id not made again: %+v", w.last, res)
		}
		w.wGens[2] = res.Generation
	default:
		w.t.Fatalf("unknown operation %v", op)
	}
	if op[0] != "submit-w" && op[0] != "submit-e" && op[0] != "reach" {
		w.observe()
	}
}

// rsAcross is the operations "across" applies between the check of W's
// submission and its change: W's run cancelled, removed and made again,
// and then claimed and parked as many as n says.
func rsAcross(n int) [][]any {
	ops := [][]any{{"cancel"}, {"remove"}, {"new-gen"}}
	if n > 0 {
		ops = append(ops, []any{"claim", 2})
	}
	if n > 1 {
		ops = append(ops, []any{"park", 2})
	}
	return ops
}

// apply applies op if the reference enables it, and checks the engine
// against it: ok, it ran.
func (w *rsWorld) apply(op []any) bool {
	w.t.Helper()
	if op[0] == "across" {
		inner := rsAcross(rsInt(op[1]))
		ref := w.m.clone()
		for _, o := range append(inner, []any{"submit-w", "x"}) {
			if !ref.step(o) {
				return false
			}
		}
		last := w.prefix + fmt.Sprint(op...)
		w.last = last
		w.submitW("x", inner)
		if !w.m.step([]any{"submit-w", "x"}) {
			w.t.Fatal("across: the submission is not enabled after the operations")
		}
		w.last = last
		w.stats["across"]++
		w.compare()
		return true
	}
	ref := w.m.clone()
	if !ref.step(op) {
		return false
	}
	w.last = w.prefix + fmt.Sprint(op...)
	w.exec(op)
	w.m = ref
	w.compare()
	return true
}

// ---- the traces ----

// The traces of scripts/qualification/tlc-sdk-resubmit-reach.sh: the
// rule TLC found each under, the invariant it breaks (a witness's: what it
// names happened), and, for a rule turned down, the step (its index in the
// trace, init 0) where the adopted rule first answers otherwise.
var rsTraces = []struct {
	file      string
	rule      rsRule
	invariant string
	diverge   int // 0: a witness of the adopted rule
}{
	{"sdk-resubmit-draft65-wakes.json", rsDraft65(), "NotWokenAndCompleted", 0},
	{"sdk-resubmit-draft65-reaches.json", rsDraft65(), "NotReachedAndCompleted", 0},
	{"sdk-resubmit-draft65-external.json", rsDraft65(), "NotExternalReachedAndCompleted", 0},
	{"sdk-resubmit-draft65-omitted.json", rsDraft65(), "NotOmittedReachedExternal", 0},
	{"sdk-resubmit-draft65-old-reaches.json", rsWith(rsDraft65(), func(r *rsRule) { r.oldGens[1], r.oldOutside = true, true }), "NotOldReachedAndCompleted", 0},
	{"sdk-resubmit-draft65-legacy-reaches.json", rsWith(rsDraft65(), func(r *rsRule) { r.legacyChild = true }), "NotReachedAndCompleted", 0},
	// Today: an omitted parent passes; named, by its id.
	{"sdk-resubmit-no-today-reach.json", rsRule{parentCheck: "none", makeChecksGen: true, byOrigin: true, legacy: "current"}, "ChildGoesOnOnlyWhenReached65", 2},
	{"sdk-resubmit-no-today-made.json", rsRule{parentCheck: "none", legacy: "current"}, "ChildMadeUnderItsParent", 5},
	// By the parent's id only.
	{"sdk-resubmit-no-id-reach.json", rsRule{parentCheck: "id", byOrigin: true, legacy: "current"}, "ChildGoesOnOnlyWhenReached65", 5},
	{"sdk-resubmit-no-id-made.json", rsRule{parentCheck: "id", byOrigin: true, legacy: "current"}, "ChildMadeUnderItsParent", 5},
	// The origin not told apart.
	{"sdk-resubmit-no-no-origin-reach.json", rsRule{parentCheck: "gen", makeChecksGen: true, legacy: "current"}, "ChildGoesOnOnlyWhenReached65", 2},
	// A child without a parent generation, by the parent's id (Legacy "id").
	{"sdk-resubmit-no-legacy-id-reach.json", rsWith(rsDraft65(), func(r *rsRule) { r.legacyChild, r.legacy = true, "id" }), "ChildGoesOnOnlyWhenReached65", 2},
}

func rsWith(r rsRule, f func(*rsRule)) rsRule {
	f(&r)
	return r
}

// rsAdopted is the rule kairod implements, in the configuration of r (its
// old SDKs and legacy child).
func rsAdopted(r rsRule) rsRule {
	a := rsDraft65()
	a.oldGens, a.oldOutside, a.legacyChild = r.oldGens, r.oldOutside, r.legacyChild
	a.parentFirst = true
	return a
}

func TestResubmitReachQualificationModel(t *testing.T) {
	dir := filepath.Join("..", "sdk", "testdata", "models", "resubmit")
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(rsTraces) {
		t.Fatalf("%d traces in %s, %d replayed here", len(files), dir, len(rsTraces))
	}
	for _, tr := range rsTraces {
		t.Run(tr.file, func(t *testing.T) {
			b, err := os.ReadFile(filepath.Join(dir, tr.file))
			if err != nil {
				t.Fatalf("the TLC trace %s is required: %v", tr.file, err)
			}
			var ops [][]any
			if err := json.Unmarshal(b, &ops); err != nil || len(ops) < 2 || ops[0][0] != "init" {
				t.Fatalf("the TLC trace %s: %v %v", tr.file, ops, err)
			}
			d, cs := ops[0][1].(string), ops[0][2].(string)
			last := len(ops) - 1
			// The Go reference is the TLA one: under the trace's own rule
			// every step is enabled, and its invariant breaks at the last.
			theirs, ok := newRSModel(tr.rule, d, cs)
			if !ok {
				t.Fatalf("init %s %s", d, cs)
			}
			for i, op := range ops[1:] {
				if !theirs.step(op) {
					t.Fatalf("step %d %v is not enabled under the trace's rule: the Go reference is not the model", i+1, op)
				}
				if theirs.holds(tr.invariant) != (i+1 < last) {
					t.Fatalf("step %d %v: %s holds %v under the trace's rule", i+1, op, tr.invariant, theirs.holds(tr.invariant))
				}
			}
			// The engine, by the adopted rule, step by step.
			theirs, _ = newRSModel(tr.rule, d, cs)
			w := newRSWorld(t, rsAdopted(tr.rule), d, cs)
			diverge := 0
			for i, op := range ops[1:] {
				theirs.step(op)
				if !w.apply(op) {
					t.Fatalf("step %d %v is not enabled by the adopted rule", i+1, op)
				}
				if diverge == 0 && !reflect.DeepEqual(theirs.observable(), w.v) {
					diverge = i + 1
					t.Logf("step %d %v: the engine answers otherwise than %s's rule: engine %v; that rule %v",
						diverge, op, tr.file, rsFacts(&w.v), rsFacts(&theirs.rsView))
				}
			}
			if tr.diverge == 0 {
				// A witness: what it names happened on the engine.
				if diverge != 0 || w.v.holds(tr.invariant) {
					t.Fatalf("the witness %s did not happen on the engine (diverged at step %d): %+v", tr.invariant, diverge, w.v)
				}
				return
			}
			// A counterexample: the engine holds what the rule turned down
			// breaks, having answered otherwise where the adopted rule does.
			if diverge != tr.diverge {
				t.Fatalf("the engine answered otherwise from step %d, want %d", diverge, tr.diverge)
			}
			if !w.v.holds(tr.invariant) {
				t.Fatalf("the engine breaks %s: %+v", tr.invariant, w.v)
			}
			t.Logf("last step %v: engine %v", ops[last], rsFacts(&w.v))
		})
	}
	t.Run("seeds", func(t *testing.T) {
		n := 30
		if v, err := strconv.Atoi(os.Getenv("KAIRO_MODEL_SEEDS")); err == nil {
			n = v
		}
		var ops [][]any
		for _, in := range []string{"x", "y"} {
			ops = append(ops, []any{"submit-w", in})
		}
		for _, x := range []int{2, 3} {
			for _, mode := range []string{"named", "omitted"} {
				for _, in := range []string{"a", "b"} {
					ops = append(ops, []any{"submit-e", x, mode, in})
				}
			}
		}
		for _, x := range []int{1, 2, 3} {
			ops = append(ops, []any{"return", x})
		}
		for _, g := range []int{1, 2} {
			for _, o := range []string{"claim", "park", "reach", "after", "stop"} {
				ops = append(ops, []any{o, g})
			}
		}
		ops = append(ops, []any{"call-done"}, []any{"call-done"}, []any{"cancel"}, []any{"remove"}, []any{"new-gen"},
			[]any{"across", 0}, []any{"across", 1}, []any{"across", 2})
		// Weighted toward reaches: a restart (C unreached after it), then
		// submissions of C's request.
		for range 4 {
			ops = append(ops, []any{"restart"}, []any{"reach", 1}, []any{"reach", 2})
		}
		for _, x := range []int{2, 3} {
			for _, mode := range []string{"named", "omitted"} {
				ops = append(ops, []any{"submit-e", x, mode, "a"})
			}
		}
		steps := 0
		stats := map[string]int{}
		for seed := range n {
			rng := rand.New(rand.NewPCG(uint64(seed), 0x103))
			rule := rsDraft65()
			switch seed % 4 {
			case 2:
				rule.oldGens[1], rule.oldOutside = true, true
			case 3:
				rule.legacyChild = true
			}
			rule.parentFirst = true
			d := []string{"ready", "parked"}[rng.IntN(2)]
			css := []string{"none", "running", "done"}
			if rule.legacyChild {
				css = css[1:]
			}
			cs := css[rng.IntN(len(css))]
			w := newRSWorld(t, rule, d, cs)
			done := []string{fmt.Sprintf("init %s %s", d, cs)}
			for tries := 0; tries < 300 && len(done) < 16; tries++ {
				op := ops[rng.IntN(len(ops))]
				// Operations the model does not enable are skipped, as a
				// generator over enabled steps would.
				w.prefix = fmt.Sprintf("seed %d (%s), then ", seed, strings.Join(done, ", "))
				if w.apply(op) {
					done = append(done, fmt.Sprint(op...))
					steps++
				}
			}
			w.e.Close()
			for k, v := range w.stats {
				stats[k] += v
			}
		}
		t.Logf("%d seeds, %d steps: %v", n, steps, stats)
		if n >= 30 {
			// What the seeds are for happened: made, joined, reached, refused
			// for either reason, and checked across W's run made again.
			for _, k := range []string{"created", "joined", "reached", "joined, left unreached", "refused: parent", "refused: request", "unparked", "W completed", "across"} {
				if stats[k] == 0 {
					t.Errorf("the seeds never %s", k)
				}
			}
		}
	})
}

// rsFacts says what a view's submissions did, in order of their ids.
func rsFacts(v *rsView) string {
	var b strings.Builder
	for x := 1; x < len(v.subs); x++ {
		s := v.subs[x]
		if s.st == "idle" {
			continue
		}
		fmt.Fprintf(&b, "[%d %s by %s, parent %s gen %d: %s, seen %d", x, s.in, s.who, s.par, s.pgen, s.st, s.seen)
		for e := range v.effects {
			if e.by == x {
				fmt.Fprintf(&b, ", reached C %d", e.k)
			}
		}
		b.WriteString("] ")
	}
	for m := range v.made {
		fmt.Fprintf(&b, "[C %d made for W %d under W %d] ", m.k, m.meant, m.under)
	}
	return strings.TrimSpace(b.String())
}
