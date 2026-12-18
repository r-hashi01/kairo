//go:build qualification

package engine

import (
	"fmt"
	"maps"
	"strconv"
)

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
	out    string // its result, once done (rsWOut)
}

type rsCRun struct {
	k                   int
	status, sin         string
	ext                 bool
	pg                  int
	unreached, inflight bool
	out                 string // its result, once done (rsCOut)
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

type rsReturn struct {
	x, of, from int
	out         string // the result given back
}

type rsTaken struct {
	g, of, from int
	out         string // C's result W completed with
}

// rsCOut is the result C's generation k finishes with; rsWOut, W's run g's,
// completed with C's result cout. Each generation's is its own, so that a
// result taken or given back of another, or changed, is seen.
func rsCOut(k int) string { return `{"c":` + strconv.Itoa(k) + `}` }

func rsWOut(g int, cout string) string { return `{"took":` + cout + `,"w":` + strconv.Itoa(g) + `}` }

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
		if cs == "done" {
			m.c.out = rsCOut(1)
		}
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
		cur, fin, out := m.c.k, m.c.status == "done" || m.c.status == "cancelled", m.c.out
		if sb.t == "W" {
			cur, fin, out = m.w.gen, m.w.status == "done" || m.w.status == "cancelled", m.w.out
		}
		switch {
		case cur != sb.seen:
			m.subs[x].st = "lost"
		case fin:
			m.subs[x].st = "returned"
			m.returns[rsReturn{x, sb.seen, cur, out}] = true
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
			m.w.status, m.w.drive, m.w.out = "done", "none", rsWOut(g, m.c.out)
			m.drv[g] = rsNoDrive
			m.taken[rsTaken{g, d.k, m.c.k, m.c.out}] = true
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
		m.c.status, m.c.inflight, m.c.out = "done", false, rsCOut(m.c.k)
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
				v.c.k == ch.n && v.c.status == "done" && v.returns[rsReturn{ch.x, ch.n, ch.n, v.c.out}]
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
