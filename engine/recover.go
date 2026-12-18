package engine

import (
	"cmp"
	"errors"
	"fmt"
	"log"
	"math"
	"slices"
	"strings"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/seal"
	"github.com/r-hashi01/kairo/timerwheel"
)

type lsnEvent struct {
	lsn uint64
	ev  *core.Event
}

type recovered struct {
	meta     *startMeta
	tier     Tier
	startLSN uint64 // 0 if the start record was retired
	cpLSN    uint64 // snapshot LSN of the latest checkpoint record
	cpRec    uint64 // LSN of that record
	events   []lsnEvent
	// cleanups: its latest checkpoint record was written by a version that
	// writes cleanup records (ADR 0090). cleanup: LSN of its cleanup
	// record, 0 if none.
	cleanups bool
	cleanup  uint64
	// abandoned: LSN of its abandonment record (ADR 0094), 0 if none;
	// abandonAt: when it was abandoned (unix ms).
	abandoned uint64
	abandonAt int64
	// ownLog: it has no generation, and one of its id without one, in
	// another tier, is abandoned, or its snapshot's key is that of data
	// kept for another run (sharedWith, ADR 0096): whose state is at that
	// key cannot be told. It is restored from its own records only, and
	// never writes a snapshot (ADR 0095). sharedSnap: its start record is
	// retired and that shared snapshot is there.
	ownLog, sharedSnap bool
	sharedWith         string
}

// cleanedUp: a cleanup record of the run follows its latest checkpoint
// record (or its start record): its state is no longer needed (ADR 0090).
func (x *recovered) cleanedUp() bool { return x.cleanup != 0 && x.cleanup > x.cpRec }

// recover rebuilds the shard's runs from its logs and snapshots, then
// applies EvRecover to each unfinished run so in-flight work is re-issued
// (or stopped for review, for real steps whose outcome is unknown).
//
// A run is found through its start record or, once that was retired,
// through a checkpoint record (ADR 0016). Its state is the snapshot (if
// any) plus its events after the snapshot's LSN, which retention keeps for
// every live run (and for finished runs until their snapshot is deleted).
// A run found without a start record and without a snapshot finished, and
// is skipped.
//
// The records of one log are in the order they were written, so a later
// start (or a checkpoint of another generation) of an id in it is a later
// run, and an event belongs to the run of its id last found in its log.
// The logs of the tiers are independent: nothing orders a run in one
// before a run in another (ADR 0092). An id found in several tiers is
// settled by resolveGenerations.
//
// Start reads every shard's logs first (loadRecovery), so that every run
// named to be abandoned is checked before any abandonment is logged (ADR
// 0094), then restores each shard's runs (recover).

// recovery is what a shard's logs say, read before any shard restores a
// run or logs an abandonment.
type recovery struct {
	order []string
	cands map[string][]*recovered
	regen [tierCount]uint64
	// picks: the runs of each id to abandon now, checked.
	picks map[string][]*recovered
	// superseded: abandoned runs a later run of their id followed in
	// their log.
	superseded map[string][]*recovered
}

// loadRecovery reads the shard's logs and done log, and checks the runs
// named to be abandoned. Nothing is restored, and no log is written.
func (s *shard) loadRecovery() (*recovery, error) {
	var order []string
	seen := map[string]bool{}
	superseded := map[string][]*recovered{}
	cands := map[string][]*recovered{}
	var read []*recovered       // every run read, before any is dropped
	var replaced []*recovered   // runs a later start of their id replaced in the same log
	var first [tierCount]uint64 // first retained LSN per tier log
	for t, l := range s.logs {
		if l == nil {
			continue
		}
		cur := map[string]*recovered{}
		get := func(m *startMeta) *recovered {
			s.e.observeCreationOrder(m.CreationOrder)
			x := cur[m.RunID]
			if x != nil && x.meta.Gen != m.Gen && x.abandoned != 0 {
				// A later run of the id in this log (the abandoned one's
				// answer expired): the abandoned one is not a candidate, but
				// its notice and its records are still kept (ADR 0094, 0095).
				superseded[m.RunID] = append(superseded[m.RunID], x)
			}
			if x == nil || x.meta.Gen != m.Gen {
				x = &recovered{meta: m, tier: Tier(t)}
				cur[m.RunID] = x
				read = append(read, x)
				if !seen[m.RunID] {
					seen[m.RunID] = true
					order = append(order, m.RunID)
				}
			}
			return x
		}
		err := l.sink.ReadAll(func(lsn uint64, rec []byte) error {
			if first[t] == 0 {
				first[t] = lsn
			}
			r, err := decodeRecord(rec)
			if err != nil {
				return err
			}
			switch r.kind {
			case recStart, recInitialStart:
				// A start record begins a new run even if an earlier run
				// used the same id: forget that run's records, after noting
				// what it was (ADR 0096: its checkpoint may be evidence).
				x := get(r.meta)
				if x.cpRec != 0 || x.startLSN != 0 {
					earlier := *x
					replaced = append(replaced, &earlier)
				}
				*x = recovered{meta: r.meta, tier: Tier(t), startLSN: lsn}
				for _, ev := range r.events {
					x.events = append(x.events, lsnEvent{lsn: lsn, ev: ev})
				}
			case recCheckpoint:
				x := get(r.meta)
				if r.snapLSN >= x.cpLSN {
					x.meta, x.cpLSN, x.cpRec, x.cleanups = r.meta, r.snapLSN, lsn, r.cleanups
				}
			case recCleanup:
				if x := cur[r.runID]; x != nil && x.meta.Gen == r.gen {
					x.cleanup = lsn
				}
			case recAbandon:
				if x := cur[r.runID]; x != nil && x.meta.Gen == r.gen {
					x.abandoned, x.abandonAt = lsn, r.at
				}
			case recEvent, recEventV2:
				if x := cur[r.runID]; x != nil {
					x.events = append(x.events, lsnEvent{lsn: lsn, ev: r.ev})
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		for _, id := range order {
			if x := cur[id]; x != nil {
				cands[id] = append(cands[id], x)
			}
		}
		next := l.sink.Next()
		if first[t] == 0 {
			first[t] = next
		}
		l.lsn, l.durable, l.retired = next-1, next-1, first[t]
	}
	s.now = s.e.cfg.Now().UnixMilli()
	for _, x := range slices.Concat(read, replaced) {
		s.e.noteRead(x)
	}
	if err := s.noteUncleaned(read, replaced); err != nil {
		return nil, err
	}
	if s.doneLog != nil {
		if err := s.recoverMarkers(); err != nil {
			return nil, fmt.Errorf("done log: %w", err)
		}
	}
	rc := &recovery{order: order, cands: cands, superseded: superseded, picks: map[string][]*recovered{}}
	// Traces the feed's subscriptions have not acknowledged are produced
	// again from the events (ADR 0034).
	for t := range rc.regen {
		rc.regen[t] = math.MaxUint64
		if h := s.e.feed; h != nil && Tier(t) >= TierFile {
			rc.regen[t] = h.regenerateFrom(s.id, Tier(t))
		}
	}
	// The data of the runs abandoned before, still in the logs, is kept
	// from any shard's cleanup from here on, by its keys (protects).
	for _, id := range order {
		for _, x := range slices.Concat(cands[id], superseded[id]) {
			if x.abandoned != 0 {
				s.e.keepRunData(id, x.meta.Gen)
			}
		}
	}
	return rc, nil
}

// pickAll checks the runs named to be abandoned, after every shard has
// read its logs and marked its runs whose keys are shared (markSharedKeys).
func (s *shard) pickAll(rc *recovery) error {
	order, cands, seen := rc.order, rc.cands, map[string]bool{}
	for _, id := range order {
		seen[id] = true
	}
	named := map[string][]AbandonRun{}
	for _, a := range s.e.cfg.Abandon {
		if s.e.shardFor(a.RunID) == s {
			named[a.RunID] = append(named[a.RunID], a)
		}
	}
	for id, ns := range named {
		if !seen[id] {
			for _, n := range ns {
				log.Printf("kairo: shard %d: run %s, named to be abandoned, is not in the logs", s.id, n)
			}
		}
	}
	for _, id := range order {
		pick, err := s.pickNamed(id, cands[id], named[id])
		if err != nil {
			return err
		}
		rc.picks[id] = pick
		for _, x := range pick {
			s.e.keepRunData(id, x.meta.Gen)
		}
		// A run whose snapshot's key is kept for another, not named, that
		// would need that snapshot stops Start before any abandonment is
		// logged (markSharedKeys).
		for _, x := range cands[id] {
			if x.sharedWith != "" && !slices.Contains(pick, x) {
				if err := s.stateErr(id, x); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// recover logs the abandonments rc checked, then restores the shard's runs.
func (s *shard) recover(rc *recovery) error {
	order, cands, regen := rc.order, rc.cands, rc.regen
	// Abandonments first: their records go to the logs directly, before
	// restoring any run appends to them (ADR 0094, decision 3).
	for _, id := range order {
		for _, x := range rc.picks[id] {
			if err := s.logAbandon(id, x); err != nil {
				return err
			}
		}
	}
	// Preservation records first (ADR 0095): what they keep is not deleted
	// by restoring or cleaning up another run of the id. One that cannot be
	// written stops Start before any run is cleaned up; the next Start
	// writes it from the abandonment record already logged.
	for _, id := range order {
		for _, x := range append(slices.Clone(cands[id]), rc.superseded[id]...) {
			if x.abandoned == 0 {
				continue
			}
			if err := s.preserve(id, x); err != nil {
				return fmt.Errorf("run %s: writing its preservation record: %w", x.name(id), err)
			}
		}
	}
	// Runs found finished. Their snapshots and blobs are deleted only after
	// any missing marker is durable (ADR 0027).
	var unmarked []marker
	// Traces produced again, and the notices of abandoned runs, pushed to
	// the feed in the order of their log positions once every run is
	// handled: a subscriber acknowledging an entry acknowledges every
	// earlier position of its shard and tier, so one pushed after a later
	// one would be skipped (ADR 0034). The runs to recover apply EvRecover
	// after them: its traces have later positions.
	var regenerated []regenTraces
	var toRecover []*run
	// markers: x may write or drop its id's marker. With several
	// generations of an id, only the one the marker names may, or, if it
	// names none of them, those with a generation (a run without one is
	// earlier than all of them); never one the marker does not name while
	// it names another (ADR 0092).
	one := func(id string, x *recovered, markers bool) error {
		if x.cleanedUp() {
			// Its state is no longer needed (ADR 0090): not restored. What
			// its cleanup had not deleted yet goes now.
			if x.tier >= TierFile {
				if data, err := s.e.snaps.Get(snapKey(id, x.meta.Gen)); err == nil {
					if _, _, err := decodeSnapshot(data); err != nil {
						log.Printf("kairo: shard %d: run %s was cleaned up; its leftover snapshot was unreadable: %v", s.id, id, err)
					}
				}
			}
			if err := errors.Join(s.e.deleteSnap(id, x.meta.Gen), s.e.deleteBlobs(id, x.meta.Gen)); err != nil {
				return fmt.Errorf("run %s: deleting what its cleanup left: %w", id, err)
			}
			return nil
		}
		p, err := s.e.loadPlan(x.meta.Plan, x.meta.PlanHash)
		if err != nil {
			return fmt.Errorf("run %s: load plan %s@%s: %w", id, x.meta.Plan, x.meta.PlanHash, err)
		}
		if p == nil {
			return fmt.Errorf("run %s: %w: %s@%s", id, errPlanMissing, x.meta.Plan, x.meta.PlanHash)
		}
		st, from, haveSnap, unreadable, err := s.readSnapshot(id, x)
		if err != nil {
			return err
		}
		if err := x.stateErr(id, from, haveSnap, unreadable); err != nil {
			return err
		}
		if x.startLSN == 0 && !haveSnap {
			// Its checkpoint predates cleanup records: a run cleaned up and
			// one that lost its snapshot look the same. It is not restored,
			// as before, but its blobs are kept: a cleaned-up run has none
			// left (ADR 0090, decision 3).
			log.Printf("kairo: shard %d: run %s has no start record and no snapshot, and its checkpoint predates cleanup records: not restored; whether it was cleaned up cannot be verified; its blobs are kept", s.id, id)
			return nil
		}
		last := from
		var feedLast uint64 // last event that produced traces again
		startAt, lastAt := x.meta.Created, x.meta.Updated
		for _, le := range x.events {
			if le.ev.Kind == core.EvStart && startAt == 0 {
				startAt = le.ev.At
			}
			if le.lsn <= from {
				continue
			}
			last, lastAt = le.lsn, le.ev.At
			if le.lsn >= regen[x.tier] {
				var tr []core.Trace
				_, tr, _ = core.ApplyTraced(p, st, le.ev, nil, nil)
				if len(tr) > 0 {
					regenerated = append(regenerated, regenTraces{r: &run{id: id, gen: x.meta.Gen, tier: x.tier}, lsn: le.lsn, tr: tr})
					feedLast = le.lsn
				}
				continue
			}
			core.Apply(p, st, le.ev, nil)
		}
		if st.Status.Done() {
			if x.meta.Parent != "" {
				s.e.addRecoveredChild(x.meta.Parent, id, x.meta.ParentGen, true)
			}
			if x.tier < TierFile {
				if err := s.e.deleteBlobs(id, x.meta.Gen); err != nil {
					return fmt.Errorf("run %s: deleting blobs: %w", id, err)
				}
				return nil
			}
			if d := s.doneLog; d != nil && markers {
				// Its marker is the one that names its generation: then there
				// is nothing to do. A marker naming another generation is that
				// run's, which may be the only one left in the logs: it is not
				// touched (ADR 0092). A marker written before generations names
				// none: it is not taken as this run's, and this run gets one of
				// its own.
				if en, ok := d.idx.m[id]; !ok || !en.known {
					if at, due := s.markerDue(lastAt); due {
						m := marker{runID: id, parent: x.meta.Parent, workflow: x.meta.Workflow, meta: x.meta.Meta, creationOrder: x.meta.CreationOrder,
							created: startAt, updated: lastAt, at: at, status: st.Status.String(), run: x.meta.Gen, known: true,
							digest: digestOfRun(p.Name, st.Input)} // as when it finished (ADR 0102)
						if m.digest.form == 0 && x.meta.Parent != "" {
							m.graph = true // ADR 0104
						}
						if m.digest.form != 0 || m.graph {
							m.parentGen = x.meta.ParentGen
						}
						write := true
						if x.meta.Keep {
							// Its output before its marker, as when it
							// finished (ADR 0050). Its blobs are here unless
							// a marker was written: they go after it.
							if err := s.e.keepOutput(id, x.meta.Gen, last, st.Output); err != nil {
								log.Printf("kairo: run %s: keeping its output: %v", id, err)
								// Kept under a marker from before generations
								// and not kept again: that marker stays, so the
								// output is refused as unverified rather than
								// answered as trimmed (ADR 0092).
								write = !(ok && !en.known && en.kept)
							} else {
								m.kept, m.gen = true, last
							}
						}
						if write {
							unmarked = append(unmarked, m)
						}
					} else if ok {
						delete(d.idx.m, id)
					}
				}
			}
			// Its snapshot and blobs go once its cleanup record is durable
			// (ADR 0090), after the feed has acknowledged its traces (ADR
			// 0034); its records stay (pinned) until they are gone.
			r := &run{id: id, gen: x.meta.Gen, tier: x.tier, done: true, lastLSN: last, startLSN: x.startLSN, feedLSN: feedLast}
			if x.cpRec > 0 && !x.ownLog {
				r.cpLSN, r.cpRec = x.cpLSN, x.cpRec
				for _, le := range x.events {
					if le.lsn > x.cpLSN {
						r.postSnap = le.lsn
						break
					}
				}
			}
			s.pin(r)
			del := func() {
				err := errors.Join(s.e.deleteSnap(id, x.meta.Gen), s.e.deleteBlobs(id, x.meta.Gen))
				s.inbox.Push(msg{kind: mSnapDeleted, run: r, err: err})
			}
			var start func()
			start = func() {
				if s.pins[id] != r {
					r.afterPin = start // after another generation of this id (pin)
					return
				}
				if !s.feedOK(r) {
					s.waitFeed(r, start)
					return
				}
				s.cleanupRun(r, del)
			}
			start()
			return nil
		}
		r := &run{id: id, gen: x.meta.Gen, parent: x.meta.Parent, parentGen: x.meta.ParentGen, workflow: x.meta.Workflow, meta: x.meta.Meta, creationOrder: x.meta.CreationOrder, created: startAt, updated: lastAt,
			plan: p, tenant: x.meta.Tenant, tier: x.tier, keep: x.meta.Keep, st: st, timers: map[uint32]timerwheel.Handle{},
			lastLSN: last, startLSN: x.startLSN, status: st.Status, started: true, feedLSN: feedLast}
		if r.parent != "" {
			s.e.addRecoveredChild(r.parent, r.id, r.parentGen, false)
			r.unreached = true
		}
		if x.ownLog {
			if s.ownLog == nil {
				s.ownLog = map[*run]bool{}
			}
			s.ownLog[r] = true
		} else if x.cpRec > 0 {
			r.cpLSN, r.cpRec = x.cpLSN, x.cpRec
			for _, le := range x.events {
				if le.lsn > x.cpLSN {
					r.postSnap = le.lsn
					break
				}
			}
		}
		s.forgetMarker(id, r) // reused after an earlier run's marker
		s.runs[id] = r
		if r.plan.Name == "kairo.workflow" {
			d := &driveState{}
			if r.parent == "" {
				d.ready = 1
			}
			s.drives[id] = d
		}
		s.inMemory.Add(1)
		if st.Status == core.StatusBlocked {
			r.reviews = reviews(r)
		}
		if st.Quiescent() {
			r.waits = core.Waits(p, st)
		}
		s.e.adm.Readmit(r.tenant)
		if !r.unreached {
			toRecover = append(toRecover, r)
		}
		return nil
	}
	for _, id := range order {
		var live, gone []*recovered
		for _, x := range cands[id] {
			if x.abandoned != 0 {
				gone = append(gone, x)
			} else {
				live = append(live, x)
			}
		}
		xs, err := s.resolveGenerations(id, live)
		if err != nil {
			return err
		}
		if len(gone) > 0 && len(xs) > 0 && s.abandonedCurrent(id, gone, xs) {
			log.Printf("kairo: shard %d: run %s: its current generation was abandoned; earlier generations of this id are left as they are", s.id, id)
			xs = nil
		}
		if len(xs) == 1 && len(live) > 1 {
			log.Printf("kairo: shard %d: run %s: recovering generation %s; earlier generations of this id are left as they are", s.id, id, xs[0].meta.Gen)
		}
		marked := len(unmarked)
		owners := s.markerOwners(id, xs)
		for i, x := range xs {
			if err := one(id, x, owners[i]); err != nil {
				return err
			}
		}
		if len(unmarked)-marked > 1 {
			// Finished generations of one id, each unmarked: which marker
			// answers for the id cannot be told (ADR 0092).
			var names []string
			for _, x := range xs {
				names = append(names, x.name(id))
			}
			return fmt.Errorf("run %s: %w: several finished generations have no marker (%s)", id, errGenerationAmbiguous, strings.Join(names, ", "))
		}
		for _, x := range gone {
			m, n := s.keepAbandoned(id, x, regen[x.tier], unmarked[marked:], false)
			if m != nil {
				unmarked = append(unmarked, *m)
			}
			if n != nil {
				regenerated = append(regenerated, regenTraces{r: n.r, lsn: n.r.lastLSN, tr: []core.Trace{n.tr}})
			}
		}
		for _, x := range rc.superseded[id] {
			if _, n := s.keepAbandoned(id, x, regen[x.tier], nil, true); n != nil {
				regenerated = append(regenerated, regenTraces{r: n.r, lsn: n.r.lastLSN, tr: []core.Trace{n.tr}})
			}
		}
	}
	slices.SortStableFunc(regenerated, func(a, b regenTraces) int {
		return cmp.Or(cmp.Compare(a.r.tier, b.r.tier), cmp.Compare(a.lsn, b.lsn))
	})
	for _, g := range regenerated {
		s.feedTraces(g.r, g.lsn, g.tr)
	}
	for _, r := range toRecover {
		s.event(r, core.Event{Kind: core.EvRecover})
	}
	if len(unmarked) > 0 {
		if err := s.writeMarkers(unmarked); err != nil {
			return fmt.Errorf("done log: %w", err)
		}
	}
	// The data whose run is unknown found here is recorded before its
	// evidence can retire: the expired markers just below, the logs once
	// the shard runs (ADR 0096). One that cannot be recorded stops Start
	// with its evidence kept, for the next Start to read again.
	if err := s.e.recordUnattributed(); err != nil {
		return err
	}
	if d := s.doneLog; d != nil && d.expired > 0 {
		d.expired = 0
		d.committer.Retire(s.markerBound())
	}
	s.flush()
	s.rearm()
	return nil
}

// readSnapshot reads x's snapshot: the state it holds and the LSN it
// covers (a new state if there is none), or unreadable, if it is there but
// cannot be read.
func (s *shard) readSnapshot(id string, x *recovered) (st *core.State, from uint64, haveSnap bool, unreadable, err error) {
	st = core.NewState(id)
	if x.tier < TierFile || x.ownLog {
		return st, 0, false, nil, nil
	}
	data, err := s.e.snaps.Get(snapKey(id, x.meta.Gen))
	if err == blob.ErrNotFound {
		return st, 0, false, nil, nil
	}
	if err != nil {
		return nil, 0, false, nil, err
	}
	lsn, snap, err := decodeSnapshot(data)
	if err != nil {
		return st, 0, false, err, nil
	}
	return snap, lsn, true, nil, nil
}

// stateErr says why x cannot be restored from its snapshot (from, haveSnap,
// unreadable: readSnapshot) and records: errRunStateLost, or the snapshot
// was put back (seal.ErrTampered). An operator may abandon such a run (ADR
// 0094): the error names it as Config.Abandon takes it.
func (x *recovered) stateErr(id string, from uint64, haveSnap bool, unreadable error) error {
	if x.ownLog && x.sharedSnap && x.startLSN == 0 && !x.cleanedUp() {
		with := "an abandoned run without a generation"
		if x.sharedWith != "" {
			with = "data kept for run " + x.sharedWith
		}
		return fmt.Errorf("run %s: %w: its start record is retired, and its snapshot shares its key with %s: whose state it holds cannot be told; its records are kept", x.name(id), errRunStateLost, with)
	}
	if haveSnap && from < x.cpLSN {
		// The log says a newer snapshot was stored. Snapshot writes only
		// ever move forward, so this one was put back: refuse to run on
		// state older than the log.
		return fmt.Errorf("run %s: snapshot covers LSN %d but the log checkpointed LSN %d: %w", x.name(id), from, x.cpLSN, seal.ErrTampered)
	}
	if x.startLSN == 0 && !haveSnap {
		// Its start record is retired, and no cleanup record says its
		// state is no longer needed (ADR 0090).
		switch {
		case unreadable != nil:
			// A snapshot is written whole and deleted whole: one that
			// cannot be read is damage, whatever wrote the log.
			return fmt.Errorf("run %s: %w: its snapshot cannot be read (%v); its records and blobs are kept", x.name(id), errRunStateLost, unreadable)
		case x.cleanups:
			return fmt.Errorf("run %s: %w: no snapshot and no cleanup record; its records and blobs are kept", x.name(id), errRunStateLost)
		}
	}
	return nil
}

// markerOwners says, for each of xs (the runs of id recovery handles),
// whether it may write or drop id's marker: with several generations, only
// the one the marker names may, or, if it names none of them, those with a
// generation (a run without one is earlier than all of them); never one the
// marker does not name while it names another (ADR 0092).
func (s *shard) markerOwners(id string, xs []*recovered) []bool {
	owner := -1
	if d := s.doneLog; d != nil && len(xs) > 1 {
		if en, ok := d.idx.m[id]; ok && en.known {
			for i, x := range xs {
				if x.meta.Gen == en.run {
					owner = i
				}
			}
		}
	}
	out := make([]bool, len(xs))
	for i, x := range xs {
		out[i] = len(xs) == 1 || i == owner || (owner < 0 && !x.meta.Gen.legacy())
	}
	return out
}

// markerDue: a run recovery finds finished at lastAt (its last event; 0 if
// none is left) and without a marker of its own gets one, stamped at. It
// is stamped with the finish time, not the restart: the TTL runs from when
// the run finished, and an expired one is not written at all.
func (s *shard) markerDue(lastAt int64) (at int64, due bool) {
	at = lastAt
	if at == 0 {
		at = s.now
	}
	return at, at >= s.markerCut()
}

// regenTraces are the traces an event logged at lsn produced again for r.
type regenTraces struct {
	r   *run
	lsn uint64
	tr  []core.Trace
}
