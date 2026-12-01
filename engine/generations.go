package engine

import (
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/core"
)

// errGenerationAmbiguous: recovery found runs with the same id whose
// generations cannot be told apart, or cannot be ordered where it matters
// (ADR 0092). Their records, snapshots and blobs are left as they are.
var errGenerationAmbiguous = errors.New("engine: the run's generation cannot be told")

// errRunStateLost: recovery found a run whose start record is retired,
// whose snapshot is missing or unreadable, and that no cleanup record says
// is done with (ADR 0090). Its records and blobs are left in place.
var errRunStateLost = errors.New("engine: a run's state is lost")

type genState uint8

const (
	genUnknown  genState = iota // no start record and no snapshot: no state left
	genRunning                  // its durable state has not finished
	genFinished                 // its durable state finished
)

// resolveGenerations settles an id found in the logs of several tiers
// (ADR 0092). The logs do not order runs across tiers, but a new run of an
// id starts only once the previous one finished and was cleaned up. So:
//
//   - At most one of them has not finished: that is the current run, and
//     the others are earlier runs, left as they are.
//   - A legacy run (no generation) predates every run with one: it cannot
//     be the unfinished one while another exists, and two legacy runs
//     cannot be told apart.
//   - If none is unfinished, each is handled as the finished run it is,
//     touching only its own snapshot, blobs and kept output.
//
// Anything else stops recovery, leaving the records and blobs in place.
// A run is unfinished by its durable state (snapshot and events), never by
// a missing marker or snapshot.
func (s *shard) resolveGenerations(id string, xs []*recovered) ([]*recovered, error) {
	if len(xs) <= 1 {
		return xs, nil
	}
	var where []string
	legacy := 0
	for _, x := range xs {
		where = append(where, fmt.Sprintf("%s:%s", x.tier, x.meta.Gen))
		if x.meta.Gen.legacy() {
			legacy++
		}
	}
	found := strings.Join(where, ", ")
	if legacy > 1 {
		return nil, fmt.Errorf("run %s: %w: found in several tiers without generations (%s)", id, errGenerationAmbiguous, found)
	}
	var running []*recovered
	unknown := 0
	for _, x := range xs {
		st, err := s.durableState(id, x)
		if err != nil {
			return nil, err
		}
		switch st {
		case genRunning:
			running = append(running, x)
		case genUnknown:
			unknown++
		}
	}
	switch len(running) {
	case 0:
		if unknown > 0 {
			// Not known to be unfinished is not known to be finished: with
			// no state left, one of them may be the current run that lost
			// its snapshot. Nothing is deleted (ADR 0092).
			return nil, fmt.Errorf("run %s: %w: a generation has neither its start record nor a snapshot (%s)", id, errGenerationAmbiguous, found)
		}
		return xs, nil
	case 1:
		u := running[0]
		if u.meta.Gen.legacy() {
			return nil, fmt.Errorf("run %s: %w: a run without a generation is unfinished while a later one exists (%s)", id, errGenerationAmbiguous, found)
		}
		log.Printf("kairo: shard %d: run %s: recovering generation %s; earlier generations of this id are left as they are (%s)", s.id, id, u.meta.Gen, found)
		return running, nil
	}
	return nil, fmt.Errorf("run %s: %w: several unfinished generations (%s)", id, errGenerationAmbiguous, found)
}

// durableState replays x without effects: its snapshot (its own
// generation's) and the events after it say whether it finished.
func (s *shard) durableState(id string, x *recovered) (genState, error) {
	if x.cleanedUp() {
		return genFinished, nil // cleaned up: its state is no longer needed (ADR 0090)
	}
	p, err := s.e.loadPlan(x.meta.Plan, x.meta.PlanHash)
	if err != nil {
		return 0, fmt.Errorf("run %s: load plan %s@%s: %w", id, x.meta.Plan, x.meta.PlanHash, err)
	}
	if p == nil {
		return 0, fmt.Errorf("run %s: %w: %s@%s", id, errPlanMissing, x.meta.Plan, x.meta.PlanHash)
	}
	st := core.NewState(id)
	var from uint64
	haveSnap := false
	if x.tier >= TierFile {
		if data, err := s.e.snaps.Get(snapKey(id, x.meta.Gen)); err == nil {
			if lsn, snap, err := decodeSnapshot(data); err == nil {
				st, from, haveSnap = snap, lsn, true
			}
		} else if !errors.Is(err, blob.ErrNotFound) {
			return 0, err
		}
	}
	if x.startLSN == 0 && !haveSnap {
		return genUnknown, nil
	}
	for _, le := range x.events {
		if le.lsn > from {
			core.Apply(p, st, le.ev, nil)
		}
	}
	if st.Status.Done() {
		return genFinished, nil
	}
	return genRunning, nil
}
