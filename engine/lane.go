package engine

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/metrics"
	"github.com/r-hashi01/kairo/task"
)

// A lane is one shard's log of one tier (ADR 0093). When its log fails
// for good (an append whose outcome is unknown), the lane stops until the
// engine restarts; the other lanes go on. Nothing is written to the
// failed log after the failure, so a request is answered by when it came:
// one taken before, waiting for durability, has an unknown outcome; one
// that comes after is refused, not recorded. The runs of a stopped lane
// give their shared admission slots back, apply no event and get no new
// command: what they hold does not grow past what they had at the failure.

// ErrLaneFailed: the log of the run's shard and tier failed for good
// (ADR 0093); the lane is stopped until the engine restarts. It comes
// with ErrUnconfirmed (taken before the failure: outcome unknown) or
// ErrNotAccepted (came after: not recorded).
var ErrLaneFailed = errors.New("engine: the run's log failed; it resumes when the engine restarts")

var (
	errLaneUnknown = fmt.Errorf("%w (%w)", ErrUnconfirmed, ErrLaneFailed)
	errLaneRefused = fmt.Errorf("%w (%w)", ErrNotAccepted, ErrLaneFailed)
)

// LaneStat is a stopped lane and the runs it holds (ADR 0093).
type LaneStat struct {
	Shard int  `json:"shard"`
	Tier  Tier `json:"tier"`
	Runs  int  `json:"runs"`
}

// stopLane stops lane t of s, whose log just failed.
func (s *shard) stopLane(t Tier, l *shardLog) {
	n := 0
	for _, r := range s.runs { // the order does not matter: counts, releases, aborts
		if r.tier != t {
			continue
		}
		n++
		s.releaseAdmission(r)
		if r.st == nil {
			continue // evicted: quiescent, nothing handed out
		}
		// Commands waiting in the dispatcher are not handed out; a running
		// one sees its context end and keeps its worker slot until its
		// executor returns (ADR 0026). Their results are not applied.
		for act, a := range r.st.Acts {
			if core.Dispatched(r.st, act, a.Attempt) {
				s.e.disp.Abort(task.Key{RunID: r.id, Act: act, Attempt: a.Attempt})
			}
		}
	}
	l.frozen.Store(int64(n))
	l.stopped.Store(true)
	close(l.stopCh)   // starts waiting for admission answer now
	s.e.notifyDrive() // claims waiting for its workflows answer now
	s.e.measure(metrics.Measurement{Name: metrics.LaneStopped, Kind: metrics.Gauge, Unit: "{run}", Value: float64(n),
		Labels: metrics.Labels{Shard: strconv.Itoa(s.id), Tier: t.String()}})
	// Taken before the failure and waiting for durability: unknown.
	kept := l.held[:0]
	for _, h := range l.held {
		switch h.kind {
		case hStarted:
			h.run.holds--
			s.e.starts.Drop(h.run.startTicket)
			h.run.startTicket = nil
			for _, w := range h.run.startWait {
				w <- startReply{err: errLaneUnknown}
			}
			h.run.startWait = nil
		case hCallback:
			h.run.holds--
			h.reply <- errLaneUnknown
		default:
			kept = append(kept, h)
		}
	}
	clear(l.held[len(kept):])
	l.held = kept
	// Starts waiting for an earlier run of their id to be cleaned up
	// (ADR 0090) recorded nothing. Those whose wait does not end now (that
	// cleanup is on this lane) or that were to go to this lane are
	// withdrawn: not accepted. The order does not matter: each is answered
	// on its own.
	for _, p := range s.pins {
		stuck := s.cleanupStops(p)
		waiting := p.starts[:0]
		for _, sr := range p.starts {
			if stuck || sr.tier == t {
				s.refuseStart(sr)
			} else {
				waiting = append(waiting, sr)
			}
		}
		clear(p.starts[len(waiting):])
		p.starts = waiting
	}
}

// cleanupStops: a generation of an id that waits for its cleanup, p or
// one queued behind it, is on a stopped lane, so the id's cleanup does not
// end (ADR 0093).
func (s *shard) cleanupStops(p *run) bool {
	for ; p != nil; p = p.queued {
		if s.laneRefuses(p) {
			return true
		}
	}
	return false
}

// refuseStart answers a start that recorded nothing as not accepted, and
// gives its start ticket and shared admission slot back.
func (s *shard) refuseStart(sr *startReq) {
	s.e.starts.Drop(sr.startTicket)
	s.e.adm.Release(sr.tenant)
	sr.reply <- startReply{err: errLaneRefused}
}

// laneRefuses: r's lane stopped, so nothing more is applied to r or
// recorded for it (ADR 0093). A log taken over by another engine does not
// stop a lane: the whole engine stops (ADR 0091).
func (s *shard) laneRefuses(r *run) bool {
	l := s.logFor(r)
	return l != nil && l.stopped.Load()
}

// releaseAdmission gives r's shared admission slot back, once.
func (s *shard) releaseAdmission(r *run) {
	if !r.admReleased {
		r.admReleased = true
		s.e.adm.Release(r.tenant)
	}
}

// laneStopped reports whether the lane of shard and tier is stopped. Safe
// from any goroutine.
func (e *Engine) laneStopped(shard *shard, t Tier) bool {
	l := shard.logs[t]
	return l != nil && l.stopped.Load()
}

// answerOnStoppedLane answers a start on shard s, a lane of which stopped,
// without admission (ADR 0093). A run the shard holds is answered for by
// its own lane: as it stands if that lane stopped. A new run is refused if
// it was to go to a stopped lane. proceed: neither; start as usual.
func (e *Engine) answerOnStoppedLane(ctx context.Context, s *shard, id, parent string, parentGen runGen, tier Tier, generated bool) (res SubmitResult, err error, proceed bool) {
	if generated {
		if e.laneStopped(s, tier) {
			return SubmitResult{}, errLaneRefused, false
		}
		return SubmitResult{}, nil, true
	}
	reply := make(chan startReply, 1)
	s.inbox.Push(msg{kind: mLaneStart, runID: id, child: parent, gen: parentGen, tier: tier, startReply: reply})
	select {
	case r := <-reply:
		switch {
		case r.proceed:
			return SubmitResult{}, nil, true
		case r.err != nil && errors.Is(r.err, ErrUnconfirmed):
			return SubmitResult{RunID: id}, r.err, false
		case r.err != nil:
			return SubmitResult{}, r.err, false
		}
		return SubmitResult{RunID: id, Existing: true, Generation: r.gen.public(), gen: r.gen, sdk: r.check}, nil, false
	case <-ctx.Done():
		return SubmitResult{}, ctx.Err(), false
	case <-e.stopped:
		return SubmitResult{}, e.closedErr(), false
	}
}

// laneStart answers m (mLaneStart): for the run with its id, by that run's
// lane; for a new run, by the lane it was to go to.
func (s *shard) laneStart(m *msg) {
	r := s.runs[m.runID]
	switch {
	case r != nil && m.child != "" && m.child == r.parent && parentGenRefused(r, m.gen):
		// Of another run of its parent (ADR 0103), as startRun answers.
		m.startReply <- startReply{err: ErrParentUnavailable}
	case r == nil && s.logs[m.tier] != nil && s.logs[m.tier].stopped.Load():
		m.startReply <- startReply{err: errLaneRefused}
	case r == nil && s.pins[m.runID] != nil && s.cleanupStops(s.pins[m.runID]):
		// It would wait for an earlier run's cleanup that does not end.
		m.startReply <- startReply{err: errLaneRefused}
	case r != nil && !s.laneRefuses(r) && r.started && (m.child == "" || m.child == r.parent):
		m.startReply <- startReply{existing: true, gen: r.gen, check: sdkPlan(r.plan)} // its lane goes on
	case r == nil || !s.laneRefuses(r):
		m.startReply <- startReply{proceed: true}
	case m.child != "" && m.child != r.parent:
		m.startReply <- startReply{err: ErrParentUnavailable}
	case !r.started:
		m.startReply <- startReply{err: errLaneUnknown}
	default:
		m.startReply <- startReply{existing: true, gen: r.gen, check: sdkPlan(r.plan)}
	}
}

// anyLaneStopped: a lane of s stopped. Safe from any goroutine.
func (s *shard) anyLaneStopped() bool {
	for _, l := range s.logs {
		if l != nil && l.stopped.Load() {
			return true
		}
	}
	return false
}

// laneStop is closed when lane t of s stops; nil if s has no such log.
func (s *shard) laneStop(t Tier) <-chan struct{} {
	if l := s.logs[t]; l != nil {
		return l.stopCh
	}
	return nil
}

func (e *Engine) failedLanes() []LaneStat {
	var out []LaneStat
	for _, s := range e.shards {
		for t, l := range s.logs {
			if l != nil && l.stopped.Load() {
				out = append(out, LaneStat{Shard: s.id, Tier: Tier(t), Runs: int(l.frozen.Load())})
			}
		}
	}
	return out
}
