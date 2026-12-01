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

// answerOnStoppedLane answers a start on a stopped lane without admission:
// for a run the lane holds, as it stands; else refused (ADR 0093).
func (e *Engine) answerOnStoppedLane(ctx context.Context, s *shard, id, parent string, generated bool) (SubmitResult, error) {
	if generated {
		return SubmitResult{}, errLaneRefused
	}
	reply := make(chan startReply, 1)
	s.inbox.Push(msg{kind: mLaneStart, runID: id, child: parent, startReply: reply})
	select {
	case r := <-reply:
		switch {
		case r.err != nil && errors.Is(r.err, ErrUnconfirmed):
			return SubmitResult{RunID: id}, r.err
		case r.err != nil:
			return SubmitResult{}, r.err
		}
		return SubmitResult{RunID: id, Existing: true}, nil
	case <-ctx.Done():
		return SubmitResult{}, ctx.Err()
	case <-e.stopped:
		return SubmitResult{}, e.closedErr()
	}
}

// laneStart answers m (mLaneStart) for the run with its id, if s has it.
func (s *shard) laneStart(m *msg) {
	r := s.runs[m.runID]
	switch {
	case r == nil:
		m.startReply <- startReply{err: errLaneRefused}
	case m.child != "" && m.child != r.parent:
		m.startReply <- startReply{err: ErrParentUnavailable}
	case !r.started:
		m.startReply <- startReply{err: errLaneUnknown}
	default:
		m.startReply <- startReply{existing: true}
	}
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
