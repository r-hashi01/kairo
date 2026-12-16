package engine

import (
	"crypto/rand"
	"encoding/hex"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/task"
)

// runGen identifies one run among the runs that reused its id over time
// (ADR 0092). It is drawn at random when a run starts and is durable with
// its start: a retry of the same run keeps it. It says which run a record,
// a snapshot, a blob or a result belongs to; it says nothing of their
// order.
//
// The zero value is a run that predates generations (a legacy run): its
// records, snapshot and blobs keep their earlier formats and keys.
type runGen [16]byte

func newRunGen() (runGen, error) {
	var g runGen
	_, err := rand.Read(g[:])
	return g, err
}

func (g runGen) legacy() bool { return g == runGen{} }

// public is g as RunInfo.Generation and SubmitResult.Generation give it:
// empty for a legacy run.
func (g runGen) public() string {
	if g.legacy() {
		return ""
	}
	return g.String()
}

func (g runGen) String() string {
	if g.legacy() {
		return "legacy"
	}
	return hex.EncodeToString(g[:])
}

// The keys of a run's objects. A legacy run keeps its earlier keys. A run
// with a generation appends "#" and the generation to the run id: "#"
// sorts before "/", so a legacy run's group ("run/<id>", deleted as the
// names starting with "run/<id>/") never covers a later run's
// ("run/<id>#<gen>"), and neither do its snapshot and kept output.

// finishedAs is nil if the run with id that finished, as this engine
// remembers it (recent runs, or its marker), is generation g: a callback
// for it is a retry, accepted again. Otherwise it is ErrUnknownRun: a
// callback for another run with this id, or one whose generation a marker
// written before generations cannot confirm (ADR 0092).
func (e *Engine) finishedAs(id string, g runGen) error {
	e.waitMu.Lock()
	ri, ok := e.finished[id]
	e.waitMu.Unlock()
	if ok {
		if ri.gen == g {
			return nil
		}
		return ErrUnknownRun
	}
	if en, ok := e.marker(id); ok && en.known && en.run == g {
		return nil
	}
	return ErrUnknownRun
}

// runGenOf returns the generation of the run with id in memory, if any.
func (e *Engine) runGenOf(id string) (runGen, bool) {
	reply := make(chan runGen, 1)
	e.shardFor(id).inbox.Push(msg{kind: mQueryGen, runID: id, genReply: reply})
	select {
	case g := <-reply:
		return g, !g.legacy()
	case <-e.stopped:
		return runGen{}, false
	}
}

func snapKey(id string, g runGen) string {
	if g.legacy() {
		return "snap/" + id
	}
	return "snap/" + id + "#" + g.String()
}

// putRunContent stores data in the group of the run t belongs to: the
// generation t was sent for, whatever run has its id now (ADR 0092).
func (e *Engine) putRunContent(t *task.Task, data []byte) (string, error) {
	k := runGroup(t.RunID, runGen(t.Gen)) + "/" + blob.ContentKey(data)
	return k, e.blobs.Put(k, data)
}

func runGroup(id string, g runGen) string {
	if g.legacy() {
		return blob.RunGroup(id)
	}
	return blob.RunGroup(id + "#" + g.String())
}

// storeResult stores the large parts of a result for r, off the loop, and
// applies it when they are stored (stored). Only the run the result was
// sent for gets here, and its blobs are deleted only after: a result is
// never stored into the group of a run that is gone, and nothing it
// stores escapes the run's cleanup (ADR 0092, ADR 0024).
func (s *shard) storeResult(r *run, t *task.Task, ev core.Event, reply chan error) {
	r.storing++
	s.e.doIO(func() {
		stored, err := s.e.storeBlobs(t, ev)
		s.inbox.Push(msg{kind: mStored, run: r, task: t, ev: stored, err: err, errReply: reply})
	})
}

func (s *shard) stored(m *msg) {
	r := m.run
	r.storing--
	live := s.runs[r.id] == r && !r.done
	ev := m.ev
	switch {
	case m.errReply != nil && m.err != nil:
		// The callback's result cannot be kept: say so, for its sender to
		// retry (ADR 0070).
		m.errReply <- m.err
	case m.errReply != nil && live:
		s.eventReply(r, ev, m.errReply, nil, true)
	case m.errReply != nil && s.runs[r.id] == r:
		// Ended meanwhile, its end perhaps not durable yet: answer once it
		// is, as for any event to an ended run (ADR 0070).
		s.ackEvent(r, m.errReply)
	case m.errReply != nil:
		m.errReply <- nil // finished meanwhile, durably: a retry of a settled run
	case live:
		if m.err != nil {
			// The action ran and answered, but its answer cannot be kept:
			// to the run, its outcome is unknown. Steps that may run again
			// (unprotected, or real and declared idempotent) are retried; a
			// real one stops for review, or fails with on_unknown: fail
			// (ADR 0035). It is never run again blindly.
			ev = core.Event{Kind: core.EvStepErr, Act: m.task.Act, Attempt: m.task.Attempt, Err: "storing output: " + m.err.Error(), Retryable: true, Unknown: true}
		}
		s.event(r, ev)
	}
	if r.storing == 0 && r.finishJob != nil && !r.writing {
		s.e.doIO(r.finishJob)
		r.finishJob = nil
	}
}

// cleanupStarts tells a test whether a finished run's cleanup waits for
// results being stored.
func (e *Engine) cleanupStarts(id string, waits bool) {
	if t := e.testCleanup; t != nil {
		t(id, waits)
	}
}

// finishAfterStop completes what the stopped loop left waiting on I/O,
// once the I/O pool has drained: the results whose large parts were being
// stored, and the cleanup that waited for them (or for a snapshot write).
// Nothing else would delete those blobs: a memory-tier run is not
// recovered. The I/O pool is closed, so the cleanup runs here.
func (s *shard) finishAfterStop() {
	pending := s.afterStop
	s.afterStop = nil
	for {
		pending = append(pending, s.inbox.Drain(nil)...)
		if len(pending) == 0 {
			return
		}
		for i := range pending {
			m := &pending[i]
			switch m.kind {
			case mStored:
				m.run.storing--
				if m.errReply != nil {
					m.errReply <- s.e.closedErr() // not applied: the engine stopped
				}
			case mSnapStored:
				m.run.writing = false
			default:
				continue
			}
			if r := m.run; r.done && r.storing == 0 && !r.writing && r.finishJob != nil {
				job := r.finishJob
				r.finishJob = nil
				job()
			}
		}
		pending = pending[:0]
	}
}
