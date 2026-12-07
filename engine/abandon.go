package engine

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"

	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/seal"
	"github.com/r-hashi01/kairo/wal"
)

// Abandoning runs that stop recovery (ADR 0094). A run whose state cannot
// be restored (lost, put back, or a generation that cannot be told) stops
// Start. An operator who cannot restore a consistent backup names it in
// Config.Abandon; Start then logs its abandonment to the run's own log,
// and goes on once that is durable. From then on the run is not restored:
// it answers as failed, with ErrorCodeRunAbandoned, and its snapshot and
// blobs are kept.

// ErrorCodeRunAbandoned is RunInfo.ErrorCode (and SubmitResult.ErrorCode)
// of a run an operator abandoned because its state could not be restored.
// Real steps it had started may or may not have taken effect: check them
// in the systems they act on. Nothing is retried for it.
const ErrorCodeRunAbandoned = "run_abandoned"

var errRunAbandoned = errors.New("the run's state could not be restored and an operator abandoned it; real steps it started may or may not have taken effect")

// errAbandonNotStuck: a run named in Config.Abandon would be restored, or
// stops Start for a reason abandoning it does not cover.
var errAbandonNotStuck = errors.New("engine: a run named to be abandoned is not one whose state cannot be restored")

// AbandonRun names one run to abandon: its id, the tier whose log holds it
// and its generation ("legacy" for a run without one), as the error that
// stopped Start names it. String gives the form "<id>@<tier>:<generation>".
type AbandonRun struct {
	RunID      string
	Tier       Tier
	Generation string
}

func (a AbandonRun) String() string { return a.RunID + "@" + a.Tier.String() + ":" + a.Generation }

// ParseAbandonRun reads the form AbandonRun.String writes.
func ParseAbandonRun(s string) (AbandonRun, error) {
	i := strings.LastIndexByte(s, '@')
	if i < 0 {
		return AbandonRun{}, fmt.Errorf("engine: abandon %q: want <run id>@<tier>:<generation>", s)
	}
	tier, gen, ok := strings.Cut(s[i+1:], ":")
	if !ok {
		return AbandonRun{}, fmt.Errorf("engine: abandon %q: want <run id>@<tier>:<generation>", s)
	}
	a := AbandonRun{RunID: s[:i], Generation: strings.ToLower(gen)}
	if err := a.Tier.UnmarshalText([]byte(tier)); err != nil {
		return AbandonRun{}, fmt.Errorf("engine: abandon %q: %w", s, err)
	}
	return a, a.check()
}

func (a AbandonRun) check() error {
	if a.RunID == "" {
		return fmt.Errorf("engine: abandon %q: no run id", a)
	}
	if a.Tier < TierFile || a.Tier >= tierCount {
		return fmt.Errorf("engine: abandon %q: only runs of the file tier and above are recovered", a)
	}
	if a.Generation == "legacy" {
		return nil
	}
	if b, err := hex.DecodeString(a.Generation); err != nil || len(b) != len(runGen{}) || (runGen(b)).legacy() {
		return fmt.Errorf("engine: abandon %q: the generation is %d hex digits, or \"legacy\"", a, 2*len(runGen{}))
	}
	return nil
}

// name is how errors name x, in the form Config.Abandon takes.
func (x *recovered) name(id string) string {
	return AbandonRun{RunID: id, Tier: x.tier, Generation: x.meta.Gen.String()}.String()
}

// abandonable: err stops Start because x's state cannot be restored, which
// abandoning x covers (ADR 0094).
func abandonable(err error) bool {
	return errors.Is(err, errRunStateLost) || errors.Is(err, seal.ErrTampered)
}

// pickNamed returns the runs of id named in names that are to be
// abandoned now, once it checked that each of them stops Start (ADR 0094,
// decision 2). Nothing is written: every name is checked before any
// abandonment is logged.
func (s *shard) pickNamed(id string, cands []*recovered, names []AbandonRun) ([]*recovered, error) {
	var pick []*recovered
	for _, n := range names {
		i := slices.IndexFunc(cands, func(x *recovered) bool { return x.tier == n.Tier && x.meta.Gen.String() == n.Generation })
		switch {
		case i < 0:
			// Its records may be retired since it was abandoned; a name that
			// misses the run that stops Start leaves it stopping.
			log.Printf("kairo: shard %d: run %s, named to be abandoned, is not in the logs", s.id, n)
		case cands[i].abandoned != 0:
			log.Printf("kairo: shard %d: run %s was already abandoned", s.id, n)
		case !slices.Contains(pick, cands[i]):
			pick = append(pick, cands[i])
		}
	}
	if len(pick) == 0 {
		return nil, nil
	}
	var live []*recovered
	for _, x := range cands {
		if x.abandoned == 0 {
			live = append(live, x)
		}
	}
	// Several generations of id that cannot be told apart stop Start
	// together: any of them may be abandoned, and the one to recover is the
	// one the operator did not name (decision 2). Otherwise only one that
	// recovery would restore, and cannot, may be: an earlier generation
	// left as it is does not stop Start.
	xs, err := s.resolveGenerations(id, live)
	ambiguous := errors.Is(err, errGenerationAmbiguous) || s.unmarkedFinished(id, xs)
	if err != nil && !ambiguous {
		return nil, err
	}
	for _, x := range pick {
		if ambiguous {
			continue
		}
		if !slices.Contains(xs, x) {
			return nil, fmt.Errorf("run %s: %w: an earlier generation, left as it is", x.name(id), errAbandonNotStuck)
		}
		if err := s.stateErr(id, x); !abandonable(err) {
			if err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("run %s: %w", x.name(id), errAbandonNotStuck)
		}
	}
	return pick, nil
}

// unmarkedFinished: xs, what resolveGenerations returns, are several
// finished generations of id none of which a marker names. Recovery stops
// for them unless all but one are cleaned up or expired; which of them
// answers for id cannot be told (ADR 0092), so any of them may be
// abandoned.
func (s *shard) unmarkedFinished(id string, xs []*recovered) bool {
	n := 0
	for _, x := range xs {
		if !x.cleanedUp() {
			n++
		}
	}
	if n < 2 {
		return false
	}
	if d := s.doneLog; d != nil {
		if en, ok := d.idx.m[id]; ok && en.known && slices.ContainsFunc(xs, func(x *recovered) bool { return x.meta.Gen == en.run }) {
			return false
		}
	}
	return true
}

// logAbandon logs the abandonment of x (ADR 0094, decision 3). It runs
// before the loop starts and before any run is restored, writing to the
// log directly: Start goes on only once the record is durable.
func (s *shard) logAbandon(id string, x *recovered) error {
	l := s.logs[x.tier]
	at := s.now
	if err := l.sink.Append(wal.Frame(nil, encodeAbandon(nil, id, x.meta.Gen, at))); err != nil {
		return fmt.Errorf("run %s: logging its abandonment: %w", x.name(id), err)
	}
	l.lsn++
	l.durable = l.lsn
	x.abandoned, x.abandonAt = l.lsn, at
	log.Printf("kairo: shard %d: run %s abandoned as the operator asked: it is not restored, and answers as failed (%s); its snapshot and blobs are kept", s.id, x.name(id), ErrorCodeRunAbandoned)
	return nil
}

// abandonedCurrent: of the runs of id, the current one is abandoned. A run
// starts only once the previous one of its id finished, so a generation
// that had not finished, or whose state is gone, is the current run, and
// the finished ones the earlier runs, left as they are (ADR 0092). Several
// finished generations, one of them abandoned: the others are not earlier.
func (s *shard) abandonedCurrent(id string, gone, xs []*recovered) bool {
	current := false
	for _, x := range gone {
		if st, err := s.durableState(id, x); err != nil || st != genFinished {
			current = true
		}
	}
	if !current {
		return false
	}
	for _, x := range xs {
		if st, err := s.durableState(id, x); err != nil || st != genFinished {
			return false // a run of id is restored: it is the current one
		}
	}
	return true
}

// stateErr says why x's state cannot be restored, as recovery would find:
// errRunStateLost, seal.ErrTampered, or another error reading it. nil if
// its state can be restored.
func (s *shard) stateErr(id string, x *recovered) error {
	if x.cleanedUp() {
		return nil
	}
	_, from, haveSnap, unreadable, err := s.readSnapshot(id, x)
	if err != nil {
		return fmt.Errorf("run %s: reading its snapshot: %w", x.name(id), err)
	}
	return x.stateErr(id, from, haveSnap, unreadable)
}

// keepAbandoned handles x, a run its record says was abandoned (ADR 0094).
// It is not restored, and its snapshot and blobs are kept (decision 6).
//
// It answers for its id unless another generation does: a marker of its
// own keeps its result, one of another generation, a run of id restored,
// or a marker another run of id gets now answers instead (decision 4).
// Otherwise mark is the marker it gets, failed and abandoned, which keeps
// the answer for IdempotencyTTL whatever happens to its records.
//
// Its records stay until the feed acknowledged its notice, which is
// produced again from its record until then (decision 5).
func (s *shard) keepAbandoned(id string, x *recovered, regen uint64, pending []marker) (mark *marker) {
	answers := s.runs[id] == nil && !slices.ContainsFunc(pending, func(m marker) bool { return m.runID == id })
	if d := s.doneLog; d != nil && answers {
		en, ok := d.idx.m[id]
		switch {
		case ok && en.known:
			// Its own (recoverMarkers told its parent), or another run's.
			answers = en.run == x.meta.Gen
		case ok && en.kept:
			// Kept before generations: neither returned nor replaced (ADR 0092).
			answers = false
		case x.abandonAt >= s.markerCut():
			mark = &marker{runID: id, parent: x.meta.Parent, workflow: x.meta.Workflow, meta: x.meta.Meta, creationOrder: x.meta.CreationOrder,
				created: x.meta.Created, updated: x.abandonAt, at: x.abandonAt, status: core.StatusFailed.String(), run: x.meta.Gen, known: true, abandoned: true}
		}
	}
	if answers && x.meta.Parent != "" {
		// Its parent does not wait for it any more, marker or not (as for a
		// finished run, recover).
		s.e.addRecoveredChild(x.meta.Parent, id, true)
	}
	r := &run{id: id, gen: x.meta.Gen, tier: x.tier, done: true, lastLSN: x.abandoned, startLSN: x.startLSN, cpLSN: x.cpLSN, cpRec: x.cpRec}
	if x.cpRec > 0 {
		for _, le := range x.events {
			if le.lsn > x.cpLSN {
				r.postSnap = le.lsn
				break
			}
		}
	}
	if x.abandoned >= regen {
		s.feedTraces(r, x.abandoned, []core.Trace{{Kind: core.TrRunAbandoned, At: x.abandonAt, Status: core.StatusFailed.String(),
			ErrType: ErrorCodeRunAbandoned, Err: errRunAbandoned.Error()}})
		r.feedLSN = x.abandoned
	}
	s.pin(r)
	var start func()
	start = func() {
		if s.pins[id] != r {
			r.afterPin = start
			return
		}
		if !s.feedOK(r) {
			s.waitFeed(r, start)
			return
		}
		// Its records are released, with no cleanup record: nothing says
		// its state is no longer needed, and its snapshot and blobs stay.
		s.inbox.Push(msg{kind: mSnapDeleted, run: r})
	}
	start()
	return mark
}
