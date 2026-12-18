package engine

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"

	"github.com/r-hashi01/kairo/blob"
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

// MarshalText writes the form String gives.
func (a AbandonRun) MarshalText() ([]byte, error) { return []byte(a.String()), nil }

// UnmarshalText reads the form String gives.
func (a *AbandonRun) UnmarshalText(b []byte) error {
	r, err := ParseAbandonRun(string(b))
	if err != nil {
		return err
	}
	*a = r
	return nil
}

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
	// A kept run without a generation that needs the snapshot it shares
	// with an abandoned one stops Start here, before anything is logged:
	// recovery would restore it (wouldRecover, or xs below), and cannot.
	if err := s.markOwnLog(id, cands, pick); err != nil {
		return nil, err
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
	ambiguous := errors.Is(err, errGenerationAmbiguous)
	if err != nil && !ambiguous {
		return nil, err
	}
	if !ambiguous {
		if ambiguous, err = s.unmarkedFinished(id, xs); err != nil {
			return nil, err
		}
	}
	if ambiguous {
		// What recovery does with the generations not named must not stop
		// it: a name that saves the wrong one is refused before anything is
		// logged.
		var rest []*recovered
		for _, x := range live {
			if !slices.Contains(pick, x) {
				rest = append(rest, x)
			}
		}
		if err := s.wouldRecover(id, rest); err != nil {
			return nil, fmt.Errorf("run %s: %w: the generations not named would still stop Start: %w", id, errAbandonNotStuck, err)
		}
		return pick, nil
	}
	for _, x := range xs {
		if x.ownLog && !slices.Contains(pick, x) {
			if err := s.stateErr(id, x); err != nil {
				return nil, err
			}
		}
	}
	for _, x := range pick {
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

// wouldRecover says why recovery would stop on xs, the runs of id left: an
// ambiguity, a run whose state cannot be restored, or several finished
// ones without a marker. nil if it would not.
func (s *shard) wouldRecover(id string, xs []*recovered) error {
	ys, err := s.resolveGenerations(id, xs)
	if err != nil {
		return err
	}
	for _, y := range ys {
		if err := s.stateErr(id, y); err != nil {
			return err
		}
	}
	amb, err := s.unmarkedFinished(id, ys)
	if err != nil {
		return err
	}
	if amb {
		return fmt.Errorf("run %s: %w: several finished generations have no marker", id, errGenerationAmbiguous)
	}
	return nil
}

// unmarkedFinished: of xs, the runs of id recovery handles, more than one
// finished and would get a marker of its own now, as recovery decides
// (markerOwners, markerDue): which of them answers for id cannot be told,
// and recovery stops (ADR 0092). Expired ones, cleaned-up ones and those
// whose marker is there do not count.
func (s *shard) unmarkedFinished(id string, xs []*recovered) (bool, error) {
	d := s.doneLog
	if d == nil || len(xs) < 2 {
		return false, nil
	}
	if en, ok := d.idx.m[id]; ok && en.known {
		// One run's marker is there: it answers, and only it may write.
		return false, nil
	}
	owners := s.markerOwners(id, xs)
	n := 0
	for i, x := range xs {
		if !owners[i] || x.cleanedUp() || x.tier < TierFile {
			continue // gets no marker: no state, or none to remember
		}
		st, lastAt, err := s.durableState(id, x)
		if err != nil {
			return false, err
		}
		if _, due := s.markerDue(lastAt); st == genFinished && due {
			n++
		}
	}
	return n > 1, nil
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

// abandonedCurrent: the current run of id is an abandoned one, so the
// finished live ones xs are earlier runs, left as they are (ADR 0092). A
// run starts only once the previous one of its id finished, so a
// generation known not to have finished is the current run. One whose
// state is gone is not known either way: abandoning it settles an
// ambiguity, and the generation the operator did not name answers
// (ADR 0094, decision 2). A marker naming one of xs says it answers.
func (s *shard) abandonedCurrent(id string, gone, xs []*recovered) bool {
	d := s.doneLog
	if d == nil {
		return false // it answers nothing
	}
	if en, ok := d.idx.m[id]; ok && en.known && slices.ContainsFunc(xs, func(x *recovered) bool { return x.meta.Gen == en.run }) {
		return false
	}
	current := false
	for _, x := range gone {
		// A run without a generation predates every run with one (ADR
		// 0092). One whose answer expired no longer holds the id: a later
		// run may have reused it, and the finished ones are handled as
		// they would be without it.
		if x.meta.Gen.legacy() || x.abandonAt < s.markerCut() {
			continue
		}
		if st, _, err := s.durableState(id, x); err == nil && st == genRunning {
			current = true
		}
	}
	if !current {
		return false
	}
	for _, x := range xs {
		if st, _, err := s.durableState(id, x); err != nil || st != genFinished {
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
// earlier: a later run of id started in x's log after it (its answer had
// expired): x answers nothing.
// It is not restored, and its snapshot and blobs are kept (decision 6).
//
// It answers for its id unless another generation does: a marker of its
// own keeps its result, one of another generation, a run of id restored,
// or a marker another run of id gets now answers instead (decision 4).
// Otherwise mark is the marker it gets, failed and abandoned, which keeps
// the answer for IdempotencyTTL whatever happens to its records.
//
// Its records stay, so the feed's notice is produced again from its record
// until the feed acknowledges it (decision 5), and its record says which
// generation its snapshot and blobs belong to (decision 6). They are not
// pinned: other runs of id, and new ones, do not wait for them.
func (s *shard) keepAbandoned(id string, x *recovered, regen uint64, pending []marker, earlier bool) (mark *marker, notice *abandonNotice) {
	answers := !earlier && s.runs[id] == nil && !slices.ContainsFunc(pending, func(m marker) bool { return m.runID == id })
	status := core.StatusFailed.String()
	if d := s.doneLog; d != nil && answers {
		en, ok := d.idx.m[id]
		switch {
		case ok && en.known:
			// Its own (recoverMarkers told its parent), or another run's.
			answers = en.run == x.meta.Gen
			if answers {
				status = en.status // its result stays (decision 4)
			}
		case ok && en.kept:
			// Kept before generations: neither returned nor replaced (ADR 0092).
			answers = false
		case x.abandonAt >= s.markerCut():
			mark = &marker{runID: id, parent: x.meta.Parent, workflow: x.meta.Workflow, meta: x.meta.Meta, creationOrder: x.meta.CreationOrder,
				created: x.meta.Created, updated: x.abandonAt, at: x.abandonAt, status: core.StatusFailed.String(), run: x.meta.Gen, known: true, abandoned: true,
				digest: digestAbandoned(x.meta.Plan)}
			if mark.digest.form == 0 && x.meta.Parent != "" {
				mark.graph = true // ADR 0104
			}
			if mark.digest.form != 0 || mark.graph {
				mark.parentGen = x.meta.ParentGen
			}
		}
	}
	if answers && x.meta.Parent != "" {
		// Its parent does not wait for it any more, marker or not (as for a
		// finished run, recover).
		s.e.addRecoveredChild(x.meta.Parent, id, x.meta.ParentGen, true)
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
		notice = &abandonNotice{r: r, tr: core.Trace{Kind: core.TrRunAbandoned, At: x.abandonAt, Status: status,
			ErrType: ErrorCodeRunAbandoned, Err: errRunAbandoned.Error()}}
		r.feedLSN = x.abandoned
	}
	// Its preservation record is durable (recover writes it first). Its
	// records are kept until the feed acknowledged its notice; its answer,
	// if it gives one, is durable in its marker before the loop starts
	// (ADR 0095, decision 2).
	if !s.feedOK(r) {
		s.abandoned = append(s.abandoned, r)
		s.waitFeed(r, func() { s.releaseAbandoned(r) })
	}
	return mark, notice
}

// abandonNotice is the feed's notice of an abandoned run. Recovery pushes
// it with the traces it produces again, in the order of their positions
// (issue 173).
type abandonNotice struct {
	r  *run
	tr core.Trace
}

// The preservation record of an abandoned run (ADR 0095): which data the
// engine keeps for it, apart from its log, until an operator's checked
// delete. Once it is durable, the feed acknowledged the run's notice and
// its answer is durable in its marker, the run's records may be retired.

// preservedKey is where the preservation record of the run named n is.
func preservedKey(n AbandonRun) string { return "abandoned/" + n.String() }

type preservation struct {
	RunID       string `json:"run_id"`
	Tier        Tier   `json:"tier"`
	Generation  string `json:"generation"`
	AbandonedAt int64  `json:"abandoned_at"`
	Snapshot    string `json:"snapshot"`
	Blobs       string `json:"blobs"`
	// Provable: the snapshot and blobs belong to this run by their keys,
	// which name its generation. A run without one shares its keys with
	// every run of its id without one, in any tier: its data is kept as
	// data whose run is unknown (ADR 0095, decision 3).
	Provable bool `json:"provable"`
	// SnapshotDeleted: the operator deleted its snapshot (data whose run is
	// unknown, ADR 0096); its blobs, and this record, are kept.
	SnapshotDeleted bool `json:"snapshot_deleted,omitempty"`
	// BlobsDeleting: the objects of its blob group, by the names the store
	// listed them by, that the operator named to delete, with their
	// fingerprints (ADR 0096), recorded before each is deleted.
	BlobsDeleting map[string]string `json:"blobs_deleting,omitempty"`
}

// preserve makes x's preservation record durable, if it is not yet: an
// entry in the catalog, which is where the records are (preserved.go). A
// record written before the catalog was kept, at preservedKey, is added
// to it. x's abandonment record is in its log: its data is not deleted by
// this Start.
func (s *shard) preserve(id string, x *recovered) error {
	n := AbandonRun{RunID: id, Tier: x.tier, Generation: x.meta.Gen.String()}
	s.e.markInLog(n)
	if s.e.listed(n) {
		return nil
	}
	p, ok, err := s.e.readPreservation(n)
	if err != nil {
		return err
	}
	if !ok {
		p = preservation{RunID: id, Tier: x.tier, Generation: n.Generation, AbandonedAt: x.abandonAt,
			Snapshot: snapKey(id, x.meta.Gen), Blobs: runGroup(id, x.meta.Gen), Provable: !x.meta.Gen.legacy()}
	}
	return s.e.catalogAdd(p)
}

// legacyPreserved: gen is no generation, and a run of id without one was
// abandoned in some tier. The keys of its snapshot and blobs are those of
// every run of id without a generation: they are kept, whatever deletes
// them (ADR 0095, decision 3).
func (e *Engine) legacyPreserved(id string, gen runGen) (bool, error) {
	return e.legacyKept(id, gen, e.hasPreservation)
}

// legacySnapshotPreserved: as legacyPreserved, for the snapshot only: a
// snapshot an operator deleted by name (ADR 0096) is not kept any more,
// though the blobs are.
func (e *Engine) legacySnapshotPreserved(id string, gen runGen) (bool, error) {
	return e.legacyKept(id, gen, e.keepsSnapshot)
}

func (e *Engine) legacyKept(id string, gen runGen, kept func(AbandonRun) (bool, error)) (bool, error) {
	if !gen.legacy() {
		return false, nil
	}
	for t := TierFile; t < tierCount; t++ {
		if ok, err := kept(AbandonRun{RunID: id, Tier: t, Generation: "legacy"}); ok || err != nil {
			return ok, err
		}
	}
	return false, nil
}

// markOwnLog marks the runs of id without a generation that share their
// snapshot's key with one abandoned in another tier: in its logs, named in
// pick, or before, with its records retired since (its preservation
// record). Each is restored from its own records only (recovered.ownLog).
func (s *shard) markOwnLog(id string, cands, pick []*recovered) error {
	var abandoned [tierCount]bool
	for _, x := range cands {
		if x.meta.Gen.legacy() && (x.abandoned != 0 || slices.Contains(pick, x)) {
			abandoned[x.tier] = true
		}
	}
	for _, x := range cands {
		if !x.meta.Gen.legacy() || x.tier < TierFile || x.cleanedUp() {
			continue
		}
		for t := TierFile; t < tierCount && !x.ownLog; t++ {
			if t == x.tier {
				continue
			}
			if abandoned[t] {
				x.ownLog = true
				break
			}
			// Its snapshot deleted by name, the key holds nothing of it.
			ok, err := s.e.keepsSnapshot(AbandonRun{RunID: id, Tier: t, Generation: "legacy"})
			if err != nil {
				return fmt.Errorf("run %s: reading preservation records: %w", x.name(id), err)
			}
			x.ownLog = ok
		}
		if x.ownLog && x.startLSN == 0 {
			// Without that snapshot, nothing can be mistaken for its state:
			// it is handled as any run with neither (stateErr).
			_, err := s.e.snaps.Get(snapKey(id, x.meta.Gen))
			if err != nil && !errors.Is(err, blob.ErrNotFound) {
				return fmt.Errorf("run %s: reading its snapshot: %w", x.name(id), err)
			}
			x.sharedSnap = err == nil
		}
	}
	return nil
}

// releaseAbandoned stops keeping r's records (ADR 0095, decision 2).
func (s *shard) releaseAbandoned(r *run) {
	if i := slices.Index(s.abandoned, r); i >= 0 {
		s.abandoned = slices.Delete(s.abandoned, i, i+1)
	}
}
