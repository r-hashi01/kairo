package engine

import (
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"sync"

	"github.com/r-hashi01/kairo/internal/inputdigest"
	"github.com/r-hashi01/kairo/wal"
)

// Finished-run markers (ADR 0027). When a run of the file tier or above
// finishes, the shard appends a small marker (run id, finish time, status)
// to its done log and keeps it in an in-memory index for IdempotencyTTL.
// Submit, Get and Wait consult the index, so a RunID that finished before
// a restart is still recognized. The run's snapshot and blobs are deleted,
// and its records released for retirement, only once the marker is
// durable.

// Marker version 2 adds kept (ADR 0050), version 3 adds parent (ADR 0067),
// version 4 adds code-workflow listing metadata (ADR 0068), and version 5
// adds the store-local creation ordinal (ADR 0083), and version 6 the run's
// generation (ADR 0092). This version writes version 6 for every marker
// but an abandoned run's: binaries predating generations reject it, and a
// marker of an earlier version is known to come from before them.
//
// Version 7 adds abandoned (ADR 0094). Only the marker of an abandoned run
// is written as version 7, so a done log without one is still read by
// binaries predating abandonment.
//
// Version 8 adds the input digest of a run of an SDK's plan, or that it has
// none (ADR 0102, decision 3). Every such run's marker is written as
// version 8, and only theirs: binaries that would answer it without its
// digest reject it, and the markers of graph runs keep their version.
const markerVersion = 9

// markerVersionDigest is the version that first records the input digest
// of a run of an SDK's plan (ADR 0102); version 9 also records the
// generation of its parent run (ADR 0103).
const markerVersionDigest = 8

const markerVersionAbandoned = 7

const markerVersionGen = 6

type marker struct {
	runID         string
	at            int64 // unix ms
	status        string
	parent        string
	workflow      string
	meta          []byte
	creationOrder int64
	created       int64
	updated       int64
	// kept: the run's output is in the blob store under keptKey(runID,
	// run, known, gen), written before this marker (ADR 0050).
	kept bool
	gen  uint64 // the log position of the event that finished the run
	// run is the generation of the run (ADR 0092), zero for a legacy run.
	// known: the marker records it (version 6). A marker written before
	// generations cannot say which run its kept output belongs to.
	run   runGen
	known bool
	// abandoned: an operator abandoned the run when its state could not be
	// restored (ADR 0094). Its status is failed.
	abandoned bool
	// digest is the input digest of a run of an SDK's plan (ADR 0102),
	// derived from its input when it finished: the marker is version 8 or
	// later.
	digest runDigest
	// parentGen: the generation of the parent run it was attached to (ADR
	// 0103), of a run of an SDK's plan (version 9); zero: none recorded.
	parentGen runGen
	// graph: a graph run with a parent, recorded as one (version 9, ADR
	// 0104), so that it is not taken for an SDK run's marker before the
	// digest. A graph run without a parent keeps the earlier versions.
	graph bool
}

// runDigest is what a finished run keeps of its input digest (ADR 0102,
// decision 3): none recorded (a graph run's, or a marker before version 8),
// the digest, or that it has none (its input has no canonical form, or it
// was abandoned without its state).
type runDigest struct {
	form uint8 // 0: not recorded; inputDigestForm: recorded
	ok   bool  // the digest is known
	sum  [sha256.Size]byte
}

// inputDigestForm is the form of the input digest a marker of version 8
// records: RunInfo.InputDigestVersion, as the SDKs' rows keep it (ADR 0099).
const inputDigestForm = 1

// digestOfRun is the digest recorded for a finished run of plan with input
// (its start input, which only its start sets): none for a graph run.
func digestOfRun(plan string, input []byte) runDigest {
	if _, _, sdk := inputdigest.SDKPlan(plan); !sdk {
		return runDigest{}
	}
	d := runDigest{form: inputDigestForm}
	if h, ok := inputdigest.OfRun(plan, input); ok {
		if _, err := hex.Decode(d.sum[:], []byte(h)); err == nil {
			d.ok = true
		}
	}
	return d
}

// entry is d as a doneEntry keeps it: nil when none is recorded.
func (d runDigest) entry() *runDigest {
	if d.form == 0 {
		return nil
	}
	return &d
}

// digestAbandoned is the digest recorded for a run of plan abandoned
// without its state (ADR 0094): none, for a run of an SDK's plan (ADR
// 0102, decision 2).
func digestAbandoned(plan string) runDigest {
	if _, _, sdk := inputdigest.SDKPlan(plan); !sdk {
		return runDigest{}
	}
	return runDigest{form: inputDigestForm}
}

// digestOfInfo is the digest ri, a finished run's, gives (info).
func digestOfInfo(ri RunInfo) runDigest {
	d := runDigest{form: uint8(ri.InputDigestVersion)}
	if ri.InputDigest != "" {
		if _, err := hex.Decode(d.sum[:], []byte(ri.InputDigest)); err == nil {
			d.ok = true
		}
	}
	return d
}

// info sets the digest of ri, a finished run's.
func (d runDigest) info(ri *RunInfo) {
	if d.form == 0 {
		return
	}
	ri.InputDigestVersion = int(d.form)
	if d.ok {
		ri.InputDigest = hex.EncodeToString(d.sum[:])
	}
}

// keptKey is where a finished run's kept output is (ADR 0050). Not under
// the run's blob group, which is deleted when it finishes (ADR 0024).
//
// A marker written before generations (!known) named it by the log
// position of the event that finished the run: unique within one log, not
// across the tiers' logs, so such an output is kept where it is and never
// read or deleted as a run's (ADR 0092). Since generations it is named by
// the run's generation; a legacy run that finishes now gets a key no
// earlier marker uses.
func keptKey(runID string, run runGen, known bool, gen uint64) string {
	switch {
	case !known:
		return fmt.Sprintf("kept/%s/%d", runID, gen)
	case run.legacy():
		// "#", not "/", before the number: the last part of a key written
		// before generations is the number alone, so no run's earlier key
		// is this one, whatever its id.
		return fmt.Sprintf("kept/%s#legacy#%d", runID, gen)
	}
	return "kept/" + runID + "#" + run.String()
}

var errBadMarker = errors.New("engine: malformed done-log record")

func encodeMarker(b []byte, m marker) []byte {
	switch {
	case m.digest.form != 0 || m.graph:
		return encodeMarkerVersion(b, m, markerVersion) // an SDK plan's run, or a graph run with a parent (ADR 0102-0104)
	case m.abandoned:
		return encodeMarkerVersion(b, m, markerVersionAbandoned)
	}
	return encodeMarkerVersion(b, m, markerVersionGen)
}

// encodeMarkerVersion writes m as version writes it; only tests write a
// version other than markerVersion (to read markers of earlier versions).
func encodeMarkerVersion(b []byte, m marker, version byte) []byte {
	b = append(b, version)
	b = binary.AppendVarint(b, m.at)
	b = binary.AppendUvarint(b, uint64(len(m.runID)))
	b = append(b, m.runID...)
	b = binary.AppendUvarint(b, uint64(len(m.status)))
	b = append(b, m.status...)
	if !m.kept {
		b = append(b, 0)
	} else {
		b = append(b, 1)
		b = binary.AppendUvarint(b, m.gen)
	}
	b = appendStr(b, m.parent)
	if version >= 4 {
		b = appendStr(b, m.workflow)
		b = appendStr(b, string(m.meta))
		b = binary.AppendVarint(b, m.created)
		b = binary.AppendVarint(b, m.updated)
	}
	if version >= 5 {
		b = binary.AppendVarint(b, m.creationOrder)
	}
	if version >= 6 {
		if m.run.legacy() {
			b = append(b, 0)
		} else {
			b = append(b, 1)
			b = append(b, m.run[:]...)
		}
	}
	if version >= 7 {
		var flags byte
		if m.abandoned {
			flags |= 1
		}
		b = append(b, flags)
	}
	if version >= 8 {
		switch {
		case m.graph && version >= 9:
			b = append(b, 2) // a graph run, keeping no digest (ADR 0104)
		case !m.digest.ok:
			b = append(b, 0)
		default:
			b = append(b, 1)
			b = append(b, m.digest.sum[:]...)
		}
	}
	if version >= 9 {
		b = appendGen(b, m.parentGen)
	}
	return b
}

func decodeMarker(rec []byte) (marker, error) {
	var m marker
	if len(rec) == 0 || rec[0] < 1 || rec[0] > markerVersion {
		return m, errBadMarker
	}
	version := rec[0]
	rec = rec[1:]
	at, k := binary.Varint(rec)
	if k <= 0 {
		return m, errBadMarker
	}
	m.at, rec = at, rec[k:]
	str := func() (string, bool) {
		n, k := binary.Uvarint(rec)
		if k <= 0 || uint64(len(rec)-k) < n {
			return "", false
		}
		s := string(rec[k : k+int(n)])
		rec = rec[k+int(n):]
		return s, true
	}
	var ok1, ok2 bool
	m.runID, ok1 = str()
	m.status, ok2 = str()
	if version >= 2 && ok1 && ok2 {
		if len(rec) == 0 || rec[0] > 1 {
			return m, errBadMarker
		}
		m.kept, rec = rec[0] == 1, rec[1:]
		if m.kept {
			gen, k := binary.Uvarint(rec)
			if k <= 0 {
				return m, errBadMarker
			}
			m.gen, rec = gen, rec[k:]
		}
	}
	if version >= 3 && ok1 && ok2 {
		m.parent, ok1 = str()
	}
	if version >= 4 && ok1 && ok2 {
		m.workflow, ok1 = str()
		var meta string
		meta, ok2 = str()
		m.meta = []byte(meta)
		if ok1 && ok2 {
			created, n := binary.Varint(rec)
			if n <= 0 {
				return m, errBadMarker
			}
			m.created, rec = created, rec[n:]
			updated, n := binary.Varint(rec)
			if n <= 0 {
				return m, errBadMarker
			}
			m.updated, rec = updated, rec[n:]
		}
	}
	if version >= 5 && ok1 && ok2 {
		order, n := binary.Varint(rec)
		// Version 6 is written for every marker: no ordinal is 0.
		if n <= 0 || order < 0 || (order == 0 && version < 6) || order > maxCreationOrder {
			return m, errBadMarker
		}
		m.creationOrder, rec = order, rec[n:]
	}
	if version >= 6 && ok1 && ok2 {
		m.known = true
		switch {
		case len(rec) > 0 && rec[0] == 0:
			rec = rec[1:]
		case len(rec) > len(m.run) && rec[0] == 1:
			copy(m.run[:], rec[1:])
			rec = rec[1+len(m.run):]
			if m.run.legacy() {
				return m, errBadMarker
			}
		default:
			return m, errBadMarker
		}
	}
	if version >= 7 && ok1 && ok2 {
		if len(rec) == 0 || rec[0]&^1 != 0 {
			return m, errBadMarker
		}
		m.abandoned, rec = rec[0]&1 != 0, rec[1:]
	}
	if version >= 8 && ok1 && ok2 {
		m.digest.form = inputDigestForm
		switch {
		case version >= 9 && len(rec) > 0 && rec[0] == 2:
			// A graph run with a parent (ADR 0104): no digest, and not an
			// SDK run's.
			if m.parent == "" {
				return m, errBadMarker
			}
			m.digest.form, m.graph = 0, true
			rec = rec[1:]
		case len(rec) > 0 && rec[0] == 0:
			rec = rec[1:]
		case len(rec) > len(m.digest.sum) && rec[0] == 1:
			m.digest.ok = true
			copy(m.digest.sum[:], rec[1:])
			rec = rec[1+len(m.digest.sum):]
		default:
			return m, errBadMarker
		}
	}
	if version >= 9 && ok1 && ok2 {
		switch {
		case len(rec) > 0 && rec[0] == 0:
			rec = rec[1:]
		case len(rec) > len(m.parentGen) && rec[0] == 1:
			copy(m.parentGen[:], rec[1:])
			rec = rec[1+len(m.parentGen):]
			if m.parentGen.legacy() || m.parent == "" {
				return m, errBadMarker
			}
		default:
			return m, errBadMarker
		}
	}
	if !ok1 || !ok2 || len(rec) != 0 {
		return m, errBadMarker
	}
	return m, nil
}

type doneEntry struct {
	at            int64
	lsn           uint64
	status        string
	parent        string
	workflow      string
	meta          []byte
	creationOrder int64
	created       int64
	updated       int64
	kept          bool   // the output is kept (ADR 0050)
	gen           uint64 // see marker
	run           runGen // see marker
	known         bool   // see marker
	abandoned     bool   // see marker
	// digest: see marker; nil when it records none (a graph run's, or a
	// marker before version 8), so that those pay no more than a pointer.
	digest *runDigest
	// parentGen, graph: see marker.
	parentGen runGen
	graph     bool
}

// doneIndex is written by the shard loop and read by Submit, Get and Wait.
type doneIndex struct {
	mu sync.RWMutex
	m  map[string]doneEntry
}

// get returns the marker of id if it finished at or after cut.
func (x *doneIndex) get(id string, cut int64) (doneEntry, bool) {
	x.mu.RLock()
	en, ok := x.m[id]
	x.mu.RUnlock()
	return en, ok && en.at >= cut
}

type doneRef struct {
	id  string
	at  int64
	lsn uint64
}

// doneHeap is a min-heap of markers by when their run finished (then log
// order).
type doneHeap []doneRef

func (h doneHeap) Len() int { return len(h) }
func (h doneHeap) Less(i, j int) bool {
	return h[i].at < h[j].at || h[i].at == h[j].at && h[i].lsn < h[j].lsn
}
func (h doneHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *doneHeap) Push(x any)   { *h = append(*h, x.(doneRef)) }
func (h *doneHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	old[len(old)-1] = doneRef{}
	*h = old[:len(old)-1]
	return x
}

// track records a marker in the index in both orders.
func (d *doneLog) track(ref doneRef) {
	d.order = append(d.order, ref)
	heap.Push(&d.byAt, ref)
}

// live: ref is the marker in the index for its id (not one replaced).
// With idx.mu held.
func (d *doneLog) live(ref doneRef) bool {
	en, ok := d.idx.m[ref.id]
	return ok && en.lsn == ref.lsn
}

type doneWait struct {
	lsn   uint64
	after func()
}

// doneLog is a shard's log of markers. Only the shard loop touches it
// (recovery runs before the loop starts).
type doneLog struct {
	sink      wal.Sink
	committer *wal.Committer
	buf       []byte
	lsn       uint64 // last assigned
	durable   uint64
	failed    error
	waiting   []doneWait // finish jobs waiting for their marker, in LSN order
	// order: markers logged, in log (LSN) order from head, for the bound
	// the log is retired behind; byAt: the same, by when each run
	// finished, for what expires (by IdempotencyTTL, or past the cap)
	// first. A run's marker is logged once its output is kept, so the two
	// orders differ (issue 261). Either may hold markers no longer in the
	// index (replaced by a later run of the id), skipped as they come up.
	order   []doneRef
	head    int
	byAt    doneHeap
	expired int // markers dropped since the last Retire
	warned  bool
	idx     doneIndex
	// expiredKept: kept outputs recovery found no longer needed (expired,
	// or replaced by a later marker), deleted once the whole log is read
	// (ADR 0050).
	expiredKept []keptRef
	// deleting: done-log LSNs of markers whose kept output is being (or
	// failed to be) deleted. The log is not retired past them, so a
	// restart finds those markers and deletes again: an output is never
	// left behind with nothing that points at it (ADR 0050).
	deleting map[uint64]struct{}
}

// keptRef names a kept output, and the done-log LSN of its marker.
type keptRef struct {
	id       string
	gen, lsn uint64
	run      runGen
	known    bool
}

// markerRetireEvery: the done log is retired once this many markers expired, so
// a database is not asked to delete on every finish.
var markerRetireEvery = 1024

// expireChunk bounds how many markers are dropped per hold of the index
// lock.
const expireChunk = 4096

func newDoneLog(s *shard, sink wal.Sink) *doneLog {
	d := &doneLog{sink: sink, idx: doneIndex{m: map[string]doneEntry{}}, deleting: map[uint64]struct{}{}}
	d.committer = wal.NewCommitter(sink, func(lsn uint64, err error) {
		s.inbox.Push(msg{kind: mDoneAck, lsn: lsn, err: err})
	})
	d.buf = d.committer.Buffer()
	return d
}

func (s *shard) markerCut() int64 { return s.now - s.e.cfg.IdempotencyTTL.Milliseconds() }

// marker returns the unexpired marker of id, if any. Safe from any
// goroutine.
func (e *Engine) marker(id string) (doneEntry, bool) {
	s := e.shardFor(id)
	if s.doneLog == nil {
		return doneEntry{}, false
	}
	return s.doneLog.idx.get(id, e.cfg.Now().UnixMilli()-e.cfg.IdempotencyTTL.Milliseconds())
}

func doneFromMarker(m marker, lsn uint64) doneEntry {
	return doneEntry{at: m.at, lsn: lsn, status: m.status, parent: m.parent, workflow: m.workflow, meta: m.meta,
		creationOrder: m.creationOrder, created: m.created, updated: m.updated, kept: m.kept, gen: m.gen, run: m.run, known: m.known,
		abandoned: m.abandoned, digest: m.digest.entry(), parentGen: m.parentGen, graph: m.graph}
}

// answering is the generation of the run en answers for: zero when it is
// a legacy run's, or a marker's from before generations (ADR 0092).
func (en doneEntry) answering() runGen {
	if !en.known {
		return runGen{}
	}
	return en.run
}

// addMarker logs a marker for a finished run; after runs once it is
// durable. kept: its output was durably put under keptKey(id, gen) first.
// digest: of its start input (digestOfRun).
func (s *shard) addMarker(r *run, status string, kept bool, gen uint64, digest runDigest, after func()) {
	d := s.doneLog
	// at: when it finished (its last event), not when the marker is
	// written: its output may have been kept in between, and its retention
	// runs from its end (ADR 0027; issue 261).
	m := marker{runID: r.id, parent: r.parent, workflow: r.workflow, meta: r.meta, creationOrder: r.creationOrder, created: r.created, updated: r.updated,
		at: r.updated, status: status, kept: kept, gen: gen, run: r.gen, known: true, digest: digest}
	if digest.form == 0 && r.parent != "" {
		m.graph = true // a graph run with a parent (ADR 0104)
	}
	if digest.form != 0 || m.graph {
		m.parentGen = r.parentGen // the parent run it was attached to (ADR 0103)
	}
	d.buf = wal.Frame(d.buf, encodeMarker(nil, m))
	d.lsn++
	d.idx.mu.Lock()
	d.idx.m[r.id] = doneFromMarker(m, d.lsn)
	d.idx.mu.Unlock()
	d.track(doneRef{id: r.id, at: m.at, lsn: d.lsn})
	if after != nil {
		d.waiting = append(d.waiting, doneWait{lsn: d.lsn, after: after})
	}
	s.expireMarkers()
}

// forgetMarker drops id from the index: r, a new run with this id, started
// (or was recovered), so Get and Wait must not report the old one. It
// leaves id's children: a run recovered with this id keeps the children
// recovered for it, in whatever order the shards recover them (issue 246);
// a new run of the id forgets the earlier run's tree itself (startRun).
//
// The old run's place among its parent's children goes, but not r's: in
// another run of the parent's id it is the old one's (ADR 0103); in the
// same run (or one the old run kept no generation of) it is r's now, taken
// by its attach (or recovered for it).
func (s *shard) forgetMarker(id string, r *run) {
	d := s.doneLog
	if d == nil {
		return
	}
	d.idx.mu.Lock()
	en, ok := d.idx.m[id]
	delete(d.idx.m, id)
	d.idx.mu.Unlock()
	if ok && en.kept {
		// The earlier run's output, under its own generation: the new
		// run's will have another key.
		s.deleteKept([]keptRef{{id: id, gen: en.gen, lsn: en.lsn, run: en.run, known: en.known}})
	}
	if ok && en.parent != "" {
		if en.parent != r.parent || !(childRef{parentGen: en.parentGen}).of(r.parentGen) {
			s.e.detach(en.parent, id, en.parentGen)
		}
	}
}

// deleteKept deletes kept outputs off the loop. Their markers are kept in
// the log until each is gone (mKeptDeleted), so a crash or a failure is
// retried at the next start (ADR 0050).
func (s *shard) deleteKept(refs []keptRef) {
	d := s.doneLog
	for _, r := range refs {
		d.deleting[r.lsn] = struct{}{}
	}
	s.e.doIO(func() {
		for _, r := range refs {
			if s.e.deleteKept(r) == nil {
				s.inbox.Push(msg{kind: mKeptDeleted, lsn: r.lsn})
			}
		}
	})
}

func (s *shard) doneAck(lsn uint64, err error) {
	d := s.doneLog
	if err != nil {
		// Keep waiting: the runs keep their snapshots and records, so
		// nothing is forgotten, only not cleaned up.
		if d.failed == nil {
			s.failedLogs.Add(1)
		}
		d.failed = err
		s.e.checkFenced(err)
		log.Printf("kairo: shard %d: done log write failed: %v", s.id, err)
		return
	}
	if d.failed != nil {
		// As for the run logs (shard.ack): nothing after a failure is durable.
		return
	}
	d.durable = max(d.durable, lsn)
	i := 0
	for ; i < len(d.waiting) && d.waiting[i].lsn <= d.durable; i++ {
		d.waiting[i].after()
	}
	if i > 0 {
		n := copy(d.waiting, d.waiting[i:])
		clear(d.waiting[n:])
		d.waiting = d.waiting[:n]
	}
}

// expireMarkers drops markers of runs that finished before IdempotencyTTL,
// and those of the runs that finished first beyond the per-shard cap, from
// the index; the done log is retired behind the first one still in it.
func (s *shard) expireMarkers() {
	d := s.doneLog
	cut := s.markerCut()
	limit := s.e.doneMax
	warn := false
	var kept []keptRef // outputs to delete with their markers (ADR 0050)
	for more := true; more; {
		// In chunks, so readers are not held off for a whole backlog (the
		// first finish after a long idle period may expire millions).
		d.idx.mu.Lock()
		more = false
		for n := 0; len(d.byAt) > 0; n++ {
			if n == expireChunk {
				more = true
				break
			}
			ref := d.byAt[0]
			if en, ok := d.idx.m[ref.id]; ok && en.lsn == ref.lsn {
				over := len(d.idx.m) > limit
				if ref.at >= cut && !over {
					break
				}
				if over && ref.at >= cut && !d.warned {
					d.warned, warn = true, true
				}
				delete(d.idx.m, ref.id)
				s.forgetTree(ref.id)
				if en.parent != "" {
					s.e.detach(en.parent, ref.id, en.parentGen)
				}
				if en.kept {
					kept = append(kept, keptRef{id: ref.id, gen: en.gen, lsn: ref.lsn, run: en.run, known: en.known})
				}
			}
			heap.Pop(&d.byAt)
			d.expired++
		}
		d.idx.mu.Unlock()
	}
	if warn {
		log.Printf("kairo: shard %d: more than %d finished-run markers; dropping the oldest before IdempotencyTTL (raise IdempotencyMax)", s.id, limit)
	}
	if len(kept) > 0 {
		s.deleteKept(kept)
	}
	s.advanceOrder()
	if d.head > 1024 && d.head*2 > len(d.order) {
		n := copy(d.order, d.order[d.head:])
		clear(d.order[n:])
		d.order, d.head = d.order[:n], 0
	}
	if d.expired >= markerRetireEvery && d.failed == nil {
		d.expired = 0
		d.committer.Retire(s.markerBound())
	}
}

// advanceOrder moves order's head past the markers no longer in the index
// (dropped out of log order, or replaced). Shard loop, or recovery before
// it.
func (s *shard) advanceOrder() {
	d := s.doneLog
	d.idx.mu.RLock()
	for d.head < len(d.order) && !d.live(d.order[d.head]) {
		d.order[d.head] = doneRef{}
		d.head++
	}
	d.idx.mu.RUnlock()
}

// markerBound is the first done-log LSN still needed: the first marker
// logged that is still in the index, or of a kept output still being
// deleted.
func (s *shard) markerBound() uint64 {
	d := s.doneLog
	s.advanceOrder()
	b := d.lsn + 1
	if d.head < len(d.order) {
		b = d.order[d.head].lsn
	}
	for lsn := range d.deleting {
		b = min(b, lsn)
	}
	return b
}

// recoverMarkers loads the unexpired markers of the done log.
func (s *shard) recoverMarkers() error {
	d := s.doneLog
	cut := s.markerCut()
	err := d.sink.ReadAll(func(lsn uint64, rec []byte) error {
		m, err := decodeMarker(rec)
		if err != nil {
			return err
		}
		s.e.observeCreationOrder(m.creationOrder)
		if m.kept && !m.known {
			// An output kept before generations, its marker expired or
			// not: kept, and recorded while the marker says so (ADR 0096).
			s.e.noteUnattributed(unattributedEntry{Reason: reasonKeptOutputUnverified, RunID: m.runID,
				Store: storeBlobs, Key: keptKey(m.runID, m.run, false, m.gen), FoundAt: s.now})
		}
		d.expired++
		if m.at < cut {
			if m.kept {
				// Expired while the engine was down, or its delete did
				// not happen: delete its output now (ADR 0050).
				d.expiredKept = append(d.expiredKept, keptRef{id: m.runID, gen: m.gen, lsn: lsn, run: m.run, known: m.known})
			}
			return nil
		}
		if old, ok := d.idx.m[m.runID]; ok && old.kept {
			// A later run with this id: the earlier output is not needed.
			d.expiredKept = append(d.expiredKept, keptRef{id: m.runID, gen: old.gen, lsn: old.lsn, run: old.run, known: old.known})
		}
		d.idx.m[m.runID] = doneFromMarker(m, lsn)
		if m.parent != "" {
			s.e.addRecoveredChild(m.parent, m.runID, m.parentGen, true)
		}
		d.track(doneRef{id: m.runID, at: m.at, lsn: lsn})
		return nil
	})
	if err != nil {
		return err
	}
	next := d.sink.Next()
	d.lsn, d.durable = next-1, next-1
	d.expired -= len(d.order)
	// Before the loop starts: deleted here, in order. One that fails keeps
	// its marker in the log for the next start.
	for _, r := range d.expiredKept {
		if s.e.deleteKept(r) != nil {
			d.deleting[r.lsn] = struct{}{}
		}
	}
	d.expiredKept = nil
	return nil
}

// writeMarkers durably logs markers for runs recovery found finished but
// unmarked (a crash right after they finished). It runs before the loop
// starts, writing to the sink directly.
func (s *shard) writeMarkers(ms []marker) error {
	d := s.doneLog
	var b []byte
	for _, m := range ms {
		b = wal.Frame(b, encodeMarker(nil, m))
	}
	if err := d.sink.Append(b); err != nil {
		return err
	}
	for _, m := range ms {
		d.lsn++
		if old, ok := d.idx.m[m.runID]; ok && old.kept && keptKey(m.runID, old.run, old.known, old.gen) != keptKey(m.runID, m.run, m.known, m.gen) &&
			s.e.deleteKept(keptRef{id: m.runID, gen: old.gen, run: old.run, known: old.known}) != nil {
			// An earlier run's output, replaced (before the loop starts).
			d.deleting[old.lsn] = struct{}{}
		}
		d.idx.m[m.runID] = doneFromMarker(m, d.lsn)
		d.track(doneRef{id: m.runID, at: m.at, lsn: d.lsn})
	}
	d.durable = d.lsn
	return nil
}
