package engine

import "github.com/r-hashi01/kairo/wal"

// cleanupRun writes the cleanup record of r, a finished run of the file
// tier or above whose state no job needs any more (its kept output, its
// marker, the feed's acknowledgements: ADR 0090), and runs del, which
// deletes its snapshot and blobs, once the record is durable. Until then a
// restart that finds the snapshot gone knows it was lost, not cleaned up.
func (s *shard) cleanupRun(r *run, del func()) {
	l := s.logFor(r)
	if l == nil || r.tier < TierFile {
		s.e.doIO(del)
		return
	}
	l.buf = wal.Frame(l.buf, encodeCleanup(nil, r.id, r.gen))
	l.lsn++
	r.lastLSN = l.lsn
	s.holdAt(l, held{lsn: l.lsn, kind: hCleanup, run: r, after: del})
}
