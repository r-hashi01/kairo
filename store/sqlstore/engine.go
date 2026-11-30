package sqlstore

import (
	"database/sql"
	"fmt"

	"github.com/r-hashi01/kairo/engine"
	"github.com/r-hashi01/kairo/wal"
)

// Sinks returns an engine.Config.Sinks function storing each shard's file
// tier log in db as "shard-NNN/file". The memory tier keeps wal.MemSink.
// Use the database only where it is at least as durable as a local file;
// it is not reported as the replicated tier. These logs do not claim the
// namespace; NewBackend does (ADR 0091).
func Sinks(db *sql.DB, d Dialect, o Options) func(engine.Tier, int) (wal.Sink, error) {
	return func(t engine.Tier, shard int) (wal.Sink, error) {
		switch t {
		case engine.TierMemory:
			return &wal.MemSink{}, nil
		case engine.TierFile:
			s, err := OpenSink(db, d, fmt.Sprintf("shard-%03d/file", shard), o)
			if err != nil {
				return nil, err // not a typed nil inside the interface
			}
			return s, nil
		}
		return nil, nil
	}
}

// DoneLogs returns an engine.Config.DoneLogs function storing each shard's
// finished-run markers (ADR 0027) in db as "shard-NNN/done".
func DoneLogs(db *sql.DB, d Dialect, o Options) func(int) (wal.Sink, error) {
	return func(shard int) (wal.Sink, error) {
		s, err := OpenSink(db, d, fmt.Sprintf("shard-%03d/done", shard), o)
		if err != nil {
			return nil, err
		}
		return s, nil
	}
}

// Backend bundles what engine.Config needs: Sinks and DoneLogs for the
// logs and one Store for snapshots and blobs. It owns its namespace (ADR
// 0091): another NewBackend on the same namespace takes it over, and from
// then on this backend can change nothing in it, neither logs nor
// snapshots nor blobs.
type Backend struct {
	Sinks    func(engine.Tier, int) (wal.Sink, error)
	DoneLogs func(int) (wal.Sink, error)
	Store    *Store
}

// Configure sets the storage fields of cfg to this backend.
func (b *Backend) Configure(cfg *engine.Config) {
	cfg.Sinks, cfg.DoneLogs, cfg.Snapshots, cfg.Blobs = b.Sinks, b.DoneLogs, b.Store, b.Store
}

// NewBackend creates the tables (unless Options.SkipCreate), claims the
// namespace and returns the backend for db.
func NewBackend(db *sql.DB, d Dialect, o Options) (*Backend, error) {
	q, err := prepare(db, &d, &o)
	if err != nil {
		return nil, err
	}
	own, err := claimNamespace(db, q, o)
	if err != nil {
		return nil, err
	}
	open := func(logID string) (wal.Sink, error) {
		s, err := openSink(db, q, o, logID, own)
		if err != nil {
			return nil, err // not a typed nil inside the interface
		}
		return s, nil
	}
	return &Backend{
		Sinks: func(t engine.Tier, shard int) (wal.Sink, error) {
			switch t {
			case engine.TierMemory:
				return &wal.MemSink{}, nil
			case engine.TierFile:
				return open(fmt.Sprintf("shard-%03d/file", shard))
			}
			return nil, nil
		},
		DoneLogs: func(shard int) (wal.Sink, error) { return open(fmt.Sprintf("shard-%03d/done", shard)) },
		Store:    &Store{db: db, q: q, o: o, part: d.PartSize, owner: own},
	}, nil
}
