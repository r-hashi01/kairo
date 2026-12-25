// Package engine wires the pieces into a runtime: shards own runs and apply
// events to the core, the dispatcher allocates quota and feeds pulling
// workers, the durability log, observability stream and live stream are
// three independent write paths.
package engine

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/r-hashi01/kairo/blob"
	"github.com/r-hashi01/kairo/core"
	"github.com/r-hashi01/kairo/internal/durablefs"
	"github.com/r-hashi01/kairo/ir"
	"github.com/r-hashi01/kairo/live"
	"github.com/r-hashi01/kairo/metrics"
	"github.com/r-hashi01/kairo/mpsc"
	"github.com/r-hashi01/kairo/obs"
	"github.com/r-hashi01/kairo/sched"
	"github.com/r-hashi01/kairo/seal"
	"github.com/r-hashi01/kairo/task"
	"github.com/r-hashi01/kairo/wal"
)

// Tier is the durability tier of a run, chosen at admission.
type Tier uint8

const (
	TierNone       Tier = iota // nothing is logged; a crash loses the run
	TierMemory                 // log kept in (shared) memory
	TierFile                   // log fsynced to local files
	TierReplicated             // log acknowledged by replicas (bring your own Sink)
	tierCount
)

var tierNames = []string{"none", "memory", "file", "replicated"}

func (t Tier) String() string { return tierNames[t] }

func (t Tier) MarshalText() ([]byte, error) { return []byte(t.String()), nil }

func (t *Tier) UnmarshalText(b []byte) error {
	for i, n := range tierNames {
		if n == string(b) {
			*t = Tier(i)
			return nil
		}
	}
	return fmt.Errorf("unknown tier %q", b)
}

type Config struct {
	// Shards is the number of shards (one event loop each). Default:
	// GOMAXPROCS.
	Shards   int
	Registry *ir.Registry

	// DataDir enables the file tier (wal/, snapshots/, blobs/ below it).
	DataDir string
	// NoSync skips fsync for the file tier (for tmpfs, or tests).
	NoSync bool
	// Sinks overrides the log sink per tier and shard. Returning nil, nil
	// means the tier is unavailable for that shard.
	Sinks func(t Tier, shard int) (wal.Sink, error)
	// Blobs holds large payloads; Snapshots holds evicted run states.
	// Defaults: directories under DataDir, or in-memory stores.
	Blobs     blob.Store
	Snapshots blob.Store

	// DefaultTier applies when a submission does not ask for one.
	DefaultTier Tier
	// RealMinTier is the minimum tier for plans containing real effects.
	// Default: TierFile if available, else TierMemory.
	RealMinTier Tier

	// BlobThreshold: outputs larger than this many bytes are stored as
	// blobs; only the reference and typed fields stay in the state.
	// Default 16 KiB.
	BlobThreshold int

	// CompactEvery: every time a log's durable LSN advances by this many
	// records, records no live run needs are retired (ADR 0016) and runs
	// holding them back are checkpointed. Default 65536; negative disables.
	CompactEvery int
	// SegmentSize: file-tier log segment size (default 64 MiB).
	SegmentSize int64

	// RecentRuns is how many finished runs Get, Wait and Submit's
	// idempotency remember with their output, in memory (default 100,000).
	// A run whose marker is not in its index yet stays past it until it is
	// (issue 261).
	RecentRuns int

	// IdempotencyTTL is how long a finished run of the file tier or above
	// is remembered across restarts (ADR 0027): a RunID submitted again
	// within it starts nothing. Default 24h; negative disables the markers.
	IdempotencyTTL time.Duration
	// IdempotencyMax caps the markers kept in memory (default 10,000,000);
	// beyond it the oldest are forgotten early, with a warning.
	IdempotencyMax int
	// DoneLogs overrides the per-shard log of finished-run markers.
	// Default: files under DataDir/wal, or memory (with a warning) if
	// there is no DataDir.
	DoneLogs func(shard int) (wal.Sink, error)

	// EvictAfter: a run that has nothing in flight and will not be woken
	// for at least this long is snapshotted and dropped from memory.
	// Default 2s; negative disables eviction.
	EvictAfter time.Duration

	// RunLimits applies to runs that do not set their own (ADR 0030).
	RunLimits RunLimits
	// Feeds names the durable subscriptions of the execution event feed
	// (ADR 0034). While a subscription has not acknowledged an entry, run
	// state is not snapshotted past it and the log is kept from it on.
	Feeds []string
	// FeedLimit cuts a subscription holding more unacknowledged entries
	// than this (default 1,000,000).
	FeedLimit int
	// FeedHold holds back new runs (they wait for admission; runs in
	// progress go on) while more entries than this are unacknowledged,
	// until at most half of it are (ADR 0039): the subscribers' storage
	// bounds the throughput. 0: FeedLimit/2; negative: never.
	FeedHold int

	// Abandon names runs that stop Start because their state cannot be
	// restored, and that the operator gives up (ADR 0094). Start logs each
	// one's abandonment before it goes on; from then on it is not restored,
	// and answers as failed with ErrorCodeRunAbandoned, for IdempotencyTTL
	// (not at all if markers are disabled). A named run that would be
	// restored stops Start instead; one not found is logged.
	Abandon []AbandonRun
	// ImportPreserved names abandoned runs whose preservation records
	// (ADR 0095) Start adds to the catalog that Preserved lists, if the
	// records are there: records written before the catalog was kept,
	// whose runs' logs have retired since. A name with no record is
	// logged.
	ImportPreserved []AbandonRun
	// DeletePreserved names abandoned runs with a generation whose kept
	// snapshot and blobs Start deletes, once the run's records have
	// retired from its log (ADR 0094, decision 6; ADR 0095, decision 4).
	// Every name's record is checked to prove whose data its keys hold
	// before anything is deleted; one that does not stops Start with
	// nothing deleted. Their preservation records go last, so a Start that
	// fails midway leaves them listed, and the next Start with the same
	// names goes on.
	// A run whose records are still in the log is kept, and logged, as is
	// one whose blob store cannot delete groups; one already deleted is
	// logged. A run without a generation cannot be named: its data's run
	// is unknown.
	DeletePreserved []AbandonRun
	// DeleteUnattributed names objects of data whose run is unknown, as
	// Engine.Unattributed lists them, that Start deletes (ADR 0096). Every
	// name is checked before anything is deleted: its content is still the
	// fingerprint named, no run without a generation of its run's id is in
	// a log, no run Start restored refers to it, and it is kept for no
	// other run; one that does not hold stops Start with nothing deleted.
	// Outputs kept before generations, the snapshots of runs without a
	// generation that were abandoned, and objects in the groups of
	// unattributed blobs can be named. A name with an object left to delete
	// stops Start unless the object's store can delete it conditionally
	// (not a Dir) and no run Start restored goes on. A name whose object is
	// gone is logged.
	DeleteUnattributed []UnattributedObjectName

	// MaxDepth rejects runs nested deeper than this (a workflow called as a
	// tool from a workflow ...); 0 means no limit.
	MaxDepth int

	Admission sched.AdmissionConfig
	Limits    func(dest string) sched.DestLimits
	// EstimateTokens estimates a task's token use for TPM accounting.
	EstimateTokens func(t *task.Task) int

	Observe obs.Sink
	// Metrics receives bounded-cardinality operational measurements (ADR
	// 0076). Nil disables them without starting a goroutine or reading time.
	Metrics metrics.Sink

	// Keys, if set, encrypts and authenticates everything stored: every
	// log, snapshots and blobs (ADR 0021). Data written with keys can only
	// be read with them; tampering makes Start fail.
	Keys seal.Keys

	// Now is the clock (tests may override). It must not read the Unix
	// epoch itself: a start time of 0 means not recorded (ADR 0106).
	Now func() time.Time
	// Random supplies cryptographically secure bytes for generated RunIDs
	// and workflow fencing tokens. Nil uses crypto/rand.Reader. Tests may
	// replace it with an erroring reader.
	Random io.Reader
}

// SubmitRequest starts a run.
type SubmitRequest struct {
	Plan   string          `json:"plan"`
	Input  json.RawMessage `json:"input"`
	Tenant string          `json:"tenant"`
	Tier   *Tier           `json:"tier,omitempty"`
	RunID  string          `json:"run_id,omitempty"`
	// Parent is the unfinished code workflow that owns this run (ADR 0067).
	Parent string `json:"parent,omitempty"`
	// ParentGen is the generation of the parent run (RunInfo.Generation)
	// the submitter drives or names: the run is made or reached only under
	// that run of Parent (ADR 0103). Empty: by Parent's id only, as SDKs
	// before it submit.
	ParentGen string `json:"parent_gen,omitempty"`
	// Workflow and Meta identify a code-workflow root for List (ADR 0068).
	Workflow string          `json:"workflow,omitempty"`
	Meta     json.RawMessage `json:"meta,omitempty"`
	// Drive says this submission is an explicit reach of a code workflow.
	// It makes an existing workflow eligible for a driver (ADR 0069).
	Drive bool `json:"drive,omitempty"`
	// Entry starts the run at one entry node of its root graph (e.g. the
	// trigger that fired); the other entries' paths are skipped. Empty
	// starts at all of them (ADR 0029).
	Entry string `json:"entry,omitempty"`
	// Limits overrides Config.RunLimits; Depth is the nesting depth of the
	// run (0 for a top-level run; a worker starting a workflow from a task
	// passes the task's Depth+1).
	Limits *RunLimits `json:"limits,omitempty"`
	Depth  int        `json:"depth,omitempty"`
	// Vars gives initial values to the plan's run variables (an object;
	// e.g. a Dify conversation's variables, ADR 0033).
	Vars json.RawMessage `json:"vars,omitempty"`
	// KeepOutput keeps the run's output after it finishes, for
	// IdempotencyTTL, across restarts: Get, Wait and Submit return it
	// instead of a trimmed run (ADR 0050). For runs of the file tier or
	// above; it costs one blob write when the run finishes and one delete
	// when its marker expires.
	KeepOutput bool `json:"keep_output,omitempty"`
	// InitialSignal creates an SDK-owned wait with its first signal as one
	// recoverable unit (ADR 0071). It is rejected for other plans.
	InitialSignal *SignalRequest `json:"initial_signal,omitempty"`
}

// SignalRequest identifies one logical signal. ID is reused after an
// ambiguous response; OnlyIfWaiting is bound to that identity (ADR 0071).
type SignalRequest struct {
	Name          string          `json:"name,omitempty"`
	Payload       json.RawMessage `json:"payload"`
	ID            string          `json:"signal_id"`
	OnlyIfWaiting bool            `json:"only_if_waiting,omitempty"`
}

// SignalResult reports whether this logical signal owns the wait outcome.
type SignalResult struct {
	Applied   bool `json:"applied"`
	Duplicate bool `json:"duplicate,omitempty"`
	Early     bool `json:"early,omitempty"`
}

// RunLimits bound one run (ADR 0030): the number of steps, waits and
// containers it starts, and its total duration including waits. Zero
// means no limit.
type RunLimits struct {
	MaxSteps    int           `json:"max_steps,omitempty"`
	MaxDuration time.Duration `json:"max_duration,omitempty"`
}

// RunInfo describes a run.
type RunInfo struct {
	RunID    string          `json:"run_id"`
	Plan     string          `json:"plan"`
	Tenant   string          `json:"tenant"`
	Tier     Tier            `json:"tier"`
	Status   string          `json:"status"`
	Parent   string          `json:"parent,omitempty"`
	Workflow string          `json:"workflow,omitempty"`
	Meta     json.RawMessage `json:"meta,omitempty"`
	Output   json.RawMessage `json:"output,omitempty"`
	Error    string          `json:"error,omitempty"`
	Evicted  bool            `json:"evicted,omitempty"`
	Reviews  []Review        `json:"reviews,omitempty"`
	// Waits lists steps waiting for a signal (approvals, webhooks, user
	// messages) while the run has nothing in flight.
	Waits []core.Wait `json:"waits,omitempty"`
	// Trimmed: only the finished-run marker is left (ADR 0027); Status and
	// FinishedAt are set, the output and other details are gone.
	Trimmed bool `json:"trimmed,omitempty"`
	// ErrorCode tells, in a stable form, why a failed run failed when the
	// engine knows a reason callers branch on: ErrorCodeRunAbandoned.
	ErrorCode string `json:"error_code,omitempty"`
	// Generation tells which run with this id answers (ADR 0092): the one
	// FeedEntry.Generation names. Empty for a run without one, or a marker
	// written before generations.
	Generation string `json:"generation,omitempty"`
	// InputDigestVersion and InputDigest are what a finished run of an
	// SDK's plan keeps of its start input to check a request against (ADR
	// 0102): the digest's form (1), and the digest, empty when it has none
	// (its input has no canonical form, or it was abandoned without its
	// state). A version of 0 is a run that keeps none: a graph run's, one
	// not finished (its input is what to check against), or one finished
	// before digests were kept.
	InputDigestVersion int    `json:"input_digest_version,omitempty"`
	InputDigest        string `json:"input_digest,omitempty"`
	// Exceptions counts steps that failed into their on_error strategy;
	// Dify reports such a run as partial-succeeded (ADR 0030).
	Exceptions int `json:"exceptions,omitempty"`
	// Vars are the run variables' current (when finished: final) values;
	// the host persists them (ADR 0033).
	Vars       json.RawMessage `json:"vars,omitempty"`
	FinishedAt time.Time       `json:"finished_at,omitzero"`
	CreatedAt  int64           `json:"created_at,omitempty"`
	UpdatedAt  int64           `json:"updated_at,omitempty"`
	// NextAt is the earliest timer deadline while the run is quiescent.
	// It is populated by WaitQuiescent (ADR 0069).
	NextAt int64 `json:"next_at,omitempty"`
	// creationOrder is store-local durable metadata used by Children and
	// List (ADR 0083). It is deliberately not part of the public JSON API.
	creationOrder int64
	// gen is the run's generation (ADR 0092), as Generation says it.
	gen runGen
	// unreached: a recovered child its parent's replay has not reached yet
	// (ADR 0067, 0103).
	unreached bool
	// parentGen: the generation of the parent run it was attached to (ADR
	// 0103); zero: none recorded.
	parentGen runGen
	// Input is the run's input, as it was submitted: given by GetInput
	// only (for a run not finished), not by Get.
	Input json.RawMessage `json:"input,omitempty"`
}

type Review struct {
	Act    uint32 `json:"act"`
	StepID string `json:"step_id"`
}

var (
	ErrUnknownPlan = errors.New("engine: unknown plan")
	ErrUnknownRun  = errors.New("engine: unknown run")
	ErrTier        = errors.New("engine: durability tier not available")
	// ErrClosed: the engine was closed. A request it had taken may or may
	// not have been recorded (Submit then also says ErrUnconfirmed): ask
	// again after the next Start.
	ErrClosed            = errors.New("engine: closed")
	ErrParentUnavailable = errors.New("engine: parent unavailable")
	ErrChildrenUnsettled = errors.New("engine: children unsettled")
	// ErrResumeExpired: a code workflow not known to have started within
	// IdempotencyTTL is not driven, and makes no new call: a call it made
	// may have finished and its record gone, and would be made again. It
	// started earlier (ADR 0105), or its records hold no start time, as a
	// kairod before ADR 0105 could leave them (ADR 0106): the error says
	// which. Its run is left as it is, running.
	ErrResumeExpired = errors.New("engine: the workflow is not known to have started within IdempotencyTTL: it is not resumed")
	// ErrFenced: another engine took over this engine's storage (ADR 0091),
	// and this engine stopped. A request that was in flight may or may not
	// have been recorded: ask the new owner (submit again with the same
	// RunID, read the run there). Never "not accepted", never a failure.
	ErrFenced = wal.ErrFenced
	// ErrKeptOutputUnverified: the run finished and its output was kept
	// before run generations (ADR 0092). The output is still stored, but
	// which run with this id it belongs to cannot be told, so it is not
	// returned. An operator can look at it; the engine neither returns nor
	// deletes it.
	ErrKeptOutputUnverified = errors.New("engine: the kept output predates run generations; its run cannot be verified")
)

type Engine struct {
	cfg     Config
	shards  []*shard
	disp    *sched.Dispatcher
	adm     *sched.Admission
	starts  *sched.StartAdmission
	live    *live.Hub
	obs     *obs.Stream
	metrics *metrics.Stream
	blobs   blob.Store
	snaps   blob.Store
	tiers   [tierCount]bool
	io      chan func()         // fixed pool of I/O workers
	ioq     *mpsc.Queue[func()] // unbounded, never blocks the caller
	ioStop  chan struct{}

	plansMu sync.RWMutex
	plans   map[string]*ir.Plan // working set, by name and by name@hash
	// planLoader reads a frozen historical plan outside the shard loops.
	// Current plans are registered directly; recovered and explicitly
	// versioned plans enter the working set only when referenced (ADR 0082).
	planLoader func(name, hash string) (*ir.Plan, error)

	waitMu   sync.Mutex
	waiters  map[string][]chan RunInfo
	finished map[string]RunInfo
	// inlining: finished runs whose output, a reference to blobs, is being
	// inlined before the blobs are deleted. Get sees them in finished; Wait
	// waits for finish (issue #93).
	inlining map[string]struct{}
	// unmarked: finished runs whose marker is not in its index yet (their
	// output being kept first), by id: they stay in finished, past
	// RecentRuns, until it is, so Get and Submit always find them (issue
	// 261). deferred: those of them past RecentRuns already, dropped from
	// finished once marked.
	unmarked map[string]int
	deferred map[string]struct{}
	finOrder []string
	runEnd   atomic.Pointer[[]func(runID string)] // ADR 0044

	doneMax int      // markers per shard (ADR 0027)
	feed    *feedHub // nil without Config.Feeds (ADR 0034)

	orderMu       sync.Mutex
	orderNext     int64 // last value handed out, or the reserved high-water after restart
	orderReserved int64 // high-water durably reserved in DataDir

	execMu    sync.Mutex
	pollers   []*sched.Poller
	budgets   map[string]chan struct{} // in-process tasks at once, by resource (ADR 0039)
	stopped   chan struct{}
	closeOnce sync.Once
	fenced    chan struct{} // closed when the storage was taken over (ADR 0091)
	// Tests: told when a finished run's cleanup starts or waits for the
	// results being stored, and when the shard loops have stopped.
	testCleanup       func(runID string, waited bool)
	testShardsStopped func()
	fenceOnce         sync.Once
	startMu           sync.Mutex // held by Start
	dispOnce          sync.Once
	wg                sync.WaitGroup // shard loops
	ioWG              sync.WaitGroup

	driveMu      sync.Mutex
	driveChanged chan struct{}
	quietID      atomic.Uint64
	randomMu     sync.Mutex
	// catalog lists the preservation records (ADR 0095); see preserved.go.
	catalog preservedCatalog
}

const maxCreationOrder int64 = 1<<53 - 1

var errCreationOrderExhausted = errors.New("engine: creation order exhausted")

// Open creates an engine and recovers the runs found in its logs. Plans
// that recovered runs refer to must be registered in advance with
// RegisterPlan (use New + Recover for that), or passed via plans.
func New(cfg Config) (_ *Engine, retErr error) {
	if cfg.Shards <= 0 {
		cfg.Shards = runtime.GOMAXPROCS(0)
	}
	if cfg.Registry == nil {
		cfg.Registry = ir.NewRegistry()
	}
	if cfg.BlobThreshold <= 0 {
		cfg.BlobThreshold = 16 << 10
	}
	if cfg.RecentRuns <= 0 {
		cfg.RecentRuns = 100_000
	}
	if cfg.IdempotencyTTL == 0 {
		cfg.IdempotencyTTL = 24 * time.Hour
	}
	if cfg.IdempotencyMax <= 0 {
		cfg.IdempotencyMax = 10_000_000
	}
	if cfg.FeedLimit <= 0 {
		cfg.FeedLimit = 1_000_000
	}
	if cfg.CompactEvery == 0 {
		cfg.CompactEvery = 65536
	}
	if cfg.EvictAfter == 0 {
		cfg.EvictAfter = 2 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Random == nil {
		cfg.Random = rand.Reader
	}
	if cfg.EstimateTokens == nil {
		cfg.EstimateTokens = func(t *task.Task) int { return len(t.Input)/4 + 1 }
	}
	if cfg.Observe == nil {
		cfg.Observe = obs.Discard
	}
	for _, a := range slices.Concat(cfg.Abandon, cfg.ImportPreserved, cfg.DeletePreserved) {
		if err := a.check(); err != nil {
			return nil, err
		}
	}
	for _, a := range cfg.DeletePreserved {
		if a.Generation == "legacy" {
			return nil, fmt.Errorf("engine: %s cannot be named to delete: a run without a generation shares its keys with every run of its id without one, so whose data they hold is unknown (ADR 0095, decision 3)", a)
		}
	}
	if len(cfg.Abandon) > 0 && cfg.IdempotencyTTL < 0 {
		// An abandoned run answers through its marker (ADR 0094, decision
		// 4): without markers nothing would say how it ended, and a
		// subscriber that looks the run up would never see it end.
		return nil, errors.New("engine: Abandon needs finished-run markers (IdempotencyTTL must not be negative)")
	}
	e := &Engine{
		cfg:          cfg,
		adm:          sched.NewAdmission(cfg.Admission),
		starts:       sched.NewStartAdmission(cfg.Admission.MaxStarting, cfg.Now),
		live:         live.NewHub(),
		plans:        map[string]*ir.Plan{},
		waiters:      map[string][]chan RunInfo{},
		finished:     map[string]RunInfo{},
		inlining:     map[string]struct{}{},
		unmarked:     map[string]int{},
		deferred:     map[string]struct{}{},
		io:           make(chan func()),
		ioq:          mpsc.New[func()](),
		ioStop:       make(chan struct{}),
		stopped:      make(chan struct{}),
		fenced:       make(chan struct{}),
		driveChanged: make(chan struct{}),
	}
	var err error
	if e.blobs = cfg.Blobs; e.blobs == nil {
		if cfg.DataDir != "" {
			if e.blobs, err = blob.NewDir(filepath.Join(cfg.DataDir, "blobs"), cfg.NoSync); err != nil {
				return nil, err
			}
		} else {
			e.blobs = blob.NewMem()
		}
	}
	if e.snaps = cfg.Snapshots; e.snaps == nil {
		if cfg.DataDir != "" {
			if e.snaps, err = blob.NewDir(filepath.Join(cfg.DataDir, "snapshots"), cfg.NoSync); err != nil {
				return nil, err
			}
		} else {
			e.snaps = blob.NewMem()
		}
	}
	sinkFor := cfg.Sinks
	if sinkFor == nil {
		sinkFor = func(t Tier, shard int) (wal.Sink, error) {
			switch t {
			case TierMemory:
				return &wal.MemSink{}, nil
			case TierFile:
				if cfg.DataDir == "" {
					return nil, nil
				}
				fs, err := wal.OpenFile(filepath.Join(cfg.DataDir, "wal"), fmt.Sprintf("shard-%03d", shard), cfg.NoSync)
				if err != nil {
					return nil, err // not a typed nil inside the interface
				}
				if cfg.SegmentSize > 0 {
					fs.SegmentSize = cfg.SegmentSize
				}
				return fs, nil
			}
			return nil, nil
		}
	}
	if cfg.DataDir != "" {
		if err := checkShardCount(cfg.DataDir, cfg.Shards, cfg.NoSync); err != nil {
			return nil, err
		}
		if err := e.loadCreationOrder(); err != nil {
			return nil, err
		}
	}
	e.tiers[TierNone] = true
	sinks := make([][tierCount]wal.Sink, cfg.Shards)
	var openedSinks []wal.Sink
	keepSinks := false
	defer func() {
		if !keepSinks {
			if err := closeSinks(openedSinks); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("engine: closing sinks after failed initialization: %w", err))
			}
		}
	}()
	for t := TierMemory; t < tierCount; t++ {
		tierStart := len(openedSinks)
		avail := true
		for i := 0; i < cfg.Shards; i++ {
			s, err := sinkFor(t, i)
			if err != nil {
				return nil, err
			}
			if s == nil {
				avail = false
				closeErr := closeSinks(openedSinks[tierStart:])
				openedSinks = openedSinks[:tierStart]
				for j := 0; j < i; j++ {
					sinks[j][t] = nil
				}
				if closeErr != nil {
					return nil, fmt.Errorf("engine: closing unavailable %s tier: %w", t, closeErr)
				}
				break
			}
			sinks[i][t] = s
			openedSinks = append(openedSinks, s)
		}
		e.tiers[t] = avail
	}
	if e.cfg.RealMinTier == TierNone {
		if e.tiers[TierFile] {
			e.cfg.RealMinTier = TierFile
		} else {
			e.cfg.RealMinTier = TierMemory
		}
	}
	if cfg.Keys != nil {
		for i := range sinks {
			for t, s := range sinks[i] {
				if s != nil {
					sinks[i][t] = wal.Encrypted(s, cfg.Keys, fmt.Sprintf("shard-%03d/%s", i, Tier(t)))
				}
			}
		}
		e.snaps = blob.Encrypted(e.snaps, cfg.Keys)
		e.blobs = blob.Encrypted(e.blobs, cfg.Keys)
	}
	e.snaps, e.blobs = &fenceStore{Store: e.snaps, e: e}, &fenceStore{Store: e.blobs, e: e}
	dones, err := e.doneSinks(sinks)
	if err != nil {
		return nil, err
	}
	for _, s := range dones {
		if s != nil {
			openedSinks = append(openedSinks, s)
		}
	}

	// Everything below is infallible construction. Start process goroutines
	// only after every durable resource has opened successfully.
	e.disp = sched.NewDispatcher(cfg.Limits)
	// A real step's intent is recorded by its shard once the dispatcher
	// admits it (ADR 0085).
	e.disp.OnAdmitted(func(t *task.Task) {
		e.shardFor(t.RunID).inbox.Push(msg{kind: mAdmitted, runID: t.RunID, task: t})
	})
	e.obs = obs.NewStream(cfg.Observe, 1<<16, 512)
	e.metrics = metrics.NewStream(cfg.Metrics, 4096, 256)
	if e.metrics != nil {
		e.starts.SetObserver(e.observeStart)
	}
	for i := 0; i < 16; i++ {
		e.ioWG.Add(1)
		go e.ioWorker()
	}
	go e.ioFeeder()

	e.doneMax = (cfg.IdempotencyMax + cfg.Shards - 1) / cfg.Shards
	e.shards = make([]*shard, cfg.Shards)
	for i := range e.shards {
		e.shards[i] = newShard(e, i, sinks[i], dones[i])
	}
	if len(cfg.Feeds) > 0 {
		e.feed = newFeedHub(e)
		go e.feed.run()
	}
	keepSinks = true
	return e, nil
}

// Start recovers runs from the logs (plans must already be registered) and
// starts the shard loops.
func (e *Engine) Start() error {
	// A takeover noticed while starting stops the engine only once Start
	// is done with the shards (fence waits for startMu).
	e.startMu.Lock()
	defer e.startMu.Unlock()
	if err := e.Fenced(); err != nil {
		return err
	}
	if err := e.loadCatalog(); err != nil {
		return err
	}
	if h := e.feed; h != nil {
		if err := h.load(); err != nil {
			return err
		}
		for _, s := range e.shards {
			s.feedBound = h.bounds[s.id]
		}
	}
	// Every shard's logs are read, and every run named to be abandoned is
	// checked, before any shard logs an abandonment (ADR 0094).
	rcs := make([]*recovery, len(e.shards))
	for i, s := range e.shards {
		rc, err := s.loadRecovery()
		if err != nil {
			return fmt.Errorf("shard %d: %w", s.id, err)
		}
		rcs[i] = rc
	}
	// What every shard keeps is noted, with the named runs it found: a run
	// whose snapshot's key is that of data kept for another run is marked,
	// then the names are checked (ADR 0096).
	e.keepNamed(rcs)
	for i, s := range e.shards {
		if err := s.markSharedKeys(rcs[i]); err != nil {
			return fmt.Errorf("shard %d: %w", s.id, err)
		}
	}
	for i, s := range e.shards {
		if err := s.pickAll(rcs[i]); err != nil {
			return fmt.Errorf("shard %d: %w", s.id, err)
		}
	}
	for i, s := range e.shards {
		err := s.recover(rcs[i])
		rcs[i] = nil // its records, decoded: not held while the next shard restores
		if err != nil {
			return fmt.Errorf("shard %d: %w", s.id, err)
		}
	}
	// Every shard's logs are read: which abandoned runs' records are still
	// there is known.
	if err := e.applyPreservedNames(); err != nil {
		return err
	}
	if err := e.deleteUnattributed(); err != nil {
		return err
	}
	if h := e.feed; h != nil {
		for _, s := range e.shards {
			for t := TierFile; t < tierCount; t++ {
				if l := s.logs[t]; l != nil {
					h.setStart(s.id, t, l.lsn, l.durable)
				}
			}
		}
		h.mu.Lock()
		h.computeBounds(true)
		h.mu.Unlock()
	}
	for _, s := range e.shards {
		e.wg.Add(1)
		go s.loop()
	}
	return e.Fenced()
}

// Close stops the engine. Runs stay in their logs and are recovered by the
// next Start.
func (e *Engine) Close() {
	e.closeOnce.Do(e.closeEngine)
}

func (e *Engine) closeEngine() {
	close(e.stopped)
	e.notifyDrive() // long polls for a workflow claim ask again, and get ErrClosed (issue 146)
	e.execMu.Lock()
	for _, p := range e.pollers {
		e.disp.Unpoll(p)
	}
	e.execMu.Unlock()
	e.disp.AbortAll() // running executors see their context end
	for _, s := range e.shards {
		s.inbox.Push(msg{kind: mStop})
	}
	e.wg.Wait()
	if e.testShardsStopped != nil {
		e.testShardsStopped()
	}
	if e.feed != nil {
		close(e.feed.stop)
		<-e.feed.done
	}
	e.closeDispatcher()
	close(e.ioStop) // the feeder drains what is queued, then closes e.io
	e.ioWG.Wait()
	for _, s := range e.shards {
		s.finishAfterStop()
		s.close()
	}
	e.live.CloseAll() // streams end: nothing is published any more
	e.obs.Close()
	e.metrics.Close()
}

func (e *Engine) ioWorker() {
	defer e.ioWG.Done()
	for f := range e.io {
		f()
	}
}

// ioFeeder moves queued I/O jobs to the worker pool. It may block on the
// pool; the shards that enqueue never do.
func (e *Engine) ioFeeder() {
	var buf []func()
	for {
		stopping := false
		select {
		case <-e.ioq.Ready():
		case <-e.ioStop:
			stopping = true
		}
		buf = e.ioq.Drain(buf)
		for _, f := range buf {
			e.io <- f
		}
		if stopping && e.ioq.Len() == 0 {
			close(e.io)
			return
		}
	}
}

// doIO runs f off the shard loop on the fixed I/O pool. It never blocks and
// never starts a goroutine: a burst (e.g. many runs evicted at once) only
// lengthens the queue.
func (e *Engine) doIO(f func()) { e.ioq.Push(f) }

// RegisterPlan compiles def and makes it available under its name.
func (e *Engine) RegisterPlan(def *ir.Definition) (*ir.Plan, error) {
	p, err := ir.Compile(def, e.cfg.Registry)
	if err != nil {
		return nil, err
	}
	e.plansMu.Lock()
	e.plans[p.Name] = p
	e.plans[p.Name+"@"+p.Hash] = p
	e.plansMu.Unlock()
	return p, nil
}

// AddPlan registers an already compiled plan (e.g. a thawed ir.Frozen
// recovered from storage). The latest plan added under a name is the one
// new runs use; older versions stay available to recovered runs.
func (e *Engine) AddPlan(p *ir.Plan, latest bool) {
	e.plansMu.Lock()
	if latest || e.plans[p.Name] == nil {
		e.plans[p.Name] = p
	}
	e.plans[p.Name+"@"+p.Hash] = p
	e.plansMu.Unlock()
}

// AddPlanVersion adds a compiled historical plan without making it current.
// A recovered run may use it by name and hash, while unversioned Submit keeps
// using the explicitly registered current plan (ADR 0082).
func (e *Engine) AddPlanVersion(p *ir.Plan) {
	e.plansMu.Lock()
	e.plans[p.Name+"@"+p.Hash] = p
	e.plansMu.Unlock()
}

// SetPlanLoader installs the durable source for historical frozen plans.
// The loader is called by Submit or startup recovery, never by a shard loop.
func (e *Engine) SetPlanLoader(loader func(name, hash string) (*ir.Plan, error)) {
	e.plansMu.Lock()
	e.planLoader = loader
	e.plansMu.Unlock()
}

func (e *Engine) plan(name string) *ir.Plan {
	e.plansMu.RLock()
	defer e.plansMu.RUnlock()
	return e.plans[name]
}

func (e *Engine) loadPlan(name, hash string) (*ir.Plan, error) {
	key := name + "@" + hash
	e.plansMu.RLock()
	p, loader := e.plans[key], e.planLoader
	e.plansMu.RUnlock()
	if p != nil || loader == nil {
		return p, nil
	}
	p, err := loader(name, hash)
	if err != nil || p == nil {
		return p, err
	}
	if p.Name != name || p.Hash != hash {
		return nil, fmt.Errorf("engine: plan loader returned %s@%s for %s", p.Name, p.Hash, key)
	}
	e.AddPlanVersion(p)
	return p, nil
}

func (e *Engine) planForSubmit(ref string) (*ir.Plan, error) {
	if p := e.plan(ref); p != nil {
		return p, nil
	}
	i := strings.LastIndexByte(ref, '@')
	if i <= 0 || i == len(ref)-1 {
		return nil, nil
	}
	return e.loadPlan(ref[:i], ref[i+1:])
}

func (e *Engine) Registry() *ir.Registry { return e.cfg.Registry }

// Shards is the number of shards; a run's feed entries all carry its shard
// (Cursor.Shard).
func (e *Engine) Shards() int                   { return len(e.shards) }
func (e *Engine) Live() *live.Hub               { return e.live }
func (e *Engine) Dispatcher() *sched.Dispatcher { return e.disp }
func (e *Engine) Blobs() blob.Store             { return e.blobs }

// shardFor maps a run to its shard. The hash must be stable across
// restarts (recovered runs stay in the shard whose log holds them), so it
// is FNV-1a rather than a randomly seeded hash.
func (e *Engine) shardFor(runID string) *shard {
	h := uint64(14695981039346656037)
	for i := 0; i < len(runID); i++ {
		h ^= uint64(runID[i])
		h *= 1099511628211
	}
	return e.shards[h%uint64(len(e.shards))]
}

func (e *Engine) randomHex(n int) (string, error) {
	b := make([]byte, n)
	e.randomMu.Lock()
	_, err := io.ReadFull(e.cfg.Random, b)
	e.randomMu.Unlock()
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func (e *Engine) newRunID() (string, error) {
	id, err := e.randomHex(12)
	if err != nil {
		return "", fmt.Errorf("engine: generating run id: %w", err)
	}
	return id, nil
}

var errGeneratedRunIDCollision = errors.New("engine: generated run id collision")

const generatedRunIDAttempts = 16

// SubmitResult describes an accepted submission.
type SubmitResult struct {
	RunID string `json:"run_id"`
	// Existing: the run id was already running or recently finished; no
	// new run was started (the id is an idempotency key, ADR 0023).
	Existing bool `json:"existing"`
	// ErrorCode: the existing run failed for this reason (RunInfo.ErrorCode).
	ErrorCode string `json:"error_code,omitempty"`
	// gen, sdk: the existing run found on a stopped lane's path, for the
	// check of the request against it (ADR 0103).
	gen runGen
	sdk bool
	// Generation is the generation of the run answering (ADR 0092, 0099
	// decision 5): the new one's, or the existing one's (RunInfo.Generation).
	// Empty for a legacy run, or a marker written before generations.
	Generation string `json:"generation,omitempty"`
}

var (
	// ErrNotAccepted: ctx ended while the run waited for admission; it was
	// withdrawn and never started.
	ErrNotAccepted = errors.New("engine: not accepted (still waiting for admission when the context ended)")
	// ErrUnconfirmed: the run was started but ctx ended before its start was
	// durable. It may or may not survive a crash: submit again with the
	// same RunID to find out.
	ErrUnconfirmed = errors.New("engine: started but not yet durable when the context ended; retry with the same RunID")
)

// Submit starts a run and returns once its start is durable (immediately
// for TierNone): a run Submit accepted survives a crash (ADR 0023). It
// waits for admission if the engine is at capacity, until ctx ends.
//
// RunID is an idempotency key: submitting an id that is running or
// recently finished (Config.RecentRuns, in this process) starts nothing
// and reports Existing. Without a RunID the engine assigns one and a retry
// would start a second run.
func (e *Engine) Submit(ctx context.Context, req SubmitRequest) (SubmitResult, error) {
	select {
	case <-e.fenced:
		return SubmitResult{}, ErrFenced
	case <-e.stopped:
		return SubmitResult{}, e.closedErr()
	default:
	}
	p, err := e.planForSubmit(req.Plan)
	if err != nil {
		return SubmitResult{}, err
	}
	if p == nil {
		return SubmitResult{}, fmt.Errorf("%w: %q", ErrUnknownPlan, req.Plan)
	}
	if req.InitialSignal != nil {
		if err := validateInitialSignal(p, req.Parent, req.InitialSignal); err != nil {
			return SubmitResult{}, err
		}
	}
	if req.Workflow != "" && p.Name != "kairo.workflow" {
		return SubmitResult{}, errors.New("engine: workflow metadata requires the kairo.workflow plan")
	}
	if len(req.Meta) > 0 {
		meta := bytes.TrimSpace(req.Meta)
		if req.Workflow == "" || len(meta) == 0 || meta[0] != '{' || !json.Valid(meta) {
			return SubmitResult{}, errors.New("engine: meta must be a JSON object on a workflow run")
		}
	}
	if req.ParentGen != "" {
		if _, ok := genOf(req.ParentGen); !ok || req.Parent == "" {
			return SubmitResult{}, errors.New("engine: parent_gen must be a parent run's generation, with its parent")
		}
	}
	if e.cfg.MaxDepth > 0 && req.Depth > e.cfg.MaxDepth {
		return SubmitResult{}, fmt.Errorf("%w: depth %d > %d", ErrTooDeep, req.Depth, e.cfg.MaxDepth)
	}
	if req.Entry != "" && !hasEntry(p, req.Entry) {
		return SubmitResult{}, fmt.Errorf("%w: %q is not an entry of plan %s", ErrUnknownEntry, req.Entry, p.Name)
	}
	tier := e.cfg.DefaultTier
	if req.Tier != nil {
		tier = *req.Tier
	}
	if p.HasReal && tier < e.cfg.RealMinTier {
		tier = e.cfg.RealMinTier
	}
	if tier >= tierCount || !e.tiers[tier] {
		return SubmitResult{}, fmt.Errorf("%w: %s", ErrTier, tier)
	}
	if req.RunID != "" {
		res, err := e.submitID(ctx, req, p, tier, req.RunID, false)
		if err == nil && res.Existing {
			if en, ok := e.marker(res.RunID); ok && en.abandoned {
				res.ErrorCode = ErrorCodeRunAbandoned
			}
		}
		return res, err
	}
	for range generatedRunIDAttempts {
		id, err := e.newRunID()
		if err != nil {
			return SubmitResult{}, err
		}
		result, err := e.submitID(ctx, req, p, tier, id, true)
		if errors.Is(err, errGeneratedRunIDCollision) {
			continue
		}
		return result, err
	}
	return SubmitResult{}, fmt.Errorf("engine: generating run id: %d consecutive collisions", generatedRunIDAttempts)
}

func (e *Engine) submitID(ctx context.Context, req SubmitRequest, p *ir.Plan, tier Tier, id string, generated bool) (SubmitResult, error) {
	// The finished run of id, read once: its parent and generation are of
	// the record found, not of another read when that one has expired.
	f := found{finished: true}
	e.waitMu.Lock()
	ri, done := e.finished[id]
	if done {
		f.parent, f.parentGen, f.gen, f.digest = ri.Parent, ri.parentGen, ri.gen, ri
	}
	e.waitMu.Unlock()
	if !done {
		var en doneEntry
		if en, done = e.marker(id); done {
			f = foundOfMarker(en)
		}
	}
	if done {
		if generated {
			return SubmitResult{}, errGeneratedRunIDCollision
		}
		// Answered by the rule every run found is (ADR 0103).
		res, _, err := e.answerExisting(ctx, req, p, id, f)
		return res, err
	}
	attached, parentStarted := false, int64(0)
	var parentGen, sentParentGen runGen
	parentGenSent := false
	if req.Parent != "" {
		if req.ParentGen != "" {
			sentParentGen, _ = genOf(req.ParentGen)
			parentGenSent = true
		}
		if testBeforeAttach != nil {
			testBeforeAttach(id)
		}
		var err error
		attached, parentGen, parentStarted, err = e.attach(req.Parent, id, sentParentGen)
		if err != nil {
			return SubmitResult{}, err
		}
	}
	reply := make(chan startReply, 1)
	// A request's limits apply field by field; zero keeps the configured one.
	lim := e.cfg.RunLimits
	if l := req.Limits; l != nil {
		if l.MaxSteps > 0 {
			lim.MaxSteps = l.MaxSteps
		}
		if l.MaxDuration > 0 {
			lim.MaxDuration = l.MaxDuration
		}
	}
	gen, err := newRunGen()
	if err != nil {
		// No generation, no new run: its records could not be told from
		// another run's with the same id (ADR 0092).
		if attached {
			e.detach(req.Parent, id, parentGen)
		}
		return SubmitResult{}, fmt.Errorf("engine: drawing the run's generation: %w", err)
	}
	sr := &startReq{runID: id, gen: gen, generated: generated, parent: req.Parent, parentGen: parentGen, parentGenSent: parentGenSent, workflow: req.Workflow, meta: req.Meta, tenant: req.Tenant, plan: p, tier: tier, input: req.Input, entry: req.Entry, limits: lim, depth: req.Depth, vars: req.Vars, drive: req.Drive, initialSignal: req.InitialSignal,
		keep: req.KeepOutput && tier >= TierFile, parentStarted: parentStarted, attached: attached, reply: reply}
	if req.Parent != "" || req.Workflow != "" {
		order, err := e.nextCreationOrder()
		if err != nil {
			if attached {
				e.detach(req.Parent, id, parentGen)
			}
			return SubmitResult{}, err
		}
		sr.creationOrder = order
	}
	sh := e.shardFor(id)
	if e.laneStopped(sh, tier) || (!generated && sh.anyLaneStopped()) {
		// A lane stopped (ADR 0093): answered at once, holding no slot and
		// no place in a queue, unless it is not that lane's to answer.
		if res, err, proceed := e.answerOnStoppedLane(ctx, sh, id, req.Parent, sentParentGen, tier, generated); !proceed {
			if err == nil && res.Existing {
				return e.answerFound(ctx, req, p, tier, id, generated, attached, parentGen, found{gen: res.gen, sdk: res.sdk})
			}
			if err != nil && attached && !errors.Is(err, ErrUnconfirmed) {
				e.detach(req.Parent, id, parentGen)
			}
			return res, err
		}
	}
	active := make(chan struct{}, 1)
	ticket, err := e.adm.Admit(req.Tenant, func() { active <- struct{}{} })
	if err != nil {
		if attached {
			e.detach(req.Parent, id, parentGen)
		}
		return SubmitResult{}, err
	}
	select {
	case <-active:
	case <-ctx.Done():
		if !ticket.Cancel() {
			<-active
			e.adm.Release(req.Tenant)
		}
		if attached {
			e.detach(req.Parent, id, parentGen)
		}
		return SubmitResult{}, ErrNotAccepted
	case <-e.fenced:
		// Not handed to a shard, but the engine is gone: the new owner
		// decides. Not ErrNotAccepted, which invites a retry here.
		return SubmitResult{}, ErrFenced
	case <-e.stopped:
		// Not handed to a shard: it did not start (issue 146).
		return SubmitResult{}, e.closedErr()
	case <-sh.laneStop(tier):
		// Its lane stopped while it waited (ADR 0093): withdrawn, not
		// handed to the shard, so answered as a start on the stopped lane.
		if !ticket.Cancel() {
			<-active
			e.adm.Release(req.Tenant)
		}
		res, err, proceed := e.answerOnStoppedLane(ctx, sh, id, req.Parent, sentParentGen, tier, generated)
		if proceed {
			// The id names a run of a lane that goes on: start as usual,
			// which answers for it.
			return e.submitID(ctx, req, p, tier, id, generated)
		}
		if err == nil && res.Existing {
			return e.answerFound(ctx, req, p, tier, id, generated, attached, parentGen, found{gen: res.gen, sdk: res.sdk})
		}
		if err != nil && attached && !errors.Is(err, ErrUnconfirmed) {
			e.detach(req.Parent, id, parentGen)
		}
		return res, err
	}
	var startTicket *sched.StartTicket
	if tier == TierNone {
		sh.inbox.Push(msg{kind: mStart, start: sr})
	} else {
		var startErr error
		startTicket, startErr = e.starts.Admit(sched.StartKey{Shard: sh.id, Tier: int(tier)}, req.Tenant,
			func(ticket *sched.StartTicket) {
				sr.startTicket = ticket
				sh.inbox.Push(msg{kind: mStart, start: sr})
			})
		if startErr != nil {
			e.adm.Release(req.Tenant)
			if attached {
				e.detach(req.Parent, id, parentGen)
			}
			return SubmitResult{}, startErr
		}
	}
	select {
	case r := <-reply:
		if r.err != nil {
			if errors.Is(r.err, ErrUnconfirmed) {
				// Its start may be durable (ADR 0093): the same id says.
				return SubmitResult{RunID: id}, r.err
			}
			if attached && !errors.Is(r.err, ErrResumeExpired) { // its shard gave the place back
				e.detach(req.Parent, id, parentGen)
			}
			return SubmitResult{}, r.err
		}
		if r.collision {
			if attached {
				e.detach(req.Parent, id, parentGen)
			}
			return SubmitResult{}, errGeneratedRunIDCollision
		}
		if r.existing && r.marker != nil {
			// Finished meanwhile: answered by its marker, as any finished
			// run is (ADR 0103).
			res, _, err := e.answerFinished(id, req, p, foundOfMarker(*r.marker))
			if attached {
				// The place attach took is the finished run's if it is of
				// the parent run attached to (ADR 0103): its parent, and that
				// run of it; not, given back. Its finish woke the parent
				// already: answered or refused, this submission does not
				// wake it again.
				if r.marker.parent == req.Parent && (childRef{parentGen: r.marker.parentGen}).of(parentGen) {
					e.childPlaceDone(req.Parent, id)
				} else {
					e.detach(req.Parent, id, parentGen)
				}
			}
			return res, err
		}
		if r.existing {
			return e.answerFound(ctx, req, p, tier, id, generated, attached, parentGen, found{gen: r.gen, sdk: r.check})
		}
		return SubmitResult{RunID: id, Existing: r.existing, Generation: r.gen.public()}, nil
	case <-ctx.Done():
		if startTicket != nil && startTicket.Cancel() {
			e.adm.Release(req.Tenant)
			if attached {
				e.detach(req.Parent, id, parentGen)
			}
			return SubmitResult{}, ErrNotAccepted
		}
		if tier == TierNone {
			// The start was already handed to its shard.
			return SubmitResult{RunID: id}, ErrUnconfirmed
		}
		return SubmitResult{RunID: id}, ErrUnconfirmed
	case <-e.fenced:
		// Handed to its shard, but whether its start is durable is
		// unknown: the new owner knows.
		return SubmitResult{RunID: id}, fmt.Errorf("%w (%w)", ErrUnconfirmed, ErrFenced)
	case <-e.stopped:
		// Handed to its shard, which stopped: whether its start is
		// durable is unknown, and the next Start knows (issue 146).
		return SubmitResult{RunID: id}, fmt.Errorf("%w (%w)", ErrUnconfirmed, e.closedErr())
	}
}

// answerFound answers a submission its shard found a run of its id for (by
// the rule answerExisting keeps, ADR 0103), giving back the place its
// attach reserved (in the parent run of generation parentGen) if it was
// refused or the run checked is gone; asked again of what is there then.
func (e *Engine) answerFound(ctx context.Context, req SubmitRequest, p *ir.Plan, tier Tier, id string, generated, attached bool, parentGen runGen, f found) (SubmitResult, error) {
	res, again, err := e.answerExisting(ctx, req, p, id, f)
	if (again || err != nil) && attached {
		e.detach(req.Parent, id, parentGen)
	}
	if again {
		return e.submitID(ctx, req, p, tier, id, generated)
	}
	return res, err
}

// attach adds child to the children of parent's run, of generation gen if
// not zero (ADR 0103), and returns that run's generation, and when that run
// started (ADR 0105).
func (e *Engine) attach(parent, child string, gen runGen) (bool, runGen, int64, error) {
	reply := make(chan attachReply, 1)
	e.shardFor(parent).inbox.Push(msg{kind: mAttach, runID: parent, child: child, gen: gen, attachReply: reply})
	// Once the request is in the inbox, wait for its result even if Submit's
	// context is cancelled. Otherwise the shard could add a child after Submit
	// returned, leaving a reservation that nobody can remove.
	select {
	case r := <-reply:
		return r.added, r.gen, r.started, r.err
	case <-e.stopped:
		return false, runGen{}, 0, e.closedErr()
	}
}

// detach removes child from the children of parent's run of generation
// parentGen, the one it was attached to: not from another run of parent's
// id, which a child run of child's id may be attached to now (ADR 0103).
func (e *Engine) detach(parent, child string, parentGen runGen) {
	if parent != "" {
		e.shardFor(parent).inbox.Push(msg{kind: mDetach, runID: parent, child: child, gen: parentGen})
	}
}

// childDone tells parent's run of generation parentGen that its child
// finished: not another run of parent's id (ADR 0103).
func (e *Engine) childDone(parent, child string, parentGen runGen) {
	if parent != "" {
		e.shardFor(parent).inbox.Push(msg{kind: mChildDone, runID: parent, child: child, gen: parentGen})
	}
}

// childPlaceDone marks child's place among parent's children finished, a
// place an attach took for a child that had finished: nothing happened to
// the parent, which is not woken (its child's finish woke it).
func (e *Engine) childPlaceDone(parent, child string) {
	e.shardFor(parent).inbox.Push(msg{kind: mChildPlaceDone, runID: parent, child: child})
}

// addRecoveredChild runs before shard loops start: child, of the parent
// run of generation parentGen (zero: not recorded), in whatever order the
// shards recover the parent and its children.
func (e *Engine) addRecoveredChild(parent, child string, parentGen runGen, done bool) {
	s := e.shardFor(parent)
	cs := s.children[parent]
	if cs == nil {
		cs = map[string]childRef{}
		s.children[parent] = cs
	}
	cs[child] = childRef{parentGen: parentGen, done: done}
}

// Children returns the direct children of parent, in creation order.
func (e *Engine) Children(ctx context.Context, parent string) ([]RunInfo, error) {
	reply := make(chan []string, 1)
	e.shardFor(parent).inbox.Push(msg{kind: mQueryChildren, runID: parent, childrenReply: reply})
	var ids []string
	select {
	case ids = <-reply:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.fenced:
		return nil, ErrFenced
	case <-e.stopped:
		return nil, e.closedErr()
	}
	out := make([]RunInfo, 0, len(ids))
	for _, id := range ids {
		ri, err := e.Get(ctx, id)
		if errors.Is(err, ErrUnknownRun) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, ri)
	}
	sort.Slice(out, func(i, j int) bool { return runCreatedBefore(out[i], out[j]) })
	return out, nil
}

// runCreatedBefore implements ADR 0083's total order. Records from before
// the ordinal existed form a legacy group ordered as they were before.
func runCreatedBefore(a, b RunInfo) bool {
	if a.creationOrder == 0 || b.creationOrder == 0 {
		if a.creationOrder != b.creationOrder {
			return a.creationOrder == 0
		}
		if a.CreatedAt != b.CreatedAt {
			return a.CreatedAt < b.CreatedAt
		}
		return a.RunID < b.RunID
	}
	return a.creationOrder < b.creationOrder
}

// ListFilter selects root code workflows in creation order (ADR 0068).
type ListFilter struct {
	Workflow string
	Status   string
	Since    time.Time
	Until    time.Time
	After    string
	Limit    int
}

func listMatches(ri RunInfo, f ListFilter) bool {
	if ri.Parent != "" || ri.Workflow == "" || (f.Workflow != "" && ri.Workflow != f.Workflow) || (f.Status != "" && ri.Status != f.Status) {
		return false
	}
	created := ri.CreatedAt
	return (f.Since.IsZero() || created >= f.Since.UnixMilli()) && (f.Until.IsZero() || created < f.Until.UnixMilli())
}

func listEntryMatches(en doneEntry, f ListFilter) bool {
	return (f.Workflow == "" || en.workflow == f.Workflow) && (f.Status == "" || en.status == f.Status) &&
		(f.Since.IsZero() || en.created >= f.Since.UnixMilli()) && (f.Until.IsZero() || en.created < f.Until.UnixMilli())
}

func (e *Engine) retainedListCursor(ri RunInfo) bool {
	if ri.Parent != "" || ri.Workflow == "" {
		return false
	}
	done := ri.Status == "completed" || ri.Status == "failed" || ri.Status == "cancelled"
	if !done || e.cfg.IdempotencyTTL < 0 || ri.FinishedAt.IsZero() {
		return true
	}
	return !ri.FinishedAt.Before(e.cfg.Now().Add(-e.cfg.IdempotencyTTL))
}

// List returns retained root code workflows ordered by creation ordinal.
// Each shard contributes an independently consistent snapshot; listing does
// not stop unrelated shard loops.
func (e *Engine) List(ctx context.Context, f ListFilter) ([]RunInfo, error) {
	var cursor RunInfo
	if f.After != "" {
		var err error
		cursor, err = e.Get(ctx, f.After)
		if errors.Is(err, ErrUnknownRun) {
			return []RunInfo{}, nil
		}
		if err != nil {
			return nil, err
		}
		if !e.retainedListCursor(cursor) {
			return []RunInfo{}, nil
		}
	}

	replies := make([]chan []listItem, len(e.shards))
	for i, s := range e.shards {
		replies[i] = make(chan []listItem, 1)
		s.inbox.Push(msg{kind: mList, listFilter: f, listReply: replies[i]})
	}
	items := make([]listItem, 0)
	for _, reply := range replies {
		select {
		case rows := <-reply:
			items = append(items, rows...)
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-e.fenced:
			return nil, ErrFenced
		case <-e.stopped:
			return nil, e.closedErr()
		}
	}

	byID := make(map[string]RunInfo, len(items))
	for _, item := range items {
		if item.marker {
			// A listing shows the run, without its output: an unverified
			// kept output is only refused to who asks for it.
			if ri, ok, _ := e.trimmed(item.runID); ok {
				byID[ri.RunID] = ri
			}
			continue
		}
		byID[item.info.RunID] = item.info
	}
	// TierNone/Memory runs have no done marker; the recent finished cache is
	// also the full-information version of a file-tier marker.
	e.waitMu.Lock()
	cut := e.cfg.Now().Add(-e.cfg.IdempotencyTTL)
	for id, ri := range e.finished {
		done := ri.Status == "completed" || ri.Status == "failed" || ri.Status == "cancelled"
		expired := e.cfg.IdempotencyTTL >= 0 && done && !ri.FinishedAt.IsZero() && ri.FinishedAt.Before(cut)
		if !expired && listMatches(ri, f) {
			byID[id] = ri
		}
	}
	e.waitMu.Unlock()

	out := make([]RunInfo, 0, len(byID))
	for _, ri := range byID {
		if !listMatches(ri, f) {
			continue
		}
		if f.After != "" {
			if !runCreatedBefore(cursor, ri) {
				continue
			}
		}
		out = append(out, ri)
	}
	sort.Slice(out, func(i, j int) bool { return runCreatedBefore(out[i], out[j]) })
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

// FinishWorkflow applies the terminal done signal only if every direct child
// is finished, ordered with child attachment by the parent shard (ADR 0067).
func (e *Engine) FinishWorkflow(ctx context.Context, runID string, payload json.RawMessage) error {
	return e.guardedEvent(ctx, runID, core.Event{Kind: core.EvSignal, Name: "done", Data: payload})
}

// CancelTree starts cancellation only if every direct child is finished.
func (e *Engine) CancelTree(ctx context.Context, runID, reason string) error {
	return e.guardedEvent(ctx, runID, core.Event{Kind: core.EvCancel, Err: reason})
}

func (e *Engine) guardedEvent(ctx context.Context, runID string, ev core.Event) error {
	reply := make(chan error, 1)
	e.shardFor(runID).inbox.Push(msg{kind: mGuardedEvent, runID: runID, ev: ev, errReply: reply})
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-e.fenced:
		return ErrFenced
	case <-e.stopped:
		return e.closedErr()
	}
}

// ErrUnknownEntry: SubmitRequest.Entry names no entry of the plan's root
// graph.
var ErrUnknownEntry = errors.New("engine: unknown entry")

// ErrTooDeep: SubmitRequest.Depth exceeds Config.MaxDepth.
var ErrTooDeep = errors.New("engine: workflow nested too deep")

func hasEntry(p *ir.Plan, id string) bool {
	root := &p.Nodes[0]
	if root.Kind != ir.KGraph || root.Sugar != ir.SugarGraph {
		return false
	}
	for _, mi := range root.Entry {
		if p.Nodes[root.Children[mi]].ID == id {
			return true
		}
	}
	return false
}

// Signal delivers an external event (webhook, approval) to a run.
func (e *Engine) Signal(runID, name string, payload json.RawMessage) {
	if e.Fenced() != nil {
		return
	}
	e.shardFor(runID).inbox.Push(msg{kind: mEvent, runID: runID, ev: core.Event{Kind: core.EvSignal, Name: name, Data: payload}})
}

// SignalStep delivers a signal to one specific waiting step (an entry of
// RunInfo.Waits). It is dropped if that step is not waiting for name.
func (e *Engine) SignalStep(runID string, act uint32, name string, payload json.RawMessage) {
	if e.Fenced() != nil {
		return
	}
	e.shardFor(runID).inbox.Push(msg{kind: mEvent, runID: runID, ev: core.Event{Kind: core.EvSignal, Act: act, Name: name, Data: payload}})
}

// Resolve settles a step that needs review: either with its output (it did
// take effect) or with an error (it did not, and the run fails).
func (e *Engine) Resolve(runID string, act uint32, output json.RawMessage, errMsg string) {
	if e.Fenced() != nil {
		return
	}
	e.shardFor(runID).inbox.Push(msg{kind: mEvent, runID: runID, ev: core.Event{Kind: core.EvResolve, Act: act, Data: output, Err: errMsg}})
}

func (e *Engine) Cancel(runID, reason string) {
	if e.Fenced() != nil {
		return
	}
	e.shardFor(runID).inbox.Push(msg{kind: mEvent, runID: runID, ev: core.Event{Kind: core.EvCancel, Err: reason}})
}

// Get returns the current state of a run.
func (e *Engine) Get(ctx context.Context, runID string) (RunInfo, error) {
	e.waitMu.Lock()
	if ri, ok := e.finished[runID]; ok {
		e.waitMu.Unlock()
		return ri, nil
	}
	e.waitMu.Unlock()
	reply := make(chan queryReply, 1)
	e.shardFor(runID).inbox.Push(msg{kind: mQuery, runID: runID, reply: reply})
	select {
	case r := <-reply:
		if !r.found {
			e.waitMu.Lock()
			ri, ok := e.finished[runID]
			e.waitMu.Unlock()
			if ok {
				return ri, nil
			}
			if ri, ok, err := e.trimmed(runID); ok {
				return ri, err
			}
			return RunInfo{}, ErrUnknownRun
		}
		return r.info, nil
	case <-ctx.Done():
		return RunInfo{}, ctx.Err()
	case <-e.fenced:
		return RunInfo{}, ErrFenced
	case <-e.stopped:
		return RunInfo{}, e.closedErr()
	}
}

// GetInput is Get with the run's input, for a run not finished: what the
// host submitted, given back as it was (an SDK reads its own data in it,
// such as a workflow's version, ADR 0060). An evicted run is loaded for
// it: the cost is paid by who asks, not by every run.
func (e *Engine) GetInput(ctx context.Context, runID string) (RunInfo, error) {
	e.waitMu.Lock()
	if ri, ok := e.finished[runID]; ok {
		e.waitMu.Unlock()
		return ri, nil
	}
	e.waitMu.Unlock()
	reply := make(chan queryReply, 1)
	e.shardFor(runID).inbox.Push(msg{kind: mQueryInput, runID: runID, reply: reply})
	select {
	case r := <-reply:
		if !r.found {
			return e.Get(ctx, runID)
		}
		return r.info, nil
	case <-ctx.Done():
		return RunInfo{}, ctx.Err()
	case <-e.fenced:
		return RunInfo{}, ErrFenced
	case <-e.stopped:
		return RunInfo{}, e.closedErr()
	}
}

// Wait blocks until the run finishes (and its completion is durable).
func (e *Engine) Wait(ctx context.Context, runID string) (RunInfo, error) {
	ch := make(chan RunInfo, 1)
	e.waitMu.Lock()
	if ri, ok := e.finished[runID]; ok {
		// One whose output is being inlined is waited for: its blobs are
		// deleted right after (issue #93).
		if _, inlining := e.inlining[runID]; !inlining {
			e.waitMu.Unlock()
			return ri, nil
		}
	} else if ri, ok, err := e.trimmed(runID); ok {
		e.waitMu.Unlock()
		return ri, err
	}
	e.waiters[runID] = append(e.waiters[runID], ch)
	e.waitMu.Unlock()
	var stop error
	select {
	case ri := <-ch:
		return ri, nil
	case <-ctx.Done():
		stop = ctx.Err()
	case <-e.fenced:
		// Taken over: this engine will not finish the run (ADR 0091).
		stop = ErrFenced
	case <-e.stopped:
		// Closed: this engine will not finish the run (issue 146).
		stop = e.closedErr()
	}
	if e.removeWaiter(runID, ch) {
		return RunInfo{}, stop
	}
	// finish removed the waiter and owns its notification. Its send is
	// buffered and happens immediately after releasing waitMu.
	return <-ch, nil
}

// removeWaiter removes exactly ch. It is false when finish already claimed
// the waiter, in which case the caller must receive the completion from ch.
func (e *Engine) removeWaiter(runID string, ch chan RunInfo) bool {
	e.waitMu.Lock()
	defer e.waitMu.Unlock()
	ws := e.waiters[runID]
	for i, w := range ws {
		if w != ch {
			continue
		}
		copy(ws[i:], ws[i+1:])
		ws[len(ws)-1] = nil
		ws = ws[:len(ws)-1]
		if len(ws) == 0 {
			delete(e.waiters, runID)
		} else {
			e.waiters[runID] = ws
		}
		return true
	}
	return false
}

// trimmed describes a run known only by its finished-run marker: with its
// output if it was kept (ADR 0050; read here, in the caller's goroutine),
// else as trimmed.
func (e *Engine) trimmed(runID string) (RunInfo, bool, error) {
	en, ok := e.marker(runID)
	if !ok {
		return RunInfo{}, false, nil
	}
	ri := RunInfo{RunID: runID, Parent: en.parent, Workflow: en.workflow, Meta: en.meta, Status: en.status, Trimmed: true,
		FinishedAt: time.UnixMilli(en.at), creationOrder: en.creationOrder}
	if en.workflow != "" {
		ri.Plan = "kairo.workflow"
	}
	ri.CreatedAt, ri.UpdatedAt = en.created, en.updated
	if en.known && !en.run.legacy() {
		ri.gen, ri.Generation = en.run, en.run.String()
	}
	if en.abandoned {
		ri.Error, ri.ErrorCode = errRunAbandoned.Error(), ErrorCodeRunAbandoned
	}
	if en.digest != nil {
		en.digest.info(&ri)
	}
	if en.kept {
		if !en.known {
			// Kept before generations: which run it belongs to cannot be
			// told (ADR 0092). Say so; do not answer an empty success.
			return ri, true, ErrKeptOutputUnverified
		}
		if out, err := e.blobs.Get(keptKey(runID, en.run, en.known, en.gen)); err == nil {
			ri.Output, ri.Trimmed = out, false
		} else if !errors.Is(err, blob.ErrNotFound) {
			log.Printf("kairo: run %s: reading its kept output: %v", runID, err)
		}
	}
	return ri, true, nil
}

// keepOutput durably puts a finished run's output (with its blob
// references inlined) where trimmed finds it (ADR 0050). I/O: not from the
// shard loop.
func (e *Engine) keepOutput(runID string, run runGen, gen uint64, out json.RawMessage) error {
	if bytes.Contains(out, []byte(`"$blob"`)) {
		var err error
		if out, err = e.ResolveInput(out); err != nil {
			return err
		}
	}
	return e.blobs.Put(keptKey(runID, run, true, gen), out)
}

// deleteKept deletes a kept output (ADR 0050); one already gone is fine.
// I/O: not from the shard loop.
//
// One kept before generations is left where it is: which run it belongs
// to cannot be told, so it is not deleted as a run's (ADR 0092). An
// operator decides about it.
func (e *Engine) deleteKept(r keptRef) error {
	if !r.known {
		log.Printf("kairo: run %s: an output kept before run generations is left in place (kept/%s/%d)", r.id, r.id, r.gen)
		return nil
	}
	if e.protects(storeBlobs, keptKey(r.id, r.run, r.known, r.gen), false) {
		return nil // kept for another run with the same key (ADR 0096)
	}
	if err := e.blobs.Delete(keptKey(r.id, r.run, r.known, r.gen)); err != nil && !errors.Is(err, blob.ErrNotFound) {
		log.Printf("kairo: run %s: deleting its kept output: %v", r.id, err)
		return err
	}
	return nil
}

// closeSinks closes sinks in reverse order and joins any errors.
func closeSinks(sinks []wal.Sink) error {
	var errs []error
	for i := len(sinks) - 1; i >= 0; i-- {
		if sinks[i] != nil {
			if err := sinks[i].Close(); err != nil {
				errs = append(errs, fmt.Errorf("sink %d: %w", i, err))
			}
		}
	}
	return errors.Join(errs...)
}

// doneSinks opens the per-shard logs of finished-run markers (ADR 0027).
// None are needed if markers are disabled or no shard has a log tier that
// survives a restart.
func (e *Engine) doneSinks(sinks [][tierCount]wal.Sink) (out []wal.Sink, retErr error) {
	cfg := e.cfg
	out = make([]wal.Sink, cfg.Shards)
	if cfg.IdempotencyTTL < 0 || (!e.tiers[TierFile] && !e.tiers[TierReplicated]) {
		return out, nil
	}
	var opened []wal.Sink
	defer func() {
		if retErr != nil {
			if err := closeSinks(opened); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("engine: closing done sinks after failed initialization: %w", err))
			}
		}
	}()
	if cfg.DoneLogs == nil && cfg.DataDir == "" {
		log.Printf("kairo: no DataDir and no DoneLogs: finished-run markers are kept in memory and lost on restart")
	}
	for i := range out {
		var s wal.Sink
		var err error
		switch {
		case cfg.DoneLogs != nil:
			s, err = cfg.DoneLogs(i)
		case cfg.DataDir != "":
			var fs *wal.FileSink
			if fs, err = wal.OpenFile(filepath.Join(cfg.DataDir, "wal"), fmt.Sprintf("done-%03d", i), cfg.NoSync); err == nil {
				s = fs
			}
		default:
			s = &wal.MemSink{}
		}
		if err != nil {
			return nil, err
		}
		if s == nil {
			return nil, fmt.Errorf("engine: DoneLogs returned no sink for shard %d", i)
		}
		if cfg.Keys != nil {
			s = wal.Encrypted(s, cfg.Keys, fmt.Sprintf("shard-%03d/done", i))
		}
		out[i] = s
		opened = append(opened, s)
	}
	return out, nil
}

// rememberFinished records a finished run whose output is still being
// inlined, for Get and Submit's idempotency, without waking waiters: they,
// and Wait meanwhile, are woken by finish with the inlined output.
func (e *Engine) rememberFinished(ri RunInfo) {
	e.waitMu.Lock()
	e.finished[ri.RunID] = ri
	e.inlining[ri.RunID] = struct{}{}
	e.waitMu.Unlock()
}

func (e *Engine) finish(ri RunInfo) {
	e.waitMu.Lock()
	ws := e.waiters[ri.RunID]
	delete(e.waiters, ri.RunID)
	e.finished[ri.RunID] = ri
	delete(e.inlining, ri.RunID)
	e.finOrder = append(e.finOrder, ri.RunID)
	e.forgetRecent()
	e.waitMu.Unlock()
	for _, w := range ws {
		w <- ri
	}
	e.live.End(ri.RunID)
	e.disp.RunEnded(ri.RunID) // ADR 0046
	if fns := e.runEnd.Load(); fns != nil {
		for _, fn := range *fns {
			fn(ri.RunID)
		}
	}
}

// forgetRecent drops the finished runs past RecentRuns, oldest first; one
// whose marker is not in its index yet is dropped only once it is
// (marked). With waitMu held.
func (e *Engine) forgetRecent() {
	keep := e.cfg.RecentRuns
	if len(e.finOrder) <= keep {
		return
	}
	old := e.finOrder[:len(e.finOrder)-keep]
	for _, id := range old {
		if e.unmarked[id] > 0 {
			e.deferred[id] = struct{}{}
			continue
		}
		delete(e.finished, id)
	}
	e.finOrder = append([]string(nil), e.finOrder[len(old):]...)
}

// unmarkedRun: run id finished, and its marker will be in its index only
// later (its output kept first): until marked, it stays in finished.
func (e *Engine) unmarkedRun(id string) {
	e.waitMu.Lock()
	e.unmarked[id]++
	e.waitMu.Unlock()
}

// marked: the marker of run id (one unmarkedRun named) is in its index:
// finished may drop it now, as any other.
func (e *Engine) marked(id string) {
	e.waitMu.Lock()
	if e.unmarked[id]--; e.unmarked[id] <= 0 {
		delete(e.unmarked, id)
		if _, ok := e.deferred[id]; ok {
			// Past RecentRuns while its marker was not in the index: its
			// marker answers for it now.
			delete(e.deferred, id)
			delete(e.finished, id)
		}
	}
	e.waitMu.Unlock()
}

// OnRunEnd registers fn to be called when a run has finished, once its
// end is durable (when Wait returns). It is called from the shard loop, so
// it must not block (ADR 0044).
func (e *Engine) OnRunEnd(fn func(runID string)) {
	e.waitMu.Lock()
	defer e.waitMu.Unlock()
	var fns []func(string)
	if old := e.runEnd.Load(); old != nil {
		fns = append(fns, *old...)
	}
	fns = append(fns, fn)
	e.runEnd.Store(&fns)
}

// Finished reports whether the run has finished, as far as the engine
// remembers (the recent runs, ADR 0023).
func (e *Engine) Finished(runID string) bool {
	e.waitMu.Lock()
	defer e.waitMu.Unlock()
	_, ok := e.finished[runID]
	return ok
}

// Stats is a snapshot of engine counters.
type Stats struct {
	Active, AdmissionQueued int
	DispatchQueued          int
	InMemory, Evicted       int
	ObsDropped              uint64
	MetricDropped           uint64
	MetricFailed            uint64
	// FeedBacklog is the most unacknowledged feed entries any subscription
	// holds (ADR 0034).
	FeedBacklog int
	// FailedLogs counts shard logs whose writes failed with an unknown
	// outcome. Their real commands and completions are held: those runs
	// cannot make progress until the engine is restarted.
	FailedLogs int
	// FailedLanes are the lanes (a shard's log of one tier) stopped since
	// their log failed, and how many runs each held then (ADR 0093). They
	// resume when the engine restarts.
	FailedLanes []LaneStat `json:",omitempty"`
	// Dests is each destination's concurrency (ADR 0039).
	Dests []sched.DestStat `json:",omitempty"`
	// Starts is durable-start admission by shard and tier (ADR 0074).
	Starts []sched.StartStat `json:",omitempty"`
}

func (e *Engine) Stats() Stats {
	var st Stats
	st.Active, st.AdmissionQueued = e.adm.Stats()
	st.DispatchQueued = e.disp.Queued()
	st.Dests = e.disp.Dests()
	st.Starts = e.starts.Stats()
	for _, s := range e.shards {
		st.InMemory += int(s.inMemory.Load())
		st.Evicted += int(s.evicted.Load())
	}
	st.ObsDropped = e.obs.Dropped()
	st.MetricDropped = e.metrics.Dropped()
	st.MetricFailed = e.metrics.Failed()
	if e.feed != nil {
		st.FeedBacklog = e.feed.backlog()
	}
	for _, s := range e.shards {
		st.FailedLogs += int(s.failedLogs.Load())
	}
	st.FailedLanes = e.failedLanes()
	return st
}

func (e *Engine) measure(m metrics.Measurement) { e.metrics.Emit(m) }

func (e *Engine) MetricsEnabled() bool { return e.metrics != nil }

// ObserveWorkflowClaim records one of the finite claim paths and outcomes
// defined by ADR 0076. API calls it at the HTTP ownership boundary.
func (e *Engine) ObserveWorkflowClaim(path, outcome string, duration time.Duration) {
	if path != "direct" && path != "scan" {
		return
	}
	switch outcome {
	case "claimed", "empty", "cancelled", "failed":
	default:
		return
	}
	labels := metrics.Labels{Path: path, Outcome: outcome}
	e.measure(metrics.Measurement{Name: metrics.WorkflowClaim, Kind: metrics.Counter, Unit: "{event}", Value: 1, Labels: labels})
	e.measure(metrics.Measurement{Name: metrics.WorkflowClaimDuration, Kind: metrics.Histogram, Unit: "s", Value: duration.Seconds(), Labels: labels})
}

// ObserveWorkerDisconnect records a worker disconnect without identifying
// the worker or its tasks.
func (e *Engine) ObserveWorkerDisconnect(tasks int) {
	outstanding := "none"
	if tasks > 0 {
		outstanding = "present"
	}
	e.measure(metrics.Measurement{Name: metrics.WorkerDisconnect, Kind: metrics.Counter, Unit: "{event}", Value: 1,
		Labels: metrics.Labels{Outstanding: outstanding}})
	e.measure(metrics.Measurement{Name: metrics.WorkerDisconnectTasks, Kind: metrics.Histogram, Unit: "{task}", Value: float64(tasks)})
}

func (e *Engine) observeStart(o sched.StartObservation) {
	labels := metrics.Labels{Shard: strconv.Itoa(o.Key.Shard), Tier: Tier(o.Key.Tier).String()}
	switch o.Kind {
	case sched.StartGauge:
		e.measure(metrics.Measurement{Name: metrics.DurableStartInflight, Kind: metrics.Gauge, Unit: "{start}", Value: float64(o.Inflight), Labels: labels})
		e.measure(metrics.Measurement{Name: metrics.DurableStartQueued, Kind: metrics.Gauge, Unit: "{start}", Value: float64(o.Queued), Labels: labels})
	case sched.StartRejected:
		e.measure(metrics.Measurement{Name: metrics.DurableStartRejected, Kind: metrics.Counter, Unit: "{event}", Value: 1, Labels: labels})
	case sched.StartQueueWait:
		e.measure(metrics.Measurement{Name: metrics.DurableStartQueue, Kind: metrics.Histogram, Unit: "s", Value: o.Duration.Seconds(), Labels: labels})
	case sched.StartInboxWait:
		e.measure(metrics.Measurement{Name: metrics.DurableStartInbox, Kind: metrics.Histogram, Unit: "s", Value: o.Duration.Seconds(), Labels: labels})
	case sched.StartWALWait:
		e.measure(metrics.Measurement{Name: metrics.DurableStartWALAck, Kind: metrics.Histogram, Unit: "s", Value: o.Duration.Seconds(), Labels: labels})
	}
}

type shardCountFileOps struct {
	syncFile func(*os.File) error
	rename   func(string, string) error
	syncDir  func(string) error
}

func defaultShardCountFileOps() shardCountFileOps {
	return shardCountFileOps{
		syncFile: func(f *os.File) error { return f.Sync() },
		rename:   os.Rename,
		syncDir:  durablefs.SyncDir,
	}
}

// checkShardCount pins the number of shards of a data directory: runs are
// routed by hash, so changing it would strand recovered runs.
func checkShardCount(dir string, n int, noSync bool) error {
	return checkShardCountWithOps(dir, n, noSync, defaultShardCountFileOps())
}

func checkShardCountWithOps(dir string, n int, noSync bool, ops shardCountFileOps) error {
	if err := durablefs.MkdirAll(dir, 0o755, noSync, ops.syncDir); err != nil {
		return err
	}
	p := filepath.Join(dir, "SHARDS")
	b, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return writeShardCount(p, n, noSync, ops)
	}
	if err != nil {
		return err
	}
	if got, _ := strconv.Atoi(strings.TrimSpace(string(b))); got != n {
		return fmt.Errorf("engine: %s was created with %d shards, configured %d", dir, got, n)
	}
	if noSync {
		return nil
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := ops.syncFile(f); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return ops.syncDir(dir)
}

func writeShardCount(path string, n int, noSync bool, ops shardCountFileOps) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".shards-*")
	if err != nil {
		return err
	}
	name := f.Name()
	closed := false
	defer func() {
		if !closed {
			_ = f.Close()
		}
		_ = os.Remove(name)
	}()
	if err := f.Chmod(0o644); err != nil {
		return err
	}
	if _, err := f.WriteString(strconv.Itoa(n)); err != nil {
		return err
	}
	if !noSync {
		if err := ops.syncFile(f); err != nil {
			return err
		}
	}
	if err := f.Close(); err != nil {
		closed = true
		return err
	}
	closed = true
	if err := ops.rename(name, path); err != nil {
		return err
	}
	if noSync {
		return nil
	}
	return ops.syncDir(filepath.Dir(path))
}

const creationOrderReserve = 1024

func (e *Engine) loadCreationOrder() error {
	b, err := os.ReadFile(filepath.Join(e.cfg.DataDir, "CREATION_ORDER"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil || n < 0 || n > maxCreationOrder {
		return fmt.Errorf("engine: invalid CREATION_ORDER: %q", strings.TrimSpace(string(b)))
	}
	e.orderNext, e.orderReserved = n, n
	return nil
}

// observeCreationOrder runs during recovery, before submissions are accepted.
func (e *Engine) observeCreationOrder(n int64) {
	if n > e.orderNext {
		e.orderNext = n
	}
}

// nextCreationOrder reserves values durably in blocks. A crash may leave a
// gap, which ADR 0083 permits, but can never make a value reusable after log
// retirement. This I/O runs in the submitting goroutine, never a shard loop.
func (e *Engine) nextCreationOrder() (int64, error) {
	e.orderMu.Lock()
	defer e.orderMu.Unlock()
	if e.orderNext >= maxCreationOrder {
		return 0, errCreationOrderExhausted
	}
	if e.orderNext >= e.orderReserved && e.cfg.DataDir != "" {
		reserved := min(max(e.orderNext, e.orderReserved)+creationOrderReserve, maxCreationOrder)
		if err := writeCreationOrder(filepath.Join(e.cfg.DataDir, "CREATION_ORDER"), reserved, e.cfg.NoSync); err != nil {
			return 0, err
		}
		e.orderReserved = reserved
	}
	e.orderNext++
	return e.orderNext, nil
}

func writeCreationOrder(path string, n int64, noSync bool) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".creation-order-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err := tmp.WriteString(strconv.FormatInt(n, 10)); err != nil {
		tmp.Close()
		return err
	}
	if !noSync {
		if err := tmp.Sync(); err != nil {
			tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	if noSync {
		return nil
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	err = d.Sync()
	return errors.Join(err, d.Close())
}
