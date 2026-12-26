"""Where the embedded runtime keeps runs (ADR 0051): per run its state (the
core's encoding), its input and its events (appended only), the timers
armed and the leases of the steps running. Applying an event is one
transaction: lock the run's row, then append the events, replace the state,
arm or disarm timers, take or end leases. The tables are those of the
TypeScript SDK (sdk/ts/src/store.ts)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import re
import secrets
import sqlite3
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Generic, Protocol, TypeVar

from .liveness import PgLiveness, SQLiteLiveness

T = TypeVar("T")


class WorkflowRetryError(Exception):
    """Stops the current workflow drive without recording an outcome, so
    the same run can be replayed later (ADR 0063). This is not an action's
    RetryableError."""


class ParentUnavailableError(Exception):
    """A run cannot safely be added to the requested parent's tree (ADR 0065)."""


class ChildrenUnsettledError(Exception):
    """A child appeared or remained unfinished while its workflow was settling."""


class StaleRunError(Exception):
    """Work for an earlier run of an id, the id since used again by another
    run (ADR 0097). It changes nothing of the current run."""


def is_workflow_retry(error: BaseException) -> bool:
    """Whether error or one of its causes asks for workflow replay."""
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        if isinstance(current, WorkflowRetryError):
            return True
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return False


@dataclass
class RunRow:
    id: str
    plan: str
    hash: str
    state: bytes
    input: str | None  # JSON
    status: str
    output: str | None  # JSON
    error: str | None
    seq: int  # events recorded so far
    created_at: int
    updated_at: int
    parent: str | None = None  # the run that made this one: removed with it (ADR 0054)
    workflow: str | None = None  # a workflow run's workflow (None for a call; ADR 0059)
    meta: str | None = None  # JSON: what the application started it with (ADR 0059)
    created_order: int = 0  # store-local ordinal; zero identifies a legacy row (ADR 0083)
    # Tells this run apart from earlier runs of the same id (ADR 0097):
    # random, set when the run is made. "": made before generations, given
    # one before it goes on.
    generation: str = ""
    # parent's generation when this run was made under it ("": no parent, or
    # made before generations).
    parent_generation: str = ""
    # The form of input_digest (ADR 0099): 1, the digest of the request the
    # run was made for (its kind, name and input), 64 lowercase hex digits;
    # 0, a row of the form before it (written by an SDK that knows neither
    # column), with no digest, checked by the input it keeps. Both are set
    # when the run is made and never changed: a row's later writes keep
    # them, and nothing writes them back.
    input_digest_version: int = 0
    input_digest: str = ""  # "": NULL


@dataclass
class TreeRun:
    """A run of a tree and its events (Store.tree, ADR 0088)."""

    run: RunRow
    events: list[dict[str, Any]]  # the core's events, in the order recorded


@dataclass
class TimerRow:
    run: str
    timer: int
    act: int
    at: int
    generation: str = ""  # the run's that armed it (ADR 0097)


@dataclass
class LeaseRow:
    """A step dispatched to a process, held while it runs (ADR 0051). Act 0
    (no step has it) is a workflow's drive lease (ADR 0059): the process
    that runs the workflow's function, with a token in attempt."""

    run: str
    act: int
    attempt: int
    owner: str
    until: int
    generation: str = ""  # the run's the lease is for (ADR 0097)


@dataclass
class Changes(Generic[T]):
    """What a transaction on a run writes; computed from the row as read."""

    result: T
    events: list[dict[str, Any]] = field(default_factory=list)
    row: RunRow | None = None
    guard_parent: str | None = None  # atomically require this unfinished workflow
    # Atomically require the new run's parent (row.parent) to be the run of
    # this generation (ADR 0097): a workflow driven for an earlier run of its
    # id makes no child of the current one.
    guard_parent_generation: str = ""
    guard_tree_settled: bool = False
    set_timers: list[TimerRow] = field(default_factory=list)
    delete_timers: list[int] = field(default_factory=list)  # timers of generation removed
    clear: bool = False  # the run ended: drop its timers and leases
    # row gives a run made before generations its generation (ADR 0097): its
    # timers and leases, and its children's parent_generation, that have none
    # take it in the same transaction (kept while the run is, they are its).
    adopt_generation: bool = False
    # Written over the leases there, of the same generation. The drive lease
    # (act 0) of another run than the one changed is different: the run
    # settled, and its parent is to be driven on (ADR 0107). Not held (none,
    # or its owner ""), it is left with no owner, attempt 0 and the entry's
    # until, or its own if that is earlier. Held, by whomever, expired or
    # not, only its attempt changes, to the entry's: its drive, as it ends,
    # sees that a run settled meanwhile (Store.end_drive). So it is, too, for
    # each drive lease held on a workflow above that parent, whose replay
    # drives the parent within its own. A store that locks rows locks these
    # from the parent up, and renew_leases must not wait for one while it has
    # others locked.
    set_leases: list[LeaseRow] = field(default_factory=list)
    # The drive lease (run, generation, owner) of a replay that is sure to
    # read that the run settled. If that owner still holds it, read in this
    # transaction once the run's row is locked, the parent's lease in
    # set_leases is left out, and read set (ADR 0107): but every other lease
    # held on that parent or above it is noted as in set_leases, for its
    # replay may have missed the run. A store that knows nothing of it writes
    # the lease each time. The replay of a process that took the lease over
    # finds the run by with_run, and so waits for the transactions on it that
    # did not see the lease move.
    read_by: LeaseRow | None = None
    read_nested: bool = False  # there may be such others; else none is looked for
    read: bool = False  # set by the store: read_by was found held
    end_leases: list[int] = field(default_factory=list)  # only leases of generation end
    generation: str = ""  # the run's the changes are for
    notify: bool = False  # the run settled: tell the listeners at commit
    shared_rates: list[SharedRateSettlement] = field(default_factory=list)


@dataclass(frozen=True)
class SharedRateRequest:
    destination: str
    requests_per_minute: int = 0
    weight_per_minute: int = 0


@dataclass(frozen=True)
class SharedRateSettlement(SharedRateRequest):
    weight: int = 0
    retry_after_ms: int = 0


class Store(Protocol):
    async def init(self) -> None: ...
    async def with_run(self, id: str, fn: Callable[[RunRow | None], Changes[T]]) -> T:
        """Atomically applies changes, including their parent/tree guards (ADR 0065)."""
        ...
    async def get(self, id: str) -> RunRow | None: ...
    async def children(self, parent: str) -> list[RunRow]: ...
    async def due_timers(self, now: int, limit: int) -> list[TimerRow]: ...
    async def expired_leases(self, now: int, limit: int) -> list[LeaseRow]: ...
    async def recoverable(self, run: str, now: int) -> tuple[list[LeaseRow], list[TimerRow]]:
        """This run's recovery work, read when its parent replay reaches it (ADR 0062)."""
        ...
    async def renew_leases(self, owner: str, until: int, drives: list[str]) -> None:
        """Has owner hold its leases until until: its steps', and the drive
        leases (act 0) of the workflows drives, those it drives now. Any other
        in its name expires, and is taken up (ADR 0107)."""
        ...
    async def expire_leases(self, owner: str, now: int) -> None: ...
    async def remove_finished(self, cutoff: int, limit: int) -> int:
        """Removes finished trees of runs (ADR 0054): a run with no parent (or
        whose parent is gone) that finished before cutoff, with every run under
        it, finished or not, and their events, timers and leases. One
        transaction per tree; at most limit trees. Returns how many."""
        ...
    async def next_wake(self) -> int | None:
        """When something is next to do (ADR 0053): the earliest timer, or the
        earliest lease to expire; None if neither."""
        ...
    async def hand_over(self, lease: LeaseRow) -> None:
        """Hands a step's lease to lease.owner until lease.until (ADR 0052: the
        step runs elsewhere). Nothing if the lease is gone (its outcome is in)
        or is of another generation than lease.generation (ADR 0097)."""
        ...
    async def claim_drive(self, lease: LeaseRow, now: int) -> bool:
        """Sets the drive lease (act 0) unless another owner holds it
        unexpired at now; whether it did (ADR 0059). One left for a run that
        settled (no owner, attempt 0) is held by none (ADR 0107), unlike one
        handed over to be driven later (hand_over). Only for the run of
        lease.generation, checked in the same statement; a lease of another
        generation is an earlier run's, and does not hold it (ADR 0097)."""
        ...
    async def end_drive(self, lease: LeaseRow, now: int, resume: bool) -> None:
        """Ends the drive lease (run, owner, attempt: its token, and
        generation, all as held): removed, or (resume) left expired and
        ownerless at now, for a tick to take up. If the owner holds it with
        another attempt, a run settled during the drive (Changes.set_leases):
        it is left so in either case, with attempt 0 (ADR 0107)."""
        ...
    async def list(self, *, workflow: str | None = None, status: str | None = None, since: int | None = None,
                   until: int | None = None, after: str | None = None, limit: int | None = None) -> list[RunRow]:
        """Root runs (no parent) in creation order (ADR 0059): of workflow, in
        status, created in [since, until), after the run after, at most limit."""
        ...
    # Optional (ADR 0088): tree(id) -> list[TreeRun] | None. Run id and every
    # run under it, each with its events in the order recorded, read in one
    # read-only transaction: the root first, then the others in creation
    # order; None if id is absent. A store without it cannot read runs' events.
    async def close(self) -> None: ...


class _RetryingStore:
    """Marks Store operation failures for workflow replay. Errors raised by
    with_run's pure callback are Kairo semantic errors and pass through
    unchanged (ADR 0063)."""

    def __init__(self, store: Store) -> None:
        self._store = store

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._store, name)
        if not callable(value) or name == "liveness":
            # Not a store operation: what tells liveness (ADR 0086), as it is.
            return value

        async def call(*given: Any, **kw: Any) -> Any:
            args = list(given)
            callback_error: BaseException | None = None
            if name == "with_run" and len(args) > 1 and callable(args[1]):
                fn = args[1]

                def wrapped(*a: Any, **k: Any) -> Any:
                    nonlocal callback_error
                    try:
                        return fn(*a, **k)
                    except BaseException as e:
                        callback_error = e
                        raise

                args[1] = wrapped
            try:
                return await value(*args, **kw)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if e is callback_error or isinstance(e, (ParentUnavailableError, ChildrenUnsettledError, StaleRunError)) or is_workflow_retry(e):
                    raise
                raise WorkflowRetryError(f"kairo store: {e}") from e

        return call


def retrying_store(store: Store) -> Store:
    """Returns store with ADR 0063's storage-error marker."""
    return _RetryingStore(store)  # type: ignore[return-value]


def _earliest(*ts: Any) -> int | None:
    """The earliest of times as the database gives them (None for none)."""
    vs = [int(t) for t in ts if t is not None]
    return min(vs) if vs else None


def _prefix(p: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,30}", p):
        raise ValueError(f"table prefix {p}: letters, digits and _ only")
    return p


def _ddl(p: str, blob: str, big: str) -> list[str]:
    return [
        f"""CREATE TABLE IF NOT EXISTS {p}run (id TEXT PRIMARY KEY, plan TEXT NOT NULL, hash TEXT NOT NULL, state {blob} NOT NULL,
          input TEXT, status TEXT NOT NULL, output TEXT, error TEXT, seq {big} NOT NULL, created_order {big} NOT NULL DEFAULT 0,
          created_at {big} NOT NULL, updated_at {big} NOT NULL)""",
        f"CREATE TABLE IF NOT EXISTS {p}counter (name TEXT PRIMARY KEY, value {big} NOT NULL)",
        f"CREATE TABLE IF NOT EXISTS {p}event (run TEXT NOT NULL, seq {big} NOT NULL, body TEXT NOT NULL, PRIMARY KEY (run, seq))",
        f"CREATE TABLE IF NOT EXISTS {p}timer (run TEXT NOT NULL, timer {big} NOT NULL, act {big} NOT NULL, at {big} NOT NULL, PRIMARY KEY (run, timer))",
        f"CREATE INDEX IF NOT EXISTS {p}timer_at ON {p}timer (at)",
        f"""CREATE TABLE IF NOT EXISTS {p}lease (run TEXT NOT NULL, act {big} NOT NULL, attempt {big} NOT NULL, owner TEXT NOT NULL,
          until {big} NOT NULL, PRIMARY KEY (run, act))""",
        f"CREATE INDEX IF NOT EXISTS {p}lease_until ON {p}lease (until)",
        f"CREATE INDEX IF NOT EXISTS {p}lease_owner ON {p}lease (owner)",
        f"""CREATE TABLE IF NOT EXISTS {p}rate (destination TEXT PRIMARY KEY, rpm {big} NOT NULL, wpm {big} NOT NULL,
          next_at {big} NOT NULL, weight REAL NOT NULL, weight_at {big} NOT NULL, pause_until {big} NOT NULL, expires_at {big} NOT NULL)""",
        f"CREATE INDEX IF NOT EXISTS {p}rate_expires ON {p}rate (expires_at)",
    ]


@dataclass
class _RateRow:
    destination: str
    rpm: int = 0
    wpm: int = 0
    next_at: int = 0
    weight: float = 0
    weight_at: int = 0
    pause_until: int = 0
    expires_at: int = 0


def _rate_cap(wpm: int) -> float:
    return max(1.0, wpm / 6) if wpm > 0 else 0.0


def _validate_shared_rate(v: SharedRateRequest) -> None:
    if not v.destination:
        raise ValueError("shared rate destination is empty")
    values = [v.requests_per_minute, v.weight_per_minute]
    if isinstance(v, SharedRateSettlement):
        values += [v.weight, v.retry_after_ms]
    if any(not isinstance(n, int) or isinstance(n, bool) or n < 0 for n in values):
        raise ValueError("shared rates must be non-negative integers")


def _strict_rate(a: int, b: int) -> int:
    return max(b, 0) if a <= 0 else a if b <= 0 else min(a, b)


def _configure_rate(row: _RateRow, now: int, request: SharedRateRequest) -> _RateRow:
    r = _RateRow(row.destination) if row.expires_at <= now else _RateRow(**vars(row))
    if r.wpm > 0 and r.weight_at > 0 and now > r.weight_at:
        r.weight = min(_rate_cap(r.wpm), r.weight + (now - r.weight_at) * r.wpm / 60_000)
    old_wpm = r.wpm
    r.rpm = _strict_rate(r.rpm, request.requests_per_minute)
    r.wpm = _strict_rate(r.wpm, request.weight_per_minute)
    if r.wpm <= 0:
        r.weight = 0
    elif old_wpm <= 0:
        r.weight = _rate_cap(r.wpm)
    else:
        r.weight = min(r.weight, _rate_cap(r.wpm))
    r.weight_at = now
    return r


def _rate_expiry(r: _RateRow, now: int) -> int:
    expires = max(r.next_at, r.pause_until)
    if r.wpm > 0 and r.weight < _rate_cap(r.wpm):
        expires = max(expires, now + math.ceil((_rate_cap(r.wpm) - r.weight) * 60_000 / r.wpm))
    return expires


_DONE_SQL = "('completed', 'failed', 'cancelled')"


#: Columns added to tables made before them (table, column): parent (ADR
#: 0054), workflow and meta (ADR 0059); created_order (ADR 0083), added after
#: these; then the generations (ADR 0097; NULL: made before them); then the
#: input digest and its form (ADR 0099; 0 and NULL: a row of the form before
#: it, which an SDK that does not know the columns still writes).
_ADDED = (("run", "parent"), ("run", "workflow"), ("run", "meta"))
_ADDED_GENERATIONS = (("run", "generation"), ("run", "parent_generation"), ("timer", "generation"), ("lease", "generation"))
_ADDED_DIGEST = (("run", "input_digest_version", "INTEGER NOT NULL DEFAULT 0"), ("run", "input_digest", "TEXT"))


def _ddl_removal(p: str) -> list[str]:
    """After the tables (and the columns added to older ones): the indexes for
    removal (ADR 0054) and listing (ADR 0059)."""
    return [
        f"CREATE INDEX IF NOT EXISTS {p}run_parent ON {p}run (parent)",
        f"CREATE INDEX IF NOT EXISTS {p}run_done ON {p}run (updated_at) WHERE status IN {_DONE_SQL}",
        f"CREATE INDEX IF NOT EXISTS {p}run_roots ON {p}run (created_at, id) WHERE parent IS NULL",
        f"CREATE INDEX IF NOT EXISTS {p}run_roots_order ON {p}run (created_order, created_at, id) WHERE parent IS NULL",
    ]


def _roots(p: str, ph: str) -> str:
    """Roots of finished trees: no parent, or its parent gone (oldest first)."""
    return (f"SELECT id FROM {p}run r WHERE status IN {_DONE_SQL} AND updated_at < {ph} "
            f"AND (parent IS NULL OR NOT EXISTS (SELECT 1 FROM {p}run x WHERE x.id = r.parent)) ORDER BY updated_at LIMIT {ph}")


def _is_root(p: str, ph: str) -> str:
    """Whether a run (first parameter) is (still) the root of a finished tree."""
    return (f"SELECT 1 FROM {p}run r WHERE id = {ph} AND status IN {_DONE_SQL} AND updated_at < {ph} "
            f"AND (parent IS NULL OR NOT EXISTS (SELECT 1 FROM {p}run x WHERE x.id = r.parent))")


def _tree(p: str, ph: str) -> str:
    """The ids of a tree: its root and every run under it."""
    return f"WITH RECURSIVE tree(id) AS (SELECT {ph} UNION SELECT r.id FROM {p}run r JOIN tree t ON r.parent = t.id) SELECT id FROM tree"


def _removals(p: str, ph: str) -> list[str]:
    """A tree's rows: the runs (which the tree is found by) last."""
    return [f"DELETE FROM {p}{t} WHERE run IN ({_tree(p, ph)})" for t in ("event", "timer", "lease")] + [
        f"DELETE FROM {p}run WHERE id IN ({_tree(p, ph)})"
    ]


_RUN_COLS = ("id, plan, hash, state, input, status, output, error, seq, created_at, updated_at, parent, workflow, meta, created_order, generation, "
             "parent_generation, input_digest_version, input_digest")
_RUN_ORDER = "created_order, created_at, id"
_MAX_CREATION_ORDER = (1 << 53) - 1


def _put(p: str, ph: str) -> str:
    """A new run's row, or the changes to it: workflow and meta are set once
    (ADR 0059); the generation is the row's (with_run keeps a stored one).
    The input digest and its form are written when it is made only: an
    update does not set them (ADR 0099)."""
    return (f"INSERT INTO {p}run ({_RUN_COLS}) VALUES ({', '.join([ph] * 19)}) ON CONFLICT (id) DO UPDATE SET "
            "state = excluded.state, status = excluded.status, output = excluded.output, error = excluded.error, "
            "seq = excluded.seq, updated_at = excluded.updated_at, generation = excluded.generation")


def _put_args(r: RunRow, seq: int) -> tuple[Any, ...]:
    return (r.id, r.plan, r.hash, r.state, r.input, r.status, r.output, r.error, seq, r.created_at, r.updated_at, r.parent, r.workflow, r.meta,
            r.created_order, r.generation or None, r.parent_generation or None, r.input_digest_version, r.input_digest or None)


def _kept(r: RunRow, before: RunRow) -> None:
    """What a row written over before keeps of it: its creation order, its
    parent's generation, its input digest and its form (ADR 0099), and its
    generation unless it had none (ADR 0097: then r gives it one)."""
    r.created_order, r.parent_generation = before.created_order, before.parent_generation
    r.input_digest_version, r.input_digest = before.input_digest_version, before.input_digest
    if before.generation:
        r.generation = before.generation


def _adoptions(p: str, ph: str) -> list[str]:
    """What a run made before generations keeps with it, given its generation
    (first parameter; the run, second; ADR 0097)."""
    return [
        f"UPDATE {p}timer SET generation = {ph} WHERE run = {ph} AND generation IS NULL",
        f"UPDATE {p}lease SET generation = {ph} WHERE run = {ph} AND generation IS NULL",
        f"UPDATE {p}run SET parent_generation = {ph} WHERE parent = {ph} AND parent_generation IS NULL",
    ]


def _set_timer(p: str, ph: str) -> str:
    return (f"INSERT INTO {p}timer (run, timer, act, at, generation) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}) "
            "ON CONFLICT (run, timer) DO UPDATE SET act = excluded.act, at = excluded.at, generation = excluded.generation")


def _set_lease(p: str, ph: str) -> str:
    """A lease of another generation is not replaced (ADR 0097)."""
    return (f"INSERT INTO {p}lease (run, act, attempt, owner, until, generation) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}) "
            "ON CONFLICT (run, act) DO UPDATE SET attempt = excluded.attempt, owner = excluded.owner, until = excluded.until "
            f"WHERE COALESCE({p}lease.generation, '') = COALESCE(excluded.generation, '')")


def _claim(p: str, ph: str) -> str:
    """One statement: of two processes claiming at once, one wins (ADR 0059).
    Only for the run of the lease's generation; a lease of another generation
    is an earlier run's (ADR 0097). The selected parameters are typed:
    PostgreSQL takes an untyped one there as text."""
    return (f"INSERT INTO {p}lease (run, act, attempt, owner, until, generation) "
            f"SELECT CAST({ph} AS TEXT), 0, CAST({ph} AS BIGINT), CAST({ph} AS TEXT), CAST({ph} AS BIGINT), CAST({ph} AS TEXT) WHERE EXISTS (SELECT 1 FROM {p}run WHERE id = {ph} AND generation = {ph}) "
            "ON CONFLICT (run, act) DO UPDATE SET attempt = excluded.attempt, owner = excluded.owner, until = excluded.until, generation = excluded.generation "
            f"WHERE {p}lease.owner = excluded.owner OR {p}lease.until < {ph} OR ({p}lease.owner = '' AND {p}lease.attempt = 0) OR COALESCE({p}lease.generation, '') <> excluded.generation")


def _claim_args(lease: LeaseRow, now: int) -> tuple[Any, ...]:
    return (lease.run, lease.attempt, lease.owner, lease.until, lease.generation, lease.run, lease.generation, now)


def _remove_drive(p: str, ph: str, lease: LeaseRow) -> tuple[str, tuple[Any, ...]]:
    return (f"DELETE FROM {p}lease WHERE run = {ph} AND act = 0 AND owner = {ph} AND COALESCE(generation, '') = {ph} AND attempt = {ph}",
            (lease.run, lease.owner, lease.generation, lease.attempt))


def _leave_drive(p: str, ph: str, lease: LeaseRow, now: int) -> tuple[str, tuple[Any, ...]]:
    """To be driven on: asked, or a run settled during the drive (ADR 0107)."""
    return (f"UPDATE {p}lease SET until = {ph}, owner = '', attempt = CASE WHEN attempt = {ph} THEN attempt ELSE 0 END "
            f"WHERE run = {ph} AND act = 0 AND owner = {ph} AND COALESCE(generation, '') = {ph}",
            (now - 1, lease.attempt, lease.run, lease.owner, lease.generation))


def _above(p: str, ph: str) -> str:
    """The CTE of a workflow, its parameter, and those above it."""
    return (f"above(id, depth) AS (SELECT CAST({ph} AS TEXT), 0 "
            f"UNION ALL SELECT r.parent, a.depth + 1 FROM {p}run r JOIN above a ON r.id = a.id WHERE r.parent IS NOT NULL)")


def _held(p: str, ph: str, c: Changes[Any], ended: tuple[str, tuple[Any, ...]] | None = None) -> tuple[str, tuple[Any, ...]]:
    """Whether c.read_by is held, and (c.read_nested) whether another drive
    lease is, on the run's parent or above it. ended: a statement to run with
    it. The transaction holds the lock of the run's row by then, and the
    statement sees what was committed before it began (PostgreSQL: READ
    COMMITTED). So if another process took the lease over, or has one of the
    others, and its replay found the run before that lock, it sees so; a
    replay that finds the run after waits for the lock, and reads how the run
    settled (ADR 0107)."""
    lease, ctes, args, others = c.read_by, [], (), "FALSE"
    assert lease is not None and c.row is not None
    if ended is not None:
        ctes, args = [f"ended AS ({ended[0]})"], ended[1]
    args2 = (lease.run, lease.owner, lease.generation)
    if c.read_nested:
        ctes, args, args2 = [*ctes, _above(p, ph)], (*args, c.row.parent), (*args2, lease.run)
        others = f"EXISTS (SELECT 1 FROM {p}lease WHERE act = 0 AND owner <> '' AND run <> {ph} AND run IN (SELECT id FROM above))"
    return (f"{'WITH RECURSIVE ' if ctes else ''}{', '.join(ctes)} "
            f"SELECT EXISTS (SELECT 1 FROM {p}lease WHERE run = {ph} AND act = 0 AND owner = {ph} AND COALESCE(generation, '') = {ph}), {others}",
            (*args, *args2))


def _note_held(p: str, ph: str, lease: LeaseRow, but: str, locked: bool, after: str = "") -> tuple[str, tuple[Any, ...]]:
    """Notes in the drive leases held on workflow lease.run and above it, but
    but's, that a run settled. locked: locks them first, from lease.run up, as
    each settlement in the tree does: none waits for another in a circle.
    after: the CTE put before that."""
    noted = f"UPDATE {p}lease SET attempt = {ph} WHERE act = 0 AND owner <> '' AND run IN"
    if not locked:
        return f"WITH RECURSIVE {_above(p, ph)} {noted} (SELECT id FROM above WHERE id <> {ph})", (lease.run, lease.attempt, but)
    held = (f"SELECT l.run FROM {'(SELECT COUNT(*) FROM put) first, ' if after else ''}{p}lease l JOIN above a ON l.run = a.id "
            f"WHERE l.act = 0 AND l.run <> {ph} AND l.owner <> '' ORDER BY a.depth FOR UPDATE OF l")
    return f"WITH RECURSIVE {after}{_above(p, ph)}, held AS MATERIALIZED ({held}) {noted} (SELECT run FROM held)", (lease.run, but, lease.attempt)


def _drive_on(p: str, ph: str, lease: LeaseRow, locked: bool) -> list[tuple[str, tuple[Any, ...]]]:
    """Leaves that workflow lease.run is to be driven on, in its drive lease
    and in those held above it (Changes.set_leases). locked: in one statement,
    lease.run's first, though there be none yet (_note_held)."""
    put = (f"INSERT INTO {p}lease (run, act, attempt, owner, until, generation) "
           f"SELECT CAST({ph} AS TEXT), 0, 0, '', CAST({ph} AS BIGINT), CAST({ph} AS TEXT) WHERE true "
           f"ON CONFLICT (run, act) DO UPDATE SET attempt = CASE WHEN {p}lease.owner = '' THEN 0 ELSE {ph} END, "
           f"until = CASE WHEN {p}lease.owner = '' AND {p}lease.until > excluded.until THEN excluded.until ELSE {p}lease.until END "
           f"WHERE COALESCE({p}lease.generation, '') = COALESCE(excluded.generation, '')")
    args = (lease.run, lease.until, lease.generation or None, lease.attempt)
    if not locked:
        return [_note_held(p, ph, lease, lease.run, False), (put, args)]
    q, noted_args = _note_held(p, ph, lease, lease.run, True, f"put AS ({put} RETURNING run), ")
    return [(q, args + noted_args)]


_TIMER_COLS = "run, timer, act, at, COALESCE(generation, '')"
_LEASE_COLS = "run, act, attempt, owner, until, COALESCE(generation, '')"


def _timer(r: Any) -> TimerRow:
    return TimerRow(r[0], int(r[1]), int(r[2]), int(r[3]), r[4])


def _lease(r: Any) -> LeaseRow:
    return LeaseRow(r[0], int(r[1]), int(r[2]), r[3], int(r[4]), r[5])


def _list_query(p: str, ph: str, workflow: str | None, status: str | None, since: int | None, until: int | None,
                after: RunRow | None, limit: int | None) -> tuple[str, tuple[Any, ...]]:
    """The query of list, and its parameters."""
    q = f"SELECT {_RUN_COLS} FROM {p}run WHERE parent IS NULL"
    args: list[Any] = []
    for cond, v in (("workflow = {}", workflow), ("status = {}", status), ("created_at >= {}", since), ("created_at < {}", until)):
        if v:
            q += " AND " + cond.format(ph)
            args.append(v)
    if after is not None:
        if after.created_order == 0:
            q += f" AND (created_order > 0 OR (created_order = 0 AND (created_at > {ph} OR (created_at = {ph} AND id > {ph}))))"
            args.extend((after.created_at, after.created_at, after.id))
        else:
            q += f" AND created_order > {ph}"
            args.append(after.created_order)
    q += " ORDER BY " + _RUN_ORDER
    if limit and limit > 0:
        q += f" LIMIT {ph}"
        args.append(limit)
    return q, tuple(args)


def _tree_runs(p: str, ph: str) -> str:
    """Store.tree's runs: the tree's rows."""
    return f"SELECT {_RUN_COLS} FROM {p}run WHERE id IN ({_tree(p, ph)}) ORDER BY {_RUN_ORDER}"


def _tree_events(p: str, ph: str) -> str:
    """Store.tree's events: the tree's, each run's in the order recorded."""
    return f"SELECT run, seq, body FROM {p}event WHERE run IN ({_tree(p, ph)}) ORDER BY run, seq"


def _tree_result(id: str, runs: list[Any], events: list[Any]) -> list[TreeRun] | None:
    """Store.tree's result from the rows read: the root first."""
    by_run: dict[str, list[dict[str, Any]]] = {}
    for run, _seq, body in events:
        by_run.setdefault(run, []).append(json.loads(body))
    out = [TreeRun(row, by_run.get(row.id, [])) for r in runs if (row := _row(r)) is not None]
    i = next((i for i, t in enumerate(out) if t.run.id == id), -1)
    if i < 0:
        return None
    return [out[i], *out[:i], *out[i + 1:]]


def _row(r: Any) -> RunRow | None:
    if r is None:
        return None
    return RunRow(r[0], r[1], r[2], bytes(r[3]), r[4], r[5], r[6], r[7], int(r[8]), int(r[9]), int(r[10]), r[11], r[12], r[13], int(r[14]),
                  r[15] or "", r[16] or "", int(r[17] or 0), r[18] or "")


def _check_parent(parent: RunRow | None, parent_id: str, child_id: str) -> None:
    reason: str | None = None
    if parent_id == child_id:
        reason = "a run cannot be its own parent"
    elif parent is None:
        reason = "it does not exist"
    elif parent.plan != "kairo.workflow" or not parent.workflow:
        reason = "it is not a workflow"
    elif parent.status in ("completed", "failed", "cancelled"):
        reason = "it has finished"
    if reason is not None:
        raise ParentUnavailableError(f"parent {parent_id}: {reason}")


def _check_parent_generation(gen: str | None, parent_id: str, want: str) -> None:
    """A child made for the parent run of generation want (ADR 0097); gen is
    the parent's as read (None: no such run)."""
    if gen != want:
        raise StaleRunError(f"{parent_id}: the work is for an earlier run of the same id")


def _check_tree_settled(db: Any, p: str, ph: str, id: str) -> None:
    q = f"""WITH RECURSIVE tree(id) AS (
        SELECT id FROM {p}run WHERE parent = {ph}
        UNION SELECT r.id FROM {p}run r JOIN tree t ON r.parent = t.id
    ) SELECT 1 FROM {p}run WHERE id IN (SELECT id FROM tree)
      AND status NOT IN ('completed','failed','cancelled') LIMIT 1"""
    if db.execute(q, (id,)).fetchone():
        raise ChildrenUnsettledError(f"workflow {id}: children changed while it settled")


class SQLiteStore:
    """SQLite (the standard library's sqlite3): a file, or ":memory:" (tests).

    One connection, used from the event loop's thread; a transaction runs
    without awaiting, so nothing else runs on the connection meanwhile.
    """

    def __init__(self, path: str, *, prefix: str = "kairo_", synchronous: str = "FULL", notify: bool = False) -> None:
        self.path = path
        self.p = _prefix(prefix)
        self.sync = synchronous
        self.db: sqlite3.Connection | None = None
        self._notifier = _SQLiteNotifier(path, self.p) if notify else None
        if notify:
            if path == ":memory:":
                raise ValueError("SQLite notifications require a file")
            self.listen = self._notifier.listen  # type: ignore[method-assign]

    async def init(self) -> None:
        self.db = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False)
        if self.path != ":memory:":
            self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute(f"PRAGMA synchronous={self.sync}")
        # Processes initializing one file at once take turns: the look at the
        # columns and the adding of them are one transaction holding the
        # write lock, so two do not both add a column (duplicate column name).
        self.db.execute("BEGIN IMMEDIATE")
        try:
            for q in _ddl(self.p, "BLOB", "INTEGER"):
                self.db.execute(q)
            cols = {t: [c[1] for c in self.db.execute(f"PRAGMA table_info({self.p}{t})").fetchall()] for t in ("run", "timer", "lease")}
            for t, col in _ADDED:
                if col not in cols[t]:
                    self.db.execute(f"ALTER TABLE {self.p}{t} ADD COLUMN {col} TEXT")
            if "created_order" not in cols["run"]:
                self.db.execute(f"ALTER TABLE {self.p}run ADD COLUMN created_order INTEGER NOT NULL DEFAULT 0")
            for t, col in _ADDED_GENERATIONS:
                if col not in cols[t]:
                    self.db.execute(f"ALTER TABLE {self.p}{t} ADD COLUMN {col} TEXT")
            for t, col, typ in _ADDED_DIGEST:
                if col not in cols[t]:
                    self.db.execute(f"ALTER TABLE {self.p}{t} ADD COLUMN {col} {typ}")
            self.db.execute(f"INSERT INTO {self.p}counter (name, value) VALUES ('run_order', 0) ON CONFLICT (name) DO NOTHING")
            for q in _ddl_removal(self.p):
                self.db.execute(q)
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    async def remove_finished(self, cutoff: int, limit: int) -> int:
        db, p = self.db, self.p
        assert db is not None
        n = 0
        for (id,) in db.execute(_roots(p, "?"), (cutoff, limit)).fetchall():
            db.execute("BEGIN IMMEDIATE")
            try:
                # Still a finished root (not resubmitted, not removed by another process)?
                if db.execute(_is_root(p, "?"), (id, cutoff)).fetchone():
                    for q in _removals(p, "?"):
                        db.execute(q, (id,))
                    n += 1
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return n

    async def with_run(self, id: str, fn: Callable[[RunRow | None], Changes[T]]) -> T:
        db, p = self.db, self.p
        assert db is not None
        db.execute("BEGIN IMMEDIATE")
        try:
            before = _row(db.execute(f"SELECT {_RUN_COLS} FROM {p}run WHERE id = ?", (id,)).fetchone())
            c = fn(before)
            if c.guard_parent is not None:
                parent = _row(db.execute(f"SELECT {_RUN_COLS} FROM {p}run WHERE id = ?", (c.guard_parent,)).fetchone())
                _check_parent(parent, c.guard_parent, id)
                if before is None and c.row is not None and parent is not None:
                    c.row.parent_generation = parent.generation
            if c.guard_parent_generation and c.row is not None:
                # The parent is not removed while the child is made: the
                # transaction holds the write lock.
                got = db.execute(f"SELECT generation FROM {p}run WHERE id = ?", (c.row.parent,)).fetchone()
                _check_parent_generation(got[0] if got is not None else None, c.row.parent or "", c.guard_parent_generation)
                if before is None:
                    c.row.parent_generation = got[0]
            if c.guard_tree_settled:
                _check_tree_settled(db, p, "?", id)
            seq = before.seq if before else 0
            for ev in c.events:
                db.execute(f"INSERT INTO {p}event (run, seq, body) VALUES (?, ?, ?)", (id, seq, json.dumps(ev)))
                seq += 1
            if c.row is not None:
                r = c.row
                if before is not None:
                    _kept(r, before)
                elif r.parent is not None or r.workflow is not None:
                    cur = db.execute(
                        f"UPDATE {p}counter SET value = value + 1 WHERE name = 'run_order' AND value < ? RETURNING value",
                        (_MAX_CREATION_ORDER,),
                    )
                    value = cur.fetchone()
                    if value is None:
                        raise RuntimeError("kairo: creation order exhausted")
                    r.created_order = int(value[0])
                db.execute(_put(p, "?"), _put_args(r, seq))
                if c.adopt_generation and r.generation:
                    for q in _adoptions(p, "?"):
                        db.execute(q, (r.generation, id))
            if c.clear:
                db.execute(f"DELETE FROM {p}timer WHERE run = ?", (id,))
                db.execute(f"DELETE FROM {p}lease WHERE run = ?", (id,))
            others = False
            if c.read_by is not None:
                c.read, others = map(bool, db.execute(*_held(p, "?", c)).fetchone())
            for t in c.delete_timers:
                db.execute(f"DELETE FROM {p}timer WHERE run = ? AND timer = ? AND COALESCE(generation, '') = ?", (id, t, c.generation))
            for t in c.set_timers:
                db.execute(_set_timer(p, "?"), (t.run, t.timer, t.act, t.at, t.generation or None))
            for a in c.end_leases:
                db.execute(f"DELETE FROM {p}lease WHERE run = ? AND act = ? AND COALESCE(generation, '') = ?", (id, a, c.generation))
            for lease in c.set_leases:
                if lease.act == 0 and lease.run != id:
                    if not c.read:
                        for q, args in _drive_on(p, "?", lease, False):
                            db.execute(q, args)
                    elif others and c.read_by is not None:
                        db.execute(*_note_held(p, "?", lease, c.read_by.run, False))
                    continue
                db.execute(_set_lease(p, "?"), (lease.run, lease.act, lease.attempt, lease.owner, lease.until, lease.generation or None))
            if c.shared_rates:
                now = self._store_now()
                for rate in sorted(c.shared_rates, key=lambda x: x.destination):
                    self._settle_rate(rate, now)
            db.execute("COMMIT")
            if c.notify and self._notifier is not None:
                await self._notifier.publish(id)
            return c.result
        except BaseException:
            db.execute("ROLLBACK")
            raise

    def _store_now(self) -> int:
        assert self.db is not None
        return int(self.db.execute("SELECT CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)").fetchone()[0])

    def _read_rate(self, destination: str) -> _RateRow:
        assert self.db is not None
        v = self.db.execute(
            f"SELECT destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at FROM {self.p}rate WHERE destination = ?",
            (destination,),
        ).fetchone()
        return _RateRow(destination) if v is None else _RateRow(v[0], int(v[1]), int(v[2]), int(v[3]), float(v[4]), int(v[5]), int(v[6]), int(v[7]))

    def _write_rate(self, r: _RateRow, now: int) -> None:
        assert self.db is not None
        r.expires_at = _rate_expiry(r, now)
        if r.expires_at <= now:
            self.db.execute(f"DELETE FROM {self.p}rate WHERE destination = ?", (r.destination,))
            return
        self.db.execute(
            f"""INSERT INTO {self.p}rate (destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (destination) DO UPDATE SET rpm=excluded.rpm, wpm=excluded.wpm,
            next_at=excluded.next_at, weight=excluded.weight, weight_at=excluded.weight_at, pause_until=excluded.pause_until, expires_at=excluded.expires_at""",
            (r.destination, r.rpm, r.wpm, r.next_at, r.weight, r.weight_at, r.pause_until, r.expires_at),
        )

    def _settle_rate(self, v: SharedRateSettlement, now: int) -> None:
        _validate_shared_rate(v)
        r = _configure_rate(self._read_rate(v.destination), now, v)
        if v.weight > 0 and r.wpm > 0:
            r.weight -= v.weight
        if v.retry_after_ms > 0:
            r.pause_until = max(r.pause_until, now + v.retry_after_ms)
        self._write_rate(r, now)

    async def admit_destination(self, request: SharedRateRequest) -> int:
        _validate_shared_rate(request)
        assert self.db is not None
        self.db.execute("BEGIN IMMEDIATE")
        try:
            now = self._store_now()
            r = _configure_rate(self._read_rate(request.destination), now, request)
            at = max(r.next_at, r.pause_until)
            if r.wpm > 0 and r.weight < 0:
                at = max(at, now + math.ceil(-r.weight * 60_000 / r.wpm))
            wait = max(0, at - now)
            if wait == 0 and r.rpm > 0:
                r.next_at = now + math.ceil(60_000 / r.rpm)
            self._write_rate(r, now)
            self.db.execute("COMMIT")
            return wait
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    async def prune_destination_rates(self, limit: int) -> int:
        if limit <= 0:
            return 0
        assert self.db is not None
        before = self.db.total_changes
        self.db.execute(
            f"""DELETE FROM {self.p}rate WHERE destination IN (SELECT destination FROM {self.p}rate
            WHERE expires_at <= CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) ORDER BY expires_at LIMIT ?)""",
            (limit,),
        )
        return self.db.total_changes - before

    async def get(self, id: str) -> RunRow | None:
        assert self.db is not None
        return _row(self.db.execute(f"SELECT {_RUN_COLS} FROM {self.p}run WHERE id = ?", (id,)).fetchone())

    async def children(self, parent: str) -> list[RunRow]:
        assert self.db is not None
        rows = self.db.execute(f"SELECT {_RUN_COLS} FROM {self.p}run WHERE parent = ? ORDER BY {_RUN_ORDER}", (parent,)).fetchall()
        return [row for r in rows if (row := _row(r)) is not None]

    async def tree(self, id: str) -> list[TreeRun] | None:
        db, p = self.db, self.p
        assert db is not None
        # Without awaiting from BEGIN to COMMIT, and one snapshot of the file
        # (deferred: it takes no write lock) for both reads: a run and its
        # events agree.
        db.execute("BEGIN")
        try:
            runs = db.execute(_tree_runs(p, "?"), (id,)).fetchall()
            events = db.execute(_tree_events(p, "?"), (id,)).fetchall()
        finally:
            db.execute("COMMIT")
        return _tree_result(id, runs, events)

    async def due_timers(self, now: int, limit: int) -> list[TimerRow]:
        assert self.db is not None
        rows = self.db.execute(f"SELECT {_TIMER_COLS} FROM {self.p}timer WHERE at <= ? ORDER BY at LIMIT ?", (now, limit)).fetchall()
        return [_timer(r) for r in rows]

    async def expired_leases(self, now: int, limit: int) -> list[LeaseRow]:
        assert self.db is not None
        rows = self.db.execute(
            f"SELECT {_LEASE_COLS} FROM {self.p}lease WHERE until < ? ORDER BY until LIMIT ?", (now, limit)
        ).fetchall()
        return [_lease(r) for r in rows]

    async def recoverable(self, run: str, now: int) -> tuple[list[LeaseRow], list[TimerRow]]:
        assert self.db is not None
        leases = self.db.execute(
            f"SELECT {_LEASE_COLS} FROM {self.p}lease WHERE run = ? AND act <> 0 AND until < ? ORDER BY until",
            (run, now),
        ).fetchall()
        timers = self.db.execute(
            f"SELECT {_TIMER_COLS} FROM {self.p}timer WHERE run = ? AND at <= ? ORDER BY at", (run, now)
        ).fetchall()
        return [_lease(r) for r in leases], [_timer(r) for r in timers]

    async def renew_leases(self, owner: str, until: int, drives: list[str]) -> None:
        assert self.db is not None
        self.db.execute(f"UPDATE {self.p}lease SET until = ? WHERE owner = ? AND (act <> 0 OR run IN (SELECT value FROM json_each(?)))",
                        (until, owner, json.dumps(drives)))

    async def expire_leases(self, owner: str, now: int) -> None:
        assert self.db is not None
        self.db.execute(f"UPDATE {self.p}lease SET until = ? WHERE owner = ?", (now - 1, owner))

    def liveness(self) -> SQLiteLiveness | None:
        """What tells owners' liveness (ADR 0086): a lock file of each owner's."""
        return None if self.path == ":memory:" else SQLiteLiveness(self.path)

    async def lease_owners(self, now: int) -> list[str]:
        """Owners of leases not expired at now (ADR 0086)."""
        assert self.db is not None
        return [r[0] for r in self.db.execute(f"SELECT DISTINCT owner FROM {self.p}lease WHERE until >= ? AND owner <> ''", (now,))]

    async def next_wake(self) -> int | None:
        assert self.db is not None
        t = self.db.execute(f"SELECT MIN(at) FROM {self.p}timer").fetchone()[0]
        l = self.db.execute(f"SELECT MIN(until) FROM {self.p}lease").fetchone()[0]
        return _earliest(t, l)

    async def hand_over(self, lease: LeaseRow) -> None:
        assert self.db is not None
        self.db.execute(
            f"UPDATE {self.p}lease SET owner = ?, until = ? WHERE run = ? AND act = ? AND attempt = ? AND COALESCE(generation, '') = ?",
            (lease.owner, lease.until, lease.run, lease.act, lease.attempt, lease.generation),
        )

    async def claim_drive(self, lease: LeaseRow, now: int) -> bool:
        assert self.db is not None
        cur = self.db.execute(_claim(self.p, "?"), _claim_args(lease, now))
        return cur.rowcount > 0

    async def end_drive(self, lease: LeaseRow, now: int, resume: bool) -> None:
        assert self.db is not None
        if resume or self.db.execute(*_remove_drive(self.p, "?", lease)).rowcount == 0:
            self.db.execute(*_leave_drive(self.p, "?", lease, now))

    async def list(self, *, workflow: str | None = None, status: str | None = None, since: int | None = None,
                   until: int | None = None, after: str | None = None, limit: int | None = None) -> list[RunRow]:
        assert self.db is not None
        cursor = await self.get(after) if after else None
        if after and cursor is None:
            return []
        q, args = _list_query(self.p, "?", workflow, status, since, until, cursor, limit)
        return [_row(r) for r in self.db.execute(q, args).fetchall()]  # type: ignore[misc]

    async def close(self) -> None:
        if self.db is not None:
            self.db.close()


_NOTIFY_MAX = 64 << 10


class _SQLiteNotifier:
    def __init__(self, path: str, namespace: str) -> None:
        self.path = path
        self.namespace = namespace
        self.directory = ""
        self.socket = ""
        self.server: asyncio.Server | None = None

    async def listen(self, settled: Callable[[str], None]) -> Callable[[], Any]:
        path = os.path.realpath(self.path)
        key = hashlib.sha256((path + "\0" + self.namespace).encode()).hexdigest()[:16]
        self.directory = os.path.join(os.path.realpath(tempfile.gettempdir()), f".kairo-n-{key}")
        os.makedirs(self.directory, mode=0o700, exist_ok=True)
        self.socket = os.path.join(self.directory, secrets.token_hex(4) + ".sock")

        async def receive(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                data = await reader.read(_NOTIFY_MAX + 1)
                if 0 < len(data) <= _NOTIFY_MAX:
                    msg = json.loads(data)
                    if msg.get("v") == 1 and msg.get("namespace") == self.namespace and isinstance(msg.get("run_id"), str) and msg["run_id"]:
                        settled(msg["run_id"])
            except Exception:
                pass
            finally:
                writer.close()
                await writer.wait_closed()

        self.server = await asyncio.start_unix_server(receive, path=self.socket, limit=_NOTIFY_MAX + 1)

        async def stop() -> None:
            if self.server is not None:
                self.server.close()
                await self.server.wait_closed()
            try:
                os.unlink(self.socket)
            except FileNotFoundError:
                pass
            try:
                os.rmdir(self.directory)
            except OSError:
                pass

        return stop

    async def publish(self, run_id: str) -> None:
        if not self.directory:
            return
        data = json.dumps({"v": 1, "namespace": self.namespace, "run_id": run_id}, separators=(",", ":")).encode()
        if len(data) > _NOTIFY_MAX:
            return
        try:
            names = os.listdir(self.directory)
        except OSError:
            return

        async def send(path: str) -> None:
            if path == self.socket:
                return
            try:
                _, writer = await asyncio.wait_for(asyncio.open_unix_connection(path), 0.1)
                writer.write(data)
                await asyncio.wait_for(writer.drain(), 0.1)
                writer.close()
                await writer.wait_closed()
            except Exception:
                try:
                    os.unlink(path)
                except OSError:
                    pass

        await asyncio.gather(*(send(os.path.join(self.directory, name)) for name in names if name.endswith(".sock")))


class PostgresStore:
    """PostgreSQL through an async pool the application gives (psycopg's
    psycopg_pool.AsyncConnectionPool fits); no dependency here."""

    def __init__(self, pool: Any, *, prefix: str = "kairo_") -> None:
        self.pool = pool
        self.p = _prefix(prefix)

    async def _exec(self, q: str, params: tuple[Any, ...] = ()) -> list[Any]:
        async with self.pool.connection() as conn:
            cur = await conn.execute(q, params)
            return await cur.fetchall() if cur.description else []

    async def init(self) -> None:
        # Processes initializing one database at once take turns: two
        # sessions making the same table at once can both find it missing.
        # One session holds an advisory lock of the prefix's while it
        # initializes, and each statement is a transaction of its own
        # (autocommit), so no table lock is held from one statement to the
        # next (holding them, initialization deadlocks with a process already
        # running on the tables).
        p = self.p
        key = "hashtextextended('kairo.schema:' || %s::text, 0)"
        async with self.pool.connection() as conn:
            autocommit = conn.autocommit
            if not autocommit:
                await conn.set_autocommit(True)
            unlocked = False
            try:
                await conn.execute(f"SELECT pg_advisory_lock({key})", (p,))
                try:
                    for q in _ddl(p, "BYTEA", "BIGINT"):
                        await conn.execute(q)
                    for t, col in _ADDED:
                        await conn.execute(f"ALTER TABLE {p}{t} ADD COLUMN IF NOT EXISTS {col} TEXT")
                    await conn.execute(f"ALTER TABLE {p}run ADD COLUMN IF NOT EXISTS created_order BIGINT NOT NULL DEFAULT 0")
                    for t, col in _ADDED_GENERATIONS:
                        await conn.execute(f"ALTER TABLE {p}{t} ADD COLUMN IF NOT EXISTS {col} TEXT")
                    for t, col, typ in _ADDED_DIGEST:
                        await conn.execute(f"ALTER TABLE {p}{t} ADD COLUMN IF NOT EXISTS {col} {typ}")
                    await conn.execute(f"INSERT INTO {p}counter (name, value) VALUES ('run_order', 0) ON CONFLICT (name) DO NOTHING")
                    for q in _ddl_removal(p):
                        await conn.execute(q)
                finally:
                    try:
                        await conn.execute(f"SELECT pg_advisory_unlock({key})", (p,))
                        unlocked = True
                    except Exception:
                        pass
            finally:
                if not unlocked:
                    # A session that could not let go of the lock is not put
                    # back in the pool: closed, it lets go.
                    await conn.close()
                elif not autocommit:
                    await conn.set_autocommit(False)

    async def remove_finished(self, cutoff: int, limit: int) -> int:
        p = self.p
        n = 0
        for (id,) in await self._exec(_roots(p, "%s"), (cutoff, limit)):
            async with self.pool.connection() as conn:
                async with conn.transaction():
                    # Lock the root, then check it is still a finished root (not
                    # resubmitted, not removed by another process).
                    await conn.execute(f"SELECT 1 FROM {p}run WHERE id = %s FOR UPDATE", (id,))
                    cur = await conn.execute(_is_root(p, "%s"), (id, cutoff))
                    if await cur.fetchone():
                        for q in _removals(p, "%s::text"):
                            await conn.execute(q, (id,))
                        n += 1
        return n

    async def with_run(self, id: str, fn: Callable[[RunRow | None], Changes[T]]) -> T:
        ending: list[tuple[str, T]] = []
        try:
            return await self._with_run(id, fn, ending)
        except Exception:
            if not ending or not await self._committed(ending[0][0]):
                raise
            return ending[0][1]

    async def _committed(self, xid: str) -> bool:
        """Whether transaction xid, the answer to whose COMMIT was lost (a
        connection cut), was committed all the same. Taken for failed, a real
        step whose intent it recorded would never start (issue #277). False
        if the database does not tell in a few seconds."""
        try:
            async with asyncio.timeout(5):
                while True:
                    try:
                        status = (await self._exec("SELECT txid_status(%s::bigint)", (xid,)))[0][0]
                    except Exception:
                        status = None  # not to be reached
                    if status in ("committed", "aborted"):
                        return bool(status == "committed")
                    await asyncio.sleep(0.1)  # under way still
        except TimeoutError:
            return False

    async def _with_run(self, id: str, fn: Callable[[RunRow | None], Changes[T]], ending: list[tuple[str, T]]) -> T:
        """with_run, but for a lost answer to its COMMIT. ending is given the
        transaction's id and result as it is about to commit what it wrote."""
        p = self.p
        xid = ""
        async with self.pool.connection() as conn:
            async with conn.transaction():
                cur = await conn.execute(f"SELECT {_RUN_COLS} FROM {p}run WHERE id = %s FOR UPDATE", (id,))
                before = _row(await cur.fetchone())
                c = fn(before)
                if c.guard_parent is not None:
                    cur = await conn.execute(f"SELECT {_RUN_COLS} FROM {p}run WHERE id = %s FOR UPDATE", (c.guard_parent,))
                    parent = _row(await cur.fetchone())
                    _check_parent(parent, c.guard_parent, id)
                    if before is None and c.row is not None and parent is not None:
                        c.row.parent_generation = parent.generation
                if c.guard_parent_generation and c.row is not None:
                    # The parent is not removed while the child is made: its
                    # row's lock is shared.
                    cur = await conn.execute(f"SELECT generation FROM {p}run WHERE id = %s FOR SHARE", (c.row.parent,))
                    got = await cur.fetchone()
                    _check_parent_generation(got[0] if got is not None else None, c.row.parent or "", c.guard_parent_generation)
                    if before is None:
                        c.row.parent_generation = got[0]
                if c.guard_tree_settled:
                    q = f"""WITH RECURSIVE tree(id) AS (
                        SELECT id FROM {p}run WHERE parent = %s
                        UNION SELECT r.id FROM {p}run r JOIN tree t ON r.parent = t.id
                    ) SELECT 1 FROM {p}run WHERE id IN (SELECT id FROM tree)
                      AND status NOT IN ('completed','failed','cancelled') LIMIT 1"""
                    cur = await conn.execute(q, (id,))
                    if await cur.fetchone():
                        raise ChildrenUnsettledError(f"workflow {id}: children changed while it settled")
                seq = before.seq if before else 0
                for ev in c.events:
                    await conn.execute(f"INSERT INTO {p}event (run, seq, body) VALUES (%s, %s, %s)", (id, seq, json.dumps(ev)))
                    seq += 1
                if c.row is not None:
                    r = c.row
                    if before is not None:
                        _kept(r, before)
                    elif r.parent is not None or r.workflow is not None:
                        cur = await conn.execute(
                            f"UPDATE {p}counter SET value = value + 1 WHERE name = 'run_order' AND value < %s RETURNING value",
                            (_MAX_CREATION_ORDER,),
                        )
                        value = await cur.fetchone()
                        if value is None:
                            raise RuntimeError("kairo: creation order exhausted")
                        r.created_order = int(value[0])
                    cur = await conn.execute(_put(p, "%s") + " RETURNING txid_current()::text", _put_args(r, seq))
                    xid = (await cur.fetchone())[0]
                    if c.adopt_generation and r.generation:
                        for q in _adoptions(p, "%s"):
                            await conn.execute(q, (r.generation, id))
                if c.clear:
                    await conn.execute(f"DELETE FROM {p}timer WHERE run = %s", (id,))
                ended = (f"DELETE FROM {p}lease WHERE run = %s", (id,))
                others = False
                if c.read_by is not None:  # with the same statement: no round trip of its own
                    cur = await conn.execute(*_held(p, "%s", c, ended if c.clear else None))
                    c.read, others = await cur.fetchone()
                elif c.clear:
                    await conn.execute(*ended)
                for t in c.delete_timers:
                    await conn.execute(f"DELETE FROM {p}timer WHERE run = %s AND timer = %s AND COALESCE(generation, '') = %s", (id, t, c.generation))
                for t in c.set_timers:
                    await conn.execute(_set_timer(p, "%s"), (t.run, t.timer, t.act, t.at, t.generation or None))
                for a in c.end_leases:
                    await conn.execute(f"DELETE FROM {p}lease WHERE run = %s AND act = %s AND COALESCE(generation, '') = %s", (id, a, c.generation))
                for lease in c.set_leases:
                    if lease.act == 0 and lease.run != id:
                        if not c.read:
                            for q, args in _drive_on(p, "%s", lease, True):
                                await conn.execute(q, args)
                        elif others and c.read_by is not None:
                            await conn.execute(*_note_held(p, "%s", lease, c.read_by.run, True))
                        continue
                    await conn.execute(_set_lease(p, "%s"), (lease.run, lease.act, lease.attempt, lease.owner, lease.until, lease.generation or None))
                if c.shared_rates:
                    now = await self._store_now(conn)
                    for rate in sorted(c.shared_rates, key=lambda x: x.destination):
                        await self._settle_rate(conn, rate, now)
                if c.notify:
                    await conn.execute("SELECT pg_notify(%s, %s)", (f"{p}settled", id))
                if xid:
                    ending.append((xid, c.result))
        return c.result

    async def _store_now(self, conn: Any) -> int:
        cur = await conn.execute("SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)")
        return int((await cur.fetchone())[0])

    async def _read_rate(self, conn: Any, destination: str) -> _RateRow:
        await conn.execute(
            f"INSERT INTO {self.p}rate (destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at) "
            "VALUES (%s,0,0,0,0,0,0,0) ON CONFLICT (destination) DO NOTHING", (destination,)
        )
        cur = await conn.execute(
            f"SELECT destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at FROM {self.p}rate WHERE destination = %s FOR UPDATE",
            (destination,),
        )
        v = await cur.fetchone()
        return _RateRow(v[0], int(v[1]), int(v[2]), int(v[3]), float(v[4]), int(v[5]), int(v[6]), int(v[7]))

    async def _write_rate(self, conn: Any, r: _RateRow, now: int) -> None:
        r.expires_at = _rate_expiry(r, now)
        if r.expires_at <= now:
            await conn.execute(f"DELETE FROM {self.p}rate WHERE destination = %s", (r.destination,))
            return
        await conn.execute(
            f"""INSERT INTO {self.p}rate (destination, rpm, wpm, next_at, weight, weight_at, pause_until, expires_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (destination) DO UPDATE SET rpm=excluded.rpm, wpm=excluded.wpm,
            next_at=excluded.next_at, weight=excluded.weight, weight_at=excluded.weight_at, pause_until=excluded.pause_until, expires_at=excluded.expires_at""",
            (r.destination, r.rpm, r.wpm, r.next_at, r.weight, r.weight_at, r.pause_until, r.expires_at),
        )

    async def _settle_rate(self, conn: Any, v: SharedRateSettlement, now: int) -> None:
        _validate_shared_rate(v)
        r = _configure_rate(await self._read_rate(conn, v.destination), now, v)
        if v.weight > 0 and r.wpm > 0:
            r.weight -= v.weight
        if v.retry_after_ms > 0:
            r.pause_until = max(r.pause_until, now + v.retry_after_ms)
        await self._write_rate(conn, r, now)

    async def admit_destination(self, request: SharedRateRequest) -> int:
        _validate_shared_rate(request)
        async with self.pool.connection() as conn:
            async with conn.transaction():
                now = await self._store_now(conn)
                r = _configure_rate(await self._read_rate(conn, request.destination), now, request)
                at = max(r.next_at, r.pause_until)
                if r.wpm > 0 and r.weight < 0:
                    at = max(at, now + math.ceil(-r.weight * 60_000 / r.wpm))
                wait = max(0, at - now)
                if wait == 0 and r.rpm > 0:
                    r.next_at = now + math.ceil(60_000 / r.rpm)
                await self._write_rate(conn, r, now)
                return wait

    async def prune_destination_rates(self, limit: int) -> int:
        if limit <= 0:
            return 0
        rows = await self._exec(
            f"""DELETE FROM {self.p}rate WHERE destination IN (SELECT destination FROM {self.p}rate
            WHERE expires_at <= CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) ORDER BY expires_at LIMIT %s) RETURNING destination""",
            (limit,),
        )
        return len(rows)

    async def get(self, id: str) -> RunRow | None:
        rows = await self._exec(f"SELECT {_RUN_COLS} FROM {self.p}run WHERE id = %s", (id,))
        return _row(rows[0]) if rows else None

    async def children(self, parent: str) -> list[RunRow]:
        rows = await self._exec(f"SELECT {_RUN_COLS} FROM {self.p}run WHERE parent = %s ORDER BY {_RUN_ORDER}", (parent,))
        return [row for r in rows if (row := _row(r)) is not None]

    async def tree(self, id: str) -> list[TreeRun] | None:
        p = self.p
        async with self.pool.connection() as conn:
            async with conn.transaction():
                # One snapshot for both reads, writing nothing: a run and its
                # events agree.
                await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                runs = await (await conn.execute(_tree_runs(p, "%s::text"), (id,))).fetchall()
                events = await (await conn.execute(_tree_events(p, "%s::text"), (id,))).fetchall()
        return _tree_result(id, runs, events)

    async def due_timers(self, now: int, limit: int) -> list[TimerRow]:
        rows = await self._exec(f"SELECT {_TIMER_COLS} FROM {self.p}timer WHERE at <= %s ORDER BY at LIMIT %s", (now, limit))
        return [_timer(r) for r in rows]

    async def expired_leases(self, now: int, limit: int) -> list[LeaseRow]:
        rows = await self._exec(f"SELECT {_LEASE_COLS} FROM {self.p}lease WHERE until < %s ORDER BY until LIMIT %s", (now, limit))
        return [_lease(r) for r in rows]

    async def recoverable(self, run: str, now: int) -> tuple[list[LeaseRow], list[TimerRow]]:
        leases = await self._exec(
            f"SELECT {_LEASE_COLS} FROM {self.p}lease WHERE run = %s AND act <> 0 AND until < %s ORDER BY until",
            (run, now),
        )
        timers = await self._exec(
            f"SELECT {_TIMER_COLS} FROM {self.p}timer WHERE run = %s AND at <= %s ORDER BY at", (run, now)
        )
        return [_lease(r) for r in leases], [_timer(r) for r in timers]

    async def renew_leases(self, owner: str, until: int, drives: list[str]) -> None:
        # It waits for no lease while it holds others (_drive_on): those
        # locked now are left out, and renewed after, each by itself.
        lease, ids = f"{self.p}lease", json.dumps(drives)
        held = "owner = %s AND (act <> 0 OR run IN (SELECT jsonb_array_elements_text(CAST(%s AS jsonb))))"
        locked = await self._exec(
            f"WITH free AS MATERIALIZED (SELECT run, act FROM {lease} WHERE {held} FOR UPDATE SKIP LOCKED), "
            f"renewed AS (UPDATE {lease} l SET until = %s FROM free WHERE l.run = free.run AND l.act = free.act) "
            f"SELECT run, act FROM {lease} WHERE {held} EXCEPT SELECT run, act FROM free", (owner, ids, until, owner, ids))
        for run, act in locked:
            await self._exec(f"UPDATE {lease} SET until = %s WHERE run = %s AND act = %s AND owner = %s", (until, run, act, owner))

    async def expire_leases(self, owner: str, now: int) -> None:
        await self._exec(f"UPDATE {self.p}lease SET until = %s WHERE owner = %s", (now - 1, owner))

    def liveness(self) -> PgLiveness:
        """What tells owners' liveness (ADR 0086): a session advisory lock of each owner's."""
        return PgLiveness(self.pool)

    async def lease_owners(self, now: int) -> list[str]:
        """Owners of leases not expired at now (ADR 0086)."""
        return [r[0] for r in await self._exec(f"SELECT DISTINCT owner FROM {self.p}lease WHERE until >= %s AND owner <> ''", (now,))]

    async def next_wake(self) -> int | None:
        t = await self._exec(f"SELECT MIN(at) FROM {self.p}timer")
        l = await self._exec(f"SELECT MIN(until) FROM {self.p}lease")
        return _earliest(t[0][0] if t else None, l[0][0] if l else None)

    async def hand_over(self, lease: LeaseRow) -> None:
        await self._exec(
            f"UPDATE {self.p}lease SET owner = %s, until = %s WHERE run = %s AND act = %s AND attempt = %s AND COALESCE(generation, '') = %s",
            (lease.owner, lease.until, lease.run, lease.act, lease.attempt, lease.generation),
        )

    async def claim_drive(self, lease: LeaseRow, now: int) -> bool:
        rows = await self._exec(_claim(self.p, "%s") + " RETURNING run", _claim_args(lease, now))
        return len(rows) > 0

    async def end_drive(self, lease: LeaseRow, now: int, resume: bool) -> None:
        if not resume:
            q, args = _remove_drive(self.p, "%s", lease)
            if await self._exec(q + " RETURNING run", args):
                return
        await self._exec(*_leave_drive(self.p, "%s", lease, now))

    async def list(self, *, workflow: str | None = None, status: str | None = None, since: int | None = None,
                   until: int | None = None, after: str | None = None, limit: int | None = None) -> list[RunRow]:
        cursor = await self.get(after) if after else None
        if after and cursor is None:
            return []
        q, args = _list_query(self.p, "%s", workflow, status, since, until, cursor, limit)
        return [_row(r) for r in await self._exec(q, args)]  # type: ignore[misc]

    async def listen(self, settled: Callable[[str], None]) -> Callable[[], Any]:
        """Keeps one connection to LISTEN for runs settled in any process; returns how to stop."""
        conn = await self.pool.getconn()
        await conn.set_autocommit(True)
        await conn.execute(f"LISTEN {self.p}settled")

        async def read() -> None:
            async for n in conn.notifies():
                if n.channel == f"{self.p}settled" and n.payload:
                    settled(n.payload)

        task = asyncio.ensure_future(read())

        async def stop() -> None:
            task.cancel()
            try:
                await conn.execute(f"UNLISTEN {self.p}settled")
            except Exception:
                pass
            await self.pool.putconn(conn)

        return stop

    async def close(self) -> None:
        pass
