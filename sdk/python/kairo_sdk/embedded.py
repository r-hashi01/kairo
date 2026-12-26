"""The embedded runtime (ADR 0051): kairo without a resident server.

The pure core (WASM) runs in this process; runs live in a database (Store).
Each event is one transaction: lock the run, apply the event, append it,
replace the state, arm or disarm timers. The commands are carried out after
the commit: a real step only once its intent was committed with it
(invariant 4).

A step dispatched here is leased to this process while it runs. A process
that stops leaves its leases to expire; whoever finds an expired lease
applies an unknown outcome to the step, as kairod does when a worker goes
away: an unprotected step runs again, a real one stops for review
(invariant 5). Expired leases and due timers are looked for when asked
(tick), and along the way of work at most once a lease period: no polling.

The same runtime as the TypeScript SDK's (sdk/ts/src/embedded.ts).
"""

from __future__ import annotations

import asyncio
import collections
import contextvars
import dataclasses
import json
import logging
import os
import re
import secrets
import threading
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from .client import KairoError
from .core import Core
from .identity import INPUT_DIGEST_VERSION, ReachMark, Request, RequestRefusedError, verify_request
from .observe import LOGGER, RUN_SETTLED, RUN_STARTED, RUN_STUCK, STEP_FINISHED, STEP_STARTED, Observation, Observer, observe, step_status
from .protocol import Result
from .store import (
    Changes,
    LeaseRow,
    ParentUnavailableError,
    RunRow,
    SharedRateRequest,
    SharedRateSettlement,
    StaleRunError,
    Store,
    TimerRow,
    is_workflow_retry,
    retrying_store,
)
from .worker import Task, TaskContext

#: Runs the action of a dispatched step here (it may block: it runs on a thread).
ActionHandler = Callable[[Task, TaskContext], Result]

#: Lets a dispatched step run (ADR 0059: limits): waits, on the event loop, and
#: returns what gives its slots back, or a Result if it stopped waiting.
Admit = Callable[[Task, TaskContext], Awaitable["Callable[[Result], None] | Result"]]

DONE = {"completed", "failed", "cancelled"}
SETTLED = DONE | {"blocked"}  # will not go on by itself
OUTCOMES = {"step_ok", "step_err", "step_wait"}
#: Events applied under the current plan whatever it is (ADR 0060): an
#: outcome that is in, cancel, resolve.
SAFE = {"cancel", "resolve", "step_ok", "step_wait"}

PLAN_WORKFLOW = "kairo.workflow"

#: EffectWeakenedError's message, without the run.
EFFECT_WEAKENED = "a real attempt is out and its action is no longer real"


class ParentGenerationNeeded(Exception):
    """The run is to be made under a parent made before generations, which is
    given one first (ADR 0097), then the start tried again. Nothing was
    written."""


class _ParentNotReached(Exception):
    pass


class EffectWeakenedError(KairoError):
    """A call's action is no longer real while a real attempt of it is out
    (ADR 0060). The call waits: restore the action, or settle the call with
    resolve, resolve_failed or cancel."""

    def __init__(self, message: str) -> None:
        super().__init__(409, message)


def _sdk_plan(name: str) -> bool:
    """The SDK's own plans (one node each), which go on under the current
    version (ADR 0060)."""
    return name == PLAN_WORKFLOW or name.startswith("kairo.call/") or name.startswith("kairo.wait/")


def _strictly_real(plan: dict[str, Any]) -> bool:
    """Every action of plan is real and not retried on an unknown outcome."""
    effects = plan.get("effects") or {}
    idempotent = plan.get("idempotent") or {}
    return bool(effects) and all(e == "real" and not idempotent.get(a) for a, e in effects.items())


#: Finished trees removed per tick at most (ADR 0054); the rest next time.
REMOVE_PER_TICK = 100


def keep_finished_ms(opt: float | None | str = "env", env: str | None = None) -> float | None:
    """keep_finished from the options ("env": not given), or KAIRO_KEEP_FINISHED,
    or 24 hours (ADR 0054). None: kept for ever."""
    if opt != "env":
        return opt  # type: ignore[return-value]
    env = os.environ.get("KAIRO_KEEP_FINISHED") if env is None else env
    if not env:
        return 24 * 3600 * 1000
    if env == "forever":
        return None
    m = re.fullmatch(r"(\d+(?:\.\d+)?)(ms|s|m|h|d)", env)
    if not m:
        raise ValueError(f"KAIRO_KEEP_FINISHED={env}: a duration such as 30m, 24h, 7d, or forever")
    return float(m.group(1)) * {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}[m.group(2)]


def _ms() -> int:
    return int(time.time() * 1000)


def info(row: RunRow) -> dict[str, Any]:
    """A run as the HTTP API reports it (engine.RunInfo)."""
    r: dict[str, Any] = {"run_id": row.id, "plan": row.plan, "tenant": "default", "status": row.status}
    if row.input is not None:
        r["input"] = json.loads(row.input)
    if row.output is not None:
        r["output"] = json.loads(row.output)
    if row.error:
        r["error"] = row.error
    # The run that made this one, a workflow run's workflow and meta, when it
    # started and last changed (unix ms; ADR 0059).
    if row.parent:
        r["parent"] = row.parent
    if row.workflow:
        r["workflow"] = row.workflow
    # A workflow run's version (ADR 0060).
    if row.plan == PLAN_WORKFLOW and isinstance(r.get("input"), dict) and isinstance(r["input"].get("version"), str) and r["input"]["version"]:
        r["version"] = r["input"]["version"]
    if row.meta is not None:
        r["meta"] = json.loads(row.meta)
    r["created_at"] = row.created_at
    r["updated_at"] = row.updated_at
    return r


def new_token() -> int:
    """A drive lease's token: a nonzero int32 (ADR 0059)."""
    while True:
        t = secrets.randbelow(1 << 32) - (1 << 31)
        if t != 0:
            return t


def new_generation() -> str:
    """A run's generation (ADR 0097): 128 random bits, in hex."""
    return secrets.token_hex(16)


#: As the generation work is for: work addressed to whichever run has the id
#: now (the application's signal, cancel, resolve), not work begun for a run
#: (ADR 0097).
ANY_RUN = "\x00any"


def or_any(gen: str) -> str:
    """gen, or ANY_RUN for a run read without one (made before generations:
    given one as the work applies)."""
    return gen or ANY_RUN


def externally_attached(input: Any) -> bool:
    """Whether a workflow run's input is that of a child started from outside
    (ADR 0065)."""
    return isinstance(input, dict) and input.get("external_parent") is True


def _reach_key(run_id: str, parent_gen: str) -> str:
    """Keys a replay's reach of child run run_id made under the parent run of
    generation parent_gen (ADR 0097): a replay of an earlier run of the
    parent's id does not reach the child made under the parent run now."""
    return run_id + "\0" + parent_gen


def _adopted(row: RunRow, gen: str) -> RunRow:
    """row given generation gen (ADR 0097): written as it is, with
    Changes.adopt_generation."""
    return dataclasses.replace(row, generation=gen)


class Embedded:
    def __init__(
        self,
        store: Store,
        *,
        wasm: Any = None,
        now: Callable[[], int] = _ms,
        lease_ms: int = 30_000,
        owner_check_ms: int | None = None,
        owner: str | None = None,
        keep_finished: float | None | str = "env",
        logger: logging.Logger | None = None,
        observe: Observer | None = None,
        manual_timers: bool = False,
    ) -> None:
        """owner_check_ms: how often a resident process checks whether the
        owners of other leases are gone (default: a sixth of lease_ms, at
        least 1 s), to take their work up before their leases expire (ADR
        0086), where the store can tell (SQLite files, PostgreSQL).

        keep_finished: how long a finished tree of runs is kept before tick
        removes it (ms; ADR 0054); None keeps it. Default: KAIRO_KEEP_FINISHED
        ("30m", "24h", "7d", "forever"), or 24 hours.

        logger takes what goes wrong in the runtime's background work (lease
        renewals, sweeps, timers, steps' outcomes; default
        logging.getLogger("kairo_sdk")). observe, if given, is given each
        Observation as it happens, on the event loop: it must not block.

        manual_timers: timers are kept in the store but not armed in this
        process: only tick fires them. For tests on a clock they move
        (kairo_sdk.testing.TestEnv), and for schedulers that own time."""
        self.logger = logger or LOGGER
        self.observer = observe
        self.core = Core(wasm)
        self.store = retrying_store(store)
        self.now = now
        self._manual_timers = manual_timers
        self.lease_ms = lease_ms
        self.owner_check_ms = owner_check_ms if owner_check_ms is not None else max(1000, lease_ms // 6)
        # This process's liveness mark (ADR 0086), if the store has one; and
        # what is told when it is lost (the process must stop).
        self._live: Any = None
        self.on_lost: Callable[[], None] | None = None
        self.keep_ms = keep_finished_ms(keep_finished)
        self.owner = owner or str(uuid.uuid4())
        self._named = owner is not None
        self.plans: dict[str, dict[str, Any]] = {}
        self.handler: ActionHandler | None = None
        # Waiting for a run to settle: told its row as it settles.
        self._waiters: dict[str, set[asyncio.Future[RunRow]]] = {}
        self._hooks: set[Callable[[dict[str, Any]], None]] = set()
        self._timers: dict[str, asyncio.TimerHandle] = {}
        self._running: dict[str, TaskContext] = {}
        self._reached: dict[str, int] = {}
        # The replays here yet to read how a child run settles, by the run
        # (_reach_key). In suspend mode only (ADR 0107).
        self._readers: dict[str, list[ReachMark]] = {}
        # Expired drive leases of child workflows the last tick left, as no
        # replay had reached them, by workflow id. The replay that reaches one
        # ends its lease: it reads what settled before (ADR 0107).
        self._unreached: dict[str, LeaseRow] = {}
        self._busy: set[asyncio.Future[Any]] = set()
        self._busy_of: dict[str, set[asyncio.Future[Any]]] = {}  # of which, by the run it is for
        # Transactions under way (_process_report), whoever asked for them.
        self._transactions: set[asyncio.Future[Any]] = set()
        self._renewal: asyncio.Task[None] | None = None
        self._last_sweep = 0
        self._unlisten: Callable[[], Awaitable[None]] | None = None
        self._closed = False
        # No real step starts here any more (stop): its intent is not recorded.
        self._stopping = False
        # Done once closed: the handlers that run are left behind (_handle).
        self._left: asyncio.Future[None] | None = None
        # Draining (Kairo.drain): no timer is armed here and no sweep runs;
        # the steps already dispatched run to their end.
        self._draining = False
        # Workflows driven by this process now: their drive leases are
        # renewed with its steps' (ADR 0059).
        self._drives: collections.Counter[str] = collections.Counter()
        # Set by Kairo (ADR 0059). lease_parents: a run that settles leases
        # its parent workflow to this process, to be driven on (suspend
        # mode). lost_drive takes up a drive lease whose owner stopped.
        # plan_for gives the definition of a plan not registered here (a
        # wait made elsewhere). admit lets a dispatched step run (limits).
        self.lease_parents = False
        self.lost_drive: Callable[[LeaseRow], Awaitable[None]] | None = None
        # Wakes the drive that can reach a child its parent's replay has not
        # reached (parent, root): the root's in wait mode, its parent's in
        # suspend mode (ADR 0062, decision 1).
        self.wake_tree: Callable[[str, str], None] | None = None
        self.plan_for: Callable[[str], dict[str, Any] | None] | None = None
        self.admit: Admit | None = None
        # admit_now lets a real step being dispatched pass its limits at
        # once, if it can: what gives its slots back, or None. Its intent is
        # recorded with its dispatch only then; one that is to wait records
        # it once it passes (ADR 0085). Without it, every real step's intent
        # goes with its dispatch.
        self.admit_now: Callable[[str, dict[str, Any]], Callable[[Result], None] | None] | None = None
        self._admitted_at_once: dict[str, Callable[[Result], None]] = {}

    async def open(self) -> Embedded:
        self._left = asyncio.get_running_loop().create_future()
        await self.store.init()
        # A process of the same name that stopped: its steps are not running.
        if self._named:
            await self.store.expire_leases(self.owner, self.now())
        # Its mark, held while it lives (ADR 0086).
        liveness = getattr(self.store, "liveness", None)
        live = liveness() if liveness is not None else None
        if live is not None:
            await live.hold(self.owner)
            self._live = live
        listen = getattr(self.store, "listen", None)
        if listen is not None:
            self._unlisten = await listen(self._settled_elsewhere)
        return self

    def register_actions(self, specs: list[dict[str, Any]], handler: ActionHandler) -> None:
        self.core.register(specs)
        self.handler = handler

    @property
    def supports_shared_rates(self) -> bool:
        return hasattr(self.store, "admit_destination")

    async def admit_destination(self, request: SharedRateRequest) -> int:
        method = getattr(self.store, "admit_destination", None)
        if method is None:
            raise ValueError("store does not support shared destination limits")
        return int(await method(request))

    def register_plan(self, definition: dict[str, Any]) -> dict[str, Any]:
        c = self.core.compile(definition)
        self.plans[c["name"]] = c
        return c

    def on_settled(self, hook: Callable[[dict[str, Any]], None]) -> Callable[[], None]:
        """Calls hook with each run that settles in this process; returns how to stop."""
        self._hooks.add(hook)
        return lambda: self._hooks.discard(hook)

    async def idle(self, run_id: str = "") -> None:
        """Returns once the work started here (steps, timers that fired) is
        done: that for run run_id, if given. A caller that stops waiting does
        not cancel it (asyncio.wait, not gather)."""
        while True:
            pending = {f for f in (self._busy_of.get(run_id, ()) if run_id else self._busy) if not f.done()}
            if not pending:
                return
            await asyncio.wait(pending)

    def drain(self) -> None:
        """Drains (Kairo.drain): arms no timer here and runs no sweep from now
        on, and drops the timers armed here: they stay in the database, for a
        tick (here or elsewhere) to fire."""
        self._draining = True
        for h in self._timers.values():
            h.cancel()
        self._timers.clear()

    async def wait_idle(self) -> None:
        """idle, and the transactions under way, with the steps they start."""
        while pending := {f for f in self._busy | self._transactions if not f.done()}:
            await asyncio.wait(pending)

    def _plan(self, name: str) -> dict[str, Any] | None:
        """Plan name, registered here, or made now from plan_for."""
        c = self.plans.get(name)
        if c is not None or self.plan_for is None:
            return c
        d = self.plan_for(name)
        return self.register_plan(d) if d is not None else None

    async def run(
        self,
        plan: str,
        input: Any,
        *,
        run_id: str,
        vars: dict[str, Any] | None = None,
        parent: str | None = None,
        guard_parent: bool = False,
        workflow: str | None = None,
        meta: dict[str, Any] | None = None,
        drive: int = 0,
        then: list[dict[str, Any]] | None = None,
        parent_gen: str = "",
        existing_gen: str = "",
        request: Request | None = None,
        check: bool = False,
        reach: ReachMark | None = None,
        submitted: bool = False,
        need_parent_gen: bool = False,
    ) -> dict[str, Any]:
        """Starts a run of plan, or finds it: a run id is an idempotency key.
        parent: the run that makes this one, which it is kept and removed with
        (ADR 0054). ADR 0059: workflow and meta, a workflow run's workflow and
        what the application gave it (set once); drive, its drive lease for
        this process (a token), set with its start; then, events applied in
        the start's transaction (a signal received before its wait).
        parent_gen, for a run a workflow's drive makes: the generation of the
        parent run it drives; the run is made only under that run (ADR 0097).
        existing_gen, for a drive of a run of the id: the run of this
        generation is found, and none is made; gone, or made again since:
        StaleRunError, checked in the transaction that would make it. The
        answer's "generation" is the run's ("" for one made before
        generations).

        ADR 0099: request is what the run is made for; a new run's row keeps
        its digest (every run of the SDK's plans is made with one). With
        check, a run of the id found is checked with it, in the transaction
        that finds it: one made for another request (or that cannot be
        checked) is refused (RequestMismatchError, RequestUnverifiableError),
        and nothing changes; one made before generations, joined, is given
        one there. reach, if given, is published once the transaction that
        checked the run, or made it, has committed (ADR 0062): not before,
        and not if it did not. submitted (a submission from outside a drive):
        a run found under another parent than parent is refused before
        anything of it is written, and one made before generations it joins
        is given one only if its parent can still have it. need_parent_gen:
        the parent has no generation yet; a run is not made under it here
        (ParentGenerationNeeded), but one there is checked."""
        p = self._plan(plan)
        if p is None:
            raise KairoError(404, f"no plan {plan}")
        at = self.now()
        ev: dict[str, Any] = {"kind": "start", "at": at, "data": input}
        if vars:
            ev["vars"] = vars
        begin = {
            "plan": p,
            "parent": parent,
            "guard_parent": guard_parent,
            "workflow": workflow,
            "meta": None if meta is None else json.dumps(meta),
            "drive": drive,
            "parent_gen": parent_gen,
            "existing_gen": existing_gen,
            "request": request,
            "check": check,
            "reach": reach,
            "submitted": submitted,
            "need_parent_gen": need_parent_gen,
        }
        events = [ev] + [dict(e, at=at) for e in then or ()]
        try:
            out = await self._process_report(run_id, ANY_RUN, events, begin=begin)
        except (StaleRunError, RequestRefusedError):
            raise  # not a race lost: a run found now would be another's, or is refused
        except Exception:
            # Two processes starting one id at once: the one that lost finds
            # it, in a transaction of its own, where it is checked with the
            # run it finds (ADR 0099), not taken as its own.
            try:
                found = await self.store.get(run_id)
            except Exception:
                found = None
            if found is None:
                raise
            out = await self._process_report(run_id, ANY_RUN, events, begin=begin)
        return {"run_id": run_id, "existing": out["existing"], "generation": out["generation"]}

    @property
    def lease(self) -> int:
        """The lease period (ms)."""
        return self.lease_ms

    async def claim_drive(self, run: str, token: int, generation: str) -> bool:
        """Claims workflow run's drive lease with token for this process (ADR
        0059): whether no other process holds it. Only for the run of
        generation (ADR 0097)."""
        now = self.now()
        return await self.store.claim_drive(LeaseRow(run, 0, token, self.owner, now + self.lease_ms, generation), now)

    async def end_drive(self, run: str, token: int, resume: bool, owner: str | None = None, generation: str = "") -> None:
        """Ends a drive lease of the run of generation (this process's, unless
        owner is given): removed, or (resume) left expired, for a tick to take
        up."""
        lease = LeaseRow(run, 0, token, self.owner if owner is None else owner, 0, generation)
        await self.store.end_drive(lease, self.now(), resume)

    async def retry_drive(self, run: str, token: int, generation: str) -> int:
        """Leaves a drive ownerless until its ordinary lease expiry (ADR 0063)."""
        at = self.now() + self.lease_ms
        await self.store.hand_over(LeaseRow(run, 0, token, "", at, generation))
        return at

    async def leave_drive(self, run: str, token: int, resume: bool, generation: str) -> None:
        """end_drive of this process's lease. One the store did not end would
        keep every process from driving the workflow on until it expires: it
        is ended later, until the process stops."""
        try:
            await self.end_drive(run, token, resume, generation=generation)
        except Exception as e:
            self.logger.warning("kairo: workflow %s: ending its drive lease: %s", run, e)
            self.later(self.lease_ms / 3, lambda: self._track(self.leave_drive(run, token, resume, generation)))

    def later(self, ms: float, do: Callable[[], Any]) -> None:
        """Does do ms from now, unless the process stops first."""
        asyncio.get_running_loop().call_later(max(ms, 10) / 1000, lambda: None if self._stopping else do())

    def driving(self, id: str, on: bool) -> None:
        """Counts a workflow driven here (its lease renewed) while it is, from
        before it is claimed."""
        self._drives[id] += 1 if on else -1
        if not self._drives[id]:
            del self._drives[id]
        self._renew()

    async def list(self, **f: Any) -> list[dict[str, Any]]:
        """Root runs in creation order (ADR 0059)."""
        return [info(r) for r in await self.store.list(**f)]

    async def recheck(self) -> None:
        """Fallback for absent or lost process notifications (ADR 0059, 0079)."""
        for id in list(self._waiters):
            try:
                row = await self.row(id)
            except KairoError:
                continue
            if row.status in SETTLED:
                for f in list(self._waiters.get(id, ())):
                    if not f.done():
                        f.set_result(row)

    async def get(self, run_id: str) -> dict[str, Any]:
        return info(await self.row(run_id))

    async def get_gen(self, run_id: str, gen: str) -> dict[str, Any]:
        """get of the run of run_id of generation gen, the one a request was
        checked with or made (ADR 0097, 0099): StaleRunError if the run there
        is another, or there is none."""
        row = await self.store.get(run_id)
        if row is None or row.generation != gen:
            raise StaleRunError(f"{run_id}: the run of this generation is no longer there")
        return info(row)

    async def row(self, run_id: str) -> RunRow:
        """Run run_id's row (with its generations, ADR 0097)."""
        row = await self.store.get(run_id)
        if row is None:
            raise KairoError(404, f"no run {run_id}")
        return row

    async def children(self, run_id: str) -> list[dict[str, Any]]:
        return [info(row) for row in await self.store.children(run_id)]

    async def tree(self, run_id: str) -> list[tuple[dict[str, Any], list[dict[str, Any]]]] | None:
        """Run run_id and every run under it, each with its recorded events,
        read in one transaction (ADR 0088); None if there is no such run.
        Reads only."""
        read = getattr(self.store, "tree", None)
        if read is None:
            raise NotImplementedError("this store cannot read runs' events")
        tree = await read(run_id)
        return None if tree is None else [(info(t.run), t.events) for t in tree]

    def reach(self, run_id: str, parent_gen: str, on: bool) -> None:
        """Marks (on) or unmarks the reach of child run run_id by a replay of
        the parent run of generation parent_gen (ADR 0062, 0097)."""
        key = _reach_key(run_id, parent_gen)
        n = self._reached.get(key, 0)
        if on:
            self._reached[key] = n + 1
        elif n <= 1:
            self._reached.pop(key, None)
        else:
            self._reached[key] = n - 1

    def reached_by(self, run_id: str, parent_gen: str) -> bool:
        """Whether a replay of the parent run of generation parent_gen reached
        child run run_id."""
        return _reach_key(run_id, parent_gen) in self._reached

    def reads(self, mark: ReachMark, settles: bool = False) -> None:
        """The replay of mark is yet to read how its run settles, if a step
        this process runs settles it; or (settles) if that replay does itself,
        a child workflow it drives (ADR 0107)."""
        if self.lease_parents and not mark.over:
            mark.settles = settles
            self._readers.setdefault(_reach_key(mark.run_id, mark.gen), []).append(mark)

    def reads_now(self, mark: ReachMark) -> None:
        """Ends reads: the replay reads the run next, or never will."""
        mark.over = True
        key = _reach_key(mark.run_id, mark.gen)
        marks = [m for m in self._readers.pop(key, ()) if m is not mark]
        if marks:
            self._readers[key] = marks

    def _reader_of(self, run_id: str, parent_gen: str, own: bool) -> ReachMark | None:
        """A replay sure to read that child run run_id, made under the parent
        run of generation parent_gen, settles now. own: by the outcome of a
        step this process runs, which the replay waits for (idle)."""
        return next((m for m in self._readers.get(_reach_key(run_id, parent_gen), ()) if own or m.settles), None)

    def take_unreached(self, run_id: str) -> LeaseRow | None:
        """The drive lease the last tick left of child workflow run_id, as no
        replay had reached it, once."""
        return self._unreached.pop(run_id, None)

    async def resume_reached(self, run_id: str, parent_gen: str = "", gen: str = "") -> None:
        """Processes this child's recovery work after its parent replay reaches
        it. parent_gen is the generation of the parent run whose replay
        reached it, and gen the child run's (ADR 0097): a run of the id made
        under another parent run is not resumed, and only what is of the
        child run checked is (one made again after the check is another,
        which this replay did not reach). gen "": read with the check."""
        if not gen or parent_gen:
            row = await self.store.get(run_id)
            if row is None:
                return
            if parent_gen and row.parent_generation != parent_gen:
                raise StaleRunError(f"{run_id} is not a child of this run of {row.parent}")
            if gen and row.generation != gen:
                raise StaleRunError(f"{run_id}: the work is for an earlier run of the same id")
            # Made before generations: given one first.
            gen = row.generation or await self.ensure_generation(run_id)
        leases, timers = await self.store.recoverable(run_id, self.now())
        leases = [x for x in leases if x.generation == gen]
        timers = [t for t in timers if t.generation == gen]
        for lease in leases:
            try:
                await self._recover(lease)
            except Exception as e:
                self._record_stuck(run_id, e)
                try:
                    await self.store.hand_over(LeaseRow(lease.run, lease.act, lease.attempt, "", self.now() + self.lease_ms, lease.generation))
                except Exception as put_off:
                    self.logger.warning("kairo: run %s: putting off a lease: %s", run_id, put_off)
                raise
        for timer in timers:
            try:
                await self._fire(timer)
            except Exception as e:
                self._record_stuck(run_id, e)
                await self._put_off(timer)
                raise

    async def _put_off(self, t: TimerRow) -> None:
        """Arms due timer t a lease period later: a run that cannot go on does
        not stay first of what each tick takes up. A timer of an earlier run
        of the id (ADR 0097) is removed instead."""
        later = dataclasses.replace(t, at=self.now() + self.lease_ms)

        def put_off(row: RunRow | None) -> Changes[None]:
            ch: Changes[None] = Changes(None, generation=t.generation)
            if row is None:
                return Changes(None)
            if row.generation != t.generation:
                ch.delete_timers.append(t.timer)
            else:
                ch.set_timers.append(later)
            return ch

        try:
            await self.store.with_run(t.run, put_off)
        except Exception as e:
            self.logger.warning("kairo: run %s: putting off a timer: %s", t.run, e)

    async def ensure_generation(self, run_id: str) -> str:
        """The generation of run run_id ("" if there is no such run), giving
        one first to a run made before generations (ADR 0097)."""

        def adopt(row: RunRow | None) -> Changes[str]:
            if row is None:
                return Changes("")
            if row.generation:
                return Changes(row.generation)
            g = new_generation()
            return Changes(g, row=_adopted(row, g), adopt_generation=True, generation=g)

        return await self.store.with_run(run_id, adopt)

    async def _adopt_runs(self, runs: list[str]) -> bool:
        """Gives runs made before generations theirs, with their leases and
        timers (ADR 0097): whether there were any (what was read of them is
        then read again: it now carries the generation)."""
        for id in dict.fromkeys(runs):
            await self.ensure_generation(id)
        return bool(runs)

    async def wait(self, run_id: str, until: frozenset[str] | set[str] = SETTLED, gen: str = "") -> dict[str, Any]:
        """Waits until the run has finished or stopped for review (in this
        process's view, and other processes' with a store that listens);
        with until DONE, only until it has finished. With gen, of the run of
        that generation (ADR 0097, 0099): another run of the id there (or
        none) is not it, and its outcome is not this run's: StaleRunError."""
        while True:
            fut: asyncio.Future[RunRow] = asyncio.get_running_loop().create_future()
            self._waiters.setdefault(run_id, set()).add(fut)
            try:
                # Registered first, then read: an end between the two still wakes us.
                now = await (self.get_gen(run_id, gen) if gen else self.get(run_id))
                if now["status"] in until:
                    return now
                row = await fut
                if gen and row.generation != gen:
                    # Another run of the id settled: the one waited for is gone.
                    raise StaleRunError(f"{run_id}: the run of this generation is no longer there")
                r = info(row)
                if r["status"] in until:
                    return r
                # Woken as it stopped for review: wait on, from a new read.
            finally:
                ws = self._waiters.get(run_id)
                if ws is not None:
                    ws.discard(fut)
                    if not ws:
                        del self._waiters[run_id]

    async def wait_done(self, run_id: str, gen: str = "") -> dict[str, Any]:
        """Waits until the run has finished: one stopped for review waits for
        its review (ADR 0058). gen: as wait's."""
        return await self.wait(run_id, DONE, gen)

    async def signal(self, run_id: str, name: str, payload: Any = None) -> None:
        await self.signal_applied(run_id, name, payload)

    async def signal_applied(self, run_id: str, name: str, payload: Any = None, meta: Any = None) -> bool:
        """Applies a signal and says whether its event was recorded (ADR 0064).
        meta, if any, is kept in the wait's outcome as "_kairo_signal" (ADR 0071)."""
        return await self._signal(run_id, ANY_RUN, name, payload, meta)

    async def signal_gen(self, run_id: str, gen: str, name: str, payload: Any = None) -> None:
        """Applies signal name to the run of run_id of generation gen (ADR 0097)."""
        await self._signal(run_id, gen, name, payload)

    async def _signal(self, run_id: str, gen: str, name: str, payload: Any, meta: Any = None) -> bool:
        ev: dict[str, Any] = {"kind": "signal", "at": self.now(), "name": name, "data": payload}
        if meta is not None:
            ev["meta"] = meta
        out = await self._process_report(run_id, gen, [ev])
        return bool(out["applied"])

    async def cancel(self, run_id: str) -> None:
        await self.cancel_gen(run_id, ANY_RUN)

    async def cancel_gen(self, run_id: str, gen: str) -> None:
        """Cancels the run of run_id of generation gen (ADR 0097; "": whichever
        run has the id)."""
        await self._process(run_id, or_any(gen), [{"kind": "cancel", "at": self.now(), "error": "cancelled"}])

    async def cancel_child(self, run_id: str, parent_gen: str) -> None:
        """Cancels run run_id if it is a child of the parent run of generation
        parent_gen (ADR 0097): one made for an earlier run of the parent's id
        is not this parent's. parent_gen "": any."""
        if not parent_gen:
            await self.cancel(run_id)
            return
        await self._process_report(run_id, ANY_RUN, [{"kind": "cancel", "at": self.now(), "error": "cancelled"}],
                                   when=lambda row: row is not None and row.parent_generation == parent_gen)

    async def resolve(self, run_id: str, output: Any, error: str | None = None) -> None:
        """Settles a step stopped for review (ADR 0058), or a real attempt out
        that cannot go on (its action is no longer real, ADR 0060): it took
        effect (with output), or it did not (error; the run fails)."""
        row = await self.store.get(run_id)
        if row is None:
            raise KairoError(404, f"no run {run_id}")
        ins = self.core.inspect(row.state)
        # Stopped for review; or a real attempt out that cannot go on because
        # its action is no longer real (ADR 0060): only then, not one out as
        # usual (unknown marks it so to the core).
        acts = ins.get("review") or []
        out = False
        if not acts and ins.get("intents"):
            plan = self._plan(row.plan)
            if plan is not None and row.hash != plan["hash"] and self._effect_weakened(plan, row):
                acts, out = ins["intents"], True
        if not acts:
            raise KairoError(409, f"run {run_id} has no step stopped for review")
        ev: dict[str, Any] = {"kind": "resolve", "at": self.now(), "act": acts[0]}
        if out:
            ev["unknown"] = True
        if error is not None:
            ev["error"] = error
        else:
            ev["data"] = output
        await self._process(run_id, or_any(row.generation), [ev])

    async def tick(self) -> None:
        """Takes up what no process is doing: steps whose lease expired and
        timers that are due. Runs whose plan is not registered here are left
        alone. One run that cannot go on does not stop the others (ADR 0060):
        it is logged and observed (RUN_STUCK), and put off a lease period, so
        that it does not stay first of what each tick takes up. Raises only
        when the store fails."""
        # Owners whose mark is gone first: their leases expire now (ADR 0086).
        try:
            await self.check_owners()
        except Exception as e:
            self.logger.warning("kairo: checking owners: %s", e)
        self._last_sweep = self.now()
        leases = await self.store.expired_leases(self.now(), 1000)
        # Read for runs made before generations: given theirs first, and read
        # again (ADR 0097).
        if await self._adopt_runs([x.run for x in leases if not x.generation]):
            leases = await self.store.expired_leases(self.now(), 1000)
        self._unreached.clear()
        for lease in leases:
            if self._closed:
                return
            aw = self._recover(lease) if lease.act else self._drive_lost(lease) if self.lost_drive is not None else None
            if aw is not None and await self._stuck(lease.run, aw):
                try:
                    await self.store.hand_over(LeaseRow(lease.run, lease.act, lease.attempt, "", self.now() + self.lease_ms, lease.generation))
                except Exception as e:
                    self.logger.warning("kairo: run %s: putting off a lease: %s", lease.run, e)
        timers = await self.store.due_timers(self.now(), 1000)
        if await self._adopt_runs([t.run for t in timers if not t.generation]):
            timers = await self.store.due_timers(self.now(), 1000)
        for t in timers:
            if self._closed:
                return
            if await self._stuck(t.run, self._fire(t)):
                await self._put_off(t)
        # Finished trees past the time they are kept (ADR 0054).
        if self.keep_ms is not None:
            await self.store.remove_finished(self.now() - self.keep_ms, REMOVE_PER_TICK)
        prune = getattr(self.store, "prune_destination_rates", None)
        if prune is not None:
            await prune(REMOVE_PER_TICK)

    def stop(self) -> None:
        """Begins to stop: no new step starts here, and timers are dropped
        (they stay in the database). A real step whose intent is recorded
        already still starts: recorded as one that may have run, it would
        wait for review though it never did (issue #277). The steps running
        here go on until close."""
        self._stopping = True
        for h in self._timers.values():
            h.cancel()
        self._timers.clear()

    async def close(self) -> None:
        """Stops, as a process that stops (stop). The handlers running here
        are told to stop and left behind, not waited for: one may never
        return (ADR 0059, 0073). Returns once what this runtime was writing
        is written; nothing of a handler left behind is written after."""
        self.stop()
        self._closed = True
        if self._left is not None and not self._left.done():
            self._left.set_result(None)
        for ctx in self._running.values():
            ctx.cancelled.set()
        self._running.clear()
        self._renew()
        await self.wait_idle()
        if self._unlisten is not None:
            await self._unlisten()
        if self._live is not None:
            await self._live.close()
        await self.store.close()

    async def check_owners(self) -> bool:
        """Takes up the leases of owners whose mark is provably gone, without
        waiting for them to expire (ADR 0086): whether there were any. A
        process that lost its own mark is told to stop (on_lost)."""
        live = self._live
        owners = getattr(self.store, "lease_owners", None)
        if live is None or self._closed or owners is None:
            return False
        if live.lost():
            if self.on_lost is not None:
                self.on_lost()
            return False
        took = False
        for o in await owners(self.now()):
            if o == self.owner or not await live.gone(o):
                continue
            await self.store.expire_leases(o, self.now())
            took = True
        if live.lost() and self.on_lost is not None:
            self.on_lost()
        return took

    # --- internals ---------------------------------------------------------

    def _track(self, aw: Awaitable[Any], of: str = "") -> None:
        fut = asyncio.ensure_future(aw)
        self._busy.add(fut)
        fut.add_done_callback(self._busy.discard)
        if of:
            self._busy_of.setdefault(of, set()).add(fut)

            def done(_: Any) -> None:
                self._busy_of[of].discard(fut)
                if not self._busy_of[of]:
                    del self._busy_of[of]

            fut.add_done_callback(done)

    def _background(self, aw: Awaitable[Any], msg: str, *args: Any, of: str = "") -> None:
        """Tracks background work aw (for run of), logging what goes wrong in
        it (but a run whose plan is another process's)."""

        async def run() -> None:
            try:
                await _skip_unknown_plan(aw)
            except _ParentNotReached:
                return
            except Exception as e:
                self.logger.warning(msg + ": %s", *args, e)

        self._track(run(), of)

    def _observe(self, o: Observation) -> None:
        observe(self.observer, self.logger, self.now, o)

    def _settled_elsewhere(self, run_id: str) -> None:
        if not self._waiters.get(run_id):
            return

        async def wake() -> None:
            row = await self.row(run_id)
            if row.status in SETTLED:
                for f in list(self._waiters.get(run_id, ())):
                    if not f.done():
                        f.set_result(row)

        self._track(wake())

    def _leasing(self) -> bool:
        return bool(self._running or self._drives) and not self._closed

    def _renew(self) -> None:
        """Renews this process's leases while it runs steps or drives
        workflows: one task for all of them."""
        if self._leasing():
            if self._renewal is None:

                async def loop() -> None:
                    while self._leasing():
                        await asyncio.sleep(max(self.lease_ms / 3, 10) / 1000)
                        if not self._leasing():
                            return
                        try:
                            await self.store.renew_leases(self.owner, self.now() + self.lease_ms, list(self._drives))
                        except Exception as e:
                            # Next time; past their expiry the leases are taken up.
                            self.logger.warning("kairo: renewing leases: %s", e)

                task = asyncio.ensure_future(loop())
                self._renewal = task

                def ended(_: Any) -> None:
                    if self._renewal is task:
                        self._renewal = None

                task.add_done_callback(ended)
            return
        if self._renewal is not None:
            self._renewal.cancel()
            self._track(self._renewal)  # what it was writing is written before close returns
            self._renewal = None

    async def _stuck(self, run_id: str, aw: Awaitable[Any]) -> bool:
        """Awaits aw; logs and observes the run if it could not go on now (but
        one whose plan is another process's, and work for an earlier run of
        the id, ADR 0097): whether it could not."""
        try:
            await _skip_unknown_plan(aw)
            return False
        except _ParentNotReached:
            return False
        except StaleRunError:
            return True
        except Exception as e:
            self._record_stuck(run_id, e)
            return True

    def _record_stuck(self, run_id: str, error: Exception) -> None:
        self.logger.warning("kairo: run %s cannot go on: %s", run_id, error)
        self._observe(Observation(RUN_STUCK, run_id=run_id, error=str(error)))

    def _adoptable(self, run_id: str, plan: dict[str, Any], row: RunRow, events: list[dict[str, Any]]) -> None:
        """Raises unless run row, which started under another version of plan,
        may go on under the current one (ADR 0060). Only the SDK's own plans
        (one node each) may; and not while a real attempt is out whose action
        the current plan does not treat as real (it would be retried on an
        unknown outcome, invariant 5), unless the events are safe under any
        settings (an outcome that is in, cancel, resolve)."""
        if not _sdk_plan(plan["name"]):
            raise KairoError(409, f"run {run_id}: plan {row.plan} changed since it started")
        if events and all(e["kind"] in SAFE for e in events):
            return
        if self._effect_weakened(plan, row):
            raise EffectWeakenedError(f"run {run_id}: {EFFECT_WEAKENED} ({row.plan})")

    def _effect_weakened(self, plan: dict[str, Any], row: RunRow) -> bool:
        """Run row, of an SDK plan, has a real attempt out whose action plan
        does not treat as real (ADR 0060)."""
        return _sdk_plan(plan["name"]) and not _strictly_real(plan) and bool(self.core.inspect(row.state).get("intent_durable"))

    async def _recover(self, lease: LeaseRow) -> bool:
        """The process that had lease's step stopped. A real step whose intent
        was recorded may have acted: its outcome is unknown. One without its
        intent was still waiting to pass its limits and never acted (ADR
        0085): the core's recovery dispatches it again, once no step of its
        run is still out elsewhere (it recovers the whole run). Any other step
        records no intent and may have acted: its attempt's outcome is unknown
        too. That waits for its backoff, and a second recovery of the same
        attempt finds it stale (issue #192)."""
        row = await self.store.get(lease.run)
        if row is not None:
            ins = self._inspect_run(row)
            dispatched = ins.get("dispatched") or []
            if lease.act in (ins.get("waiting") or []):
                leases, _ = await self.store.recoverable(lease.run, self.now())
                lost = {x.act for x in leases if x.act != 0}
                if not all(a in lost for a in dispatched):
                    return False  # another step of the run is still out: later
                # Steps of the run that may have acted (all but those waiting)
                # are settled as unknown first (their leases end with it); then
                # the rest go again.
                waiting = ins.get("waiting") or []
                for x in leases:
                    if x.act != 0 and x.act not in waiting:
                        await self._unknown_outcome(x)
                # Still never acted: another recovery (this process's replay, or
                # another process) may have dispatched it again meanwhile, its
                # intent recorded; that one is not recovered twice.
                def still(r: RunRow | None) -> bool:
                    if r is None:
                        return False
                    return lease.act in (self._inspect_run(r).get("waiting") or [])

                async def again() -> bool:
                    return bool((await self._process_report(lease.run, lease.generation, [{"kind": "recover", "at": self.now()}], when=still))["existing"])

                return await self._advance(lease.run, again)
        return await self._unknown_outcome(lease)

    def _inspect_run(self, row: RunRow) -> dict[str, Any]:
        """Inspects row with what its plan tells. A step without its intent
        never acted only if it was real when its attempt started: the plan
        here tells that only if it is the one the run goes on under (same
        hash). A plan changed since (an action declared real now, issue #192
        review) or not here tells nothing. Only the SDK's plans adopt a
        changed plan, and of those only a call's has steps, one: an event
        applied under the new plan either settles its attempt out or was its
        intent."""
        plan = self._plan(row.plan)
        if plan is not None and plan["hash"] == row.hash:
            return self.core.inspect_run(plan["plan"], row.state)
        return self.core.inspect(row.state)

    def _ended_leases(self, acts: list[int], applied: set[int], state: bytes) -> list[int]:
        """Of the steps acts whose outcomes came, those whose leases end. An
        outcome the core applied ends its attempt's lease; a stale one
        (ignored) ends it only if no attempt of its step is out in state. A
        step's lease is written with its dispatch, in the same transaction as
        the state, so one of a step with an attempt out is that attempt's."""
        out: list[int] | None = None
        ended = []
        for a in acts:
            if a not in applied and out is None:
                out = (self.core.inspect(state).get("dispatched") or []) if state else []
            if a in applied or a not in (out or []):
                ended.append(a)
        return ended

    async def _unknown_outcome(self, lease: LeaseRow) -> bool:
        return await self._advance(
            lease.run,
            lambda: self._process(lease.run, lease.generation, [
                {
                    "kind": "step_err",
                    "at": self.now(),
                    "act": lease.act,
                    "attempt": lease.attempt,
                    "unknown": True,
                    "retryable": True,
                    "error": "the process running the step stopped",
                    "error_type": "process_lost",
                }
            ]),
        )

    async def _fire(self, t: TimerRow) -> None:
        await self._advance(t.run, lambda: self._process(t.run, t.generation, [{"kind": "timer", "at": self.now(), "act": t.act, "timer": t.timer}]))

    async def _drive_lost(self, lease: LeaseRow) -> None:
        """A workflow's driver stopped (ADR 0059), or its drive ended with
        more to do (ADR 0107)."""

        def take() -> Awaitable[None]:
            assert self.lost_drive is not None
            self.take_unreached(lease.run)
            return self.lost_drive(lease)

        self._unreached[lease.run] = lease  # before what may reach it is driven
        await self._advance(lease.run, take, drive=True)

    async def _advance(self, run_id: str, apply: Callable[[], Awaitable[Any]], drive: bool = False) -> Any:
        """Applies recovery work of run_id; a child run's, once its parent's
        replay has reached it (ADR 0062). drive: it is for its drive lease. No
        replay reaches a child started from outside: that lease is
        lost_drive's to judge (ADR 0065)."""
        row = await self.store.get(run_id)
        if row is None or not row.parent:
            return await apply()
        parent = root = row.parent
        parent_gen = row.parent_generation  # of the parent run each one was made under
        while parent:
            p = await self.store.get(parent)
            # Gone, finished, or made again since (ADR 0097): the run each one
            # was made under is gone.
            if p is None or p.status in DONE or (parent_gen and p.generation and p.generation != parent_gen):
                await self.cancel_gen(run_id, row.generation)
                return False
            root, parent, parent_gen = parent, p.parent, p.parent_generation
        # Reached by a replay of the parent run it was made under, not of an
        # earlier run of the parent's id (ADR 0097).
        if not self.reached_by(run_id, row.parent_generation) and not (drive and externally_attached(json.loads(row.input or "null"))):
            if self.wake_tree is not None:
                self.wake_tree(row.parent, root)
            raise _ParentNotReached("the parent replay has not reached this child")
        return await apply()

    async def _process(self, run_id: str, gen: str, events: list[dict[str, Any]], begin: dict[str, Any] | None = None,
                       shared_rates: list[SharedRateSettlement] | None = None, own: bool = False) -> bool:
        out = await self._process_report(run_id, gen, events, begin, shared_rates, own=own)
        return bool(out["existing"])

    async def _process_report(
        self, run_id: str, gen: str, events: list[dict[str, Any]], begin: dict[str, Any] | None = None,
        shared_rates: list[SharedRateSettlement] | None = None,
        when: Callable[[RunRow | None], bool] | None = None, own: bool = False,
    ) -> dict[str, Any]:
        """_transact, not cut short once its transaction is decided: a caller
        cancelled then gets its CancelledError after the commit is carried
        out. Cut off in between, a real step would have its intent recorded
        and its handler never started (issue #277). close waits for it. A
        store that never waits (SQLite) is done with it at once (eager_start)."""
        decided = asyncio.Event()
        tx = asyncio.Task(self._transact(decided, run_id, gen, events, begin, shared_rates, when, own),
                          loop=asyncio.get_running_loop(), eager_start=True)
        if tx.done():
            return tx.result()
        self._transactions.add(tx)
        tx.add_done_callback(self._transactions.discard)
        cut: asyncio.CancelledError | None = None
        while not tx.done():
            try:
                await asyncio.wait({tx})
            except asyncio.CancelledError as e:
                cut = e
                if not decided.is_set():
                    tx.cancel()
        if cut is None:
            return tx.result()
        if not tx.cancelled() and tx.exception() is None and begin is not None and begin["drive"]:
            # Started, and its caller will not drive it: left to the next tick.
            self._background(self.end_drive(run_id, begin["drive"], True, generation=tx.result()["generation"]),
                             "kairo: run %s: ending its drive lease", run_id)
        raise cut

    async def _transact(
        self, decided: asyncio.Event, run_id: str, gen: str, events: list[dict[str, Any]], begin: dict[str, Any] | None,
        shared_rates: list[SharedRateSettlement] | None, when: Callable[[RunRow | None], bool] | None, own: bool,
    ) -> dict[str, Any]:
        """Applies events to run_id in one transaction, then carries out the
        commands. With begin, a new run of its plan (or the existing one: the
        answer says which, and "generation" is the run's).

        gen is the generation of the run the events are for (ADR 0097): they
        apply to that run only, checked in the same transaction; ANY_RUN for
        whichever run has the id; "" (work that carries none) for no run.
        Work for another run changes nothing of it: StaleRunError. decided is
        set as what the transaction writes is settled. own: the events are the
        outcome of a step this process ran, tracked as under way (idle) until
        this returns."""
        start = begin["plan"] if begin is not None else None
        # Steps admitted at once, in any try of the transaction below: given
        # back unless carried out.
        admitted: dict[str, Callable[[Result], None]] = {}
        # The replay the settlement is left to, and what says if it was.
        left_to: tuple[ReachMark, Changes[dict[str, Any]]] | None = None

        def change(row: RunRow | None) -> Changes[dict[str, Any]]:
            nonlocal left_to
            left_to = None  # of an earlier try
            decided.set()
            # A step's outcome ends its lease; a stale one only if no attempt of
            # its step is out now, as the lease then is a newer attempt's (issue
            # #192 review).
            end_leases = [e["act"] for e in events if e["kind"] in OUTCOMES and e.get("act") is not None]
            none: dict[str, Any] = {"existing": False, "applied": False, "started": False, "settled": False, "commands": [], "row": row,
                                    "stale": False, "generation": "", "reached": False}
            if start is not None and begin["existing_gen"] and (row is None or row.generation != begin["existing_gen"]):  # type: ignore[index]
                return Changes(dict(none, stale=True))  # the run driven is gone: no other is made for it
            if row is not None and start is not None:
                assert begin is not None
                found = row.generation
                adopt_ch: Changes[dict[str, Any]] | None = None
                if begin["check"]:
                    # The run found was made for this request, or nothing of
                    # it changes (ADR 0099).
                    verify_request(run_id, row, begin["request"])
                    if begin["submitted"] and begin["parent"] and row.parent != begin["parent"]:
                        # Under another parent: refused as the request is,
                        # before anything is written (ADR 0065, 0099).
                        raise ParentUnavailableError(f"parent {begin['parent']}: run {run_id} already belongs to parent {row.parent!r}")
                    if not found:
                        # Joined, a run made before generations is given its
                        # own in the same transaction (ADR 0097): what the
                        # request goes on with is this run, not one of the id
                        # made after (ADR 0099).
                        found = new_generation()
                        adopt_ch = Changes(dict(none), row=_adopted(row, found), adopt_generation=True, generation=found)
                        if begin["submitted"] and row.parent and row.status not in DONE:
                            # Only if its parent can still have it: the
                            # submission is refused otherwise (ADR 0065), and
                            # this is not written.
                            adopt_ch.guard_parent = row.parent
                result = dict(none, existing=True, generation=found, reached=True)
                if adopt_ch is not None:
                    adopt_ch.result = result
                    return adopt_ch
                return Changes(result)
            if row is None and start is not None and begin["request"] is None and _sdk_plan(start["name"]):  # type: ignore[index]
                # Every run of the SDK's plans is made with its request's
                # digest (ADR 0099).
                raise RuntimeError(f"kairo: run {run_id} made without its request")
            if row is None and start is not None and begin["need_parent_gen"]:  # type: ignore[index]
                raise ParentGenerationNeeded(run_id)
            # The run's generation; a run made before them is given one now.
            adopt = False
            run_gen = ""
            if row is not None:
                run_gen = row.generation
                if not run_gen:
                    run_gen, adopt = new_generation(), True
            elif start is not None:
                run_gen = new_generation()
            if row is None and start is None and gen == ANY_RUN:
                return Changes(none)  # no run of the id
            if gen != ANY_RUN and ((row is None and start is None) or (row is not None and gen != run_gen)):
                # For an earlier run of the id (or for none known): nothing of
                # this run changes. The leases of its own generation, if any
                # are left, are that earlier run's, and end. With no run of the
                # id, one without a generation is no run's, and ends too (a
                # run made since has its generation's).
                ch: Changes[dict[str, Any]] = Changes(dict(none, existing=row is not None, stale=True))
                if gen or row is None:
                    ch.generation, ch.end_leases = gen, end_leases
                if adopt:
                    ch.row, ch.adopt_generation = _adopted(row, run_gen), True  # type: ignore[arg-type]
                return ch
            # Applied only if the run is still as it was seen.
            if when is not None and not when(row):
                ch = Changes(dict(none, existing=row is not None))
                if adopt:
                    ch.row, ch.adopt_generation, ch.generation = _adopted(row, run_gen), True, run_gen  # type: ignore[arg-type]
                return ch
            plan = start if start is not None else self._plan(row.plan)  # type: ignore[union-attr]
            if plan is None:
                raise KairoError(404, f"run {run_id}: plan {row.plan} is not registered here")  # type: ignore[union-attr]
            # Goes on under the current plan, if it may (ADR 0060): nxt has its hash.
            if row is not None and row.hash != plan["hash"]:
                self._adoptable(run_id, plan, row, events)
            state = row.state if row is not None else b""
            recorded: list[dict[str, Any]] = []
            commands: list[dict[str, Any]] = []
            res: dict[str, Any] = {
                "status": row.status if row else "running",
                "output": json.loads(row.output) if row and row.output else None,
                "error": row.error if row else None,
            }

            applied_outcome: set[int] = set()

            def apply(ev: dict[str, Any]) -> None:
                nonlocal state, res
                s, r = self.core.apply(plan["plan"], run_id, state, ev)
                if r.get("ignored"):
                    return
                if ev["kind"] in OUTCOMES and ev.get("act") is not None:
                    applied_outcome.add(ev["act"])
                state = s
                recorded.append(ev)
                res = {"status": r["status"], "output": r.get("output"), "error": r.get("error")}
                for c in r["commands"]:
                    commands.append(c)
                    # A real step's intent, committed with what dispatched it if
                    # it passes its limits at once; else once it does (ADR 0085).
                    # None once the runtime stops: the step does not start here.
                    if c["kind"] == "dispatch" and c.get("effect") == "real" and not self._stopping:
                        k = f"{c['act']}\0{c.get('attempt', 0)}"
                        if self.admit_now is not None and k not in admitted:
                            finish = self.admit_now(run_id, c)
                            if finish is None:
                                continue
                            admitted[k] = finish
                        c["intent"] = True
                        apply({"kind": "intent", "at": ev["at"], "act": c["act"], "attempt": c.get("attempt", 0)})

            for ev in events:
                apply(ev)
            end_leases = self._ended_leases(end_leases, applied_outcome, state)
            if not recorded:
                ch = Changes(dict(none, commands=commands, generation=run_gen), end_leases=end_leases, generation=run_gen)
                if adopt:
                    ch.row, ch.adopt_generation = _adopted(row, run_gen), True  # type: ignore[arg-type]
                return ch
            at = self.now()
            nxt = RunRow(
                id=run_id,
                plan=plan["name"],
                hash=plan["hash"],
                state=state,
                input=row.input if row is not None else json.dumps(events[0].get("data")),
                status=res["status"],
                output=None if res["output"] is None else json.dumps(res["output"]),
                error=res["error"] or None,
                seq=0,
                created_order=row.created_order if row is not None else 0,
                created_at=row.created_at if row is not None else at,
                updated_at=at,
                parent=row.parent if row is not None else begin["parent"],  # type: ignore[index]
                workflow=row.workflow if row is not None else begin["workflow"],  # type: ignore[index]
                meta=row.meta if row is not None else begin["meta"],  # type: ignore[index]
                generation=run_gen,
                parent_generation=row.parent_generation if row is not None else begin["parent_gen"],  # type: ignore[index]
            )
            if row is None and begin is not None and begin["request"] is not None:
                # Written when it is made only (ADR 0099): with_run keeps them.
                nxt.input_digest_version, nxt.input_digest = INPUT_DIGEST_VERSION, begin["request"].digest
            settled = res["status"] in SETTLED and res["status"] != (row.status if row else None)
            ch = Changes(
                # Made: reached by the replay that made it.
                dict(none, applied=True, started=row is None, settled=settled, commands=commands, row=nxt, generation=run_gen,
                     reached=start is not None),
                events=recorded,
                row=nxt,
                guard_parent=begin["parent"] if row is None and begin is not None and begin["guard_parent"] else None,
                guard_parent_generation=begin["parent_gen"] if row is None and begin is not None else "",
                guard_tree_settled=bool(nxt.workflow and res["status"] in DONE),
                clear=res["status"] in DONE,
                adopt_generation=adopt,
                end_leases=end_leases,
                generation=run_gen,
                notify=settled,
                # A retry after an ambiguously successful COMMIT sees the outcome
                # ignored above, so its shared settlement is not applied twice.
                shared_rates=shared_rates or [],
            )
            for c in commands:
                if c["kind"] == "timer":
                    ch.set_timers.append(TimerRow(run_id, c["timer"], c.get("act", 0), c["at"], run_gen))
                elif c["kind"] == "cancel_timer":
                    ch.delete_timers.append(c["timer"])
                elif c["kind"] == "dispatch":
                    # Dispatched to this process: leased to it while it runs.
                    ch.set_leases.append(LeaseRow(run_id, c["act"], c.get("attempt", 0), self.owner, at + self.lease_ms, run_gen))
            done = res["status"] in DONE
            # Driven by this process from its start (ADR 0059).
            if row is None and begin is not None and begin["drive"] and not done:
                ch.set_leases.append(LeaseRow(run_id, 0, begin["drive"], self.owner, at + self.lease_ms, run_gen))
            # Its workflow is to be driven on: by this process, or, if it
            # stops first, by whichever takes the lease up (ADR 0059). Left out
            # only if a replay here is sure to read it, under a drive lease
            # that is still this process's (ADR 0107).
            if settled and nxt.parent and self.lease_parents:
                reader = self._reader_of(run_id, nxt.parent_generation, own)
                if reader is not None and reader.drive is not None:
                    ch.read_by = LeaseRow(reader.drive.run, 0, 0, self.owner, 0, reader.drive.generation)
                    # Two drives may replay a child workflow at once: its own,
                    # and its parent's.
                    ch.read_nested = reader.drive.child or reader.drive.run != nxt.parent
                    reader.unread, left_to = True, (reader, ch)
                ch.set_leases.append(LeaseRow(nxt.parent, 0, new_token(), "", at + self.lease_ms, nxt.parent_generation))
            return ch

        try:
            out = await self.store.with_run(run_id, change)
        except BaseException:
            for finish in admitted.values():
                finish(Result())
            raise
        read = left_to is not None and left_to[1].read
        if left_to is not None and not read:
            left_to[0].unread = False
        run_gen = out["generation"]
        carried = {f"{c['act']}\0{c.get('attempt', 0)}" for c in out["commands"] if c.get("intent")}
        for k, finish in admitted.items():
            if k in carried:
                self._admitted_at_once[f"{run_id}\0{run_gen}\0{k}"] = finish
            else:
                finish(Result())
        if out["stale"]:
            self.logger.warning("kairo: run %s: work for an earlier run of the id changed nothing (ADR 0097)", run_id)
            raise StaleRunError(f"{run_id}: the work is for an earlier run of the same id")
        mark: ReachMark | None = begin["reach"] if begin is not None else None
        if out["reached"] and mark is not None and not mark.on:
            # Committed: the reach is published, before what the run does
            # next (its step, carried out below) can settle it or be
            # recovered (ADR 0062, 0099).
            self.reach(run_id, mark.gen, True)
            mark.on = True
            if begin is not None and begin["workflow"] is None:
                self.reads(mark)
        report = {"existing": bool(out["existing"]), "applied": bool(out["applied"]), "generation": run_gen}
        if self._closed:
            for c in out["commands"]:
                self._carry_out(run_id, run_gen, c)
            return report
        row = out["row"]
        if out["started"] and row is not None:
            self._observe(Observation(RUN_STARTED, run_id=run_id, parent=row.parent or "", plan=row.plan, workflow=row.workflow or ""))
        for c in out["commands"]:
            self._carry_out(run_id, run_gen, c)
        # Settled by this transaction (not a run found settled already).
        if out["settled"] and row is not None:
            self._observe(
                Observation(
                    RUN_SETTLED,
                    run_id=run_id,
                    parent=row.parent or "",
                    plan=row.plan,
                    workflow=row.workflow or "",
                    status=row.status,
                    error=row.error or "",
                )
            )
            # _read: a replay here reads it, and its workflow is not to be
            # driven on for it (ADR 0107).
            r = dict(info(row), _read=read)
            for f in list(self._waiters.get(run_id, ())):
                if not f.done():
                    f.set_result(row)
            for h in list(self._hooks):
                h(r)
        # Along the way: what no process is doing (at most once a lease period).
        if self.now() - self._last_sweep >= self.lease_ms and not self._draining:
            self._background(self.tick(), "kairo: sweeping")
        return report

    def _carry_out(self, run_id: str, gen: str, c: dict[str, Any]) -> None:
        """Carries out command c of the run of run_id of generation gen. What
        this process keeps of it is keyed by both: a run of the id made again
        is another (ADR 0097)."""
        kind = c["kind"]
        if kind == "dispatch":
            if self._stopping and not c.get("intent"):
                return  # not started here: its lease expires, and it is taken up
            self._background(self._dispatch(run_id, gen, c), "kairo: run %s: applying a step's outcome", run_id, of=run_id)
        elif kind == "timer":
            if self._manual_timers or self._draining or self._stopping:
                return  # fired by tick only, or by another process
            key = f"{run_id}\0{gen}\0t{c['timer']}"
            old = self._timers.pop(key, None)
            if old is not None:
                old.cancel()
            t = TimerRow(run_id, c["timer"], c.get("act", 0), c["at"], gen)

            def due() -> None:
                self._timers.pop(key, None)
                if not self._closed:
                    self._background(self._fire(t), "kairo: run %s: firing a timer", run_id, of=run_id)

            delay = max(0, c["at"] - self.now()) / 1000
            self._timers[key] = asyncio.get_running_loop().call_later(delay, due)
        elif kind == "cancel_timer":
            h = self._timers.pop(f"{run_id}\0{gen}\0t{c['timer']}", None)
            if h is not None:
                h.cancel()
        elif kind == "abort":
            ctx = self._running.get(f"{run_id}\0{gen}\0{c.get('act', 0)}")
            if ctx is not None:
                ctx.cancelled.set()

    async def _dispatch(self, run_id: str, gen: str, c: dict[str, Any]) -> None:
        """Runs a dispatched step of the run of generation gen here (on a
        thread) and applies its outcome to that run only (ADR 0097)."""
        if self.handler is None:
            return
        key = f"{run_id}\0{gen}\0{c['act']}"
        ctx = TaskContext(lambda _d: None)
        if self._closed:
            ctx.cancelled.set()  # close told those running before
        self._running[key] = ctx
        self._renew()
        task = Task(
            run_id=run_id,
            step_id=c.get("step_id", ""),
            act=c["act"],
            attempt=c.get("attempt", 0),
            idempotency_key=c.get("idempotency_key", ""),
            action=c.get("action", ""),
            destination=c.get("destination", c.get("action", "")),
            input=c.get("input"),
            generation=gen,
        )
        step = {"run_id": run_id, "action": task.action, "step_id": task.step_id, "attempt": task.attempt}
        release: Callable[[], None] | None = None
        began = 0.0
        try:
            # Over a limit, the step waits here for a slot, leased (ADR 0059);
            # unless it passed at once, its intent recorded with its dispatch.
            at_once = self._admitted_at_once.pop(f"{run_id}\0{gen}\0{c['act']}\0{c.get('attempt', 0)}", None)
            while True:
                if at_once is not None:
                    got = at_once
                    break
                try:
                    got = await self.admit(task, ctx) if self.admit is not None else None
                    if callable(got) and c.get("effect") == "real" and self.admit_now is not None:
                        # A real step dispatched without its intent: recorded now
                        # that it passed, before it acts (ADR 0085, invariant 4).
                        try:
                            recorded = (await self._process_report(run_id, gen, [{"kind": "intent", "at": self.now(), "act": c["act"], "attempt": c.get("attempt", 0)}],
                                                                   when=lambda _row: not self._stopping))["applied"]
                        except StaleRunError:
                            recorded = False  # the step is an earlier run's (ADR 0097)
                        except BaseException:
                            got(Result())
                            raise
                        if not recorded:
                            # Cancelled meanwhile, taken up elsewhere, or the
                            # runtime stops: not this attempt's to run here.
                            got(Result())
                            self._running.pop(key, None)
                            self._renew()
                            return
                    break
                except Exception as e:
                    if not is_workflow_retry(e):
                        raise
                    self.logger.warning("kairo: run %s: admitting a step: %s", run_id, e)
                    await asyncio.sleep(0.1)
                    if self._closed:
                        got = Result(error="runtime closed", retryable=True, error_type="cancelled")
                        break
            if isinstance(got, Result):
                res = got
            else:
                release = got
                self._observe(Observation(STEP_STARTED, **step))
                began = time.monotonic()
                handled = await self._handle(task, ctx, c.get("effect") == "real")
                if handled is None:
                    began = 0.0  # left behind: its outcome is not known here
                res = handled or Result()
        except Exception as e:  # a handler bug is the step's definite failure
            res = Result(error=f"{type(e).__name__}: {e}", error_type=type(e).__name__)
        finally:
            if release is not None:
                release(res)
        if began:
            # It ran (not stopped waiting for a slot).
            self._observe(Observation(STEP_FINISHED, **step, status=step_status(res), error=res.error, duration=time.monotonic() - began))
        if self._closed and not began:
            self._running.pop(key, None)
            self._renew()
            return
        if res.pending is not None:
            # It runs elsewhere (ADR 0052): its lease goes there, until its
            # outcome comes (complete) or the lease expires. An outcome that
            # came first ended the lease; then nothing is handed over.
            until = self.now() + int(res.pending["lease_ms"])
            try:
                await self.store.hand_over(LeaseRow(run_id, c["act"], c.get("attempt", 0), res.pending["owner"], until, gen))
            except Exception as e:
                self.logger.warning("kairo: run %s: handing over a lease: %s", run_id, e)
            self._running.pop(key, None)
            self._renew()
            return
        event = _outcome(res, c["act"], c.get("attempt", 0), self.now())
        delay = 0.1
        while True:
            try:
                await self._process(run_id, gen, [event], shared_rates=[res.shared_rate] if res.shared_rate is not None else [], own=True)
                break
            except StaleRunError:
                break  # for an earlier run of the id: it changed nothing (ADR 0097)
            except Exception as e:
                if not is_workflow_retry(e):
                    self._running.pop(key, None)
                    self._renew()
                    raise
                if self._closed:
                    self.logger.warning("kairo: run %s: a step outcome is not recorded, the runtime closes: %s", run_id, e)
                    break
                self.logger.warning("kairo: run %s: retrying a step outcome: %s", run_id, e)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 5.0)
        self._running.pop(key, None)
        self._renew()

    async def _handle(self, task: Task, ctx: TaskContext, real: bool) -> Result | None:
        """Runs the handler on a thread: its result, or None if the runtime
        closes first, and leaves it behind. A real step's intent is recorded
        by now: one no thread of the pool has taken yet gets its own, so that
        it does start (issue #277)."""
        assert self._left is not None
        taken = threading.Lock()  # by the first thread that comes, for good
        in_time = False  # ended before close could tell it to stop: its outcome stands

        def once() -> Result | None:
            nonlocal in_time
            assert self.handler is not None
            if not taken.acquire(blocking=False):
                return None
            try:
                return self.handler(task, ctx)
            finally:
                in_time = not self._closed

        call = asyncio.get_running_loop().run_in_executor(None, contextvars.copy_context().run, once)
        await asyncio.wait({call, self._left}, return_when=asyncio.FIRST_COMPLETED)
        if in_time:
            return await call  # ended, or about to hand its result over
        if call.done():
            call.exception()  # retrieved; what it did when told to stop is not known here
            return None
        call.cancel()
        if real:
            threading.Thread(target=contextvars.copy_context().run, args=(once,), daemon=True).start()
        return None

    async def next_wake(self) -> int | None:
        """When something is next to do: the earliest timer or lease expiry (ADR 0053)."""
        return await self.store.next_wake()

    async def complete(self, run_id: str, act: int, attempt: int, res: Result, generation: str = "") -> None:
        """Applies the outcome of a step that ran elsewhere (ADR 0052), to the
        run of generation only (ADR 0097; "": to none): StaleRunError for
        another. A stale attempt's is ignored."""
        self._observe(Observation(STEP_FINISHED, run_id=run_id, attempt=attempt, status=step_status(res), error=res.error))
        await self._process(run_id, generation, [_outcome(res, act, attempt, self.now())])


def _outcome(res: Result, act: int, attempt: int, at: int) -> dict[str, Any]:
    """The event of a step's outcome."""
    if res.error or res.unknown:
        ev = {"kind": "step_err", "at": at, "act": act, "attempt": attempt, "error": res.error or "outcome unknown",
              "retryable": res.retryable, "unknown": res.unknown}
        if res.error_type:
            ev["error_type"] = res.error_type
        if res.retryable and not res.unknown and res.retry_after_ms > 0:
            ev["retry_after_ms"] = res.retry_after_ms
        return ev
    if res.wait is not None:
        return {"kind": "step_wait", "at": at, "act": act, "attempt": attempt, "deadline": int(res.wait["until"]), "data": res.wait.get("output")}
    return {"kind": "step_ok", "at": at, "act": act, "attempt": attempt, "data": res.output}


async def _skip_unknown_plan(aw: Awaitable[Any]) -> None:
    """A run whose plan this process does not have is another process's to take up."""
    try:
        await aw
    except KairoError as e:
        if e.status != 404:
            raise
