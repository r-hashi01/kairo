"""The run identity model (scripts/qualification/tla/SdkRunIdentity.tla,
ADR 0097 and 0099) on the embedded Python runtime, in wait mode, on one
SQLite file shared by two processes: A, whose current version of W is v1,
and B, whose current version is v2 (each drives the other's runs too, its
other version draining). W at v1 waits for an approval when its input is
big; at v2, or for a small input, it does not; then it calls P (a real
action, "pay") with its input, and completes with P's result. Its input is
a JSON number: big1 9007199254740992, big2 9007199254740993 (one call id,
two digests), small 1. The same world, operations, facts and invariants as
sdk/go/identity_model_test.go, replaying the same TLC traces
(sdk/testdata/models/identity/) and fixed seeds.

The model's operations are applied as these SDK operations:

    begin g      the drive of run g (blocked at its start) goes on: to the
                 approval wait, or to the gate before P
    approve g    the approval signal is sent to run g
    reach g      the drive of run g calls P (made, found and checked, or
                 refused); a found P that is done completes W at once, else
                 the drive waits for P, then at a gate (wait-p)
    wait-p g     past that gate: W completes with P's result
    complete h   the handler of P's call row h (the h-th made) returns
    submit s     s submits W with id "w" and its request (the version's
                 process: v1 A, v2 B). Embedded, the submission and the
                 check of the run it finds are one transaction (ADR 0099,
                 decision 2): it happens here, and joins, is refused, or
                 makes the run
    check s      what s's transaction decided is recorded (nothing runs)
    return s     s takes its result as run does (_run_result, of the run
                 its start made or joined): run is _begin, the drive in the
                 background, then _run_result, and the model's operations
                 may come between the two. A result tells the run it is of
                 (W's output carries its generation); Cancelled is run 1's
                 (the only one cancelled); ResultLostError is no result
    foreign      another process makes a P call row at P's call id, under
                 run 1, with big2 (as a replay of W with another input
                 would: the call-id collision); its handler runs
    corrupt k    the digest of the finished P call row in slot k is lost:
                 the row's form is still 1, its digest NULL
    restart      both processes close and open again (only with no handler
                 out)
    resume g     the drive run g's closed process left is taken up: a sweep
                 of A
    cancel       run 1 is cancelled (A.cancel)
    remove       its finished tree is removed (the store's remove_finished,
                 past keep_finished)

The facts are observed in the store and at the SDK's edges as Go observes
them, and after each step the four invariants (StartInfoKept,
ResubmissionConsistent, GenerationsApart, ConfirmedResultReused) are
checked on them, and the SDK's state (W's row, each live run's drive) is
checked to be the model's.

Python has no synctest: "every task is waiting" is the event loop with
nothing ready to run for some turns, no timer due soon, and no step of a
process out but its handlers blocked at their gates (settle). A result that
is not given then is a failure, not a timeout. As in Go, the traces whose
counterexample leans on kairod (NoKeepDigest, NoSameGen*,
NoLegacyException, CompletesLegacy's legacy marker) replay as the embedded
runtime runs them, and show its invariants; the contract they break is
kairod's (ADR 0099's stage 4). NoKeepStart's last step (reach 1) is not
enabled by the decided rules: the run waits for its approval.

Run with KAIRO_QUALIFICATION=1; KAIRO_MODEL_SEEDS sets the number of seeds
(30). SQLite only (Go replays on its MemStore only). Needs go and
wasmtime."""

from __future__ import annotations

import asyncio
import json
import os
import random
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from dataclasses import dataclass, field
from typing import Any

from kairo_sdk.backend import EmbeddedBackend
from kairo_sdk.identity import RequestMismatchError, RequestUnverifiableError, call_request, refusal_of, row_request
from kairo_sdk.store import SQLiteStore
from kairo_sdk.workflow import PLAN_CALL, PLAN_WAIT, Cancelled, Kairo, ResultLostError, _call_id

try:
    from .test_workflow import HAS_GO, HAS_WASMTIME, REPO, build_wasm
except ImportError:  # discovered from tests/ as a top-level module
    from test_workflow import HAS_GO, HAS_WASMTIME, REPO, build_wasm

QUALIFICATION = os.environ.get("KAIRO_QUALIFICATION") == "1"
TRACES = os.path.join(REPO, "sdk", "testdata", "models", "identity")
ID = "w"
MINUTE = 60_000
HOUR = 60 * MINUTE
INPUTS = {"big1": 9007199254740992, "big2": 9007199254740993, "small": 1}


def canon(x: str) -> str:
    return "small" if x == "small" else "big"


def model_in(v: Any) -> str:
    for k, x in INPUTS.items():
        if x == v or str(x) == str(v):
            return k
    return f"?{v}"


def needs_approval(ver: str, x: str) -> bool:
    return ver == "v1" and canon(x) == "big"


# ---- the model (SdkRunIdentity.tla, the decided rules, embedded) ----


@dataclass
class MRun:
    gen: int = 0
    status: str = "none"  # none running done cancelled
    ver: str = ""
    inp: str = ""
    dg: str = ""


@dataclass
class MCall:
    cg: int = 0
    pgen: int = 0
    status: str = "none"  # none out done
    orig: str = ""
    dg: str = ""  # the input it tells; "lost"; "" for a legacy row
    legacy: bool = False

    def verdict(self, x: str) -> str:
        """Of a replay of input x reaching this record: the embedded runtime
        checks a legacy row by the input it keeps."""
        if self.dg == "lost":
            return "unverifiable"
        if self.legacy:
            return "match" if self.orig == x else "mismatch"
        return "match" if self.dg == x else "mismatch"


@dataclass
class MDrive:
    pc: str = "none"
    ver: str = ""
    inp: str = ""


@dataclass
class MSub:
    st: str = "ready"  # ready created submitted joined rejected returned lost
    verdict: str = ""
    seen: int = 0
    ver: str = ""


class Model:
    def __init__(self, legacy: bool) -> None:
        self.w = MRun(1, "running", "v1", "big1", "big1")
        self.calls = {"big": MCall(), "small": MCall()}
        self.approved: dict[int, bool] = {}
        self.handlers: dict[int, str] = {}  # cg -> slot
        self.drives = {1: MDrive("begin", "v1", "big1"), 2: MDrive()}
        self.subs = {"s2": MSub(), "s3": MSub()}
        self.foreign = self.corrupt = self.restarted = False
        self.start_of: dict[int, tuple[str, str]] = {1: ("v1", "big1")}
        self.last_gen, self.next_cg = 1, 1
        self.reused = False
        if legacy:
            self.w.dg = ""
            self.calls["big"] = MCall(1, 1, "done", "big1", "", True)
            self.approved[1] = True
            self.next_cg = 2
            self.drives[1] = MDrive("idle", "v1", "big1")
            self.restarted = True

    def live(self, g: int) -> bool:
        return self.w.gen == g and self.w.status == "running"

    def enabled(self, op: list[Any]) -> bool:
        name = op[0]
        if name == "begin":
            return self.live(op[1]) and self.drives[op[1]].pc == "begin"
        if name == "approve":
            return self.live(op[1]) and self.drives[op[1]].pc == "approval"
        if name == "reach":
            return self.live(op[1]) and self.drives[op[1]].pc == "at-p"
        if name == "wait-p":
            g = op[1]
            return self.live(g) and self.drives[g].pc == "waiting-p" and self.calls[canon(self.drives[g].inp)].status == "done"
        if name == "resume":
            return self.live(op[1]) and self.drives[op[1]].pc == "idle"
        if name == "complete":
            return op[1] in self.handlers
        if name == "submit":
            return self.subs[op[1]].st == "ready" and (self.w.gen != 0 or self.last_gen < 2)
        if name == "check":
            return self.subs[op[1]].st == "submitted"
        if name == "return":
            sb = self.subs[op[1]]
            return sb.st in ("created", "joined") and (self.w.status in ("done", "cancelled") or self.w.gen != sb.seen)
        if name == "foreign":
            return not self.foreign and self.w.status == "running" and self.calls["big"].status == "none"
        if name == "corrupt":
            c = self.calls[op[1]]
            return not self.corrupt and c.status == "done" and not c.legacy
        if name == "restart":
            return not self.restarted and not self.handlers
        if name == "cancel":
            return self.w.gen == 1 and self.w.status == "running"
        if name == "remove":
            return self.w.gen != 0 and self.w.status in ("cancelled", "done")
        return False


# ---- the SDK ----


class IdStore:
    """A process's store on the shared file: without what tells owners'
    liveness (as Go's MemStore), telling the processes of runs settled in
    one another (as pgnotify does), and recording the generation each
    transaction on W's row found."""

    def __init__(self, store: SQLiteStore, world: World) -> None:
        self.inner = store
        self.world = world

    def __getattr__(self, name: str) -> Any:
        if name == "liveness":
            raise AttributeError(name)
        return getattr(self.inner, name)

    async def listen(self, settled: Any) -> Any:
        self.world.listeners.append(settled)

        async def stop() -> None:
            if settled in self.world.listeners:
                self.world.listeners.remove(settled)

        return stop

    async def with_run(self, id: str, fn: Any) -> Any:
        notify = [False]

        def seen(row: Any) -> Any:
            if id == ID:
                self.world.found.append(row.generation if row is not None else "")
            ch = fn(row)
            notify[0] = ch is not None and ch.notify
            return ch

        out = await self.inner.with_run(id, seen)
        if notify[0]:
            loop = asyncio.get_running_loop()
            for listener in list(self.world.listeners):
                loop.call_soon(listener, id)
        return out


@dataclass
class Drive:
    """One drive of W: the function, from its start."""

    k: Kairo
    gen: str
    version: str
    inp: str
    state: str = "begin"  # begin approval at-p calling after-p done refused gone
    call_err: BaseException | None = None
    gates: dict[str, asyncio.Event] = field(default_factory=lambda: {g: asyncio.Event() for g in ("begin", "reach", "wait-p")})


@dataclass
class Pay:
    row: str
    wgen: str
    inp: str
    ver: str
    approved: bool


@dataclass
class Facts:
    joins: list[tuple[int, int, str]] = field(default_factory=list)  # seen, checked, input
    refusals: list[tuple[int, int, str, bool]] = field(default_factory=list)  # seen, checked, input, changed
    reads: list[dict[str, Any]] = field(default_factory=list)
    applies: list[tuple[int, int]] = field(default_factory=list)  # of, to
    returns: list[tuple[int, int]] = field(default_factory=list)  # of, from


class World:
    def __init__(self, case: unittest.TestCase, wasm: str, path: str) -> None:
        self.case, self.wasm, self.path = case, wasm, path
        self.now = int(time.time() * 1000)
        self.m = Model(False)
        self.listeners: list[Any] = []
        self.found: list[str] = []
        self.drives: list[Drive] = []
        self.handlers: dict[str, threading.Event] = {}  # by call row generation
        self.pays: list[Pay] = []
        self.gen_of: dict[str, int] = {}
        self.cg_gen: dict[int, str] = {}
        self.foreign: set[str] = set()
        self.regs_at = 0
        self.sub_gen: dict[str, str] = {}
        self.facts = Facts()
        self.blocked: dict[str, int] = {}  # handlers blocked at their gates, by process
        self.lock = threading.Lock()
        self.errors: list[str] = []

    def clock(self) -> int:
        return self.now

    def slot(self, k: str) -> str:
        return _call_id(ID, PLAN_CALL + "pay", INPUTS["big1" if k == "big" else "small"], 0)

    async def open(self, owner: str, current: str) -> Kairo:
        store = IdStore(SQLiteStore(self.path), self)
        b = await EmbeddedBackend.open(store, wasm=self.wasm, owner=owner, now=self.clock, keep_finished=MINUTE, lease_ms=HOUR)
        k = Kairo(backend=b)
        loop = asyncio.get_running_loop()

        def pay(amount: Any, ctx: Any) -> str:
            gate = asyncio.run_coroutine_threadsafe(self.paying(ctx.task.run_id, amount), loop).result()
            with self.lock:
                self.blocked[owner] = self.blocked.get(owner, 0) + 1
            try:
                gate.wait()  # its effect goes on: a close does not stop it
            finally:
                with self.lock:
                    self.blocked[owner] -= 1
            return f"paid {amount}"

        k.action("pay")(pay)
        k.workflow("W", version="v1", draining=current != "v1")(self.fn(k, "v1"))
        k.workflow("W", version="v2", draining=current != "v2")(self.fn(k, "v2"))
        await k.start()
        rt = k._rt
        assert rt is not None
        serve = rt.handler
        assert serve is not None

        def with_task(task: Any, ctx: Any) -> Any:
            ctx.task = task  # the call row the handler pays for
            return serve(task, ctx)

        rt.handler = with_task
        k._owner = owner  # type: ignore[attr-defined]
        return k

    async def start(self, legacy: bool) -> None:
        self.reader = SQLiteStore(self.path)
        await self.reader.init()
        self.a = await self.open("a", "v1")
        self.b = await self.open("b", "v2")
        await self.a.submit("W", INPUTS["big1"], id=ID)
        await self.settle()
        self.gen_of[(await self.w_row()).generation] = 1
        if legacy:
            # Run 1 ran before the digest: approved, P made and done. Its rows
            # are of the form before (form 0, no digest, their input kept);
            # then the processes are upgraded: they restart.
            for op in (["begin", 1], ["approve", 1], ["reach", 1], ["complete", 1]):
                await self.must_step(op)
            self.sql("UPDATE kairo_run SET input_digest_version = 0, input_digest = NULL")
            await self.restart()
            pays = self.pays
            self.m = Model(True)
            self.pays = pays
            await self.check_invariants("legacy start")
        await self.check_sdk("init")

    def sql(self, statement: str, params: tuple[Any, ...] = ()) -> None:
        db = sqlite3.connect(self.path)
        try:
            db.execute(statement, params)
            db.commit()
        finally:
            db.close()

    async def settle(self) -> None:
        """Returns once every task of both processes waits (as synctest.Wait):
        nothing ready to run in the event loop for some turns, no timer due
        soon, and no step of a process out but those whose handler is
        blocked at its gate. Bounded by turns of the loop, not by time."""
        loop = asyncio.get_running_loop()
        quiet = 0
        for _ in range(200_000):
            await asyncio.sleep(0)
            busy = False
            for k in (self.a, self.b):
                rt = k._rt
                if rt is None or rt._closed:
                    continue
                with self.lock:
                    blocked = self.blocked.get(k._owner, 0)  # type: ignore[attr-defined]
                if sum(1 for f in rt._busy if not f.done()) > blocked:
                    busy = True
            soon = [h for h in getattr(loop, "_scheduled", []) if not h.cancelled() and h.when() - loop.time() < 5]
            if loop._ready or busy or soon:  # type: ignore[attr-defined]
                quiet = 0
                if not loop._ready and (busy or soon):  # type: ignore[attr-defined]
                    await asyncio.sleep(0.001)  # a thread, or a timer, to come
                continue
            quiet += 1
            if quiet >= 20:
                return
        raise AssertionError("the processes did not settle")

    async def paying(self, call_run: str, amount: Any) -> threading.Event:
        """Records a payment: P's call row, the generation of the run it is
        under, and whether that run's approval had completed."""
        row = await self.reader.get(call_run)
        gate = threading.Event()
        if row is None:
            self.errors.append(f"the pay row {call_run}: none")
            return gate
        approved = any(r.plan.startswith(PLAN_WAIT + "approve") and r.parent_generation == row.parent_generation and r.status == "completed"
                       for r in await self.reader.children(ID))
        ver = next((d.version for d in reversed(self.drives) if d.gen == row.parent_generation), "")
        self.pays.append(Pay(row.generation, row.parent_generation, str(amount), ver, approved))
        self.handlers[row.generation] = gate
        return gate

    def fn(self, k: Kairo, version: str) -> Any:
        async def w(ctx: Any, x: Any) -> str:
            d = Drive(k, ctx.gen, version, str(x))
            self.drives.append(d)
            try:
                d.state = "begin"
                await d.gates["begin"].wait()
                if version == "v1" and x != 1:
                    d.state = "approval"
                    await ctx.wait_for("approve")
                d.state = "at-p"
                await d.gates["reach"].wait()
                d.state = "calling"
                try:
                    r = await ctx.call("pay", x)
                except Exception as e:
                    d.call_err = e
                    d.state = "refused" if refusal_of(e) is not None else "gone"
                    raise
                d.state = "after-p"
                await d.gates["wait-p"].wait()
                d.state = "done"
                return f"{r}@{ctx.gen}"  # the result tells the run it is of
            except asyncio.CancelledError:
                if d.state not in ("refused",):
                    d.state = "gone"
                raise
            except BaseException:
                if d.state not in ("refused", "gone"):
                    d.state = "gone"
                raise

        return w

    def current(self, g: int) -> Drive | None:
        for d in reversed(self.drives[self.regs_at:]):
            if self.gen_of.get(d.gen) == g:
                return d
        return None

    async def w_row(self) -> Any:
        return await self.reader.get(ID)

    async def snapshot(self) -> dict[str, Any]:
        """The whole store."""
        db = sqlite3.connect(self.path)
        db.row_factory = sqlite3.Row
        try:
            runs = {r["id"]: dict(r) for r in db.execute("SELECT * FROM kairo_run").fetchall()}
            events = {r: n for r, n in db.execute("SELECT run, COUNT(*) FROM kairo_event GROUP BY run").fetchall()}
            timers = sorted(tuple(r) for r in db.execute("SELECT * FROM kairo_timer").fetchall())
            leases = sorted(tuple(r) for r in db.execute("SELECT * FROM kairo_lease").fetchall())
            return {"runs": runs, "events": events, "timers": timers, "leases": leases}
        finally:
            db.close()

    @staticmethod
    def record(st: dict[str, Any], id: str) -> Any:
        """What the store keeps of call run id."""
        return (st["runs"].get(id), st["events"].get(id, 0), [t for t in st["timers"] if t[0] == id], [x for x in st["leases"] if x[0] == id])

    def handlers_out(self) -> list[str]:
        return sorted(g for g, ev in self.handlers.items() if not ev.is_set())

    async def must_step(self, op: list[Any]) -> None:
        if not self.m.enabled(op):
            raise AssertionError(f"{op}: not enabled")
        await self.step(op)

    async def restart(self) -> None:
        await self.a.close()
        await self.b.close()
        self.regs_at = len(self.drives)
        self.a = await self.open("a", "v1")
        self.b = await self.open("b", "v2")
        await self.settle()

    async def end(self) -> None:
        for ev in self.handlers.values():
            ev.set()
        for d in self.drives:
            for g in d.gates.values():
                g.set()
        try:
            await self.settle()
        except AssertionError:
            pass
        await self.a.close()
        await self.b.close()
        await self.reader.close()

    # ---- facts and invariants ----

    async def check_invariants(self, op: str) -> None:
        m = self.m
        fail = self.case.fail
        # StartInfoKept: every drive is of its run's start version and input;
        # every payment (not the foreign run's) too, and once approved if its
        # start needs it.
        for d in self.drives:
            g = self.gen_of.get(d.gen, 0)
            s = m.start_of.get(g)
            if s is None or d.version != s[0] or model_in(d.inp) != s[1]:
                fail(f"{op}: StartInfoKept: a drive of run {g} with {d.version} {d.inp}, started with {s}")
        per_gen: dict[int, int] = {}
        for p in self.pays:
            if p.row in self.foreign:
                continue
            g = self.gen_of.get(p.wgen, 0)
            s = m.start_of.get(g, ("", ""))
            if model_in(p.inp) != s[1] or p.ver != s[0] or (needs_approval(*s) and not p.approved):
                fail(f"{op}: StartInfoKept: run {g} (started {s}) paid {p}")
            # ConfirmedResultReused: once.
            per_gen[g] = per_gen.get(g, 0) + 1
            if per_gen[g] > 1:
                fail(f"{op}: ConfirmedResultReused: run {g} paid twice: {self.pays}")
        f = self.facts
        for seen, checked, x in f.joins:
            # ResubmissionConsistent, GenerationsApart.
            if m.start_of[seen][1] != x or checked != seen:
                fail(f"{op}: a join {(seen, checked, x)} of run {seen} started with {m.start_of[seen]}")
        for seen, checked, x, changed in f.refusals:
            if (checked == seen and m.start_of[seen][1] == x) or changed:
                fail(f"{op}: ResubmissionConsistent: refusal {(seen, checked, x, changed)} (run started with {m.start_of[seen]})")
        for r in f.reads:
            takeable = (r["tells"] and r["orig"] == r["din"]) or (r["legacy"] and r["rin"] == r["din"])
            owed = r["pgen"] == r["g"] and r["orig"] == r["din"] and (r["tells"] or r["legacy"])
            if r["took"] and not takeable:
                fail(f"{op}: ResubmissionConsistent: took {r}")
            if not r["took"] and r["changed"]:
                fail(f"{op}: ResubmissionConsistent: changed a record not taken {r}")
            if r["took"] and r["pgen"] != r["g"]:
                fail(f"{op}: GenerationsApart: took another run's call {r}")
            if owed and not r["took"]:
                fail(f"{op}: ConfirmedResultReused: stopped at its own call {r}")
        for of, to in f.applies:
            if of != to:
                fail(f"{op}: GenerationsApart: an outcome of call {of} applied to call {to}")
        for of, frm in f.returns:
            if frm != of:
                fail(f"{op}: GenerationsApart: a submitter of run {of} was given run {frm}'s result")
        if self.errors:
            fail(f"{op}: {self.errors}")

    async def check_sdk(self, op: str) -> None:
        """The SDK's state is the model's."""
        m = self.m
        row = await self.w_row()
        if m.w.gen == 0:
            if row is not None:
                self.case.fail(f"{op}: W's row is there: {row}")
            return
        status = {"running": "running", "done": "completed", "cancelled": "cancelled"}[m.w.status]
        if row is None or self.gen_of.get(row.generation) != m.w.gen or row.status != status:
            self.case.fail(f"{op}: W's row {row}, the model's {m.w}")
        if not m.live(m.w.gen):
            return
        g = m.w.gen
        d = self.current(g)
        got = d.state if d is not None else "none"
        want = {"begin": ["begin"], "approval": ["approval"], "at-p": ["at-p"], "waiting-p": ["calling", "after-p"],
                "stopped": ["refused", "none"], "idle": ["none", "begin"], "none": ["none"]}[m.drives[g].pc]
        if got not in want:
            self.case.fail(f"{op}: the drive of run {g} is {got}, the model's {m.drives[g].pc}")

    # ---- the steps ----

    async def step(self, op: list[Any]) -> None:
        name = op[0]
        m = self.m
        if name == "begin":
            g = op[1]
            d = self.current(g)
            if d is None:
                raise AssertionError(f"no drive of run {g}")
            d.gates["begin"].set()
            dr = m.drives[g]
            dr.pc = "approval" if needs_approval(dr.ver, dr.inp) and not m.approved.get(g) else "at-p"
        elif name == "approve":
            g = op[1]
            d = self.current(g)
            assert d is not None
            await d.k.signal(ID, "approve", "ok")
            m.approved[g] = True
            m.drives[g].pc = "at-p"
        elif name == "reach":
            await self.reach(op[1])
            return
        elif name == "wait-p":
            g = op[1]
            d = self.current(g)
            assert d is not None
            d.gates["wait-p"].set()
            m.w.status = "done"
            m.drives[g].pc = "done"
        elif name == "resume":
            # The sweep of A, past the lease its closed process ended.
            self.now += 1
            await self.a._rt.tick()  # type: ignore[union-attr]
            m.drives[op[1]] = MDrive("begin", m.w.ver, m.w.inp)
        elif name == "complete":
            await self.complete(op[1])
            return
        elif name == "submit":
            await self.submit(op[1], op[2], op[3])
            return
        elif name == "check":
            s = m.subs[op[1]]
            s.st = "joined" if s.verdict == "match" else "rejected"
        elif name == "return":
            await self.give_result(op[1])
            return
        elif name == "foreign":
            await self.foreign_run()
            return
        elif name == "corrupt":
            k = op[1]
            row = await self.reader.get(self.slot(k))
            if row is None or row.input_digest_version != 1:
                raise AssertionError(f"corrupt {k}: {row}")
            self.sql("UPDATE kairo_run SET input_digest = NULL WHERE id = ?", (self.slot(k),))  # lost: form 1, NULL
            m.calls[k].dg = "lost"
            m.corrupt = True
        elif name == "restart":
            await self.restart()
            m.restarted = True
            for d in m.drives.values():
                if d.pc in ("begin", "approval", "at-p", "waiting-p"):
                    d.pc = "idle"
        elif name == "cancel":
            await self.a.cancel(ID)
            m.w.status = "cancelled"
        elif name == "remove":
            self.now += 2 * MINUTE
            await self.reader.remove_finished(self.now - MINUTE, 100)
            for k, c in m.calls.items():
                if c.pgen == m.w.gen:
                    m.calls[k] = MCall()
            m.w = MRun()
        else:
            raise AssertionError(f"unknown operation {op}")
        await self.settle()

    async def reach(self, g: int) -> None:
        m = self.m
        d = self.current(g)
        assert d is not None
        dr = m.drives[g]
        k = canon(dr.inp)
        r = m.calls[k]
        id = self.slot(k)
        before = await self.snapshot()
        verdict = ""
        if r.status != "none":
            verdict = r.verdict(dr.inp)
            if verdict == "match" and r.status == "done":
                d.gates["wait-p"].set()  # used at once: W completes
        d.gates["reach"].set()
        await self.settle()
        after = await self.snapshot()
        state = d.state
        if r.status == "none":
            # Made: the payment goes out.
            row = await self.reader.get(id)
            if row is None or state != "calling":
                raise AssertionError(f"P was not made: {state}, {row}")
            self.cg_gen[m.next_cg] = row.generation
            m.calls[k] = MCall(m.next_cg, g, "out", dr.inp, dr.inp)
            m.handlers[m.next_cg] = k
            m.next_cg += 1
            dr.pc = "waiting-p"
            return
        # Found: a read of the record.
        rb = before["runs"][id]
        version, digest = int(rb["input_digest_version"] or 0), rb["input_digest"] or ""
        x: dict[str, Any] = {"g": g, "din": dr.inp, "pgen": self.gen_of.get(rb["parent_generation"] or "", 0), "orig": r.orig,
                             "took": state != "refused", "changed": self.record(before, id) != self.record(after, id),
                             "legacy": version == 0 and not digest, "tells": False, "rin": ""}
        q = call_request(PLAN_CALL + "pay", json.dumps(INPUTS[r.orig]))
        x["tells"] = version == 1 and digest == q.digest
        _, _, _, text, ok = row_request(rb["plan"], rb["workflow"], rb["input"])
        if ok and text is not None:
            x["rin"] = model_in(json.loads(text))
        self.facts.reads.append(x)
        if verdict == "match" and r.status == "done":
            if state != "done":
                raise AssertionError(f"took a done P but the drive is {state}")
            m.w.status = "done"
            dr.pc = "done"
            m.reused = m.reused or m.restarted
        elif verdict == "match":
            if state != "calling":
                raise AssertionError(f"took P out but the drive is {state}")
            dr.pc = "waiting-p"
        else:
            if state != "refused":
                raise AssertionError(f"P {verdict}, but the drive is {state}")
            want = RequestUnverifiableError if verdict == "unverifiable" else RequestMismatchError
            if not isinstance(refusal_of(d.call_err), want):
                raise AssertionError(f"P {verdict}: {d.call_err!r}")
            dr.pc = "stopped"

    async def complete(self, cg: int) -> None:
        m = self.m
        k = m.handlers[cg]
        id = self.slot(k)
        before = await self.snapshot()
        gate = self.handlers.get(self.cg_gen.get(cg, ""))
        if gate is None:
            raise AssertionError(f"no handler of call {cg}")
        gate.set()
        await self.settle()
        after = await self.snapshot()
        del m.handlers[cg]
        b, a = before["runs"].get(id), after["runs"].get(id)
        status = lambda r: r["status"] if r is not None else None  # noqa: E731
        gen = lambda r: r["generation"] if r is not None else None  # noqa: E731
        if status(a) != status(b) and status(a) == "completed":
            to = next((c for c, g in self.cg_gen.items() if g == gen(a)), 0)
            self.facts.applies.append((cg, to))
        r = m.calls[k]
        if r.status == "out" and r.cg == cg:
            r.status = "done"
            if m.w.status == "running" and status(a) != "completed":
                raise AssertionError(f"P {cg} was not completed: {a}")
        elif status(a) != status(b):
            raise AssertionError(f"the outcome of call {cg} changed P {a} (was {b})")

    async def submit(self, s: str, ver: str, x: str) -> None:
        m = self.m
        k = self.b if ver == "v2" else self.a
        before, drives, handlers, n = await self.snapshot(), len(self.drives), self.handlers_out(), len(self.found)
        # What run does up to its result (wait mode): _begin (the submission
        # and its check, one transaction), and the drive in the background.
        # Its result is taken at return.
        err: BaseException | None = None
        gen = ""
        try:
            id, token, parent, gen, value = await k._begin("W", INPUTS[x], ID, None, None, False)
            k._drive_background(id, "W", value, parent, token, gen)
            self.sub_gen[s] = gen
        except Exception as e:
            err = e
        await self.settle()
        found = self.found[n:]
        if m.w.gen == 0:
            if err is not None:
                raise err
            g = m.last_gen + 1
            m.last_gen = g
            self.gen_of[(await self.w_row()).generation] = g
            m.w = MRun(g, "running", ver, x, x)
            m.start_of[g] = (ver, x)
            m.drives[g] = MDrive("begin", ver, x)
            m.subs[s] = MSub("created", "", g, ver)
            return
        # The transaction found W's row: seen, and checked, in one.
        if not found or not found[0]:
            raise AssertionError(f"the submission found no run: {found}")
        seen = self.gen_of.get(found[0], 0)
        verdict = "match" if m.w.inp == x else "mismatch"
        m.subs[s] = MSub("submitted", verdict, seen, ver)
        if err is None and self.gen_of.get(gen) != seen:
            raise AssertionError(f"joined run {self.gen_of.get(gen)}, found run {seen}")
        if verdict == "match":
            if err is not None:
                raise AssertionError(f"the same input was refused: {err!r}")
            self.facts.joins.append((seen, seen, x))
            return
        if not isinstance(err, RequestMismatchError):
            raise AssertionError(f"another input: {err!r}")
        changed = before != await self.snapshot() or len(self.drives) != drives or handlers != self.handlers_out()
        self.facts.refusals.append((seen, seen, x, changed))

    async def give_result(self, s: str) -> None:
        """Submitter s is given its run's result (_run_result, what run
        returns in wait mode), by the process of its version now."""
        m = self.m
        sb = m.subs[s]
        same = m.w.gen == sb.seen
        # The model gives the result now (the run there has finished, or is
        # another): run returns without any other step. One still waiting
        # once every task waits waits for something the model does not do.
        k = self.b if sb.ver == "v2" else self.a
        given = asyncio.ensure_future(k._run_result(ID, self.sub_gen[s]))
        await self.settle()
        if not given.done():
            given.cancel()
            await asyncio.gather(given, return_exceptions=True)
            raise AssertionError(f"the submitter of run {sb.seen} is not given a result, though run {m.w.gen} is there ({m.w.status})")
        frm = 0
        e = given.exception()
        if e is None:
            out = given.result()
            frm = self.gen_of.get(str(out).split("@", 1)[1], 0)
        elif isinstance(e, Cancelled):
            frm = 1  # only run 1 is cancelled
        elif not isinstance(e, ResultLostError):
            raise AssertionError(f"the result: {e!r}")
        if frm == 0:
            if same:
                raise AssertionError(f"run {sb.seen} is there, but its result was lost: {e!r}")
            sb.st = "lost"
            return
        self.facts.returns.append((sb.seen, frm))
        if not same:
            # The model gives an error: the run of seen is gone.
            raise AssertionError(f"GenerationsApart: the submitter of run {sb.seen} was given run {frm}'s result")
        sb.st = "returned"

    async def foreign_run(self) -> None:
        m = self.m
        row = await self.w_row()
        rt = self.a._rt
        assert rt is not None
        await rt.run(PLAN_CALL + "pay", {"in": INPUTS["big2"]}, run_id=self.slot("big"), parent=ID, parent_gen=row.generation,
                     request=call_request(PLAN_CALL + "pay", json.dumps(INPUTS["big2"])))
        await self.settle()
        call = await self.reader.get(self.slot("big"))
        if call is None:
            raise AssertionError("the foreign call was not made")
        self.foreign.add(call.generation)
        self.cg_gen[m.next_cg] = call.generation
        m.calls["big"] = MCall(m.next_cg, m.w.gen, "out", "big2", "big2")
        m.handlers[m.next_cg] = "big"
        m.next_cg += 1
        m.foreign = True

    async def apply(self, op: list[Any]) -> bool:
        """Runs op if enabled: whether it ran (and the checks held)."""
        if not self.m.enabled(op):
            return False
        await self.step(op)
        name = "".join(str(x) for x in op)
        await self.check_invariants(name)
        await self.check_sdk(name)
        return True


# The traces of scripts/qualification/tlc-sdk-identity.sh, each required:
# (file, LegacyStart, how many of their steps the decided rules enable: all
# (-1), but NoKeepStart's: its run waits for the approval its start input
# needs).
TRACE_LIST = [
    ("sdk-identity-completes.json", False, -1),
    ("sdk-identity-completes-legacy.json", True, -1),
    ("sdk-identity-no-keep-start.json", False, 3),
    ("sdk-identity-no-check-resubmit.json", False, -1),
    ("sdk-identity-no-lossless.json", False, -1),
    ("sdk-identity-no-version-only-joins.json", False, -1),
    ("sdk-identity-no-refuse-leaves-run.json", False, -1),
    ("sdk-identity-no-check-call.json", False, -1),
    ("sdk-identity-no-keep-digest.json", False, -1),
    ("sdk-identity-no-same-gen.json", False, -1),
    ("sdk-identity-no-same-gen-always.json", False, -1),
    ("sdk-identity-no-same-gen-always-same-input.json", False, -1),
    ("sdk-identity-no-lost-is-unverifiable.json", False, -1),
    ("sdk-identity-no-lost-is-unverifiable-own.json", False, -1),
    ("sdk-identity-no-legacy-by-format.json", False, -1),
    ("sdk-identity-no-legacy-exception.json", True, -1),
    ("sdk-identity-no-stop-unverifiable.json", False, -1),
    ("sdk-identity-no-stop-unverifiable-foreign.json", False, -1),
    ("sdk-identity-no-check-gen.json", False, -1),
    ("sdk-identity-no-check-return-gen.json", False, -1),
    ("sdk-identity-no-check-return-gen-same-input.json", False, -1),
]


@unittest.skipUnless(QUALIFICATION, "KAIRO_QUALIFICATION=1 runs the model's qualification")
@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime not found")
class IdentityModelTest(unittest.TestCase):
    dir: str
    wasm: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-sdk-py-identity-model-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    async def world(self, name: str, legacy: bool, body: Any) -> World:
        w = World(self, self.wasm, os.path.join(self.dir, name + ".db"))
        await w.start(legacy)
        try:
            await body(w)
        finally:
            await w.end()
        return w

    def test_traces(self) -> None:
        files = sorted(os.path.basename(f) for f in os.listdir(TRACES) if f.endswith(".json"))
        self.assertEqual(len(files), len(TRACE_LIST), f"{len(files)} traces in {TRACES}, {len(TRACE_LIST)} replayed here")
        self.assertEqual(sorted(f for f, _, _ in TRACE_LIST), files)
        ran: list[str] = []
        for file, legacy, steps in TRACE_LIST:
            with self.subTest(file):
                path = os.path.join(TRACES, file)
                if not os.path.exists(path):
                    self.fail(f"the TLC trace {path} is required")
                with open(path) as f:
                    ops = json.load(f)
                if not ops:
                    self.fail(f"the TLC trace {path}: no operations")
                want = len(ops) if steps < 0 else steps

                async def body(w: World, ops: list[Any] = ops, want: int = want, file: str = file) -> None:
                    for i, op in enumerate(ops):
                        try:
                            ok = await w.apply(op)
                        except AssertionError as e:
                            raise AssertionError(f"{file}, step {i + 1} {op}: {e}") from None
                        if not ok:
                            if i != want:
                                self.fail(f"{file}: {op} (step {i + 1}): not enabled; {want} steps were to be")
                            ran.append(f"{file}: {i} of {len(ops)} steps (then {op} is not enabled: the drive of run 1 is {w.m.drives[1].pc})")
                            return  # not enabled by the decided rules
                    if want != len(ops):
                        self.fail(f"{file}: all {len(ops)} steps ran; {want} were to be")
                    ran.append(f"{file}: {len(ops)} of {len(ops)} steps")
                    if "completes" in file:
                        # The positive witness: a replay after a restart took
                        # the finished payment's result, and W completed with it.
                        row = await w.w_row()
                        self.assertTrue(w.m.reused and row is not None and row.status == "completed", f"W did not complete by reusing P: {row}")

                asyncio.run(self.world(file.removesuffix(".json"), legacy, body))
        print("\n" + "\n".join(ran), file=sys.stderr)

    def test_seeds(self) -> None:
        n = int(os.environ.get("KAIRO_MODEL_SEEDS") or 30)
        ops: list[list[Any]] = []
        for g in (1, 2):
            for o in ("begin", "approve", "reach", "wait-p", "resume", "complete"):
                ops.append([o, g])
        for s in ("s2", "s3"):
            for v, x in (("v1", "big1"), ("v2", "big1"), ("v1", "big2"), ("v1", "small")):
                ops.append(["submit", s, v, x])
            ops += [["check", s], ["return", s]]
        ops += [["complete", 3], ["foreign"], ["corrupt", "big"], ["corrupt", "small"], ["restart"], ["cancel"], ["remove"]]
        steps = 0
        for seed in range(n):
            legacy = seed % 5 == 4
            rng = random.Random(seed * 0x10000 + 0x99)
            done: list[str] = []

            async def body(w: World, rng: random.Random = rng, done: list[str] = done, seed: int = seed, legacy: bool = legacy) -> None:
                nonlocal steps
                for _ in range(200):
                    if len(done) >= 14:
                        break
                    op = ops[rng.randrange(len(ops))]
                    # Operations the model does not enable are skipped, as a
                    # generator over enabled steps would.
                    try:
                        ok = await w.apply(op)
                    except AssertionError as e:
                        raise AssertionError(f"seed {seed} (legacy {legacy}) after {', '.join(done)}: {op}: {e}") from None
                    if ok:
                        done.append("".join(str(x) for x in op))
                        steps += 1

            asyncio.run(self.world(f"seed-{seed}", legacy, body))
        print(f"\n{type(self).__name__}: {n} seeds, {steps} steps", file=sys.stderr)


if __name__ == "__main__":
    unittest.main()
