"""ADR 0099: a run keeps the request it started with. It is driven with its
own input; a request that reaches it (a submission with its id, a replay
reaching a call or a child) is checked with its start information; one
refused changes nothing of the store. The same cases as
sdk/go/kairotest/identity.go, sdk/go/identity_internal_test.go and the
regressions of #216's reviews (sdk/go/identity_review_internal_test.go,
identity_review2_internal_test.go, storetest/identity_test.go), on SQLite
and, with KAIRO_SDK_PG_DSN (and psycopg_pool), on PostgreSQL. Python has no
store in memory: SQLite files are its stores for the cases Go runs on its
MemStore. Needs go and wasmtime."""

from __future__ import annotations

import asyncio
import contextvars
import dataclasses
import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import threading
import time
import unittest
import unittest.mock
from typing import Any, Callable

from kairo_sdk.backend import EmbeddedBackend
from kairo_sdk.digest import DUPLICATE_KEY, INVALID_JSON, REQUEST_NOT_UNICODE, InputError, input_digest
from kairo_sdk.embedded import DONE
from kairo_sdk.identity import (
    REQUEST_ACTION,
    REQUEST_MISMATCH,
    REQUEST_UNVERIFIABLE,
    REQUEST_WAIT,
    REQUEST_WORKFLOW,
    Request,
    RequestMismatchError,
    RequestRefusedError,
    RequestUnverifiableError,
    call_request,
    new_request,
    row_request,
    verify_request,
)
from kairo_sdk.observe import RUN_STUCK
from kairo_sdk.store import ParentUnavailableError, PostgresStore, RunRow, SQLiteStore, StaleRunError, WorkflowRetryError
from kairo_sdk.workflow import (
    Cancelled,
    PLAN_CALL,
    PLAN_WAIT,
    PLAN_WORKFLOW,
    Kairo,
    ReplayBoundaryError,
    ResultLostError,
    Suspended,
    _call_id,
    _canonical,
)

try:
    from .test_workflow import HAS_GO, HAS_WASMTIME, build_wasm
except ImportError:  # discovered from tests/ as a top-level module
    from test_workflow import HAS_GO, HAS_WASMTIME, build_wasm

# Two integers the call ids' float64 canonical form does not tell apart (ADR
# 0049); the input digest does (ADR 0099, decision 3).
BIG1, BIG2 = 9007199254740992, 9007199254740993
MINUTE = 60_000


async def wait_until(cond: Callable[[], Any], what: str = "condition") -> None:
    """Waits until cond holds (awaited if it gives a coroutine): a bound only
    against a hang, not what the case judges."""
    for _ in range(800):
        got = cond()
        if asyncio.iscoroutine(got):
            got = await got
        if got:
            return
        await asyncio.sleep(0.0125)
    raise AssertionError(f"{what} not reached")


class Clock:
    def __init__(self) -> None:
        self.now = int(time.time() * 1000)

    def __call__(self) -> int:
        return self.now


@dataclasses.dataclass
class TreeState:
    """What the store keeps of a run's tree: every row (all its columns),
    its events, timers and leases (the drive's too)."""

    runs: list[RunRow]
    events: dict[str, list[str]]
    timers: list[Any]
    leases: list[Any]

    def without_drive(self) -> TreeState:
        return dataclasses.replace(self, leases=[x for x in self.leases if x.act != 0])


async def root_of(store: Any, id: str) -> str:
    while True:
        row = await store.get(id)
        if row is None or not row.parent:
            return id
        id = row.parent


async def snapshot_tree(store: Any, root: str) -> TreeState:
    tree = await store.tree(root) or []
    runs = sorted((t.run for t in tree), key=lambda r: r.id)
    ids = {root} | {r.id for r in runs}
    events = {t.run.id: [json.dumps(e, sort_keys=True) for e in t.events] for t in tree}
    timers = sorted((t for t in await store.due_timers(2**62, 1 << 30) if t.run in ids), key=lambda t: (t.run, t.timer))
    leases = sorted((x for x in await store.expired_leases(2**62, 1 << 30) if x.run in ids), key=lambda x: (x.run, x.act))
    return TreeState(runs, events, timers, leases)


class Checks:
    """Serializes the store's writes of every process of one database (each
    through a CheckedStore), so that what a transaction did is what changed
    between the snapshots taken around it."""

    def __init__(self) -> None:
        self._lock: asyncio.Lock | None = None
        # rewrite, if set, gives a new row the digest and its form an older
        # or a broken writer would (legacy: a row written before ADR 0099).
        self.rewrite: Callable[[RunRow], None] | None = None
        self.refusals: list[str] = []
        self.failures: list[str] = []
        self.after: dict[str, TreeState] = {}
        self.reached: dict[str, int] = {}

    @property
    def lock(self) -> asyncio.Lock:
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    def verify(self, case: unittest.TestCase) -> None:
        if self.failures:
            case.fail("refused transactions changed the store:\n" + "\n".join(self.failures))

    async def tree_of(self, store: CheckedStore, root: str) -> TreeState:
        async with self.lock:
            return await snapshot_tree(store.inner, root)


class CheckedStore:
    """A process's store, its writes serialized by checks: a transaction whose
    function refused a request (ADR 0099) is compared, the state of the run's
    whole tree before it and after it, to be the same."""

    LOCKED = ("renew_leases", "expire_leases", "hand_over", "remove_finished", "claim_drive", "end_drive")

    def __init__(self, store: Any, c: Checks) -> None:
        self.inner = store
        self.c = c

    def __getattr__(self, name: str) -> Any:
        v = getattr(self.inner, name)
        if name not in self.LOCKED:
            return v

        async def locked(*args: Any, **kw: Any) -> Any:
            async with self.c.lock:
                return await v(*args, **kw)

        return locked

    async def with_run(self, id: str, fn: Callable[[RunRow | None], Any]) -> Any:
        c = self.c
        async with c.lock:
            root = await root_of(self.inner, id)
            before = await snapshot_tree(self.inner, root)
            refusal: list[BaseException] = []

            def checked(row: RunRow | None) -> Any:
                if row is not None:
                    c.reached[id] = c.reached.get(id, 0) + 1
                try:
                    ch = fn(row)
                except RequestRefusedError as e:
                    refusal.append(e)
                    raise
                if ch is not None and ch.row is not None and row is None and c.rewrite is not None:
                    c.rewrite(ch.row)
                return ch

            try:
                return await self.inner.with_run(id, checked)
            finally:
                if refusal:
                    after = await snapshot_tree(self.inner, root)
                    c.refusals.append(id)
                    c.after[root] = after
                    if after != before:
                        c.failures.append(f"{id} ({refusal[0]}):\nbefore {before}\nafter  {after}")


class Handed:
    """A store that records the drives given up (handed to nobody): from then
    on, their lease expires when the test moves the clock past it."""

    def __init__(self, store: Any) -> None:
        self.inner = store
        self.handed: set[str] = set()

    def __getattr__(self, name: str) -> Any:
        v = getattr(self.inner, name)
        if name != "hand_over":
            return v

        async def hand_over(lease: Any) -> None:
            await v(lease)
            if lease.act == 0 and lease.owner == "":
                self.handed.add(lease.run)

        return hand_over


def legacy(r: RunRow) -> None:
    """A row as an SDK before ADR 0099 writes it: form 0, no digest."""
    r.input_digest_version, r.input_digest = 0, ""


def form(version: int, digest: str) -> Callable[[RunRow], None]:
    def write(r: RunRow) -> None:
        r.input_digest_version, r.input_digest = version, digest

    return write


def malformed_calls(r: RunRow) -> None:
    """Breaks the digest of the rows a workflow's drive makes (its calls and
    children), not of the workflow submitted."""
    if r.parent:
        r.input_digest = "not-a-digest"


class Counts:
    def __init__(self) -> None:
        self.m: dict[str, int] = {}
        self._lock = threading.Lock()

    def add(self, k: str) -> None:
        with self._lock:
            self.m[k] = self.m.get(k, 0) + 1


class IdentityCases:
    """The cases, on a store of the class's kind: open_store gives a store on
    the database name (each call a new store on the same data, as a new
    process opens it), sql runs a statement there ({p}: the table prefix, ?
    its parameters), dump reads every row of its tables, and run_async runs a
    case's main."""

    dir: str
    wasm: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-sdk-py-identity-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    async def open_store(self, name: str) -> Any:
        raise NotImplementedError

    async def sql(self, name: str, statement: str, params: tuple[Any, ...] = ()) -> None:
        raise NotImplementedError

    async def dump(self, name: str) -> list[tuple[Any, ...]]:
        raise NotImplementedError

    def run_async(self, main: Any) -> None:
        raise NotImplementedError

    async def reader(self, name: str) -> Any:
        """A store on the database name, open to read it."""
        s = await self.open_store(name)
        await s.init()
        return s

    async def process(self, store: Any, mode: str = "wait", **kw: Any) -> Kairo:
        """A process on store (kw: the runtime's options)."""
        b = await EmbeddedBackend.open(store, wasm=self.wasm, **kw)
        return Kairo(backend=b, mode=mode)

    def mismatch_on(self, e: BaseException | None, run: str, *differs: str) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        tc.assertIsInstance(e, RequestMismatchError, repr(e))
        assert isinstance(e, RequestMismatchError)
        tc.assertEqual((e.kind, e.run_id, e.differs), (REQUEST_MISMATCH, run, list(differs)))

    async def digested(self, store: Any, root: str) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        for t in await store.tree(root) or []:
            r = t.run
            tc.assertTrue(r.input_digest_version == 1 and len(r.input_digest) == 64 and not r.input_digest.strip("0123456789abcdef"),
                          f"run {r.id} ({r.plan}) keeps no digest: {r.input_digest!r}")

    async def forms_kept(self, store: Any, root: str, made: Callable[[RunRow], None]) -> None:
        """The rows of root's tree keep the form and digest they were made
        with, however often they were written since (ADR 0099): a row of the
        form before is not given one."""
        tc: unittest.TestCase = self  # type: ignore[assignment]
        for t in await store.tree(root) or []:
            want = dataclasses.replace(t.run)
            made(want)
            tc.assertEqual((t.run.input_digest_version, t.run.input_digest), (want.input_digest_version, want.input_digest),
                           f"run {t.run.id} ({t.run.plan}, {t.run.seq} events)")

    # ---- the suite (sdk/go/kairotest/identity.go) ----

    def test_concurrent_submissions(self) -> None:
        """Submissions of one id at once, each with another input: one makes
        the run; each of the others is checked with it, in the transaction
        that found it, and refused (ADR 0099, decision 2). The run keeps the
        input it was made with."""

        async def main() -> None:
            c = Checks()
            ks: list[Kairo] = []
            for _ in range(2):
                k = await self.process(CheckedStore(await self.open_store("concurrent"), c))

                @k.workflow("hold")
                async def hold(ctx, x):
                    return x + await ctx.wait_for("go")

                await k.start()
                ks.append(k)
            try:
                n = 6
                errs = await asyncio.gather(*(ks[i % 2].submit("hold", f"in-{i}", id="same") for i in range(n)), return_exceptions=True)
                winners = [i for i, e in enumerate(errs) if not isinstance(e, BaseException)]
                self.assertEqual(len(winners), 1, errs)
                for i, e in enumerate(errs):
                    if i != winners[0]:
                        self.mismatch_on(e, "same", "input")  # type: ignore[arg-type]
                self.assertGreaterEqual(len(c.refusals), n - 1, c.refusals)
                c.verify(self)  # type: ignore[arg-type]
                w = winners[0]
                want = f"in-{w}"
                await ks[1 - w % 2].submit("hold", want, id="same")  # the winner's request again
                # Through the process that drives it (no notifier between the two).
                await ks[w % 2].signal("same", "go", "!")
                self.assertEqual(await asyncio.wait_for(ks[w % 2].result("same"), 30), want + "!")
                await self.digested(await self.reader("concurrent"), "same")
            finally:
                for k in ks:
                    await k.close()

        self.run_async(main)

    def test_approval_is_not_skipped(self) -> None:
        """A run waiting for an approval its input needs: a submission of its
        id with another input is refused and changes nothing; one of the same
        input through a process whose current version needs no approval joins
        it, and the run goes on with its own version and input, still
        waiting. The approval is not skipped (#211; ADR 0099, decision 1)."""

        async def main() -> None:
            c = Checks()
            paid = Counts()

            async def approval(ctx, x):
                if x == "approval-required":
                    await ctx.wait_for("approve")
                paid.add("v1")
                return "v1:" + x

            s1 = CheckedStore(await self.open_store("approval"), c)
            k1 = await self.process(s1, mode="suspend")
            k1.workflow("pay", version="v1")(approval)
            await k1.start()
            # A process of v2 (no approval), that still drives v1's runs.
            k2 = await self.process(CheckedStore(await self.open_store("approval"), c), mode="suspend")
            k2.workflow("pay", version="v1", draining=True)(approval)

            @k2.workflow("pay", version="v2")
            async def v2(ctx, x):
                paid.add("v2")
                return "v2:" + x

            await k2.start()
            try:
                with self.assertRaises(Suspended):  # type: ignore[attr-defined]
                    await k1.run("pay", "approval-required", id="r")
                for k in (k1, k2):
                    before = await c.tree_of(s1, "r")
                    with self.assertRaises(RequestMismatchError) as refused:  # type: ignore[attr-defined]
                        await k.run("pay", "other", id="r")
                    self.mismatch_on(refused.exception, "r", "input")
                    self.assertEqual(await c.tree_of(s1, "r"), before, "a refused submission changed the run")  # type: ignore[attr-defined]
                # The same input, through v2: joins, driven by v1 with its input.
                with self.assertRaises(Suspended):  # type: ignore[attr-defined]
                    await k2.run("pay", "approval-required", id="r")
                info = await k2.backend.get("r")
                self.assertEqual((info["status"], info.get("version"), paid.m), ("running", "v1", {}))  # type: ignore[attr-defined]
                await k1.signal("r", "approve", "yes")
                # The approval drives it on (in k1); then its result is the run's.
                await wait_until(self._finished(k1, "r"), "the approved run finished")
                self.assertEqual(await k2.run("pay", "approval-required", id="r"), "v1:approval-required")  # type: ignore[attr-defined]
                self.assertEqual(paid.m, {"v1": 1})  # type: ignore[attr-defined]
                self.assertEqual(len(c.refusals), 2, c.refusals)  # type: ignore[attr-defined]
                c.verify(self)  # type: ignore[arg-type]
                await self.digested(s1.inner, "r")
            finally:
                await k1.close()
                await k2.close()

        self.run_async(main)

    @staticmethod
    def _finished(k: Kairo, id: str) -> Callable[[], Any]:
        async def done() -> bool:
            return (await k.backend.get(id))["status"] in DONE

        return done

    def test_call_id_collision(self) -> None:
        """9007199254740992 and 9007199254740993 are one call id (its
        canonical form is float64's), but two requests (ADR 0099, decision 3):
        a submission with the other is refused, one with the same value
        written otherwise (9.007199254740992e15) joins."""

        async def main() -> None:
            c = Checks()
            k = await self.process(CheckedStore(await self.open_store("collision"), c))
            paid = Counts()

            @k.action("pay")
            def pay(amount, ctx):
                paid.add(str(amount))
                return f"paid {amount}"

            @k.workflow("order")
            async def order(ctx, amount):
                return await ctx.call("pay", amount)

            await k.start()
            try:
                self.assertEqual(await k.run("order", BIG1, id="o"), "paid 9007199254740992")  # type: ignore[attr-defined]
                with self.assertRaises(RequestMismatchError) as refused:  # type: ignore[attr-defined]
                    await k.run("order", BIG2, id="o")
                self.mismatch_on(refused.exception, "o", "input")
                for same in (BIG1, 9.007199254740992e15, float(BIG1)):
                    self.assertEqual(await k.run("order", same, id="o"), "paid 9007199254740992", same)  # type: ignore[attr-defined]
                self.assertEqual(paid.m, {"9007199254740992": 1})  # type: ignore[attr-defined]
                c.verify(self)  # type: ignore[arg-type]
                await self.digested(await self.reader("collision"), "o")
            finally:
                await k.close()

        self.run_async(main)

    async def replayed(self, store: Any, observe: Any = None) -> tuple[Kairo, Callable[..., Any]]:
        """A process on store whose workflows give up their drive with
        WorkflowRetryError to be replayed (ADR 0063), on a clock of the
        test's: expire(id, then) waits until id's drive was handed over,
        calls then, and moves the clock past the lease."""
        handed = Handed(store)
        clock = Clock()
        b = await EmbeddedBackend.open(handed, wasm=self.wasm, lease_ms=50, now=clock, observe=observe)
        k = Kairo(backend=b)

        async def expire(id: str, then: Any = None) -> None:
            await wait_until(lambda: id in handed.handed, f"the drive of {id} handed over")
            handed.handed.discard(id)
            if then is not None:
                got = then()
                if asyncio.iscoroutine(got):
                    await got
            clock.now += 100

        return k, expire

    def test_reached_request_is_checked(self) -> None:
        """A replay reaching a call or a child workflow made for another
        request (here a workflow that reads its amount from outside its
        record, the replay with the other integer of one call id) neither
        goes on with it nor uses its result: the drive stops, as one that
        left its record, with nothing made; the workflow is not failed, and
        goes on once its replay asks for what was made (ADR 0084, 0099). Rows
        written before the digest (legacy) are checked by the input they
        keep; a digest that is malformed cannot be checked, and stops the
        drive too."""
        cases = [
            ("call", False, None, BIG2, "started for another request: its input differs"),
            ("child", True, None, BIG2, "started for another request: its input differs"),
            ("legacy-call", False, legacy, BIG2, "started for another request: its input differs"),
            ("legacy-child", True, legacy, BIG2, "started for another request: its input differs"),
            # Malformed: the same amount cannot be checked either.
            ("malformed-call", False, malformed_calls, BIG1, "its input digest is malformed"),
            ("malformed-child", True, malformed_calls, BIG1, "its input digest is malformed"),
        ]
        for name, child, rewrite, replay, stuck_with in cases:
            with self.subTest(name):  # type: ignore[attr-defined]
                self.run_async(lambda: self._reached_request_is_checked(name, child, rewrite, replay, stuck_with))

    async def _reached_request_is_checked(self, name: str, child: bool, rewrite: Any, replay: int, stuck_with: str) -> None:
        id = "reach-" + name
        c = Checks()
        c.rewrite = rewrite
        stuck: list[str] = []
        store = CheckedStore(await self.open_store("reach-" + name), c)
        k, expire = await self.replayed(store, lambda o: stuck.append(o.error or "") if o.kind == RUN_STUCK else None)
        paid = Counts()

        @k.action("pay")
        def pay(amount, ctx):
            paid.add(str(amount))
            return f"paid {amount}"

        @k.workflow("kid")
        async def kid(ctx, amount):
            return await ctx.call("pay", amount)

        state = {"amount": BIG1, "drives": 0}

        @k.workflow("w")
        async def w(ctx, _):
            try:
                if child:
                    out = await ctx.workflow("kid", state["amount"])
                else:
                    out = await ctx.call("pay", state["amount"])
            except Exception as e:  # even caught, it stops
                out = e
            state["drives"] += 1
            if state["drives"] == 1:
                raise WorkflowRetryError("replay me")
            if isinstance(out, Exception):
                raise out
            return out

        await k.start()
        try:
            res = asyncio.ensure_future(k.run("w", None, id=id))
            await expire(id, lambda: state.update(amount=replay))
            await wait_until(lambda: stuck, "the drive stopped")
            await wait_until(lambda: c.refusals, "a refusal")

            async def stopped() -> None:
                # The drive stops: once it is handed over, nothing of the tree
                # changed since the refusal but its drive lease.
                refusal = c.after.get(id)
                self.assertIsNotNone(refusal, "no refusal of the tree")  # type: ignore[attr-defined]
                assert refusal is not None
                now = await c.tree_of(store, id)
                self.assertEqual(refusal.without_drive(), now.without_drive(), "the stopped drive changed the tree")  # type: ignore[attr-defined]
                self.assertIn(stuck_with, stuck[-1])  # type: ignore[attr-defined]
                self.assertNotIn((await k.backend.get(id))["status"], DONE, "the stopped workflow finished")  # type: ignore[attr-defined]
                self.assertEqual(paid.m, {"9007199254740992": 1})  # type: ignore[attr-defined]
                c.rewrite = None
                state["amount"] = BIG1  # the replay asks for what was made

            await expire(id, stopped)
            if rewrite is not None and replay == BIG1:
                # What cannot be checked stays so: the workflow is left to be
                # cancelled.
                await k.cancel(id)
                with self.assertRaises(Cancelled):  # type: ignore[attr-defined]
                    await asyncio.wait_for(res, 30)
            else:
                self.assertEqual(await asyncio.wait_for(res, 30), "paid 9007199254740992")  # type: ignore[attr-defined]
            # Written again and again since, its rows keep the form and digest
            # they were made with.
            if rewrite is not None:
                await self.forms_kept(store.inner, id, rewrite)
            else:
                await self.digested(store.inner, id)
            self.assertEqual(paid.m, {"9007199254740992": 1})  # type: ignore[attr-defined]
            c.verify(self)  # type: ignore[arg-type]
        finally:
            await k.close()

    def test_generations_swap(self) -> None:
        """A run of an id whose earlier run's tree was removed is another: a
        submission is checked with the run there now (ADR 0097, 0099)."""

        async def main() -> None:
            c = Checks()
            clock = Clock()
            k = await self.process(CheckedStore(await self.open_store("swap"), c), keep_finished=MINUTE, now=clock)

            @k.workflow("echo")
            async def echo(ctx, x):
                return "echo " + x

            await k.start()
            try:
                self.assertEqual(await k.run("echo", "first", id="g"), "echo first")  # type: ignore[attr-defined]
                reader = await self.reader("swap")
                first = await reader.get("g")
                clock.now += 2 * MINUTE
                await k.tick()
                self.assertIsNone(await reader.get("g"), "run 1 was not removed")  # type: ignore[attr-defined]
                self.assertEqual(await k.run("echo", "second", id="g"), "echo second")  # type: ignore[attr-defined]
                second = await reader.get("g")
                assert first is not None and second is not None
                self.assertNotEqual(second.generation, first.generation)  # type: ignore[attr-defined]
                self.assertNotEqual(second.input_digest, first.input_digest)  # type: ignore[attr-defined]
                with self.assertRaises(RequestMismatchError) as refused:  # type: ignore[attr-defined]
                    await k.run("echo", "first", id="g")
                self.mismatch_on(refused.exception, "g", "input")
                self.assertEqual(await k.run("echo", "second", id="g"), "echo second")  # type: ignore[attr-defined]
                c.verify(self)  # type: ignore[arg-type]
                await reader.close()
            finally:
                await k.close()

        self.run_async(main)

    def test_confirmed_result_reused(self) -> None:
        """A real call that finished is not made again by a replay in another
        process after this one stopped: its record is checked (by its digest,
        or a row written before the digest by the input it keeps), and its
        result used (ADR 0050, 0099)."""
        for old in (False, True):
            with self.subTest(legacy=old):  # type: ignore[attr-defined]
                self.run_async(lambda: self._confirmed_result_reused(old))

    async def _confirmed_result_reused(self, old: bool) -> None:
        id = f"reuse-{old}"
        c = Checks()
        if old:
            c.rewrite = legacy
        paid = Counts()

        def define(k: Kairo) -> None:
            @k.action("pay")
            def pay(amount, ctx):
                paid.add(str(amount))
                return f"paid {amount}"

            @k.workflow("order")
            async def order(ctx, amount):
                r = await ctx.call("pay", amount)
                ok = await ctx.wait_for("go")
                return r + " " + ok

        k1 = await self.process(CheckedStore(await self.open_store(id), c), owner="p1")
        define(k1)
        await k1.start()
        await k1.submit("order", BIG2, id=id)
        await wait_until(lambda: self._has_child(k1, id, PLAN_WAIT + "go"), "the wait")
        kids = await k1.children(id)
        pay = next(r["run_id"] for r in kids if r["plan"] == PLAN_CALL + "pay")
        await k1.close()
        c.rewrite = None  # the process after: of this SDK
        before = c.reached.get(pay, 0)
        stuck: list[str] = []
        k2 = await self.process(CheckedStore(await self.open_store(id), c), owner="p1",
                                observe=lambda o: stuck.append(o.error or "") if o.kind == RUN_STUCK else None)
        define(k2)
        await k2.start()
        try:
            await k2.signal(id, "go", "ok")

            async def ended() -> bool:
                return (await k2.backend.get(id))["status"] in DONE or bool(stuck)

            # It finishes, or its replay stops (refused): not waited for.
            await wait_until(ended, "the replay's end")
            self.assertEqual(stuck, [], "the replay stopped")  # type: ignore[attr-defined]
            self.assertEqual(await asyncio.wait_for(k2.result(id), 30), "paid 9007199254740993 ok")  # type: ignore[attr-defined]
            self.assertGreater(c.reached.get(pay, 0), before, f"the replay did not reach the call {pay}")  # type: ignore[attr-defined]
            self.assertEqual(paid.m, {"9007199254740993": 1})  # type: ignore[attr-defined]
            self.assertEqual(c.refusals, [])  # type: ignore[attr-defined]
            reader = await self.reader(id)
            if old:
                # Finished by this SDK: still rows of the form before.
                await self.forms_kept(reader, id, legacy)
            else:
                await self.digested(reader, id)
        finally:
            await k2.close()

    @staticmethod
    def _has_child(k: Kairo, id: str, plan: str) -> Callable[[], Any]:
        async def has() -> bool:
            return any(r["plan"] == plan for r in await k.children(id))

        return has()  # type: ignore[return-value]

    def test_rows_without_digest(self) -> None:
        """A run made before the digest (by an older SDK) is checked by the
        input it keeps: a submission of the same request joins it, one of
        another is refused; a digest that is malformed cannot be checked (ADR
        0099). Its row keeps its form however often it is written."""
        cases = [
            ("legacy", legacy),
            ("form 1 without a digest", form(1, "")),
            ("form 1 malformed", form(1, "Z" * 64)),
            ("form 0 with a digest", form(0, "a" * 64)),
            ("unknown form", form(2, "a" * 64)),
        ]
        for name, rewrite in cases:
            with self.subTest(name):  # type: ignore[attr-defined]
                self.run_async(lambda: self._rows_without_digest(name, rewrite))

    async def _rows_without_digest(self, name: str, rewrite: Callable[[RunRow], None]) -> None:
        id = "old-" + name.replace(" ", "-")
        c = Checks()
        c.rewrite = rewrite
        s = CheckedStore(await self.open_store(id), c)
        k = await self.process(s, mode="suspend")

        @k.workflow("hold")
        async def hold(ctx, x):
            return await ctx.wait_for("go")

        await k.start()
        try:
            await k.submit("hold", {"b": 1, "a": [1.50, "x"]}, id=id)
            c.rewrite = None
            await self.forms_kept(s.inner, id, rewrite)
            # The same request, written otherwise.
            same = {"a": [15e-1, "x"], "b": 1.0}
            if name == "legacy":
                with self.assertRaises(Suspended):  # type: ignore[attr-defined]
                    await k.run("hold", same, id=id)
                before = await c.tree_of(s, id)
                with self.assertRaises(RequestMismatchError) as refused:  # type: ignore[attr-defined]
                    await k.run("hold", {"a": 1, "b": 1}, id=id)
                self.mismatch_on(refused.exception, id, "input")
                # Joined, driven, and written since: still of the form before,
                # its digest not written back.
                await self.forms_kept(s.inner, id, rewrite)
            else:
                before = await c.tree_of(s, id)
                with self.assertRaises(RequestUnverifiableError) as unverifiable:  # type: ignore[attr-defined]
                    await k.run("hold", same, id=id)
                e = unverifiable.exception
                self.assertEqual((e.kind, e.run_id), (REQUEST_UNVERIFIABLE, id))  # type: ignore[attr-defined]
                self.assertTrue(e.reason)  # type: ignore[attr-defined]
            self.assertEqual(await c.tree_of(s, id), before, "the run changed")  # type: ignore[attr-defined]
            await k.backend.get(id)  # it is still read
            c.verify(self)  # type: ignore[arg-type]
        finally:
            await k.close()

    def test_driven_with_its_own_input(self) -> None:
        """A submission that joins a run with the same input written
        otherwise does not drive it with its own: the run goes on with the
        input of its start, whoever drives it (ADR 0099, decision 1)."""

        async def main() -> None:
            clock = Clock()
            k = await self.process(await self.open_store("own"), mode="suspend", lease_ms=MINUTE, now=clock)
            inputs: list[str] = []  # what each drive was given

            @k.workflow("raw")
            async def raw(ctx, x):
                inputs.append(json.dumps(x))
                if len(inputs) == 1:
                    raise WorkflowRetryError("drive me again")
                return json.dumps(x)

            await k.start()
            try:
                started = {"n": 1.0, "s": "A"}
                with self.assertRaises(Suspended):  # type: ignore[attr-defined]
                    await k.run("raw", started, id="own")
                clock.now += 2 * MINUTE  # its lease, given up, expires
                out = await k.run("raw", {"s": "A", "n": 1}, id="own")
                # Every drive after the first is of the run's own input; one
                # more may have begun meanwhile (the retry the first asked for).
                self.assertEqual(out, json.dumps(started))  # type: ignore[attr-defined]
                self.assertGreaterEqual(len(inputs), 2)  # type: ignore[attr-defined]
                for i, x in enumerate(inputs):
                    self.assertEqual(x, json.dumps(started), f"drive {i + 1} was given {x}")  # type: ignore[attr-defined]
            finally:
                await k.close()

        self.run_async(main)

    def test_result_is_of_the_run_checked(self) -> None:
        """A submission checked with a finished run is given that run's
        result, or none: if, right after its check, the run's tree is removed
        and another run of the id finishes with another input, run does not
        return that run's result (ADR 0097, 0099): the run it was checked
        with finished, and its result is no longer kept (ResultLostError).
        In wait and suspend mode; replaced right after the check, or after
        the read run makes then (#216's review, 1)."""
        for mode in ("wait", "suspend"):
            for after_read in (False, True):
                with self.subTest(mode=mode, after_read=after_read):  # type: ignore[attr-defined]
                    self.run_async(lambda: self._result_is_of_the_run_checked(mode, after_read))

    async def _result_is_of_the_run_checked(self, mode: str, after_read: bool) -> None:
        name = mode + ("-after-read" if after_read else "")
        id = "checked-" + name
        hooked = Hooked(await self.open_store(id), id, after_read)

        async def define(store: Any) -> Kairo:
            k = await self.process(store, mode=mode)

            @k.workflow("echo")
            async def echo(ctx, x):
                return "echo " + x

            await k.start()
            return k

        k = await define(hooked)
        other = await define(await self.open_store(id))
        try:
            self.assertEqual(await k.run("echo", "first", id=id), "echo first")  # type: ignore[attr-defined]
            errors: list[str] = []

            async def then() -> None:
                # Run 1's tree removed; run 2 of the id, of another input, made
                # and finished by another process.
                await hooked.inner.remove_finished(int(time.time() * 1000) + 3600_000, 100)
                try:
                    got = await other.run("echo", "second", id=id)
                    if got != "echo second":
                        errors.append(f"run 2: {got}")
                except Exception as e:
                    errors.append(f"run 2: {e!r}")

            hooked.then = then
            hooked.armed = True

            async def submission() -> Any:
                SUBMISSION.set(True)
                hooked.task = asyncio.current_task()  # this task itself, not those it starts
                return await k.run("echo", "first", id=id)

            # Replaced by the submission's own transaction or read, after which
            # its result is read: of the run it was checked with, gone. Only
            # ResultLostError will do: no result, None included.
            try:
                got = await asyncio.ensure_future(submission())
            except ResultLostError:
                pass
            else:
                self.fail(f"replaced at {hooked.by}, the submission was given {got!r}, not ResultLostError")  # type: ignore[attr-defined]
            self.assertFalse(hooked.armed, "the run was not replaced")  # type: ignore[attr-defined]
            self.assertEqual(errors, [])  # type: ignore[attr-defined]
        finally:
            await k.close()
            await other.close()

    def test_result_is_never_of_another_run(self) -> None:
        """Replaced at another task's read of the run (a wake on a NOTIFY of
        PostgreSQL, #219's CI), the submission may have read its own run's
        result first: given that (run 1's), or ResultLostError; never run
        2's result (ADR 0097, 0099)."""
        self.run_async(self._result_is_never_of_another_run)

    async def _result_is_never_of_another_run(self) -> None:
        id = "never-another"
        hooked = Hooked(await self.open_store(id), id, True, anyone=True)

        async def define(store: Any) -> Kairo:
            k = await self.process(store, mode="wait")

            @k.workflow("echo")
            async def echo(ctx, x):
                return "echo " + x

            await k.start()
            return k

        k = await define(hooked)
        other = await define(await self.open_store(id))
        background: list[Any] = []
        inner_with_run = hooked.with_run

        async def with_run(run_id: str, fn: Callable[[RunRow | None], Any]) -> Any:
            out = await inner_with_run(run_id, fn)
            if hooked.found and hooked.armed and not background:
                # Another task reads the run first, and replaces it.
                background.append(asyncio.ensure_future(hooked.get(run_id)))
                await asyncio.sleep(0)
            return out

        hooked.with_run = with_run  # type: ignore[method-assign]
        try:
            self.assertEqual(await k.run("echo", "first", id=id), "echo first")  # type: ignore[attr-defined]

            async def then() -> None:
                await hooked.inner.remove_finished(int(time.time() * 1000) + 3600_000, 100)
                self.assertEqual(await other.run("echo", "second", id=id), "echo second")  # type: ignore[attr-defined]

            hooked.then = then
            hooked.armed = True
            lost = False
            try:
                got: Any = await k.run("echo", "first", id=id)
            except ResultLostError:
                lost, got = True, None
            for b in background:
                await b
            self.assertFalse(hooked.armed, "the run was not replaced")  # type: ignore[attr-defined]
            # Run 1's result (read before the replacement), or ResultLostError;
            # nothing else, None included.
            self.assertTrue(lost or got == "echo first", f"replaced at {hooked.by}, the submission was given {got!r}")  # type: ignore[attr-defined]
        finally:
            await k.close()
            await other.close()

    # ---- sdk/go/identity_internal_test.go ----

    def test_losing_start_is_checked(self) -> None:
        """The submission that lost the race to make a run is checked with the
        run it then finds, in a transaction of its own: refused if that run
        is of another input, not taken as its own (ADR 0099, decision 2)."""
        for same in (False, True):
            with self.subTest(same=same):  # type: ignore[attr-defined]
                self.run_async(lambda: self._losing_start_is_checked(same))

    async def _losing_start_is_checked(self, same: bool) -> None:
        name = f"losing-{same}"
        other = await self.process(await self.open_store(name), mode="suspend")
        racing = Racing(await self.open_store(name), "same")
        k = await self.process(racing, mode="suspend")
        for x in (other, k):

            @x.workflow("hold")
            async def hold(ctx, _):
                return await ctx.wait_for("go")

            await x.start()
        try:

            async def first() -> None:
                await other.submit("hold", "first", id="same")

            racing.other = first
            racing.armed = True
            if same:
                await k.submit("hold", "first", id="same")
            else:
                with self.assertRaises(RequestMismatchError) as refused:  # type: ignore[attr-defined]
                    await k.submit("hold", "second", id="same")
                self.mismatch_on(refused.exception, "same", "input")
            self.assertFalse(racing.armed, "the race was not lost")  # type: ignore[attr-defined]
            row = await racing.inner.get("same")
            self.assertEqual(json.loads(row.input)["input"], "first")  # type: ignore[attr-defined, union-attr]
        finally:
            await k.close()
            await other.close()

    def test_every_run_keeps_its_digest(self) -> None:
        """Every run is made with the digest of its request (ADR 0099,
        decision 6): a workflow's (submitted, a child, attached from outside),
        an action call's (with its destination), a builtin's, a wait's
        (reached, or made by a signal sent ahead of it)."""

        async def main() -> None:
            store = await self.open_store("every")
            k = await self.process(store)

            @k.action("pay")
            def pay(x, ctx):
                return "paid"

            @k.workflow("kid")
            async def kid(ctx, x):
                return len(x)

            @k.workflow("w")
            async def w(ctx, x):
                await ctx.call("pay", x, destination="eu")
                await ctx.now()
                await ctx.workflow("kid", [1, 2])
                await ctx.wait_for("first")
                await ctx.wait_for("early")
                return await ctx.wait_for("late", timeout=3600)

            await k.start()
            try:
                await k.submit("w", {"amount": 12.50, "who": "<a&b>"}, id="d")
                await wait_until(lambda: self._has_child(k, "d", PLAN_WAIT + "first"), "the first wait")
                await k.signal("d", "early", "x")  # ahead of its wait: the signal makes the wait's run
                await k.signal("d", "first", "x")
                await wait_until(lambda: self._has_child(k, "d", PLAN_WAIT + "late@3600000"), "the last wait")
                await k.submit("kid", [3], id="attached", parent="d")
                kinds = set()
                for t in await store.tree("d") or []:
                    r = t.run
                    kind, name, dest, text, ok = row_request(r.plan, r.workflow, r.input)
                    self.assertTrue(ok, f"{r.id}: unreadable")  # type: ignore[attr-defined]
                    want = input_digest(kind, name, dest, text or "")
                    self.assertEqual((r.input_digest_version, r.input_digest), (1, want), f"{r.id} ({kind} {name})")  # type: ignore[attr-defined]
                    kinds.add(f"{kind} {name}")
                for x in ("workflow w", "action pay", "action kairo.now", "workflow kid", "wait first", "wait early", "wait late"):
                    self.assertIn(x, kinds)  # type: ignore[attr-defined]
                attached = await store.get("attached")
                self.assertEqual((attached.input_digest_version, attached.input_digest),  # type: ignore[attr-defined, union-attr]
                                 (1, new_request(REQUEST_WORKFLOW, "kid", None, "[3]").digest))
            finally:
                await k.close()

        self.run_async(main)

    def test_input_without_canonical_form_is_rejected(self) -> None:
        """An input with no canonical form (NaN; a value that is not JSON; a
        request whose name is not Unicode text) is not submitted or called:
        nothing is made (ADR 0099, decision 3)."""

        async def main() -> None:
            store = await self.open_store("rejected")
            k = await self.process(store, mode="suspend")

            @k.action("pay")
            def pay(x, ctx):
                return "paid"

            call_err: list[BaseException] = []

            @k.workflow("w")
            async def w(ctx, x):
                try:
                    return await ctx.call("pay", float("nan"))
                except BaseException as e:
                    call_err.append(e)
                    raise

            @k.workflow("bad\ud800")
            async def bad(ctx, x):
                return None

            await k.start()
            try:
                with self.assertRaises(InputError) as nan:  # type: ignore[attr-defined]
                    await k.submit("w", float("nan"), id="nan")
                self.assertEqual(nan.exception.kind, INVALID_JSON)  # type: ignore[attr-defined]
                with self.assertRaises(InputError) as bad_name:  # type: ignore[attr-defined]
                    await k.submit("bad\ud800", None, id="bad")
                self.assertEqual(bad_name.exception.kind, REQUEST_NOT_UNICODE)  # type: ignore[attr-defined]
                with self.assertRaises(TypeError):  # type: ignore[attr-defined]
                    await k.submit("w", object(), id="object")
                for id in ("nan", "bad", "object"):
                    self.assertIsNone(await store.get(id), f"{id} was made")  # type: ignore[attr-defined]
                await k.submit("w", None, id="calls")
                self.assertTrue(call_err and isinstance(call_err[0], InputError) and call_err[0].kind == INVALID_JSON, call_err)  # type: ignore[attr-defined]
                self.assertEqual(await store.children("calls"), [], "a call was made")  # type: ignore[attr-defined]
            finally:
                await k.close()

        self.run_async(main)

    # ---- the regressions of #216's reviews ----

    async def strip_generations(self, name: str, *ids: str) -> None:
        """Runs made before generations (ADR 0097): none on the rows, their
        timers and leases."""
        marks = ", ".join("?" for _ in ids)
        await self.sql(name, f"UPDATE {{p}}run SET generation = NULL, parent_generation = NULL WHERE id IN ({marks})", ids)
        await self.sql(name, f"UPDATE {{p}}timer SET generation = NULL WHERE run IN ({marks})", ids)
        await self.sql(name, f"UPDATE {{p}}lease SET generation = NULL WHERE run IN ({marks})", ids)

    async def hold_process(self, name: str) -> tuple[Kairo, Any]:
        store = await self.open_store(name)
        k = await self.process(store, mode="suspend")

        @k.workflow("hold")
        async def hold(ctx, _):
            return await ctx.wait_for("go")

        await k.start()
        return k, store

    def test_refused_attached_child_changes_no_generation(self) -> None:
        """A submission with a parent that a child made before generations
        refuses changes nothing: not its parent's generation either (the
        parent is given one only for a run to be made under it), nor the
        child's (ADR 0097, 0099; #216's review, 2)."""

        async def main() -> None:
            k, store = await self.hold_process("attached")
            try:
                await k.submit("hold", None, id="parent")
                await k.submit("hold", "a", id="child", parent="parent")
                await self.strip_generations("attached", "parent", "child")
                before = await self.dump("attached")
                with self.assertRaises(RequestMismatchError) as refused:  # type: ignore[attr-defined]
                    await k.submit("hold", "b", id="child", parent="parent")
                self.assertEqual(refused.exception.run_id, "child")  # type: ignore[attr-defined]
                self.assertEqual(await self.dump("attached"), before, "the refusal changed the store")  # type: ignore[attr-defined]
                # A new child under the parent: the parent is given its
                # generation then, and the child made under it.
                await k.submit("hold", "c", id="child-2", parent="parent")
                p, c = await store.get("parent"), await store.get("child-2")
                self.assertTrue(p.generation and c.parent_generation == p.generation, (p, c))  # type: ignore[attr-defined, union-attr]
            finally:
                await k.close()

        self.run_async(main)

    def test_refusals_of_an_old_child_change_nothing(self) -> None:
        """Every refusal of a submission of a child made before generations
        leaves the store as it was: of another input, under another parent,
        under a parent that can no longer have it. Not a generation is given,
        to the child or its parent (ADR 0065, 0097, 0099; #216's review, 7)."""
        cases: list[tuple[str, str, dict[str, Any], str, type[BaseException]]] = [
            ("another input", "b", {"id": "c", "parent": "p"}, "", RequestMismatchError),
            ("another parent", "a", {"id": "c", "parent": "q"}, "", ParentUnavailableError),
            ("its parent finished", "a", {"id": "c"}, "UPDATE {p}run SET status = 'completed' WHERE id = 'p'", ParentUnavailableError),
        ]
        for name, x, opts, prepare, want in cases:
            with self.subTest(name):  # type: ignore[attr-defined]
                self.run_async(lambda: self._refusal_of_an_old_child(name, x, opts, prepare, want))

    async def _refusal_of_an_old_child(self, name: str, x: str, opts: dict[str, Any], prepare: str, want: type[BaseException]) -> None:
        db = "old-child-" + name.replace(" ", "-")
        k, _ = await self.hold_process(db)
        try:
            for id in ("p", "q"):
                await k.submit("hold", "x", id=id)
            await k.submit("hold", "a", id="c", parent="p")
            await self.strip_generations(db, "p", "q", "c")
            if prepare:
                await self.sql(db, prepare)
            before = await self.dump(db)
            with self.assertRaises(want):  # type: ignore[attr-defined]
                await k.submit("hold", x, **opts)
            self.assertEqual(await self.dump(db), before, "the refusal changed the store")  # type: ignore[attr-defined]
        finally:
            await k.close()

    def test_reach_is_published_once_checked(self) -> None:
        """A replay's reach of a call is published once the call is checked
        with its request, or made: not before. Stopped just before its check,
        the call may not be recovered; refused, it never may, not even in the
        transaction that refused it, before it rolled back; a call checked,
        or made, may as before (ADR 0062, 0099; #216's review, 3)."""
        for name, replay, match in (("mismatch", BIG2, False), ("match", BIG1, True)):
            with self.subTest(name):  # type: ignore[attr-defined]
                self.run_async(lambda: self._reach_is_published_once_checked(name, replay, match))

    async def _reach_is_published_once_checked(self, name: str, replay: int, match: bool) -> None:
        clock = Clock()
        gate = Gate(await self.open_store("published-" + name))
        k = await self.process(gate, mode="suspend", lease_ms=MINUTE, now=clock)
        rt = k._rt
        assert rt is not None
        out1 = threading.Event()  # the step of the call w2 makes runs
        go = threading.Event()

        @k.action("pay")
        def pay(amount, ctx):
            if amount == 1:
                out1.set()
                go.wait(60)  # a call that is out
            return f"paid {amount}"

        state = {"amount": BIG1, "drives": 0}

        @k.workflow("w")
        async def w(ctx, _):
            out = await ctx.call("pay", state["amount"])
            state["drives"] += 1
            if state["drives"] == 1:
                raise WorkflowRetryError("replay me")
            return out

        @k.workflow("w2")
        async def w2(ctx, _):
            return await ctx.call("pay", 1)

        await k.start()
        try:
            with self.assertRaises(Suspended):  # type: ignore[attr-defined]
                await k.run("w", None, id="w")
            pay_id = _call_id("w", PLAN_CALL + "pay", BIG1, 0)
            w_gen = (await gate.inner.get("w")).generation  # type: ignore[union-attr]
            # In the transaction that checks the call, refused, the reach is
            # never published, not even until the store rolls back: another
            # task could recover the call meanwhile.
            seen = {"refused": False, "published_refused": False}

            def in_tx(err: BaseException | None) -> None:
                if isinstance(err, RequestRefusedError):
                    seen["refused"] = True
                if err is not None and rt.reached_by(pay_id, w_gen):
                    seen["published_refused"] = True

            gate.in_tx = in_tx
            state["amount"] = replay
            gate.id = pay_id
            gate.armed = True
            clock.now += 2 * MINUTE  # its lease, given up, expires
            res = asyncio.ensure_future(k.run("w", None, id="w"))
            entered = asyncio.ensure_future(gate.entered.wait())
            await asyncio.wait({res, entered}, return_when=asyncio.FIRST_COMPLETED)
            if not entered.done():
                entered.cancel()
                self.fail(f"the replay returned before it reached the call: {res.exception() or res.result()!r}")  # type: ignore[attr-defined]
            self.assertFalse(rt.reached_by(pay_id, w_gen), "before its check: reached")  # type: ignore[attr-defined]
            gate.release.set()
            try:
                out: Any = await asyncio.wait_for(res, 30)
                err: BaseException | None = None
            except Exception as e:
                out, err = None, e
            # The retry the first drive asked for may drive w too, and hold its
            # drive lease: run then raises Suspended, and that drive is the
            # one that reaches the call.
            if match:
                if isinstance(err, Suspended):
                    await wait_until(self._finished(k, "w"), "w completed")
                    r = await gate.inner.get("w")
                    self.assertEqual(r.output, json.dumps("paid 9007199254740992"))  # type: ignore[attr-defined, union-attr]
                    return
                self.assertEqual((out, err), ("paid 9007199254740992", None))  # type: ignore[attr-defined]
                return
            self.assertIsInstance(err, (RequestMismatchError, Suspended), repr(err))  # type: ignore[attr-defined]
            await wait_until(lambda: seen["refused"], "the refusal")
            self.assertFalse(seen["published_refused"], "refused: the reach was published in the transaction that refused the call")  # type: ignore[attr-defined]
            self.assertFalse(rt.reached_by(pay_id, w_gen), "refused: reached")  # type: ignore[attr-defined]
            # A call made (by another run): reached, while it is out.
            res2 = asyncio.ensure_future(k.run("w2", None, id="w2"))
            made = _call_id("w2", PLAN_CALL + "pay", 1, 0)
            await wait_until(lambda: out1.is_set() or res2.done(), "w2's call")
            self.assertFalse(res2.done(), "w2 returned before its call's step ran")  # type: ignore[attr-defined]
            w2_gen = (await gate.inner.get("w2")).generation  # type: ignore[union-attr]
            # Published once its transaction committed, before its step was
            # carried out: so while the step runs.
            self.assertTrue(rt.reached_by(made, w2_gen), "a call made, its step running: its reach is not published")  # type: ignore[attr-defined]
            go.set()
            await asyncio.gather(res2, return_exceptions=True)
        finally:
            gate.release.set()
            go.set()
            await k.close()

    def test_replay_checks_the_records(self) -> None:
        """replay checks the records it reaches as a drive does (ADR 0099):
        one made for another request is not used; the evaluation stops at it,
        and nothing is written (#216's review, 4)."""

        async def main() -> None:
            k = await self.process(await self.open_store("replay-checks"), mode="suspend")
            state = {"amount": BIG1}

            @k.action("pay")
            def pay(amount, ctx):
                return f"paid {amount}"

            @k.workflow("w")
            async def w(ctx, _):
                return await ctx.call("pay", state["amount"])

            await k.start()
            try:
                self.assertEqual(await k.run("w", None, id="w"), "paid 9007199254740992")  # type: ignore[attr-defined]
                before = await self.dump("replay-checks")
                state["amount"] = BIG2
                res = await k.replay("w")
                self.assertEqual(res.outcome, "boundary", res)  # type: ignore[attr-defined]
                assert res.boundary is not None
                self.assertEqual((res.boundary.status, res.output), ("mismatch", None))  # type: ignore[attr-defined]
                self.assertIsInstance(res.error, ReplayBoundaryError)  # type: ignore[attr-defined]
                self.assertIsInstance(res.error.cause, RequestMismatchError)  # type: ignore[attr-defined, union-attr]
                self.assertIsInstance(res.error.__cause__, RequestMismatchError)  # type: ignore[attr-defined, union-attr]
                self.assertEqual(await self.dump("replay-checks"), before, "the replay wrote")  # type: ignore[attr-defined]
                state["amount"] = BIG1
                res = await k.replay("w")
                self.assertEqual((res.outcome, res.output), ("completed", "paid 9007199254740992"))  # type: ignore[attr-defined]
            finally:
                await k.close()

        self.run_async(main)

    def test_input_is_made_json_once(self) -> None:
        """A call's, a child's or a submission's input is made JSON once: its
        id, its row's input, its digest and what its handler (or function)
        gets are all of that text, even for a value that is JSON otherwise
        each time it is made (ADR 0099; #216's review, 5)."""

        async def main() -> None:
            store = await self.open_store("once")
            k = await self.process(store, mode="suspend")
            got: dict[str, Any] = {}

            @k.action("pay")
            def pay(amount, ctx):
                got["pay"] = amount
                return "paid"

            @k.workflow("kid")
            async def kid(ctx, amount):
                got["kid"] = amount
                return ""

            drifts = [Drifting(), Drifting(), Drifting()]

            @k.workflow("w")
            async def w(ctx, _):
                await ctx.call("pay", drifts[0])
                return await ctx.workflow("kid", drifts[1])

            await k.start()
            try:
                await k.run("w", drifts[2], id="w")
                first = {"n": BIG1}
                text = json.dumps(first)
                for id, kind, name, drift in (
                    (_call_id("w", PLAN_CALL + "pay", first, 0), REQUEST_ACTION, "pay", drifts[0]),
                    (_call_id("w", "kairo.workflow/kid", first, 0), REQUEST_WORKFLOW, "kid", drifts[1]),
                    ("w", REQUEST_WORKFLOW, "w", drifts[2]),
                ):
                    row = await store.get(id)
                    self.assertIsNotNone(row, f"no run {id} (made JSON {drift.calls} times)")  # type: ignore[attr-defined]
                    assert row is not None
                    _, _, _, kept, ok = row_request(row.plan, row.workflow, row.input)
                    self.assertTrue(ok and json.loads(kept or "") == first, f"{id} keeps {row.input}")  # type: ignore[attr-defined]
                    self.assertEqual(row.input_digest, new_request(kind, name, None, text).digest, f"{id}: its digest is not its input's")  # type: ignore[attr-defined]
                    self.assertEqual(drift.calls, 1, f"{id}: made JSON {drift.calls} times")  # type: ignore[attr-defined]
                self.assertEqual(got, {"pay": first, "kid": first})  # type: ignore[attr-defined]
            finally:
                await k.close()

        self.run_async(main)

    def test_reach_is_published_after_commit(self) -> None:
        """A reach is published once the transaction that checked or made the
        call has committed (ADR 0062, 0099): not while it may still roll
        back, when another process's call of the id, of another request,
        could be recovered for it; and before the call it made can settle
        (#216's review, 6)."""

        async def main() -> None:
            loser = Loser(await self.open_store("loser"), "p/call")
            k = await self.process(loser, mode="suspend")
            rt = k._rt
            assert rt is not None
            seen: list[bool] = []  # whether the reach was published, as each handler ran

            @k.action("pay", effect="unprotected")
            def pay(x, ctx):
                seen.append(rt.reached_by("p/pay", "g"))
                return "paid"

            await k.start()
            try:
                await self.sql("loser", "INSERT INTO {p}run (id, plan, hash, state, status, seq, created_at, updated_at, workflow, generation) "
                               "VALUES ('p', 'kairo.workflow', 'h', ?, 'running', 0, 1, 1, 'w', 'g')", (b"",))
                await k._plan(PLAN_WAIT + "go", {"kind": "wait", "id": "w", "signal": "go"})
                # Losing to another process's call of another input: not
                # reached while its transaction is not committed, and refused.
                advance: list[bool] = []
                winner = new_request(REQUEST_WAIT, "go", None, "1").digest

                async def then() -> None:
                    await self.sql("loser", "INSERT INTO {p}run (id, plan, hash, state, input, status, seq, created_at, updated_at, parent, "
                                   "generation, parent_generation, input_digest_version, input_digest) VALUES ('p/call', 'kairo.wait/go', 'h', ?, "
                                   "'{\"in\":1}', 'running', 0, 1, 1, 'p', 'winner', 'g', 1, ?)", (b"", winner))
                    advance.append(rt.reached_by("p/call", "g"))

                loser.then = then
                with self.assertRaises(RequestMismatchError):  # type: ignore[attr-defined]
                    await k._call_run(PLAN_WAIT + "go", {"kind": "wait", "id": "w", "signal": "go"}, None, "p/call", "p", "", "g", "null")
                self.assertEqual(advance, [False], "the winner's call before the loser rolled back")  # type: ignore[attr-defined]
                self.assertFalse(rt.reached_by("p/call", "g"), "reached after the refusal")  # type: ignore[attr-defined]
                # Made: published once committed, before its step settles it.
                self.assertEqual(await k._call_run(PLAN_CALL + "pay", None, 1, "p/pay", "p", "", "g", "1"), "paid")  # type: ignore[attr-defined]
                self.assertEqual(seen, [True], "the reach, as its step ran")  # type: ignore[attr-defined]
                self.assertFalse(rt.reached_by("p/pay", "g"), "still reached once the call returned")  # type: ignore[attr-defined]
            finally:
                await k.close()

        self.run_async(main)

    def test_replay_is_of_the_run_it_read(self) -> None:
        """replay uses the records of the run of the id it read first, and only
        those: if, meanwhile, the run's tree is removed and another run of the
        id made (of the same input: its calls have the same digests), its
        records are not mixed in; the evaluation stops (ADR 0097, 0099;
        #216's review, 8)."""

        async def main() -> None:
            swap = SwapOnRead(await self.open_store("mix"), "w")

            async def open(store: Any, receipt: str) -> Kairo:
                k = await self.process(store)

                @k.action("pay")
                def pay(x, ctx):
                    return receipt

                @k.workflow("order")
                async def order(ctx, x):
                    return await ctx.call("pay", x)

                await k.start()
                return k

            a, b = await open(swap, "receipt1"), await open(await self.open_store("mix"), "receipt2")
            try:
                self.assertEqual(await a.run("order", "same", id="w"), "receipt1")  # type: ignore[attr-defined]
                errors: list[str] = []

                async def then() -> None:
                    n = await swap.inner.remove_finished(1 << 60, 10)
                    if n != 1:
                        errors.append(f"removing run 1: {n}")
                    got = await b.run("order", "same", id="w")
                    if got != "receipt2":
                        errors.append(f"run 2: {got}")

                swap.then = then
                token = REPLAYING.set(True)
                try:
                    res = await a.replay("w")
                finally:
                    REPLAYING.reset(token)
                self.assertIsNone(swap.then, "the run was not made again")  # type: ignore[attr-defined]
                self.assertEqual(errors, [])  # type: ignore[attr-defined]
                self.assertEqual(res.outcome, "boundary", res)  # type: ignore[attr-defined]
                assert res.boundary is not None
                self.assertEqual((res.boundary.status, res.output), ("missing", None))  # type: ignore[attr-defined]
            finally:
                await a.close()
                await b.close()

        self.run_async(main)

    def test_replay_gives_the_calls_reached_in_parallel(self) -> None:
        """replay's outcome has every call the evaluation reached, those read
        in parallel with the one it stopped at included, whichever read was
        answered first: here the read of the call recorded is answered only
        after the evaluation stopped at the other's missing record."""

        async def main() -> None:
            hold = HoldFirstRead(await self.open_store("parallel-replay"), "w/")
            k = await self.process(hold, mode="suspend")
            state = {"parallel": False}

            @k.action("pay")
            def pay(x, ctx):
                return f"paid {x}"

            @k.workflow("pair")
            async def pair(ctx, _):
                if not state["parallel"]:
                    await ctx.call("pay", 1)
                    raise WorkflowRetryError("the process stops")
                try:
                    return list(await asyncio.gather(ctx.call("pay", 1), ctx.call("pay", 2)))
                finally:
                    hold.release()  # the evaluation has stopped

            await k.start()
            try:
                with self.assertRaises(Suspended):  # type: ignore[attr-defined]
                    await k.run("pair", None, id="w")
                state["parallel"] = True
                token = REPLAYING.set(True)
                try:
                    res = await k.replay("w")
                finally:
                    REPLAYING.reset(token)
                self.assertEqual(res.outcome, "boundary", res)  # type: ignore[attr-defined]
                assert res.boundary is not None
                self.assertEqual((res.boundary.input, res.boundary.status), (2, "missing"))  # type: ignore[attr-defined]
                # By input: the order the reads were answered in is not the
                # calls'.
                self.assertEqual({c.input: (c.status, c.output) for c in res.calls}, {1: ("completed", "paid 1"), 2: ("missing", None)})  # type: ignore[attr-defined]
                self.assertEqual(len(res.calls), 2, res.calls)  # type: ignore[attr-defined]
            finally:
                await k.close()

        self.run_async(main)

    def test_call_result_is_of_the_call_checked(self) -> None:
        """A call a replay reached and checked gives its result, not that of
        another run of its id made after the check (ADR 0097, 0099)."""

        async def main() -> None:
            clock = Clock()
            after = AfterCheck(await self.open_store("call-checked"))
            k = await self.process(after, mode="suspend", lease_ms=MINUTE, now=clock)
            rt = k._rt
            assert rt is not None
            paid = {"n": 0}

            @k.action("pay", effect="unprotected")
            def pay(x, ctx):
                paid["n"] += 1
                return f"paid #{paid['n']}"

            # What each drive's call gave: the drive that checked the call is
            # the one judged (a later drive may check the call made again, of
            # the same request under the same run, and take it).
            gave: dict[int, str] = {}
            drives = {"n": 0}

            @k.workflow("w")
            async def w(ctx, _):
                drives["n"] += 1
                d = drives["n"]
                DRIVE.set(d)
                try:
                    out = await ctx.call("pay", 1)
                    gave[d] = repr(out)
                except Exception as e:
                    gave[d] = f"error {e!r}"
                    raise
                if d == 1:
                    raise WorkflowRetryError("replay me")
                return out

            await k.start()
            try:
                with self.assertRaises(Suspended):  # type: ignore[attr-defined]
                    await k.run("w", None, id="w")
                pay_id = _call_id("w", PLAN_CALL + "pay", 1, 0)
                checked_by: list[int] = []

                async def then() -> None:
                    # Right after the replay checked it, the call's run is made
                    # again: another run of its id, with another result. The
                    # drive that checked it is the one whose context the store
                    # was called in.
                    checked_by.append(DRIVE.get())
                    w_row = await after.inner.get("w")
                    for t in ("run", "event", "lease", "timer"):
                        await self.sql("call-checked", f"DELETE FROM {{p}}{t} WHERE {'id' if t == 'run' else 'run'} = ?", (pay_id,))
                    await rt.run(PLAN_CALL + "pay", {"in": 1}, run_id=pay_id, parent="w", parent_gen=w_row.generation,  # type: ignore[union-attr]
                                 request=call_request(PLAN_CALL + "pay", "1"))
                    await rt.idle()

                after.id, after.then = pay_id, then
                clock.now += 2 * MINUTE
                try:
                    await k.run("w", None, id="w")
                except Exception:
                    pass
                self.assertIsNone(after.then, "the call was not checked")  # type: ignore[attr-defined]
                # The drive that checked the call may still be returning from
                # it when another drive's run has returned.
                await wait_until(lambda: checked_by and checked_by[0] in gave, "the checking drive's call")
                g = gave[checked_by[0]]
                # Not another run's result, nor any result: the run it checked
                # is gone.
                self.assertTrue(g.startswith("error StaleRunError"), f"drive {checked_by[0]}, which checked the call, was given {g}")  # type: ignore[attr-defined]
            finally:
                await k.close()

        self.run_async(main)

    def test_call_waited_for_is_the_call_checked(self) -> None:
        """Waiting for a call, a drive takes its outcome only: another run of
        the call's id, made while it waited, is not it (ADR 0097, 0099)."""

        async def main() -> None:
            store = await self.open_store("call-waited")
            k = await self.process(store)
            rt = k._rt
            assert rt is not None
            gate = threading.Event()
            paid = {"n": 0}
            lock = threading.Lock()

            @k.action("pay", effect="unprotected")
            def pay(x, ctx):
                with lock:
                    paid["n"] += 1
                    n = paid["n"]
                if n == 1:
                    gate.wait(60)
                return f"paid #{n}"

            got: asyncio.Future[Any] = asyncio.get_running_loop().create_future()

            @k.workflow("w")
            async def w(ctx, _):
                try:
                    out = await ctx.call("pay", 1)
                except BaseException as e:
                    if not got.done():
                        got.set_result(e)
                    raise
                if not got.done():
                    got.set_result(out)
                return out

            await k.start()
            try:
                await k.submit("w", None, id="w")
                pay_id = _call_id("w", PLAN_CALL + "pay", 1, 0)
                await wait_until(lambda: paid["n"] == 1, "the first attempt")
                # The call's run made again while the drive waits for it, and
                # finished.
                w_row = await store.get("w")
                for t in ("run", "event", "lease", "timer"):
                    await self.sql("call-waited", f"DELETE FROM {{p}}{t} WHERE {'id' if t == 'run' else 'run'} = ?", (pay_id,))
                await rt.run(PLAN_CALL + "pay", {"in": 1}, run_id=pay_id, parent="w", parent_gen=w_row.generation,  # type: ignore[union-attr]
                             request=call_request(PLAN_CALL + "pay", "1"))
                # What the drive's call gives, once the other run settled.
                c = await asyncio.wait_for(got, 30)
                self.assertIsInstance(c, StaleRunError, repr(c))  # type: ignore[attr-defined]
            finally:
                gate.set()
                await k.close()

        self.run_async(main)

    def test_generated_id_found_taken_is_tried_again(self) -> None:
        """A run whose id is generated is not checked with a run of the id
        found taken (another's): a new id is tried (ADR 0099)."""

        async def main() -> None:
            k, store = await self.hold_process("generated")
            try:
                await k.submit("hold", "theirs", id="taken")
                before = await self.dump("generated")
                ids = iter(["taken", "fresh"])
                with unittest.mock.patch("kairo_sdk.workflow.uuid.uuid4", lambda: next(ids)):
                    got = await k.submit("hold", "mine")
                self.assertEqual(got, "fresh")  # type: ignore[attr-defined]
                self.assertEqual([r for r in await self.dump("generated") if r[1] == "taken"], [r for r in before if r[1] == "taken"])  # type: ignore[attr-defined]
                self.assertEqual(json.loads((await store.get("fresh")).input)["input"], "mine")  # type: ignore[attr-defined, union-attr]
            finally:
                await k.close()

        self.run_async(main)

    def test_suspended_by_a_refusal_tells_both(self) -> None:
        """Suspend mode: a drive stopped at a call made for another request
        raises what is both a Suspended (it stopped) and the
        RequestMismatchError it stopped for (ADR 0099)."""

        async def main() -> None:
            clock = Clock()
            k = await self.process(await self.open_store("both"), mode="suspend", lease_ms=MINUTE, now=clock)
            state = {"amount": BIG1, "drives": 0}

            @k.action("pay")
            def pay(amount, ctx):
                return f"paid {amount}"

            @k.workflow("w")
            async def w(ctx, _):
                try:
                    out = await ctx.call("pay", state["amount"])
                except Exception:
                    out = None  # even caught, it stops
                state["drives"] += 1
                if state["drives"] == 1:
                    raise WorkflowRetryError("replay me")
                return out

            await k.start()
            try:
                with self.assertRaises(Suspended):  # type: ignore[attr-defined]
                    await k.run("w", None, id="w")
                state["amount"] = BIG2
                clock.now += 2 * MINUTE
                with self.assertRaises(Suspended) as stopped:  # type: ignore[attr-defined]
                    await k.run("w", None, id="w")
                e = stopped.exception
                self.assertIsInstance(e, RequestMismatchError, repr(e))  # type: ignore[attr-defined]
                self.assertEqual((e.kind, e.differs), (REQUEST_MISMATCH, ["input"]))  # type: ignore[attr-defined, union-attr]
            finally:
                await k.close()

        self.run_async(main)


# ---- stores of the cases ----

#: Set in the task of the replay under test: its reads told apart from the
#: reads of the drives that run beside it.
REPLAYING: contextvars.ContextVar[bool] = contextvars.ContextVar("replaying", default=False)
#: The drive (its number) a store operation is made in.
DRIVE: contextvars.ContextVar[int] = contextvars.ContextVar("drive", default=0)


class Drifting(dict):  # type: ignore[type-arg]
    """JSON that changes each time it is made: {"n": 9007199254740992}, then
    {"n": 9007199254740993}, ... (json.dumps takes a dict subclass's items)."""

    def __init__(self) -> None:
        super().__init__(n=0)
        self.calls = 0

    def items(self):  # type: ignore[override]
        self.calls += 1
        return [("n", BIG1 + self.calls - 1)]


# The submission a Hooked store watches: set in its task only. Other work of
# the process (a wake on a NOTIFY of PostgreSQL, a drive in the background)
# reads the run too, and must not be taken for it (#219's CI).
SUBMISSION: contextvars.ContextVar[bool] = contextvars.ContextVar("submission", default=False)


class Hooked:
    """Runs then once, once armed: right after the first transaction on id
    that found a run of it, or (after_read) right after the read of id that
    follows that transaction; both by the submission (SUBMISSION), unless
    anyone is set. by says which task's read or transaction it was."""

    def __init__(self, store: Any, id: str, after_read: bool, anyone: bool = False) -> None:
        self.inner = store
        self.id = id
        self.after_read = after_read
        self.anyone = anyone
        # The submission's task itself: SUBMISSION is copied into the tasks
        # it starts, which are not it.
        self.task: asyncio.Task[Any] | None = None
        self.armed = False
        self.found = False
        self.by = ""
        self.then: Callable[[], Any] = lambda: None

    def _ours(self) -> bool:
        return self.anyone or (SUBMISSION.get() and asyncio.current_task() is self.task)

    def _mark(self, what: str) -> None:
        t = asyncio.current_task()
        self.by = f"{what} in {'the submission' if SUBMISSION.get() else 'another task'} ({t.get_name() if t else '-'})"

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def with_run(self, id: str, fn: Callable[[RunRow | None], Any]) -> Any:
        found = [False]

        def seen(row: RunRow | None) -> Any:
            found[0] = row is not None
            return fn(row)

        out = await self.inner.with_run(id, seen)
        # The submission's transaction runs in a task of its own (issue #277);
        # it is the first of those it starts to find the run.
        if found[0] and id == self.id and self.armed and (self.anyone or SUBMISSION.get()):
            if not self.after_read:
                self.armed = False
                self._mark("the transaction")
                await self.then()
            self.found = True
        return out

    async def get(self, id: str) -> RunRow | None:
        row = await self.inner.get(id)
        if id == self.id and self.after_read and self.found and self.armed and self._ours():
            self.armed = False
            self._mark("a read")
            await self.then()
        return row


class Racing:
    """Lets another process make the run of id first, between this
    transaction's read (no row) and its write, which then fails: what two
    processes starting one id at once do on PostgreSQL."""

    def __init__(self, store: Any, id: str) -> None:
        self.inner = store
        self.id = id
        self.armed = False
        self.other: Callable[[], Any] = lambda: None

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def with_run(self, id: str, fn: Callable[[RunRow | None], Any]) -> Any:
        if id == self.id and self.armed:
            self.armed = False
            await self.other()
            fn(None)  # read before the other's commit
            raise sqlite3.IntegrityError("UNIQUE constraint failed: kairo_run.id")
        return await self.inner.with_run(id, fn)


class Loser:
    """Once then is set, has the transaction on id lose a race: its function
    reads no run, then another process's run of the id is committed (then
    runs), and the transaction fails, rolled back."""

    def __init__(self, store: Any, id: str) -> None:
        self.inner = store
        self.id = id
        self.then: Callable[[], Any] | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def with_run(self, id: str, fn: Callable[[RunRow | None], Any]) -> Any:
        if id == self.id and self.then is not None:
            then, self.then = self.then, None
            fn(None)
            await then()
            raise sqlite3.IntegrityError("UNIQUE constraint failed: kairo_run.id")
        return await self.inner.with_run(id, fn)


class Gate:
    """Stops a transaction on run id, before it reads the run, until
    released; in_tx, if set, is called in each transaction on id once its
    function has returned (with its error): before the store commits or
    rolls back."""

    def __init__(self, store: Any) -> None:
        self.inner = store
        self.id = ""
        self.armed = False
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.in_tx: Callable[[BaseException | None], None] | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def with_run(self, id: str, fn: Callable[[RunRow | None], Any]) -> Any:
        if id == self.id and self.armed:
            self.armed = False
            self.entered.set()
            await self.release.wait()
        if id == self.id and self.in_tx is not None:
            in_tx, inner = self.in_tx, fn

            def watched(row: RunRow | None) -> Any:
                try:
                    ch = inner(row)
                except BaseException as e:
                    in_tx(e)
                    raise
                in_tx(None)
                return ch

            fn = watched
        return await self.inner.with_run(id, fn)


class SwapOnRead:
    """Once then is set, runs it right after the replay's read of id (the
    reads in a task where REPLAYING is set)."""

    def __init__(self, store: Any, id: str) -> None:
        self.inner = store
        self.id = id
        self.then: Callable[[], Any] | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def get(self, id: str) -> RunRow | None:
        row = await self.inner.get(id)
        if id == self.id and REPLAYING.get() and self.then is not None:
            then, self.then = self.then, None
            await then()
        return row


class HoldFirstRead:
    """Holds the replay's first read of a record under prefix (the reads in a
    task where REPLAYING is set) until release."""

    def __init__(self, store: Any, prefix: str) -> None:
        self.inner = store
        self.prefix = prefix
        self.held = False
        self.released = asyncio.Event()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    def release(self) -> None:
        self.released.set()

    async def get(self, id: str) -> RunRow | None:
        if REPLAYING.get() and id.startswith(self.prefix) and not self.held:
            self.held = True
            await self.released.wait()
        return await self.inner.get(id)


class AfterCheck:
    """Once then is set, runs it right after the first transaction on id that
    found a run of it."""

    def __init__(self, store: Any) -> None:
        self.inner = store
        self.id = ""
        self.then: Callable[[], Any] | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def with_run(self, id: str, fn: Callable[[RunRow | None], Any]) -> Any:
        found = [False]

        def seen(row: RunRow | None) -> Any:
            found[0] = row is not None
            return fn(row)

        out = await self.inner.with_run(id, seen)
        if found[0] and id == self.id and self.then is not None:
            then, self.then = self.then, None
            await then()
        return out


# ---- verify_request (sdk/go/identity_internal_test.go) ----


class VerifyRequestTest(unittest.TestCase):
    """verify_request decides a request found against a run's row (ADR 0099):
    by the row's digest; a row without one (written before it) by the input
    it keeps; a malformed digest, or such a row's input unreadable, cannot be
    checked."""

    def test_verify_request(self) -> None:
        def q(kind: str, name: str, dest: str | None, text: str) -> Request:
            return new_request(kind, name, dest, text)

        def row(plan: str, input: str, version: int, digest: str, workflow: str | None = None) -> RunRow:
            return RunRow("r", plan, "h", b"", input, "running", None, None, 0, 1, 1, workflow=workflow,
                          input_digest_version=version, input_digest=digest)

        def wf(name: str, x: str, digest: str) -> RunRow:
            return row(PLAN_WORKFLOW, f'{{"input":{x},"version":"v1","workflow":"{name}"}}', 1 if digest else 0, digest, name)

        def call(action: str, input: str, digest: str) -> RunRow:
            return row(PLAN_CALL + action, input, 1 if digest else 0, digest)

        def with_form(r: RunRow, version: int, digest: str) -> RunRow:
            return dataclasses.replace(r, input_digest_version=version, input_digest=digest)

        order = q(REQUEST_WORKFLOW, "order", None, "9007199254740992")
        order2 = q(REQUEST_WORKFLOW, "order", None, "9007199254740993")
        refund = q(REQUEST_WORKFLOW, "refund", None, "9007199254740992")
        pay = q(REQUEST_ACTION, "pay", None, '{"a":1}')
        pay_eu = q(REQUEST_ACTION, "pay", "eu", '{"a":1}')
        wait = q(REQUEST_WAIT, "go", None, "null")
        cases: list[tuple[str, RunRow, Request, list[str] | None, bool]] = [
            ("digest same", wf("order", "9007199254740992", order.digest), order, None, False),
            ("digest, the version not compared", row(PLAN_WORKFLOW, '{"input":9007199254740992,"version":"v9","workflow":"order"}', 1, order.digest), order, None, False),
            ("digest, another input", wf("order", "9007199254740992", order.digest), order2, ["input"], False),
            ("digest, another workflow", wf("order", "9007199254740992", order.digest), refund, ["name"], False),
            ("digest, another kind", wf("pay", '{"a":1}', q(REQUEST_WORKFLOW, "pay", None, '{"a":1}').digest), pay, ["kind"], False),
            ("digest, another destination", call("pay", '{"in":{"a":1}}', pay.digest), pay_eu, ["destination"], False),
            ("digest, of the destination", call("pay", '{"destination":"eu","in":{"a":1}}', pay_eu.digest), pay_eu, None, False),
            ("digest of a wait with a timeout", row(PLAN_WAIT + "go@5000", '{"in":null}', 1, wait.digest), wait, None, False),
            ("legacy, the input written otherwise", wf("order", "9.007199254740992e15", ""), order, None, False),
            ("legacy, another input", wf("order", "9007199254740992", ""), order2, ["input"], False),
            ("legacy, another workflow and input", wf("order", "1", ""), refund, ["name", "input"], False),
            ("legacy call", call("pay", '{"in":{"a":1.0}}', ""), pay, None, False),
            ("legacy call, another destination", call("pay", '{"in":{"a":1}}', ""), pay_eu, ["destination"], False),
            ("legacy call without in (TypeScript's undefined)", call("pay", "{}", ""), q(REQUEST_ACTION, "pay", None, "null"), None, False),
            ("legacy wait", row(PLAN_WAIT + "go", '{"in":null}', 0, ""), wait, None, False),
            ("legacy, input not readable", call("pay", "not json", ""), pay, None, True),
            ("legacy workflow, no workflow input", row(PLAN_WORKFLOW, '{"other":1}', 0, "", "order"), order, None, True),
            ("legacy, input without canonical form", call("pay", '{"in":{"a":1,"a":2}}', ""), pay, None, True),
            ("legacy, a number kept exactly", call("pay", '{"in":{"a":1.00000000000000000000000000001}}', ""), pay, ["input"], False),
            ("malformed digest", wf("order", "9007199254740992", "lost"), order, None, True),
            ("uppercase digest", wf("order", "9007199254740992", order.digest.upper()), order, None, True),
            ("malformed digest, the same input", call("pay", '{"in":{"a":1}}', "g" * 64), pay, None, True),
            ("form 1 without a digest", with_form(wf("order", "9007199254740992", ""), 1, ""), order, None, True),
            ("form 0 with a digest", with_form(wf("order", "9007199254740992", ""), 0, order.digest), order, None, True),
            ("an unknown form", with_form(wf("order", "9007199254740992", ""), 2, order.digest), order, None, True),
            ("a negative form", with_form(wf("order", "9007199254740992", ""), -1, ""), order, None, True),
        ]
        for name, r, req, differs, unverifiable in cases:
            with self.subTest(name):
                if unverifiable:
                    with self.assertRaises(RequestUnverifiableError) as u:
                        verify_request("r", r, req)
                    self.assertEqual((u.exception.kind, u.exception.run_id), (REQUEST_UNVERIFIABLE, "r"))
                    self.assertTrue(u.exception.reason)
                elif differs is None:
                    verify_request("r", r, req)
                else:
                    with self.assertRaises(RequestMismatchError) as m:
                        verify_request("r", r, req)
                    self.assertEqual((m.exception.kind, m.exception.run_id, m.exception.differs), (REQUEST_MISMATCH, "r", differs))

    def test_call_id_collides_digest_does_not(self) -> None:
        """The two integers are one call id (the call-id rules are not
        changed, ADR 0049) but two digests (ADR 0099, decision 3)."""
        self.assertEqual(_canonical(BIG1), _canonical(BIG2), "the call ids differ: the call-id rules changed")
        self.assertEqual(_call_id("w", PLAN_CALL + "pay", BIG1, 0), _call_id("w", PLAN_CALL + "pay", BIG2, 0))
        self.assertNotEqual(call_request(PLAN_CALL + "pay", str(BIG1)).digest, call_request(PLAN_CALL + "pay", str(BIG2)).digest)

    def test_request_errors(self) -> None:
        """A request whose input has no canonical form, or that is not
        Unicode text, is an InputError of the kinds every SDK has."""
        with self.assertRaises(InputError) as dup:
            new_request(REQUEST_ACTION, "pay", None, '{"a":1,"a":2}')
        self.assertEqual(dup.exception.kind, DUPLICATE_KEY)
        with self.assertRaises(InputError) as nan:
            new_request(REQUEST_ACTION, "pay", None, "NaN")
        self.assertEqual(nan.exception.kind, INVALID_JSON)
        # The request first: request_not_unicode before the input's error.
        with self.assertRaises(InputError) as bad:
            new_request(REQUEST_ACTION, "pay\udc00", None, "NaN")
        self.assertEqual(bad.exception.kind, REQUEST_NOT_UNICODE)


@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime not found")
class IdentityTest(IdentityCases, unittest.TestCase):
    """On SQLite: a file per database name (a test's subcases each a file of
    their own)."""

    def setUp(self) -> None:
        self.files = tempfile.mkdtemp(prefix="db-", dir=self.dir)

    def path(self, name: str) -> str:
        return os.path.join(self.files, name + ".db")

    async def open_store(self, name: str) -> Any:
        return SQLiteStore(self.path(name))

    async def sql(self, name: str, statement: str, params: tuple[Any, ...] = ()) -> None:
        db = sqlite3.connect(self.path(name))
        try:
            db.execute(statement.replace("{p}", "kairo_"), params)
            db.commit()
        finally:
            db.close()

    async def dump(self, name: str) -> list[tuple[Any, ...]]:
        db = sqlite3.connect(self.path(name))
        try:
            out: list[tuple[Any, ...]] = []
            for t in ("run", "event", "timer", "lease"):
                out += [(t, *r) for r in db.execute(f"SELECT * FROM kairo_{t} ORDER BY 1, 2").fetchall()]
            return out
        finally:
            db.close()

    def run_async(self, main: Any) -> None:
        asyncio.run(main())


DSN = os.environ.get("KAIRO_SDK_PG_DSN", "")

try:
    import psycopg_pool  # noqa: F401

    HAS_PSYCOPG = True
except ImportError:
    HAS_PSYCOPG = False


@unittest.skipUnless(HAS_GO and HAS_WASMTIME and HAS_PSYCOPG and DSN, "go, wasmtime, psycopg_pool or KAIRO_SDK_PG_DSN missing")
class IdentityPostgresTest(IdentityCases, unittest.TestCase):
    """On PostgreSQL: tables under a prefix of their own per database name and
    case, through one pool a case; dropped when the case ends."""

    pool: Any = None
    prefixes: set[str]

    def prefix(self, name: str) -> str:
        # At most 31 characters: the case and the name, hashed.
        h = hashlib.sha256(f"{self.id()}/{name}".encode()).hexdigest()[:12]
        return f"ki{os.getpid()}_{h}_"

    async def open_store(self, name: str) -> Any:
        p = self.prefix(name)
        self.prefixes.add(p)
        return PostgresStore(self.pool, prefix=p)

    async def sql(self, name: str, statement: str, params: tuple[Any, ...] = ()) -> None:
        async with self.pool.connection() as c:
            await c.execute(statement.replace("{p}", self.prefix(name)).replace("?", "%s"), params)

    async def dump(self, name: str) -> list[tuple[Any, ...]]:
        p = self.prefix(name)
        out: list[tuple[Any, ...]] = []
        async with self.pool.connection() as c:
            for t in ("run", "event", "timer", "lease"):
                cur = await c.execute(f"SELECT * FROM {p}{t} ORDER BY 1, 2")
                out += [(t, *r) for r in await cur.fetchall()]
        return out

    def run_async(self, main: Any) -> None:
        from psycopg_pool import AsyncConnectionPool

        async def run() -> None:
            self.prefixes = set()
            self.pool = AsyncConnectionPool(DSN, min_size=1, max_size=8, open=False)
            await self.pool.open()
            try:
                await main()
            finally:
                async with self.pool.connection() as c:
                    for p in self.prefixes:
                        for t in ("run", "event", "timer", "lease", "rate", "counter"):
                            await c.execute(f"DROP TABLE IF EXISTS {p}{t}")
                await self.pool.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
