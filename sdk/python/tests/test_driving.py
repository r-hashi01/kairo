"""The embedded runtime's gaps filled (ADR 0059): drive leases, signals
before their waits, limits, wait timeouts, listing and submitting; the same
behaviour as sdk/go/kairotest and sdk/ts/src/driving.test.ts. SQLite;
needs go (to build kairo.wasm from this repository) and wasmtime."""

from __future__ import annotations

import asyncio
import dataclasses
import datetime
import json
import logging
import os
import shutil
import sqlite3
import tempfile
import threading
import time
import unittest
from typing import Any

from kairo_sdk.backend import EmbeddedBackend
from kairo_sdk.embedded import EFFECT_WEAKENED
from kairo_sdk.client import KairoError, finished
from kairo_sdk.observe import RUN_SETTLED, RUN_STARTED, RUN_STUCK, STEP_FINISHED, STEP_STARTED, Observation
from kairo_sdk.store import LeaseRow, SQLiteStore, WorkflowRetryError
from kairo_sdk.workflow import CallError, Cancelled, DestinationLimits, Kairo, NotWaitingError, RetryAfterError, RetryableError, SignalReceipt, StoppedError, Suspended, TimedOutError, WorkflowError

try:
    from .test_workflow import HAS_GO, HAS_WASMTIME, build_wasm
except ImportError:  # discovered from tests/ as a top-level module
    from test_workflow import HAS_GO, HAS_WASMTIME, build_wasm

DONE = ("completed", "failed", "cancelled")


def query(path: str, sql: str, *args: Any) -> list[tuple]:
    """Rows of the database at path, as another process would read them."""
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        return db.execute(sql, args).fetchall()
    finally:
        db.close()


def children(path: str, id: str) -> list[str]:
    return [r[0] for r in query(path, "SELECT id FROM kairo_run WHERE parent = ? ORDER BY created_at, id", id)]


async def wait_until(cond) -> None:
    for _ in range(400):
        if cond():
            return
        await asyncio.sleep(0.025)
    raise AssertionError("condition not reached")


class Dying:
    """A store that stops answering, as the database does for a process that
    stopped without closing: its leases are not renewed any more."""

    CUT = {"with_run", "renew_leases", "expired_leases", "due_timers", "end_drive"}

    def __init__(self, store: SQLiteStore) -> None:
        self._store = store
        self.dead = False

    def __getattr__(self, name: str) -> Any:
        v = getattr(self._store, name)
        if name not in self.CUT:
            return v

        async def cut(*args: Any, **kw: Any) -> Any:
            if self.dead:
                raise OSError("the process stopped")
            return await v(*args, **kw)

        return cut


class FailingOnce:
    """Once armed, fails one transition: the one that creates the next call of
    workflow parent (a run under parent that does not exist yet). Other writes
    pass, so the failure lands on the same boundary however the work
    interleaves (issue #84)."""

    def __init__(self, store: SQLiteStore, parent: str) -> None:
        self._store = store
        self._parent = parent
        self.fail = False
        # Workflows whose drive was given up (handed to nobody): from then on,
        # their lease expires when the test moves the clock past it.
        self.handed: set[str] = set()

    def __getattr__(self, name: str) -> Any:
        v = getattr(self._store, name)
        if name == "hand_over":

            async def hand_over(lease: Any) -> None:
                await v(lease)
                if lease.act == 0 and lease.owner == "":
                    self.handed.add(lease.run)

            return hand_over
        if name != "with_run":
            return v

        async def once(id: str, *args: Any, **kw: Any) -> Any:
            if self.fail and id.startswith(self._parent + "/") and await self._store.get(id) is None and self.fail:
                self.fail = False
                raise sqlite3.OperationalError("store busy")
            return await v(id, *args, **kw)

        return once


async def earlier_runs_late_outcome(test: unittest.TestCase, store: Any, wasm: str) -> None:
    """An id used again after its earlier run's tree was removed (ADR 0054)
    is another run: the earlier run's handler, returning late, does not
    settle the new run's call; it is reported, and the new run goes on (ADR
    0097). Through the public API, on the process's own sweep."""
    hour = 3600 * 1000
    skew = {"ms": 0}
    logger = logging.getLogger(f"kairo_sdk.test_earlier_run.{id(store)}")
    logger.propagate = False
    seen: list[str] = []

    class Seen(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record.getMessage())

    logger.handlers = [Seen()]
    b = await EmbeddedBackend.open(store, wasm=wasm, lease_ms=200, keep_finished=hour, now=lambda: int(time.time() * 1000) + skew["ms"])
    k = Kairo(backend=b, logger=logger)
    calls = {"n": 0}
    old, next_ = threading.Event(), threading.Event()

    @k.action("held", effect="unprotected")
    def held(x, ctx):
        calls["n"] += 1
        if calls["n"] == 1:
            old.wait(30)  # ignores the cancellation of its run
            return "old"
        next_.wait(30)
        return "new"

    @k.workflow("w")
    async def w(ctx, x):
        return await ctx.call("held", x)

    await k.start()
    id_ = "reused-id"
    try:
        await k.submit("w", "x", id=id_)
        await wait_until(lambda: calls["n"] == 1)
        await k.cancel(id_)
        skew["ms"] = 2 * hour
        for _ in range(400):  # the sweep removes the tree
            try:
                await k.backend.get(id_)
            except KairoError:
                break
            await asyncio.sleep(0.025)
        else:
            test.fail("the earlier run is still there")
        await k.submit("w", "x", id=id_)
        await wait_until(lambda: calls["n"] == 2)
        old.set()
        await wait_until(lambda: any("earlier run" in m for m in seen))
        kids = await k.children(id_)
        test.assertEqual([c["status"] for c in kids], ["running"], "the new run's call after the earlier run's outcome")
        next_.set()
        test.assertEqual(await asyncio.wait_for(k.result(id_), 10), "new")
    finally:
        old.set()
        next_.set()
        await k.close()


class Slow:
    """A store whose reads and writes each take a turn of the event loop, as
    over a network (SQLite here answers at once)."""

    def __init__(self, store: Any) -> None:
        self._store = store

    def __getattr__(self, name: str) -> Any:
        v = getattr(self._store, name)
        if name not in ("get", "with_run"):
            return v

        async def slow(*args: Any, **kw: Any) -> Any:
            await asyncio.sleep(0.002)
            return await v(*args, **kw)

        return slow


@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime not found")
class DrivingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-driving-py-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    def path(self, name: str) -> str:
        return os.path.join(self.dir, name)

    async def open(
        self, path: str, *, lease_ms: int = 30_000, store: Any = None, now: Any = None, manual_timers: bool = False, **kw: Any
    ) -> Kairo:
        """A process on the database at path (or on store), on the clock now
        if given. manual_timers: its timers fire only from tick."""
        clock = {} if now is None else {"now": now}
        b = await EmbeddedBackend.open(
            store if store is not None else SQLiteStore(path), wasm=self.wasm, lease_ms=lease_ms, manual_timers=manual_timers, **clock
        )
        return Kairo(backend=b, **kw)

    def status(self, path: str, id: str) -> str:
        return query(path, "SELECT status FROM kairo_run WHERE id = ?", id)[0][0]

    def test_an_earlier_runs_late_outcome_changes_nothing(self) -> None:
        asyncio.run(earlier_runs_late_outcome(self, SQLiteStore(self.path("earlier-run.db")), self.wasm))

    def test_stopping_waiting_is_not_cancelling(self) -> None:
        """A caller that stops waiting does not cancel the workflow: its calls
        stay, and it goes on when it is run again."""
        path = self.path("stop.db")

        async def main() -> None:
            k = await self.open(path)

            @k.workflow("inner")
            async def inner(ctx, _):
                return await ctx.wait_for("go")

            @k.workflow("outer")
            async def outer(ctx, _):
                return await ctx.workflow("inner")

            await k.start()
            first = asyncio.ensure_future(k.run("outer", None, id="stop-1"))
            found: list[str] = []

            def waiting() -> bool:
                kids = children(path, "stop-1")
                if kids and children(path, kids[0]):
                    found.append(kids[0])
                    return True
                return False

            await wait_until(waiting)
            first.cancel()
            with self.assertRaises(StoppedError):
                await first
            for id in ("stop-1", found[0]):
                self.assertNotIn(self.status(path, id), DONE, id)
            again = asyncio.ensure_future(k.run("outer", None, id="stop-1"))
            await k.signal(found[0], "go", "on")
            self.assertEqual(await again, "on")
            await k.close()

        asyncio.run(main())

    def test_cancelling_cancels_the_workflows_it_made_and_their_calls(self) -> None:
        path = self.path("tree.db")

        async def main() -> None:
            k = await self.open(path)
            started, stopped = threading.Event(), threading.Event()

            @k.action("slow", effect="unprotected")
            def slow(_, ctx):
                started.set()
                ctx.cancelled.wait(30)
                stopped.set()
                return None

            @k.workflow("inner")
            async def inner(ctx, _):
                return await ctx.call("slow")

            @k.workflow("outer")
            async def outer(ctx, _):
                return await ctx.workflow("inner")

            await k.start()
            res = asyncio.ensure_future(k.run("outer", None, id="tree-1"))
            await wait_until(started.is_set)
            await k.cancel("tree-1")
            kids = children(path, "tree-1")
            self.assertEqual(len(kids), 1)
            grandkids = children(path, kids[0])
            self.assertEqual(len(grandkids), 1)
            for id in (kids[0], grandkids[0]):
                self.assertEqual((await k.backend.get(id))["status"], "cancelled", id)
            with self.assertRaises(Cancelled):
                await res
            await wait_until(stopped.is_set)
            await k.close()

        asyncio.run(main())

    def test_cancelling_from_another_process_cancels_the_workflow(self) -> None:
        """Cancelled from another process, the workflow ends cancelled, not
        failed by its driver seeing a cancelled call first (issue #128, ADR
        0089). The canceller's steps are taken one at a time: its wait first,
        as cancel settles the descendants; the driver, notified, sees it
        before the root is cancelled; then the root."""
        path = self.path("cancel-elsewhere.db")

        async def main() -> None:
            a = await self.open(path, store=SQLiteStore(path, notify=True))
            b = await self.open(path, store=SQLiteStore(path, notify=True))
            try:
                for k in (a, b):

                    @k.workflow("held")
                    async def held(ctx, _):
                        return await ctx.wait_for("go")

                await a.start()
                await b.start()
                res = asyncio.ensure_future(a.run("held", None, id="elsewhere-1"))
                await wait_until(lambda: bool(children(path, "elsewhere-1")))
                await b.cancel(children(path, "elsewhere-1")[0])
                await wait_until(lambda: self.status(path, "elsewhere-1") in DONE)
                await b.cancel("elsewhere-1")
                with self.assertRaises(Cancelled):
                    await res
                self.assertEqual(self.status(path, "elsewhere-1"), "cancelled")
                await b.cancel("elsewhere-1")  # idempotent
            finally:
                await a.close()
                await b.close()

        asyncio.run(main())

    def test_cancelled_child_caught_or_not_by_its_parent(self) -> None:
        """Cancelling only a child: a parent that does not catch it ends
        cancelled too; one that catches it ends as it returns (ADR 0089)."""

        async def case(caught: bool) -> None:
            path = self.path(f"child-cancel-{caught}.db")
            k = await self.open(path)

            @k.workflow("inner")
            async def inner(ctx, _):
                return await ctx.wait_for("go")

            @k.workflow("outer")
            async def outer(ctx, _):
                try:
                    return await ctx.workflow("inner")
                except Cancelled:
                    if caught:
                        return "caught"
                    raise

            await k.start()
            id = f"child-cancel-{caught}"
            res = asyncio.ensure_future(k.run("outer", None, id=id))
            found: list[str] = []

            def waiting() -> bool:
                kids = children(path, id)
                if kids and children(path, kids[0]):
                    found.append(kids[0])
                    return True
                return False

            await wait_until(waiting)
            await k.cancel(found[0])
            if caught:
                self.assertEqual(await res, "caught")
                self.assertEqual(self.status(path, id), "completed")
            else:
                with self.assertRaises(Cancelled):
                    await res
                self.assertEqual(self.status(path, id), "cancelled")
            self.assertEqual(self.status(path, found[0]), "cancelled")
            await k.close()

        for caught in (False, True):
            with self.subTest(caught=caught):
                asyncio.run(case(caught))

    def test_unreached_child_is_cancelled_before_parent_settles(self) -> None:
        """A replay that takes another path cancels the child left by the
        stopped process without recovering its action first (ADR 0062)."""

        async def case(outcome: str) -> None:
            path = self.path(f"unreached-{outcome}.db")
            attempts = 0
            skip = False

            async def start() -> Kairo:
                k = await self.open(path, mode="suspend")

                @k.action("old", effect="unprotected")
                def old(_, ctx):
                    nonlocal attempts
                    attempts += 1
                    ctx.cancelled.wait(30)
                    raise RuntimeError("stopped")

                @k.workflow("parent")
                async def parent(ctx, _):
                    if skip:
                        if outcome == "failure":
                            raise RuntimeError("guard failed")
                        return "new path"
                    return await ctx.call("old")

                await k.start()
                return k

            id = f"unreached-{outcome}"
            k = await start()
            first = asyncio.ensure_future(k.run("parent", None, id=id))
            await wait_until(lambda: attempts == 1)
            await k.close()
            with self.assertRaises(StoppedError):
                await first

            skip = True
            k = await start()
            if outcome == "failure":
                with self.assertRaises(WorkflowError):
                    await k.run("parent", None, id=id)
            else:
                self.assertEqual(await k.run("parent", None, id=id), "new path")
            self.assertEqual(attempts, 1)
            child = children(path, id)[0]
            self.assertEqual((await k.backend.get(child))["status"], "cancelled")
            self.assertIn((await k.backend.get(id))["status"], DONE)
            await k.close()

        async def main() -> None:
            await case("success")
            await case("failure")

        asyncio.run(main())

    def test_a_workflow_that_raises_fails_and_the_process_goes_on(self) -> None:
        async def main() -> None:
            k = await self.open(self.path("bad.db"))
            runs = {"n": 0}

            @k.workflow("bad")
            def bad(ctx, _):  # raises at once, not in a coroutine
                runs["n"] += 1
                raise TypeError("boom")

            await k.start()
            with self.assertRaisesRegex(RuntimeError, "boom"):
                await k.run("bad", None, id="bad-1")
            # Recorded as failed: run again, it fails at once, without running.
            with self.assertRaisesRegex(RuntimeError, "boom"):
                await k.run("bad", None, id="bad-1")
            self.assertEqual(runs["n"], 1)
            await k.close()

        asyncio.run(main())

    def test_a_stopped_driver_is_taken_up(self) -> None:
        """A resident process that stops without closing: another one takes its
        workflow up when its drive lease expires, and the real call it made is
        not made again."""
        path = self.path("taken.db")
        writes = {"n": 0}

        async def start(store: Any, hang: bool) -> Kairo:
            k = await self.open(path, store=store, lease_ms=200)

            @k.action("write")
            def write(p, ctx):
                writes["n"] += 1
                return f"wrote {p}"

            @k.workflow("w")
            async def w(ctx, p):
                out = await ctx.call("write", p)
                if hang:
                    await asyncio.Event().wait()  # as a process that stops here
                return out + "!"

            await k.start()
            return k

        async def main() -> None:
            store = Dying(SQLiteStore(path))
            k1 = await start(store, True)
            await k1.submit("w", "f", id="taken-1")
            await wait_until(lambda: bool(query(path, "SELECT 1 FROM kairo_run WHERE parent = 'taken-1' AND status = 'completed'")))
            store.dead = True  # stops: its lease is not renewed

            k2 = await start(None, False)
            self.assertEqual(await asyncio.wait_for(k2.result("taken-1"), 10), "wrote f!")
            self.assertEqual(writes["n"], 1, "the real call was not made again")
            await k2.close()
            await k1.close()

        asyncio.run(main())

    def test_steps_waiting_for_a_slot_are_not_left_for_review_when_the_process_stops(self) -> None:
        """Real steps that wait for a slot have no intent yet: a process that
        stops leaves for review only the steps it was running; the others go
        again elsewhere (ADR 0085, issue #114). The clock is the test's: the
        leases expire once, when the test moves it, not because a loaded
        machine renewed one late (issue #253)."""
        path = self.path("waiting-slots.db")
        started: set[int] = set()
        release = threading.Event()
        lease_ms = 200
        clock = [int(time.time() * 1000)]

        async def start(store: Any, hang: bool) -> Kairo:
            k = await self.open(path, store=store, lease_ms=lease_ms, now=lambda: clock[0], concurrency=2)

            @k.action("write")
            def write(n, ctx):
                started.add(n)
                if hang:
                    release.wait(30)  # as a process that stops mid-call
                return n

            @k.workflow("w")
            async def w(ctx, _):
                return await asyncio.gather(*(ctx.call("write", i) for i in range(10)))

            await k.start()
            return k

        async def main() -> None:
            store = Dying(SQLiteStore(path))
            k1 = await start(store, True)
            await k1.submit("w", None, id="slots-1")
            await wait_until(lambda: len(started) == 2)  # two run; eight wait for a slot
            store.dead = True  # stops: its leases are not renewed
            clock[0] += 2 * lease_ms  # and they expire
            running = set(started)

            k2 = await start(None, False)
            calls = lambda: [r[0] for r in query(path, "SELECT status FROM kairo_run WHERE parent = 'slots-1'")]
            await wait_until(lambda: calls().count("completed") == 8)
            self.assertEqual(sorted(calls()), sorted(["blocked"] * 2 + ["completed"] * 8))
            self.assertEqual(len(started), 10, "the eight that waited ran once, elsewhere")
            # Each that ran had its intent recorded before its outcome (invariant 4).
            for (rid,) in query(path, "SELECT id FROM kairo_run WHERE parent = 'slots-1' AND status = 'completed'"):
                kinds = [json.loads(b)["kind"] for (b,) in query(path, "SELECT body FROM kairo_event WHERE run = ? ORDER BY seq", rid)]
                self.assertTrue(0 <= max(i for i, k in enumerate(kinds) if k == "intent") < max(i for i, k in enumerate(kinds) if k == "step_ok"), f"{rid}: {kinds}")
            # The two that were running are for review; told that they acted, the workflow ends.
            review = query(path, "SELECT id, input FROM kairo_run WHERE parent = 'slots-1' AND status = 'blocked'")
            self.assertEqual(sorted(json.loads(i)["in"] for _, i in review), sorted(running))
            for rid, i in review:
                await k2.resolve(rid, json.loads(i)["in"])
            self.assertEqual(await asyncio.wait_for(k2.result("slots-1"), 10), list(range(10)))
            release.set()
            await k2.close()
            await k1.close()

        asyncio.run(main())

    def test_a_lost_unprotected_step_is_retried_once_after_its_backoff(self) -> None:
        """A process that closes while an unprotected call of a child workflow
        runs leaves that attempt's outcome unknown. The next process under its
        name finds it twice (driving the root, which drives the child, and the
        child itself), and retries it once, after its backoff (issue #192). An
        unprotected step records no intent, so it is not one that never acted
        (ADR 0085 covers real steps only)."""
        self._lost_unprotected_step("unprotected")

    def test_a_lost_unprotected_step_now_real_is_left_for_review(self) -> None:
        """Nor is it when the next process declares the action real: the
        attempt started unprotected and may have acted, and a real step's
        unknown outcome is not retried but left for review (invariant 5)."""
        self._lost_unprotected_step("real")

    def _lost_unprotected_step(self, after: str) -> None:
        path = self.path(f"lost-unprotected-{after}.db")
        backoff = 0.5
        entered = threading.Event()
        starts: list[float] = []  # held's starts in the second process

        async def start(first: bool) -> Kairo:
            b = await EmbeddedBackend.open(SQLiteStore(path), wasm=self.wasm, owner="same-process")
            k = Kairo(backend=b)

            @k.action("held", effect="unprotected" if first else after, max_attempts=5, backoff=f"{int(backoff * 1000)}ms")
            def held(x, ctx):
                if first:
                    entered.set()
                    ctx.cancelled.wait(30)  # runs until the process closes
                    raise RuntimeError("closed")
                starts.append(time.time())
                return "ok"

            @k.workflow("root")
            async def root(ctx, x):
                return await ctx.workflow("turn", x)

            @k.workflow("turn")
            async def turn(ctx, x):
                return await ctx.call("held", x)

            await k.start()
            return k

        async def main() -> None:
            k1 = await start(True)
            await k1.submit("root", "x", id="lost-unprotected")
            await wait_until(entered.is_set)
            await k1.close()
            opened = time.time()
            k2 = await start(False)
            if after == "real":
                calls = lambda: [r[0] for r in query(path, "SELECT status FROM kairo_run WHERE parent IN (SELECT id FROM kairo_run WHERE parent = 'lost-unprotected')")]
                await wait_until(lambda: "blocked" in calls())
                self.assertEqual(len(starts), 0, "the lost attempt of a step now real was retried")
                await k2.close()
                return
            self.assertEqual(await asyncio.wait_for(k2.result("lost-unprotected"), 10), "ok")
            self.assertEqual(len(starts), 1, "the lost attempt was retried once")
            # The core waits the backoff from when the recovery is applied,
            # which is after the second process opened. The clock is in whole
            # milliseconds and a timer may fire a little early: 10ms is left
            # for them (unfixed, the retry came at once, a whole backoff early).
            self.assertGreaterEqual(starts[0], opened + backoff - 0.01, f"retried {opened + backoff - starts[0]:.3f}s before its backoff ended")
            await k2.close()

        asyncio.run(main())

    def test_a_stale_recovery_keeps_the_next_attempts_lease(self) -> None:
        """A recovery of an attempt that comes late, after the next attempt
        started, is stale: it leaves the next attempt's lease (issue #192
        review). Without it, a process that stopped during the next attempt
        would leave nothing for a recovery to take up."""
        path = self.path("stale-recovery.db")
        second, release = threading.Event(), threading.Event()
        attempts: list[int] = []

        async def main() -> None:
            store = SQLiteStore(path)
            b = await EmbeddedBackend.open(store, wasm=self.wasm)
            k = Kairo(backend=b)

            @k.action("flaky", effect="unprotected", max_attempts=3, backoff="1ms")
            def flaky(x, ctx):
                attempts.append(1)
                if len(attempts) == 1:
                    raise RetryableError("the first attempt fails")
                second.set()
                release.wait(30)
                return "ok"

            @k.workflow("w")
            async def w(ctx, _):
                return await ctx.call("flaky", "x")

            await k.start()
            try:
                await k.submit("w", None, id="stale-recovery")
                await wait_until(second.is_set)

                async def steps() -> list[LeaseRow]:
                    return [l for l in await store.expired_leases(2**62, 100) if l.act != 0]

                held = await steps()
                self.assertEqual([l.attempt for l in held], [2])
                # The first attempt's recovery, late.
                await b.runtime._unknown_outcome(dataclasses.replace(held[0], attempt=1))
                self.assertEqual([l.attempt for l in await steps()], [2], "the second attempt's lease after a stale recovery")
            finally:
                release.set()
            self.assertEqual(await asyncio.wait_for(k.result("stale-recovery"), 10), "ok")
            await k.close()

        asyncio.run(main())

    def test_a_child_its_parent_no_longer_reaches_is_not_driven_on_its_own(self) -> None:
        """In wait mode, a child workflow whose parent's replay does not reach it
        is not driven on its own: a lost step under it wakes the root's drive,
        not the child's (ADR 0062, decision 1; issue #193). Here the parent's
        guard goes another way after the restart, and the child's lost call,
        whose backoff is shorter than the guard, never runs again."""
        path = self.path("unreached-wait.db")
        entered = threading.Event()
        held: list[int] = []  # held's runs in the second process

        async def start(first: bool) -> Kairo:
            b = await EmbeddedBackend.open(SQLiteStore(path), wasm=self.wasm, owner="unreached-child-wait")
            k = Kairo(backend=b)

            @k.action("held", effect="unprotected", max_attempts=5, backoff="1ms")
            def held_(x, ctx):
                if first:
                    entered.set()
                    ctx.cancelled.wait(30)  # runs until the process closes
                    raise RuntimeError("closed")
                held.append(1)
                return "ok"

            @k.action("guard", effect="unprotected")
            def guard(x, ctx):
                if x != "as before":
                    time.sleep(0.2)  # longer than held's backoff
                    return False
                return True

            guard_in = "as before" if first else "changed"

            @k.workflow("root")
            async def root(ctx, x):
                return await ctx.workflow("parent", x)

            @k.workflow("parent")
            async def parent(ctx, x):
                if not await ctx.call("guard", guard_in):
                    raise RuntimeError("went another way")  # never reaches c
                return await ctx.workflow("c", x)

            @k.workflow("c")
            async def c(ctx, x):
                return await ctx.call("held", x)

            await k.start()
            return k

        async def main() -> None:
            k1 = await start(True)
            await k1.submit("root", "x", id="unreached-wait")
            await wait_until(entered.is_set)
            await k1.close()
            k2 = await start(False)
            with self.assertRaises(WorkflowError):
                await asyncio.wait_for(k2.result("unreached-wait"), 10)
            self.assertEqual(len(held), 0, "held, under the child its parent's replay never reached, ran")
            # The parent cancelled the child it did not reach before it failed
            # (ADR 0062, decision 2).
            self.assertEqual(query(path, "SELECT id, status FROM kairo_run WHERE status NOT IN ('completed', 'failed', 'cancelled')"), [])
            await k2.close()

        asyncio.run(main())

    def test_a_woken_root_is_not_driven_once_the_process_closes(self) -> None:
        """In wait mode, the root a child's lost step wakes is driven as a
        background drive is: a process closed while it read the root drives
        nothing (issue #193 review)."""
        path = self.path("woken-root.db")

        class LateStore(SQLiteStore):
            """Once armed, reads of the root wait until released: a store
            that answers late."""

            armed = False
            entered: asyncio.Event
            released: asyncio.Event

            async def get(self, id: str) -> Any:
                if self.armed and id == "woken-root":
                    self.entered.set()
                    await self.released.wait()
                return await super().get(id)

        async def main() -> None:
            # A root workflow suspended elsewhere: no process drives it.
            k0 = await self.open(path, mode="suspend")

            @k0.workflow("root")
            async def root0(ctx, _):
                return await ctx.wait_for("go")

            await k0.start()
            with self.assertRaises(Suspended):
                await k0.run("root", None, id="woken-root")
            await k0.close()

            store = LateStore(path)
            store.entered, store.released = asyncio.Event(), asyncio.Event()
            b = await EmbeddedBackend.open(store, wasm=self.wasm)
            k = Kairo(backend=b)
            runs: list[int] = []

            @k.workflow("root")
            async def root(ctx, _):
                runs.append(1)
                return "driven"

            await k.start()
            store.armed = True
            b.runtime.wake_tree("woken-root", "woken-root")
            await asyncio.wait_for(store.entered.wait(), 10)
            closed = asyncio.ensure_future(k.close())
            await asyncio.sleep(0)  # close has begun
            store.released.set()
            await closed
            self.assertEqual(runs, [], "the root's function ran while the process closed")

        asyncio.run(main())

    def test_a_gone_process_is_taken_up_before_its_lease_expires(self) -> None:
        """A process that is gone (its liveness mark taken away, as the OS does
        when a process ends) has its workflow taken up long before its lease
        expires, and the real call it made is not made again (ADR 0086)."""
        path = self.path("gone.db")
        writes = {"n": 0}

        async def start(store: Any, hang: bool, owner_check_ms: int | None = None) -> Kairo:
            kw = {"owner_check_ms": owner_check_ms} if owner_check_ms else {}
            b = await EmbeddedBackend.open(store if store is not None else SQLiteStore(path), wasm=self.wasm, lease_ms=30_000, **kw)
            k = Kairo(backend=b)

            @k.action("write")
            def write(p, ctx):
                writes["n"] += 1
                return f"wrote {p}"

            @k.workflow("w")
            async def w(ctx, p):
                out = await ctx.call("write", p)
                if hang:
                    await asyncio.Event().wait()  # as a process that stops here
                return out + "!"

            await k.start()
            return k

        async def main() -> None:
            store = Dying(SQLiteStore(path))
            k1 = await start(store, True)
            await k1.submit("w", "f", id="gone-1")
            await wait_until(lambda: bool(query(path, "SELECT 1 FROM kairo_run WHERE parent = 'gone-1' AND status = 'completed'")))
            store.dead = True  # stops: its leases are not renewed
            k1.backend.runtime._live._held.close()  # and its lock goes, as the OS takes it from a process that ends

            k2 = await start(None, False, owner_check_ms=100)
            # Well within the 30 s lease.
            self.assertEqual(await asyncio.wait_for(k2.result("gone-1"), 10), "wrote f!")
            self.assertEqual(writes["n"], 1, "the real call was not made again")
            await k2.close()
            await k1.close()

        asyncio.run(main())

    def test_a_live_process_is_not_taken_for_gone(self) -> None:
        """A live process (its mark held) is not taken for gone (ADR 0086)."""
        path = self.path("live.db")

        async def main() -> None:
            k1 = await self.open(path, lease_ms=30_000)
            release = asyncio.Event()

            @k1.action("hold", effect="unprotected")
            def hold(_, ctx):
                return "ok"

            @k1.workflow("w")
            async def w(ctx, _):
                await release.wait()
                return await ctx.call("hold")

            await k1.start()
            await k1.submit("w", None, id="live-1")
            await wait_until(lambda: bool(query(path, "SELECT 1 FROM kairo_lease WHERE run = 'live-1'")))
            b2 = await EmbeddedBackend.open(SQLiteStore(path), wasm=self.wasm, lease_ms=30_000, owner_check_ms=100)
            self.assertFalse(await b2.runtime.check_owners(), "its owner lives")
            release.set()
            self.assertEqual(await k1.result("live-1"), "ok")
            await b2.close()
            await k1.close()

        asyncio.run(main())

    def test_a_blocked_call_waits_for_review(self) -> None:
        """A real call whose process stopped while it ran is not run again: it
        stops for review, and the workflow waits for it there instead of
        failing; resolving it goes on with the answer (ADR 0058, 0066; issue #80)."""
        for how in ("resolve", "resolve_failed"):
            with self.subTest(how=how):
                self._blocked_call_waits_for_review(how)

    def _blocked_call_waits_for_review(self, how: str) -> None:
        path = self.path(f"review-{how}.db")
        pays = {"n": 0}

        async def main() -> None:
            async def start(store: Any, hang: bool) -> Kairo:
                k = await self.open(path, store=store, lease_ms=200)

                @k.action("pay")
                def pay(req, ctx):
                    pays["n"] += 1
                    if hang:
                        ctx.cancelled.wait(10)  # as a process that stops while paying; close ends it
                    return "paid"

                @k.workflow("w")
                async def w(ctx, _):
                    return (await ctx.call("pay")) + "!"

                await k.start()
                return k

            store = Dying(SQLiteStore(path))
            k1 = await start(store, True)
            await k1.submit("w", None, id=f"review-{how}")
            await wait_until(lambda: pays["n"] == 1)
            store.dead = True  # stops: its leases are not renewed

            k2 = await start(None, False)
            try:
                result = asyncio.ensure_future(asyncio.wait_for(k2.result(f"review-{how}"), 10))
                call = ""
                for _ in range(400):
                    blocked = [c for c in await k2.children(f"review-{how}") if c["status"] == "blocked"]
                    if blocked:
                        call = blocked[0]["run_id"]
                        break
                    await asyncio.sleep(0.025)
                self.assertNotEqual(call, "", "the call did not stop for review")
                # The workflow waits on: nothing is failed or cancelled meanwhile.
                self.assertEqual((await k2.backend.get(f"review-{how}"))["status"], "running")
                if how == "resolve":
                    await k2.resolve(call, "confirmed")
                    self.assertEqual(await result, "confirmed!")
                else:
                    await k2.resolve_failed(call, "not paid")
                    with self.assertRaisesRegex(WorkflowError, "not paid"):
                        await result
                self.assertEqual(pays["n"], 1, "the real call was not made again")
            finally:
                if not result.done():
                    result.cancel()
                await k2.close()
                await k1.close()  # its outcome is not recorded: its store is gone

        asyncio.run(main())

    def test_a_live_driver_is_not_doubled(self) -> None:
        """While a process drives a workflow, another one that runs it does not
        drive it too: it waits for the result. The clock is the test's: the
        driver's lease outlives its first period only by its renewals, and the
        other process's sweeps see it alive whatever the machine's load
        (issue #86)."""
        path = self.path("one.db")
        lease = 200
        clock = {"now": 1_000_000_000}
        seen = {"renewed": 0, "swept": 0}  # k1's latest renewed lease end; k2's latest sweep clock
        runs = {"k1": 0, "k2": 0}

        class Watched:
            def __init__(self, store: SQLiteStore, name: str) -> None:
                self._store, self._name = store, name

            def __getattr__(self, attr: str) -> Any:
                v = getattr(self._store, attr)
                if self._name == "k1" and attr == "renew_leases":
                    async def renew(owner: str, until: int, drives: list[str]) -> None:
                        seen["renewed"] = max(seen["renewed"], until)
                        await v(owner, until, drives)
                    return renew
                if self._name == "k2" and attr == "expired_leases":
                    async def expired(now: int, limit: int) -> Any:
                        seen["swept"] = max(seen["swept"], now)
                        return await v(now, limit)
                    return expired
                return v

        async def start(name: str) -> Kairo:
            b = await EmbeddedBackend.open(Watched(SQLiteStore(path), name), wasm=self.wasm, lease_ms=lease, now=lambda: clock["now"])
            k = Kairo(backend=b)

            @k.workflow("w")
            async def w(ctx, _):
                runs[name] += 1
                return await ctx.wait_for("go")

            await k.start()
            return k

        async def main() -> None:
            k1 = await start("k1")
            k2 = await start("k2")
            await k1.submit("w", None, id="one-1")
            await wait_until(lambda: runs["k1"] == 1)
            res = asyncio.ensure_future(k2.run("w", None, id="one-1"))
            # Steps shorter than the lease, three of them: past its first period.
            for _ in range(3):
                clock["now"] += 150
                await wait_until(lambda: seen["renewed"] >= clock["now"] + lease)  # k1 is alive: it renews
                await wait_until(lambda: seen["swept"] >= clock["now"])  # k2's sweep looks, and finds it alive
                self.assertEqual(runs["k2"], 0, "k2 drove it")
            await k2.signal("one-1", "go", "went")
            self.assertEqual(await res, "went")
            self.assertEqual(runs["k2"], 0, "k2 drove it")
            await k1.close()
            await k2.close()

        asyncio.run(main())

    def test_drain_keeps_the_outcome(self) -> None:
        """drain lets a real step that runs finish and records its outcome, and
        starts no new step: the next process goes on from there, with nothing
        to review and nothing run twice (issue #1)."""
        path = self.path("drain.db")
        runs = {"pay": 0, "mail": 0}

        gate = threading.Event()  # the actions run on threads of their own

        async def main() -> None:
            async def start() -> Kairo:
                k = await self.open(path, lease_ms=200)

                @k.action("pay", effect="real")
                def pay(_, ctx):
                    runs["pay"] += 1
                    gate.wait()
                    return "paid"

                @k.action("mail", effect="real")
                def mail(_, ctx):
                    runs["mail"] += 1
                    return "mailed"

                @k.workflow("w")
                async def w(ctx, _):
                    p = await ctx.call("pay")
                    m = await ctx.call("mail")
                    return f"{p}, {m}"

                await k.start()
                return k

            k = await start()
            await k.submit("w", None, id="drain-1")
            await wait_until(lambda: runs["pay"] == 1)
            drained = asyncio.ensure_future(asyncio.wait_for(k.drain(), 10))
            await asyncio.sleep(0.05)  # pay is held at its gate: drain cannot return before it opens
            self.assertFalse(drained.done(), "drained while pay runs")
            gate.set()
            await drained
            self.assertEqual(runs["mail"], 0, "a step started while draining")
            await k.close()

            k = await start()
            self.assertEqual(await asyncio.wait_for(k.run("w", None, id="drain-1"), 10), "paid, mailed")
            self.assertEqual(runs, {"pay": 1, "mail": 1})
            await k.close()

        asyncio.run(main())

    def test_signals_sent_before_their_waits_are_received_there_in_order(self) -> None:
        async def main() -> None:
            k = await self.open(self.path("ahead.db"))
            gate = threading.Event()

            @k.action("gate", effect="unprotected")
            def gate_(_, ctx):
                gate.wait(30)
                return None

            @k.workflow("w")
            async def w(ctx, _):
                await ctx.call("gate")
                a = await ctx.wait_for("s")
                b = await ctx.wait_for("s", timeout=60)
                return [a, b]

            await k.start()
            with self.assertRaisesRegex(LookupError, "no workflow"):
                await k.signal("nope", "s", "x")
            await k.submit("w", None, id="ahead-1")
            for p in ("first", "second"):
                await k.signal("ahead-1", "s", p)
            gate.set()
            self.assertEqual(await k.result("ahead-1"), ["first", "second"])
            await k.close()

        asyncio.run(main())

    def test_a_wait_keeps_the_logical_signal_id(self) -> None:
        """A signal sent again with its logical ID returns the first receipt,
        both when a wait took it and when it was sent ahead of its wait: the
        wait's outcome keeps the ID (ADR 0071; issue #102)."""

        async def main() -> None:
            k = await self.open(self.path("signal-id.db"))
            gate = threading.Event()

            @k.action("gate", effect="unprotected")
            def gate_(_, ctx):
                gate.wait(30)
                return None

            @k.workflow("w")
            async def w(ctx, gated):
                if gated:
                    await ctx.call("gate")
                return [await ctx.wait_for("s") for _ in range(2)]

            await k.start()

            async def again(id: str, first: SignalReceipt) -> None:
                self.assertEqual(await k.send_signal(id, "s", "a", signal_id="x"), first)
                with self.assertRaisesRegex(ValueError, "conflicts"):
                    await k.send_signal(id, "s", "other", signal_id="x")

            await k.submit("w", False, id="sid-waiting")
            for _ in range(400):
                if any(c["status"] not in ("completed", "failed", "cancelled") for c in await k.children("sid-waiting")):
                    break
                await asyncio.sleep(0.025)
            else:
                raise AssertionError("the workflow did not wait")
            first = await k.send_signal("sid-waiting", "s", "a", signal_id="x")
            self.assertEqual((first.index, first.early), (0, False))
            await again("sid-waiting", first)
            self.assertEqual((await k.send_signal("sid-waiting", "s", "b", signal_id="y")).index, 1)
            self.assertEqual(await k.result("sid-waiting"), ["a", "b"])

            await k.submit("w", True, id="sid-ahead")
            ahead = await k.send_signal("sid-ahead", "s", "a", signal_id="x")
            self.assertEqual((ahead.index, ahead.early), (0, True))
            await again("sid-ahead", ahead)
            self.assertEqual((await k.send_signal("sid-ahead", "s", "b", signal_id="y")).index, 1)
            gate.set()
            self.assertEqual(await k.result("sid-ahead"), ["a", "b"])
            await k.close()

        asyncio.run(main())

    def test_signal_receipts_and_only_if_waiting_are_atomic_across_processes(self) -> None:
        async def main() -> None:
            path = self.path("signal-receipts.db")
            gates = {"only": threading.Event(), "early": threading.Event()}
            gate_started = {"only": threading.Event(), "early": threading.Event()}

            def register(k: Kairo) -> None:
                @k.action("signal-gate", effect="unprotected")
                def signal_gate(key, ctx):
                    gate_started[key].set()
                    gates[key].wait()

                @k.workflow("signals")
                async def signals(ctx, key):
                    first = await ctx.wait_for("message")
                    await ctx.call("signal-gate", key)
                    return [first, await ctx.wait_for("message")]

                @k.workflow("signal-race")
                async def signal_race(ctx, _):
                    await ctx.call("signal-gate", "create")
                    first = await ctx.wait_for("message")
                    await ctx.call("signal-gate", "create-after")
                    return [first, await ctx.wait_for("message")]

            a = await self.open(path, lease_ms=50)
            b = await self.open(path, lease_ms=50)
            register(a)
            register(b)
            await a.start()
            await b.start()

            def waits(id: str) -> list[tuple]:
                return query(
                    path,
                    "SELECT id, status FROM kairo_run WHERE parent = ? AND plan = 'kairo.wait/message' ORDER BY created_at, id",
                    id,
                )

            async def waiting(id: str, n: int) -> None:
                await wait_until(lambda: len(waits(id)) == n and waits(id)[n - 1][1] not in DONE)

            await a.submit("signals", "only", id="signal-only-1")
            await waiting("signal-only-1", 1)
            only = await asyncio.gather(
                a.send_signal("signal-only-1", "message", "answer-a", only_if_waiting=True),
                b.send_signal("signal-only-1", "message", "answer-b", only_if_waiting=True),
                return_exceptions=True,
            )
            receipts = [x for x in only if isinstance(x, SignalReceipt)]
            failures = [x for x in only if isinstance(x, BaseException)]
            self.assertEqual(len(receipts), 1)
            self.assertEqual((receipts[0].index, receipts[0].early), (0, False))
            self.assertEqual(len(failures), 1)
            self.assertIsInstance(failures[0], NotWaitingError)
            await wait_until(gate_started["only"].is_set)
            self.assertEqual(len(waits("signal-only-1")), 1, "no answer was left for the next wait")
            gates["only"].set()
            await waiting("signal-only-1", 2)
            second = await a.send_signal("signal-only-1", "message", "second", only_if_waiting=True)
            self.assertEqual((second.index, second.early), (1, False))
            first_payload = "answer-a" if isinstance(only[0], SignalReceipt) else "answer-b"
            self.assertEqual(await a.result("signal-only-1"), [first_payload, "second"])
            with self.assertRaises(NotWaitingError):
                await a.send_signal("signal-only-1", "message", "late", only_if_waiting=True)
            with self.assertRaises(LookupError):
                await a.send_signal("no-such-workflow", "message", "x", only_if_waiting=True)

            await a.submit("signals", "early", id="signal-early-1")
            await waiting("signal-early-1", 1)
            sent = await asyncio.gather(
                a.send_signal("signal-early-1", "message", "early-a"),
                b.send_signal("signal-early-1", "message", "early-b"),
            )
            ordered = sorted(zip(sent, ("early-a", "early-b")), key=lambda x: x[0].index)
            self.assertEqual([(x.index, x.early) for x, _ in ordered], [(0, False), (1, True)])
            self.assertNotEqual(ordered[0][0].run_id, ordered[1][0].run_id)
            await wait_until(gate_started["early"].is_set)
            gates["early"].set()
            self.assertEqual(await a.result("signal-early-1"), [payload for _, payload in ordered])

            gates["create"] = threading.Event()
            gates["create-after"] = threading.Event()
            gate_started["create"] = threading.Event()
            gate_started["create-after"] = threading.Event()
            await a.submit("signal-race", None, id="signal-create-1")
            await wait_until(gate_started["create"].is_set)
            racing = asyncio.create_task(
                b.send_signal("signal-create-1", "message", "raced", only_if_waiting=True)
            )
            gates["create"].set()
            first = "raced"
            try:
                receipt = await racing
                self.assertEqual((receipt.index, receipt.early), (0, False))
            except NotWaitingError:
                await waiting("signal-create-1", 1)
                await a.send_signal("signal-create-1", "message", "manual", only_if_waiting=True)
                first = "manual"
            await wait_until(gate_started["create-after"].is_set)
            self.assertEqual(len(waits("signal-create-1")), 1, "the creation race did not leave an early signal")
            gates["create-after"].set()
            await waiting("signal-create-1", 2)
            await a.send_signal("signal-create-1", "message", "second", only_if_waiting=True)
            self.assertEqual(await a.result("signal-create-1"), [first, "second"])

            gates["legacy"] = threading.Event()
            gate_started["legacy"] = threading.Event()
            await a.submit("signals", "legacy", id="signal-legacy-1")
            await waiting("signal-legacy-1", 1)
            await asyncio.gather(
                a.signal("signal-legacy-1", "message", "legacy-a"),
                b.signal("signal-legacy-1", "message", "legacy-b"),
            )
            await wait_until(gate_started["legacy"].is_set)
            self.assertEqual(len(waits("signal-legacy-1")), 2)
            gates["legacy"].set()
            self.assertEqual(sorted(await a.result("signal-legacy-1")), ["legacy-a", "legacy-b"])
            await a.close()
            await b.close()

        asyncio.run(main())

    def test_a_wait_times_out(self) -> None:
        async def main() -> None:
            k = await self.open(self.path("late.db"))

            @k.workflow("w")
            async def w(ctx, _):
                try:
                    return await ctx.wait_for("approve", timeout=0.1)
                except TimedOutError:
                    return "timed out"

            await k.start()
            self.assertEqual(await k.run("w", None, id="late-1"), "timed out")
            await k.close()

        asyncio.run(main())

    def test_steps_over_a_limit_wait_for_a_slot_and_starts_keep_to_the_rate(self) -> None:
        async def main() -> None:
            k = await self.open(self.path("limits.db"), concurrency=3)
            lock = threading.Lock()
            seen = {"running": 0, "most": 0}
            starts: list[float] = []

            @k.action("slow", effect="unprotected", limit=2)
            def slow(n, ctx):
                with lock:
                    seen["running"] += 1
                    seen["most"] = max(seen["most"], seen["running"])
                time.sleep(0.02)
                with lock:
                    seen["running"] -= 1
                return n

            @k.action("paced", effect="unprotected", rate=600)  # one each 100ms
            def paced(n, ctx):
                with lock:
                    starts.append(time.monotonic())
                return n

            @k.workflow("w")
            async def w(ctx, _):
                out = await asyncio.gather(*[ctx.call("slow", i) for i in range(6)], *[ctx.call("paced", i) for i in range(3)])
                return sum(out[:6])

            await k.start()
            began = time.monotonic()
            self.assertEqual(await k.run("w", None, id="limits-1"), 15)
            self.assertLessEqual(seen["most"], 2, f"{seen['most']} steps of slow at once")
            starts.sort()
            # The i-th start is not before its turn: i spacings after the
            # workflow began (a start that comes late on its thread does not
            # fail this); 1ms for timers that fire early by their rounding.
            for i, s in enumerate(starts):
                self.assertGreaterEqual(s - began, i * 0.1 - 0.001, f"paced start {i} came {(s - began) * 1000:.0f}ms after the workflow began")
            await k.close()

        asyncio.run(main())

    def test_runtime_destinations_share_actual_weight_and_retry_after(self) -> None:
        async def main() -> None:
            resolved: list[str] = []

            def limits(destination: str) -> DestinationLimits:
                resolved.append(destination)
                return DestinationLimits(weight_per_minute=60_000)

            k = await self.open(self.path("runtime-destinations.db"), destination_limits=limits)
            state = {"runs": 0, "first_finished": 0.0, "second_started": 0.0, "retry_attempts": 0, "retry_began": 0.0}

            @k.action("metered", effect="unprotected")
            def metered(value, ctx):
                state["runs"] += 1
                if value == "first":
                    ctx.set_weight(10_100)
                    state["first_finished"] = time.monotonic()
                elif value == "second":
                    state["second_started"] = time.monotonic()
                return state["runs"]

            @k.action("retry-after", effect="unprotected", max_attempts=2, backoff="1ms")
            def retry_after(_value, _ctx):
                state["retry_attempts"] += 1
                if state["retry_attempts"] == 1:
                    state["retry_began"] = time.monotonic()
                    raise RetryAfterError("busy", 0.08)
                return time.monotonic() - state["retry_began"]

            @k.workflow("w")
            async def w(ctx, _):
                a = await ctx.call("metered", "same", destination="provider-a")
                b = await ctx.call("metered", "same", destination="provider-b")
                await ctx.call("metered", "first", destination="provider-a")
                await ctx.call("metered", "second", destination="provider-a")
                retry_delay = await ctx.call("retry-after", None, destination="provider-a")
                return {"a": a, "b": b, "retry_delay": retry_delay}

            await k.start()
            out = await k.run("w", None, id="runtime-destinations-1")
            self.assertNotEqual(out["a"], out["b"], "different destinations must have different call identities")
            self.assertIn("provider-a", resolved)
            self.assertIn("provider-b", resolved)
            self.assertGreaterEqual(state["second_started"] - state["first_finished"], 0.075)
            self.assertGreaterEqual(out["retry_delay"], 0.06)
            await k.close()

        asyncio.run(main())

    def test_shared_limits_pace_actions_across_embedded_runtimes(self) -> None:
        async def main() -> None:
            path = self.path("shared-limits.db")
            starts: list[float] = []

            async def make() -> Kairo:
                k = await self.open(path)

                @k.action("shared-scope", effect="unprotected", destination="provider", shared_limits=True)
                def shared_scope(_input, _ctx):
                    return None

                @k.action("limited", effect="unprotected", destination="provider", rate=600)
                def limited(_input, _ctx):
                    starts.append(time.monotonic())

                @k.workflow("shared")
                async def shared(ctx, _input):
                    return await ctx.call("limited")

                await k.start()
                return k

            a, b = await asyncio.gather(make(), make())
            await asyncio.gather(a.run("shared", None, id="shared-a"), b.run("shared", None, id="shared-b"))
            starts.sort()
            self.assertGreaterEqual(starts[1] - starts[0], 0.09)
            await asyncio.gather(a.close(), b.close())

        asyncio.run(main())

    def test_submit_result_and_list(self) -> None:
        async def main() -> None:
            k = await self.open(self.path("list.db"))

            @k.workflow("double")
            async def double(ctx, n):
                return 2 * n

            @k.workflow("other")
            async def other(ctx, _):
                return None

            @k.workflow("parent")
            async def parent(ctx, n):
                return await ctx.workflow("double", n)

            await k.start()
            ids = ["list-1", "list-2", "list-3"]
            for i, id in enumerate(ids):
                self.assertEqual(await k.submit("double", i, id=id, meta={"user": id}), id)
            await k.run("other", None, id="other-1")
            self.assertEqual(await k.run("parent", 5, id="parent-1"), 10)
            for i, id in enumerate(ids):
                self.assertEqual(await k.result(id), 2 * i)
            all = await k.list(workflow="double")
            self.assertEqual(len(all), 3, "the child workflow of parent-1 is not a root")
            for i, r in enumerate(all):
                self.assertEqual(r["run_id"], ids[i])
                self.assertEqual(r["workflow"], "double")
                self.assertEqual(r["meta"], {"user": ids[i]})
                self.assertEqual(r["status"], "completed")
                self.assertTrue(r["created_at"] > 0 and r["updated_at"] >= r["created_at"])
            page = await k.list(workflow="double", after=all[0]["run_id"], limit=1)
            self.assertEqual([r["run_id"] for r in page], ["list-2"])
            self.assertEqual(len(await k.list()), 5)
            since = datetime.datetime.fromtimestamp(all[0]["created_at"] / 1000)
            self.assertEqual(len(await k.list(status="completed", since=since)), 5)
            self.assertEqual(len(await k.list(until=all[0]["created_at"])), 0)
            await k.close()

        asyncio.run(main())

    def test_a_transient_store_error_retries_the_workflow_without_recording_failure(self) -> None:
        async def main() -> None:
            path = self.path("store-retry.db")
            store = FailingOnce(SQLiteStore(path), "store-retry-1")
            # The clock is the test's: a lease expires when the test moves it,
            # not because a loaded machine renewed it late (issue #84).
            clock = {"now": int(time.time() * 1000)}

            def expire() -> None:
                clock["now"] += 100  # past every lease (50 ms) taken so far

            b = await EmbeddedBackend.open(store, wasm=self.wasm, lease_ms=50, now=lambda: clock["now"])
            k = Kairo(backend=b)
            runs = {"first": 0, "second": 0, "workflow": 0, "explicit": 0}
            armed = False

            @k.action("first")
            def first(_, ctx):
                runs["first"] += 1
                return "one"

            @k.action("second", effect="unprotected")
            def second(_, ctx):
                runs["second"] += 1
                return "two"

            @k.workflow("store-retry")
            async def store_retry(ctx, _):
                nonlocal armed
                runs["workflow"] += 1
                a = await ctx.call("first")
                if not armed:
                    armed = True
                    store.fail = True
                return a + await ctx.call("second")

            @k.workflow("explicit-retry")
            async def explicit_retry(ctx, _):
                runs["explicit"] += 1
                if runs["explicit"] == 1:
                    raise WorkflowRetryError("try later")
                return "ok"

            await k.start()
            retried = asyncio.ensure_future(k.run("store-retry", None, id="store-retry-1"))
            # The failure was injected and the drive gave it up: its lease expires.
            # The clock moves only after the hand-over, whose expiry is read
            # from the clock (issue #99).
            await wait_until(lambda: "store-retry-1" in store.handed)
            expire()
            self.assertEqual(await retried, "onetwo")
            self.assertEqual((runs["first"], runs["second"]), (1, 1))
            self.assertGreaterEqual(runs["workflow"], 2)
            self.assertEqual((await k.backend.get("store-retry-1"))["status"], "completed")
            explicit = asyncio.ensure_future(k.run("explicit-retry", None, id="explicit-retry-1"))
            await wait_until(lambda: "explicit-retry-1" in store.handed)
            expire()
            self.assertEqual(await explicit, "ok")
            self.assertEqual(runs["explicit"], 2)
            await k.close()

        asyncio.run(main())

    async def replayed(self, name: str, observe: Any = None, slow: bool = False):
        """A runtime whose workflows give up their drive with
        WorkflowRetryError to be replayed (ADR 0063), on a clock of the
        test's: expire(id, then) waits until id's drive was handed over,
        calls then, and moves the clock past the lease. slow: each read and
        write takes a turn of the event loop, as over a network."""
        base: Any = SQLiteStore(self.path(name))
        if slow:
            base = Slow(base)
        store = FailingOnce(base, "none")
        clock = {"now": int(time.time() * 1000)}
        b = await EmbeddedBackend.open(store, wasm=self.wasm, lease_ms=50, now=lambda: clock["now"])
        k = Kairo(backend=b, observe=observe)

        async def expire(id: str, then: Any = None) -> None:
            await wait_until(lambda: id in store.handed)
            store.handed.discard(id)
            if then is not None:
                then()
            clock["now"] += 100

        return k, expire

    def test_a_replay_that_leaves_its_record_stops_before_a_real_call(self) -> None:
        """A replay that makes a real call it did not make before, while the
        call it made then is not reached, stops before the new call runs:
        nothing is made, no outcome is recorded even if the workflow catches
        the error, and it goes on once code that replays as it first ran
        drives it (ADR 0084)."""

        async def main() -> None:
            stuck: list[str] = []
            k, expire = await self.replayed("diverged.db", lambda o: stuck.append(o.error or "") if o.kind == RUN_STUCK else None)
            paid: list[int] = []
            state = {"amount": 1, "drives": 0}

            @k.action("pay")
            def pay(n, ctx):
                paid.append(n)
                return "paid"

            @k.workflow("w")
            async def w(ctx, _):
                try:
                    await ctx.call("pay", state["amount"])  # from outside the record
                except Exception:
                    pass  # even caught, it stops
                state["drives"] += 1
                if state["drives"] == 1:
                    raise WorkflowRetryError("replay me")
                return "done"

            await k.start()
            result = asyncio.ensure_future(k.run("w", None, id="diverged-1"))
            await expire("diverged-1", lambda: state.update(amount=2))
            await wait_until(lambda: any("left its record" in e for e in stuck))
            self.assertEqual(paid, [1])
            self.assertFalse(finished(await k.backend.get("diverged-1")))
            await expire("diverged-1", lambda: state.update(amount=1))
            self.assertEqual(await result, "done")
            self.assertEqual(paid, [1])
            await k.close()

        asyncio.run(main())

    def test_calls_made_at_once_are_not_taken_for_a_divergence(self) -> None:
        """Calls made at once are not judged before the function can go no
        further: a new real call waits while another recorded one is still
        to be reached (ADR 0084, decision 2)."""

        async def main() -> None:
            k, expire = await self.replayed("at-once.db", slow=True)
            calls: list[str] = []
            state = {"drives": 0}

            @k.action("act")
            def act(what, ctx):
                calls.append(what)
                return what

            @k.action("look", effect="unprotected")
            def look(what, ctx):
                return what

            @k.workflow("w")
            async def w(ctx, _):
                state["drives"] += 1
                first = state["drives"] == 1
                b_done = asyncio.Event()

                async def a() -> None:
                    await ctx.call("act", "a1")
                    if first:
                        await b_done.wait()  # the record has b1 when the drive is given up
                        raise WorkflowRetryError("replay me")
                    await ctx.call("act", "a2")  # new, while b1 may not be reached yet

                async def b() -> None:
                    for step in ("b0", "b0.1", "b0.2"):
                        await ctx.call("look", step)
                    await ctx.call("act", "b1")
                    b_done.set()

                await asyncio.gather(a(), b())
                return "done"

            await k.start()
            result = asyncio.ensure_future(k.run("w", None, id="at-once-1"))
            await expire("at-once-1")
            self.assertEqual(await result, "done")
            self.assertEqual(sorted(calls), ["a1", "a2", "b1"])
            await k.close()

        asyncio.run(main())

    def test_retries_and_typed_errors(self) -> None:
        """An action's retryable failures are retried up to its max_attempts,
        its backoff apart; a call that fails is a CallError, a workflow that
        fails a WorkflowError."""

        async def main() -> None:
            k = await self.open(self.path("retry.db"))
            runs = {"flaky": 0, "broken": 0}

            @k.action("flaky", effect="unprotected", max_attempts=5, backoff="1ms")
            def flaky(_, ctx):
                runs["flaky"] += 1
                if runs["flaky"] < 5:
                    raise RetryableError("busy")
                return runs["flaky"]

            @k.action("broken", effect="unprotected", max_attempts=5)
            def broken(_, ctx):
                runs["broken"] += 1
                raise OSError("no such file")

            @k.workflow("w")
            async def w(ctx, _):
                n = await ctx.call("flaky")
                try:
                    await ctx.call("broken")
                    raise AssertionError("broken did not fail")
                except CallError as e:
                    if e.action != "broken" or e.status != "failed" or "no such file" not in e.message:
                        raise AssertionError(f"not the CallError: {e!r}") from e
                await ctx.call("broken", 1)
                return n

            await k.start()
            with self.assertRaises(WorkflowError) as cm:
                await k.run("w", None, id="retry-1")
            self.assertEqual(cm.exception.id, "retry-1")
            self.assertIn("no such file", cm.exception.message)
            self.assertEqual(runs["flaky"], 5)
            self.assertEqual(runs["broken"], 2, "a failure not retryable: once each")
            await k.close()

        asyncio.run(main())

    def test_observe(self) -> None:
        """observe is told of runs that start and settle and of steps'
        attempts; an observer that raises does not stop the runtime."""

        async def main() -> None:
            seen: list[Observation] = []

            def observer(o: Observation) -> None:
                seen.append(o)
                if o.kind == STEP_STARTED and o.action == "boom":
                    raise RuntimeError("an observer that raises does not stop the runtime")

            logger = logging.getLogger("kairo_sdk.test_observe")
            k = await self.open(self.path("observe.db"), logger=logger, observe=observer)
            flaky_runs = [0]

            @k.action("flaky", effect="unprotected", backoff="1ms")
            def flaky(_, ctx):
                flaky_runs[0] += 1
                if flaky_runs[0] == 1:
                    raise RetryableError("busy")
                return "ok"

            @k.action("boom", effect="unprotected")
            def boom(_, ctx):
                return "b"

            @k.workflow("w")
            async def w(ctx, _):
                return await ctx.call("flaky") + await ctx.call("boom")

            await k.start()
            with self.assertLogs(logger, level="ERROR") as logs:
                self.assertEqual(await k.run("w", None, id="obs-1"), "okb")
            await k.close()
            self.assertEqual(len(logs.records), 1)
            self.assertIn("the observer raised", logs.records[0].getMessage())
            got = []
            for o in seen:
                self.assertGreater(o.at, 0, f"no time: {o}")
                if o.kind == RUN_STARTED:
                    got.append(f"start {o.plan} {o.workflow}")
                elif o.kind == RUN_SETTLED:
                    got.append(f"settled {o.plan} {o.status}")
                elif o.kind == STEP_STARTED:
                    got.append(f"step {o.action} {o.attempt}")
                elif o.kind == STEP_FINISHED:
                    self.assertIsNotNone(o.duration)
                    got.append(f"step {o.action} {o.attempt} {o.status} {o.error}")
            self.assertEqual(
                got,
                [
                    "start kairo.workflow w",
                    "start kairo.call/flaky ",
                    "step flaky 1",
                    # The error as recorded: the Python SDK records the exception's type with it.
                    "step flaky 1 retryable RetryableError: busy",
                    "step flaky 2",
                    "step flaky 2 ok ",
                    "settled kairo.call/flaky completed",
                    "start kairo.call/boom ",
                    "step boom 1",
                    "step boom 1 ok ",
                    "settled kairo.call/boom completed",
                    "settled kairo.workflow completed",
                ],
            )

        asyncio.run(main())

    def test_versions_are_pinned(self) -> None:
        """A run goes on with the version it started with; new runs start with
        the current one; a process without a run's version leaves it (ADR 0060)."""
        path = self.path("versions.db")
        runs: dict[str, int] = {}

        async def start(*versions: str) -> Kairo:
            k = await self.open(path, lease_ms=100)
            for i, v in enumerate(versions):

                async def w(ctx, _, v=v):
                    runs[v] = runs.get(v, 0) + 1
                    return f"{v}:{await ctx.wait_for('go')}"

                k.workflow("w", version=v, draining=i < len(versions) - 1)(w)
            await k.start()
            return k

        async def main() -> None:
            k1 = await start("1")
            await k1.submit("w", None, id="ver-1")
            await wait_until(lambda: runs.get("1") == 1)
            await k1.close()  # its drive lease is left expired

            # Only version 2 here: it does not drive ver-1.
            k2 = await start("2")
            await k2.tick()  # takes up ver-1's lease, as a sweep does
            self.assertEqual(runs.get("2", 0), 0, "version 2 drove a version 1 run")
            await k2.close()

            k3 = await start("1", "2")
            await k3.signal("ver-1", "go", "x")
            self.assertEqual(await asyncio.wait_for(k3.result("ver-1"), 10), "1:x")
            await k3.submit("w", None, id="ver-2")
            await k3.signal("ver-2", "go", "y")
            self.assertEqual(await asyncio.wait_for(k3.result("ver-2"), 10), "2:y")
            self.assertEqual((await k3.backend.get("ver-1")).get("version"), "1")
            self.assertEqual((await k3.backend.get("ver-2")).get("version"), "2")
            await k3.close()

            bad = await self.open(self.path("versions-bad.db"))
            for v in ("1", "2"):

                async def f(ctx, _):
                    return None

                bad.workflow("w", version=v)(f)
            with self.assertRaisesRegex(ValueError, "2 current versions"):
                await bad.start()
            await bad.close()

        asyncio.run(main())

    def test_settings_change_under_a_call(self) -> None:
        """An action's settings change while a call of it waits to retry: the
        call goes on under the new ones (it used to stop for good).

        The retry fires only from tick, once the test has moved its clock
        past the backoff: a timer armed in the process would fire after the
        backoff in real time, on a slow machine while run is still returning,
        and run would then finish instead of suspending (issue 89)."""
        path = self.path("settings.db")
        attempts = [0]
        clock = {"now": int(time.time() * 1000)}

        async def start(timeout: str | None = None) -> Kairo:
            k = await self.open(path, mode="suspend", now=lambda: clock["now"], manual_timers=True)

            @k.workflow("w")
            async def w(ctx, _):
                return await ctx.call("a")

            @k.action("a", effect="unprotected", backoff="50ms", timeout=timeout)
            def a(_, ctx):
                attempts[0] += 1
                if attempts[0] == 1:
                    raise RetryableError("busy")
                return "ok"

            await k.start()
            return k

        async def main() -> None:
            k = await start()
            with self.assertRaises(Suspended):
                await k.run("w", None, id="set-1")
            await k.close()
            clock["now"] += 1_000  # the retry is due
            k = await start("1m")  # a deploy changed its settings
            for _ in range(400):
                await k.tick()
                if (await k.backend.get("set-1"))["status"] in DONE:
                    break
                await asyncio.sleep(0.025)
            self.assertEqual(await k.run("w", None, id="set-1"), "ok")
            await k.close()

        asyncio.run(main())

    def test_an_effect_is_not_weakened(self) -> None:
        """A real attempt is out when its action is changed to unprotected: the
        call does not go on under the new settings (it would be retried on its
        unknown outcome); tick goes on with the others; resolve_failed settles it."""
        path = self.path("weakened.db")
        stuck: list[str] = []
        quiet = logging.getLogger("kairo_sdk.test_weakened")
        quiet.addHandler(logging.NullHandler())
        quiet.propagate = False

        def observer(o: Observation) -> None:
            if o.kind == RUN_STUCK:
                stuck.append(o.error)

        async def start(mode: str, effect: str) -> Kairo:
            k = await self.open(path, lease_ms=100, mode=mode, logger=quiet, observe=observer)

            @k.action("pay", effect=effect)
            def pay(_, ctx):
                ctx.cancelled.wait()  # the process stops while it runs
                raise RuntimeError("stopped")

            @k.workflow("w")
            async def w(ctx, _):
                try:
                    await ctx.call("pay")
                    return "paid"
                except CallError as e:
                    return f"resolved: {e.message}"

            @k.workflow("nap")
            async def nap(ctx, _):
                await ctx.sleep(0.2)
                return "rested"

            await k.start()
            return k

        async def main() -> None:
            # A resident process: pay's real attempt is out (its intent
            # recorded) when it stops; nap's timer is in the store.
            k = await start("wait", "real")
            for w in ("w", "nap"):
                await k.submit(w, None, id=f"{w}-1")
            found: dict[str, str] = {}

            def out() -> bool:
                pay, nap = children(path, "w-1"), children(path, "nap-1")
                if pay:
                    found["call"] = pay[0]
                return bool(pay) and bool(nap) and bool(query(path, "SELECT 1 FROM kairo_timer WHERE run = ?", nap[0]))

            await wait_until(out)
            await k.close()

            k = await start("suspend", "unprotected")  # a deploy made pay unprotected
            # Ticks, as a scheduler's, until nap's timer has fired and nap has
            # finished, and pay's call (its lease expired) was found stuck.
            for _ in range(400):
                await k.tick()
                if self.status(path, "nap-1") in DONE and any(EFFECT_WEAKENED in e for e in stuck):
                    break
                await asyncio.sleep(0.025)
            self.assertEqual(await k.run("nap", None, id="nap-1"), "rested", "the other run did not go on")
            self.assertTrue(any(EFFECT_WEAKENED in e for e in stuck), f"stuck: {stuck}")
            self.assertNotIn(self.status(path, found["call"]), DONE, "the call went on")
            await k.resolve_failed(found["call"], "not paid")
            self.assertIn("not paid", await k.run("w", None, id="w-1"))
            await k.close()

        asyncio.run(main())

    def test_a_childs_version_not_here(self) -> None:
        """A child workflow goes on with the version it started with: a process
        that has its parent's version but not the child's leaves both, without
        failing the parent; one with both finishes them (ADR 0060)."""
        path = self.path("child-version.db")
        runs: dict[str, int] = {}

        def add(k: str) -> None:
            runs[k] = runs.get(k, 0) + 1

        async def start(*child_versions: str) -> Kairo:
            k = await self.open(path, lease_ms=100)

            @k.workflow("parent")
            async def parent(ctx, _):
                add("parent")
                return await ctx.workflow("child")

            for i, v in enumerate(child_versions):

                async def child(ctx, _, v=v):
                    add(f"child {v}")
                    return f"{v}:{await ctx.wait_for('go')}"

                k.workflow("child", version=v, draining=i < len(child_versions) - 1)(child)
            await k.start()
            return k

        async def main() -> None:
            k = await start("1")
            await k.submit("parent", None, id="fam-1")
            found: list[str] = []

            def child_runs() -> bool:
                kids = children(path, "fam-1")
                if kids and runs.get("child 1") == 1:
                    found.append(kids[0])
                    return True
                return False

            await wait_until(child_runs)
            await k.close()

            k = await start("2")  # the parent's version, not the child's
            await wait_until(lambda: runs.get("parent", 0) >= 2)  # it took the parent up
            self.assertNotIn(self.status(path, "fam-1"), DONE, "the parent ended without its child's version")
            self.assertEqual(runs.get("child 2", 0), 0, "version 2 drove a version 1 child")
            await k.close()

            k = await start("1", "2")
            await k.signal(found[0], "go", "x")
            self.assertEqual(await asyncio.wait_for(k.result("fam-1"), 10), "1:x")
            await k.close()

        asyncio.run(main())


if __name__ == "__main__":
    unittest.main()


DSN = os.environ.get("KAIRO_SDK_PG_DSN", "")

try:
    import psycopg_pool  # noqa: F401

    HAS_PSYCOPG = True
except ImportError:
    HAS_PSYCOPG = False


@unittest.skipUnless(HAS_GO and HAS_WASMTIME and HAS_PSYCOPG and DSN, "go, wasmtime, psycopg_pool or KAIRO_SDK_PG_DSN missing")
class DrivingPostgresTest(unittest.TestCase):
    """The same on PostgreSQL: the drive lease's claim and hand-off, signals
    sent ahead, and listing, in its SQL."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-driving-pg-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    def run_pg(self, body) -> None:
        from psycopg_pool import AsyncConnectionPool

        from kairo_sdk.store import PostgresStore

        prefix = f"kd{os.getpid()}_{body.__name__}_"[:30]

        async def main() -> None:
            pool = AsyncConnectionPool(DSN, min_size=1, max_size=8, open=False)
            await pool.open()
            try:

                async def open_(store: Any = None, lease_ms: int = 30_000) -> Kairo:
                    b = await EmbeddedBackend.open(store or PostgresStore(pool, prefix=prefix), wasm=self.wasm, lease_ms=lease_ms)
                    return Kairo(backend=b)

                await body(open_, lambda: PostgresStore(pool, prefix=prefix))
            finally:
                async with pool.connection() as c:
                    for t in ("run", "event", "timer", "lease"):
                        await c.execute(f"DROP TABLE IF EXISTS {prefix}{t}")
                await pool.close()

        asyncio.run(main())

    def test_a_gone_process_is_taken_up_before_its_lease_expires(self) -> None:
        """A process whose session ended (its advisory lock gone with it) has its
        workflow taken up long before its lease expires (ADR 0086)."""
        writes = {"n": 0}

        async def body(open_, pg_store) -> None:
            async def start(store: Any, hang: bool, owner_check_ms: int | None = None) -> Kairo:
                kw = {"owner_check_ms": owner_check_ms} if owner_check_ms else {}
                b = await EmbeddedBackend.open(store, wasm=self.wasm, lease_ms=30_000, **kw)
                k = Kairo(backend=b)

                @k.action("write")
                def write(p, ctx):
                    writes["n"] += 1
                    return f"wrote {p}"

                @k.workflow("w")
                async def w(ctx, p):
                    out = await ctx.call("write", p)
                    if hang:
                        await asyncio.Event().wait()
                    return out + "!"

                await k.start()
                return k

            store = Dying(pg_store())
            k1 = await start(store, True)
            await k1.submit("w", "f", id="gone-pg")

            async def wrote() -> bool:
                return any(c["status"] == "completed" for c in await k1.children("gone-pg"))

            for _ in range(400):
                if await wrote():
                    break
                await asyncio.sleep(0.025)
            store.dead = True
            # Its session ends, as with its process.
            live = k1.backend.runtime._live
            cur = await live._conn.execute("SELECT pg_backend_pid()")
            (pid,) = await cur.fetchone()
            async with store._store.pool.connection() as c:
                await c.execute("SELECT pg_terminate_backend(%s)", (pid,))
            k2 = await start(pg_store(), False, owner_check_ms=100)
            self.assertEqual(await asyncio.wait_for(k2.result("gone-pg"), 10), "wrote f!")
            self.assertEqual(writes["n"], 1)
            await k2.close()
            await k1.close()

        self.run_pg(body)

    def test_a_stopped_driver_is_taken_up(self) -> None:
        writes = {"n": 0}

        async def body(open_, pg_store) -> None:
            async def start(store: Any, hang: bool) -> Kairo:
                k = await open_(store, lease_ms=200)

                @k.action("write")
                def write(p, ctx):
                    writes["n"] += 1
                    return f"wrote {p}"

                @k.workflow("w")
                async def w(ctx, p):
                    out = await ctx.call("write", p)
                    if hang:
                        await asyncio.Event().wait()
                    return out + "!"

                await k.start()
                return k

            store = Dying(pg_store())
            k1 = await start(store, True)
            await k1.submit("w", "f", id="taken-pg")
            await wait_until(lambda: writes["n"] == 1)
            # The write's outcome recorded: otherwise the real call would stop
            # for review when its lease expires (issue #89).
            for _ in range(400):
                if any(c["status"] == "completed" for c in await k1.children("taken-pg")):
                    break
                await asyncio.sleep(0.025)
            else:
                self.fail("the write's outcome was not recorded")
            store.dead = True
            k2 = await start(pg_store(), False)
            self.assertEqual(await asyncio.wait_for(k2.result("taken-pg"), 10), "wrote f!")
            self.assertEqual(writes["n"], 1)
            await k2.close()
            await k1.close()

        self.run_pg(body)

    def test_an_earlier_runs_late_outcome_changes_nothing(self) -> None:
        async def body(open_, pg_store) -> None:
            await earlier_runs_late_outcome(self, pg_store(), self.wasm)

        self.run_pg(body)

    def test_signals_ahead_submit_result_and_list(self) -> None:
        gate = threading.Event()

        async def body(open_, pg_store) -> None:
            k = await open_()

            @k.action("gate", effect="unprotected")
            def gate_(_, ctx):
                gate.wait(10)

            @k.workflow("w")
            async def w(ctx, _):
                await ctx.call("gate")
                return [await ctx.wait_for("s"), await ctx.wait_for("s", timeout=60)]

            await k.start()
            for id in ("pg-1", "pg-2"):
                await k.submit("w", None, id=id, meta={"user": id})
            for id in ("pg-1", "pg-2"):
                for p in ("first", "second"):
                    await k.signal(id, "s", f"{id} {p}")
            gate.set()
            for id in ("pg-1", "pg-2"):
                self.assertEqual(await k.result(id), [f"{id} first", f"{id} second"])
            rows = await k.list(workflow="w")
            self.assertEqual([(r["run_id"], r["meta"]) for r in rows], [("pg-1", {"user": "pg-1"}), ("pg-2", {"user": "pg-2"})])
            self.assertEqual([r["run_id"] for r in await k.list(workflow="w", after="pg-1")], ["pg-2"])
            await k.close()

        self.run_pg(body)
