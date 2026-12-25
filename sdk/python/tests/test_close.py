"""What close (and a caller that stops waiting) leaves of a real step it
races (issue #277): a step whose intent is recorded has its handler started,
one whose handler never started has none recorded, and nothing is written in
the background once close has returned. The orders are made by gates, not by
time. On SQLite files and, with KAIRO_SDK_PG_DSN (and psycopg_pool), on
PostgreSQL. Needs go (to build kairo.wasm from this repository) and wasmtime."""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import sqlite3
import tempfile
import threading
import time
import unittest
from collections.abc import AsyncIterator, Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from kairo_sdk.backend import EmbeddedBackend
from kairo_sdk.observe import RUN_STARTED, Observation
from kairo_sdk.store import SQLiteStore, WorkflowRetryError
from kairo_sdk.worker import TaskContext
from kairo_sdk.workflow import Kairo, RetryableError, StoppedError, Suspended, UnknownOutcomeError

try:
    from .test_workflow import HAS_GO, HAS_WASMTIME, build_wasm
except ImportError:  # discovered from tests/ as a top-level module
    from test_workflow import HAS_GO, HAS_WASMTIME, build_wasm

DSN = os.environ.get("KAIRO_SDK_PG_DSN", "")

try:
    import psycopg_pool  # noqa: F401

    HAS_PSYCOPG = True
except ImportError:
    HAS_PSYCOPG = False

HOUR = 3600 * 1000
MODES = ("suspend", "wait")
Pay = Callable[[Any, TaskContext], Any]


async def within(aw: Awaitable[Any]) -> Any:
    """aw, or a failure instead of a test that hangs."""
    return await asyncio.wait_for(aw, 20)


async def begun(aw: Awaitable[Any]) -> asyncio.Future[Any]:
    """aw as a task that has gone as far as it can without I/O."""
    fut = asyncio.ensure_future(aw)
    for _ in range(50):
        await asyncio.sleep(0)
    return fut


class Gate:
    """A store that holds, once armed, one transaction of a run: before it
    begins, or once it has committed and before its answer is seen. A caller
    cancelled there is cut off, as a driver cuts off a COMMIT it waits for."""

    def __init__(self, store: Any) -> None:
        self._store = store
        self._run = ""
        self._left = 0
        self._committed = False
        self.entered, self.go = asyncio.Event(), asyncio.Event()

    def arm(self, run: str, nth: int = 1, *, committed: bool) -> None:
        """Holds the nth transaction, from now, of run (of a call of workflow
        w, if run is "w/")."""
        self._run, self._left, self._committed = run, nth, committed

    def __getattr__(self, name: str) -> Any:
        v = getattr(self._store, name)
        if name != "with_run":
            return v

        async def with_run(id: str, *args: Any, **kw: Any) -> Any:
            held = False
            if self._left and (id.startswith(self._run) if self._run.endswith("/") else id == self._run):
                self._left -= 1
                held = self._left == 0
            if held and not self._committed:
                self.entered.set()
                await self.go.wait()
            out = await v(id, *args, **kw)
            if held and self._committed:
                self.entered.set()
                await self.go.wait()
            return out

        return with_run


class Journal:
    """A store that keeps the writes asked of it, and once armed holds the
    look for a call's work to take up (the read before it is taken up)."""

    WRITES = {"with_run", "claim_drive", "end_drive", "hand_over", "renew_leases", "expire_leases", "remove_finished"}

    def __init__(self, store: Any) -> None:
        self._store = store
        self.writes: list[str] = []
        self.armed = False
        self.entered, self.go = asyncio.Event(), asyncio.Event()

    def __getattr__(self, name: str) -> Any:
        v = getattr(self._store, name)
        if name in self.WRITES:

            async def write(*args: Any, **kw: Any) -> Any:
                self.writes.append(name)
                return await v(*args, **kw)

            return write
        if name == "recoverable":

            async def recoverable(*args: Any) -> Any:
                out = await v(*args)
                if self.armed:
                    self.entered.set()
                    await self.go.wait()
                return out

            return recoverable
        return v


class Losing:
    """A pool that loses, once, the answer to the COMMIT of a transaction
    that recorded a real step's intent: the transaction is committed, or
    rolled back. asks: how often it then cannot be asked what became of it."""

    def __init__(self, pool: Any, *, committed: bool, asks: int = 0) -> None:
        self._pool, self.committed, self.asks, self.lost = pool, committed, asks, False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._pool, name)

    @contextlib.asynccontextmanager
    async def connection(self) -> AsyncIterator[Any]:
        async with self._pool.connection() as conn:
            yield LosingConnection(self, conn)


class LosingConnection:
    def __init__(self, losing: Losing, conn: Any) -> None:
        self._losing, self._conn, self._intent = losing, conn, False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    async def execute(self, q: str, params: tuple[Any, ...] = ()) -> Any:
        if "txid_status" in q and self._losing.asks:
            self._losing.asks -= 1
            raise ConnectionError("not to be reached")
        self._intent = self._intent or any(isinstance(p, str) and '"kind": "intent"' in p for p in params)
        return await self._conn.execute(q, params)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        import psycopg

        lose = False
        async with self._conn.transaction():
            yield
            lose = self._intent and not self._losing.lost
            if lose and not self._losing.committed:
                raise psycopg.Rollback
        if lose:
            self._losing.lost = True
            raise ConnectionError("the answer was lost")


class Renewing:
    """A store whose lease renewal is under way until let go, and is not cut
    short by a cancellation: the database has it already."""

    def __init__(self, store: Any) -> None:
        self._store = store
        self.entered, self.go = asyncio.Event(), asyncio.Event()
        self.ended: list[str] = []

    def __getattr__(self, name: str) -> Any:
        v = getattr(self._store, name)
        if name != "renew_leases":
            return v

        async def renew(*args: Any) -> None:
            self.entered.set()
            cut: BaseException | None = None
            while not self.go.is_set():
                try:
                    await self.go.wait()
                except asyncio.CancelledError as e:
                    cut = e
            try:
                await v(*args)
            finally:
                self.ended.append("renewal")
            if cut is not None:
                raise cut

        return renew


class Handler:
    """The real action's handler: counts its runs, and returns once told to
    stop (if it heeds that) or let go."""

    def __init__(self, heeds: bool = True) -> None:
        self.runs = 0
        self.heeds = heeds
        self.told: list[bool] = []
        self.started, self.go, self.returned = threading.Event(), threading.Event(), threading.Event()

    def __call__(self, _: Any, ctx: TaskContext) -> str:
        self.runs += 1
        if self.heeds:
            ctx.cancelled.on_set(self.go.set)
        self.started.set()
        self.go.wait(10)
        self.told.append(ctx.cancelled.is_set())
        self.returned.set()
        return "paid"

    async def ended(self) -> tuple[int, list[bool]]:
        """How often it ran, and whether it was told to stop each time, once it returned."""
        await asyncio.to_thread(self.returned.wait, 5)
        return self.runs, self.told


class CloseCases:
    """The cases, on each store (with_stores gives a body what opens one)."""

    wasm: str

    def with_stores(self, body: Callable[[Callable[[], Any]], Awaitable[None]]) -> None:
        raise NotImplementedError

    async def process(self, store: Any, mode: str, pay: Pay, *, later: int = 0, lease_ms: int = 30_000,
                      observe: Callable[[Observation], None] | None = None, manual_timers: bool = False, **action: Any) -> Kairo:
        """A process whose workflow w calls the real action pay once. later:
        how far its clock is ahead (ms); manual_timers: timers fire in its
        ticks only."""
        b = await EmbeddedBackend.open(store, wasm=self.wasm, now=lambda: int(time.time() * 1000) + later, lease_ms=lease_ms,
                                       manual_timers=manual_timers)
        k = Kairo(backend=b, mode=mode, observe=observe)
        k.action("pay", effect="real", **action)(pay)

        @k.workflow("w")
        async def w(ctx, x):
            return await ctx.call("pay", x)

        await k.start()
        return k

    async def finish_elsewhere(self, store: Any, id: str, **action: Any) -> tuple[str, int]:
        """The next process, once every lease has expired, goes on with
        workflow id until its call ends or stops for review: its status, and
        how often pay ran there."""
        runs: list[Any] = []
        k = await self.process(store, "suspend", lambda x, _: runs.append(x) or "paid", later=HOUR, **action)
        try:
            for _ in range(10):
                await within(k.tick())
                calls = await k.children(id)
                if calls and calls[0]["status"] in ("completed", "blocked"):
                    return calls[0]["status"], len(runs)
            raise AssertionError(f"workflow {id} does not go on: {calls}")
        finally:
            await within(k.close())

    def each_mode(self, body: Callable[[Callable[[], Any], str], Awaitable[None]]) -> None:
        for mode in MODES:
            with self.subTest(mode=mode):
                self.with_stores(lambda open_store, mode=mode: body(open_store, mode))

    def test_close_while_a_steps_intent_commits(self) -> None:
        """The intent is committed: the handler starts, told to stop, and the
        step is not run again."""

        async def body(open_store, mode) -> None:
            store, pay = Gate(open_store()), Handler()
            store.arm("w1/", committed=True)
            k = await self.process(store, mode, pay)
            ran = asyncio.ensure_future(k.run("w", None, id="w1"))
            await within(store.entered.wait())
            closed = await begun(k.close())
            store.go.set()
            await within(closed)
            await within(asyncio.gather(ran, return_exceptions=True))
            self.assertEqual(await pay.ended(), (1, [True]), "handlers started, and told to stop")
            # It may have acted: for review, not run again (invariant 5).
            self.assertEqual(await self.finish_elsewhere(open_store(), "w1"), ("blocked", 0))

        self.each_mode(body)

    def test_close_as_a_call_is_observed(self) -> None:
        """close begun by an observer of the application's own run, with the
        call committed and its step not started yet: the handler is told to
        stop, and close returns."""

        async def body(open_store, mode) -> None:
            pay = Handler()
            closing: list[asyncio.Future[None]] = []

            def observe(o: Observation) -> None:
                if o.kind == RUN_STARTED and o.run_id.startswith("w1/"):
                    closing.append(asyncio.ensure_future(k.close()))

            k = await self.process(open_store(), mode, pay, observe=observe)
            await within(asyncio.gather(k.run("w", None, id="w1"), return_exceptions=True))
            await within(closing[0])
            self.assertEqual(await pay.ended(), (1, [True]), "handlers started, and told to stop")

        self.each_mode(body)

    def test_close_before_a_retry_begins(self) -> None:
        """A retry the application's tick makes as the process closes, its
        transaction not begun: nothing of it is recorded as started, and the next process
        makes it."""
        self.retry(committed=False, here=1, next_=("completed", 1))

    def test_close_while_a_retry_commits(self) -> None:
        """The same, committed: its handler starts."""
        self.retry(committed=True, here=2, next_=("blocked", 0))

    def retry(self, *, committed: bool, here: int, next_: tuple[str, int]) -> None:
        async def body(open_store, mode) -> None:
            store = Gate(open_store())
            runs = []
            second = Handler()

            def pay(x, ctx):
                runs.append(1)
                if len(runs) == 1:
                    raise RetryableError("not now")
                return second(x, ctx)

            action = {"max_attempts": 3, "backoff": "1ms"}
            k = await self.process(store, mode, pay, manual_timers=True, **action)
            ran = asyncio.ensure_future(k.run("w", None, id="w1"))
            if mode == "suspend":
                await asyncio.wait({ran})  # the call waits for its backoff
            while not await store.due_timers(k._now(), 1):
                await asyncio.sleep(0)
            # Suspended, the workflow finds its call again first.
            store.arm("w1/", 2 if mode == "suspend" else 1, committed=committed)
            ticked = asyncio.ensure_future(k.tick())
            await within(store.entered.wait())
            closed = await begun(k.close())
            store.go.set()
            await within(closed)
            await within(asyncio.gather(ran, ticked, return_exceptions=True))
            if committed:
                self.assertEqual(await second.ended(), (1, [True]), "the retry started, and told to stop")
            self.assertEqual(len(runs), here, "attempts made here")
            self.assertEqual(await self.finish_elsewhere(open_store(), "w1", **action), next_)

        self.each_mode(body)

    def test_close_before_a_waiting_steps_intent(self) -> None:
        """A step let run by its limits as the process closes, its intent
        still to be recorded on its own (ADR 0085): it is not, and the next
        process runs the step."""

        async def body(open_store, mode) -> None:
            store, first = Gate(open_store()), Handler()
            waited = []
            k = await self.process(store, mode, lambda x, ctx: waited.append(x) if x == "second" else first(x, ctx), limit=1)
            one = asyncio.ensure_future(k.run("w", "first", id="w1"))
            await within(asyncio.to_thread(first.started.wait, 10))
            two = asyncio.ensure_future(k.run("w", "second", id="w2"))
            while not await k.children("w2"):
                await asyncio.sleep(0)
            # The next transaction of the second call is its intent's.
            store.arm("w2/", committed=False)
            first.go.set()
            await within(store.entered.wait())
            closed = await begun(k.close())
            store.go.set()
            await within(closed)
            await within(asyncio.gather(one, two, return_exceptions=True))
            self.assertEqual(waited, [], "the second step ran though the process was closing")
            self.assertEqual(await self.finish_elsewhere(open_store(), "w2"), ("completed", 1))

        self.each_mode(body)

    def test_close_while_a_waiting_steps_intent_commits(self) -> None:
        """The same, committed: its handler starts, told to stop, and the step
        is not run again."""

        async def body(open_store, mode) -> None:
            store, first, second = Gate(open_store()), Handler(), Handler()
            k = await self.process(store, mode, lambda x, ctx: (second if x == "second" else first)(x, ctx), limit=1)
            one = asyncio.ensure_future(k.run("w", "first", id="w1"))
            await within(asyncio.to_thread(first.started.wait, 10))
            two = asyncio.ensure_future(k.run("w", "second", id="w2"))
            while not await k.children("w2"):
                await asyncio.sleep(0)
            store.arm("w2/", committed=True)
            first.go.set()
            await within(store.entered.wait())
            closed = await begun(k.close())
            store.go.set()
            await within(closed)
            await within(asyncio.gather(one, two, return_exceptions=True))
            self.assertEqual(await second.ended(), (1, [True]), "handlers started, and told to stop")
            self.assertEqual(await self.finish_elsewhere(open_store(), "w2"), ("blocked", 0))

        self.each_mode(body)

    def test_close_as_a_handler_returns(self) -> None:
        """A handler that returned before it could be told to stop, its
        outcome not recorded yet as the runtime closes: it is, and there is
        nothing to review."""

        async def body(open_store, mode) -> None:
            pool = ThreadPoolExecutor(1)
            asyncio.get_running_loop().set_default_executor(pool)
            began, go = threading.Event(), threading.Event()
            runs: list[Any] = []

            def pay(x, ctx):
                runs.append(x)
                began.set()
                go.wait(30)
                return "paid"

            k = await self.process(open_store(), mode, pay)
            close = k.backend.close

            async def close_as_it_returns() -> None:
                go.set()
                pool.submit(lambda: None).result(10)  # its only thread is free: the handler has returned
                await close()

            k.backend.close = close_as_it_returns  # type: ignore[method-assign]
            ran = asyncio.ensure_future(k.run("w", None, id="w1"))
            while not began.is_set():
                await asyncio.sleep(0)
            await within(k.close())
            await within(asyncio.gather(ran, return_exceptions=True))
            self.assertEqual((await self.finish_elsewhere(open_store(), "w1"), len(runs)), (("completed", 0), 1))

        self.each_mode(body)

    def test_close_with_every_thread_taken(self) -> None:
        """A step whose intent is recorded and whose handler waits for a
        thread of the pool: it starts, though those that run do not end."""

        async def body(open_store, mode) -> None:
            loop = asyncio.get_running_loop()
            loop.set_default_executor(ThreadPoolExecutor(1))
            stuck, pay = threading.Event(), Handler()
            loop.run_in_executor(None, stuck.wait)
            try:
                k = await self.process(open_store(), mode, pay)
                ran = asyncio.ensure_future(k.run("w", None, id="w1"))
                while not await k.children("w1"):
                    await asyncio.sleep(0)
                await within(k.close())
                await within(asyncio.gather(ran, return_exceptions=True))
                started = await loop.run_in_executor(ThreadPoolExecutor(1), pay.returned.wait, 5)
            finally:
                stuck.set()
            self.assertEqual((started, pay.runs, pay.told), (True, 1, [True]))
            self.assertEqual(await self.finish_elsewhere(open_store(), "w1"), ("blocked", 0))

        self.each_mode(body)

    def in_background(self, body: Callable[[Callable[[], Any], str, bool], Awaitable[None]]) -> None:
        """body, in each mode, with the workflow driven by the application's
        run, and in the background."""
        for background in (False, True):
            with self.subTest(background=background):
                self.each_mode(lambda open_store, mode, background=background: body(open_store, mode, background))

    async def begin(self, k: Kairo, mode: str, background: bool) -> list[asyncio.Future[Any]]:
        """Has workflow v ("go" sends it past its wait in suspend mode) driven
        by the application's run, or in the background: what is under way."""
        if not background:
            return [asyncio.ensure_future(k.run("v", False, id="v1"))]
        if mode == "wait":
            await k.submit("v", False, id="v1")
            return []
        with self.assertRaises(Suspended):
            await k.run("v", True, id="v1")
        return [asyncio.ensure_future(k.signal("v1", "go"))]

    def test_close_does_not_wait_for_a_handler(self) -> None:
        """A handler that does not heed being told to stop: close returns, it
        is left behind, and its outcome, come later, is not written: the call
        is left for review."""

        async def body(open_store, mode, background) -> None:
            store, pay = Journal(open_store()), Handler(heeds=False)
            k = await self.process(store, mode, pay)

            @k.workflow("v")
            async def v(ctx, waits):
                if waits:
                    await ctx.wait_for("go")
                return await ctx.call("pay", None)

            under_way = await self.begin(k, mode, background)
            await within(asyncio.to_thread(pay.started.wait, 10))
            try:
                await within(k.close())
                await within(asyncio.gather(*under_way, return_exceptions=True))
                self.assertFalse(pay.returned.is_set())
                store.writes.clear()
            finally:
                pay.go.set()
            self.assertEqual(await pay.ended(), (1, [True]))
            await begun(asyncio.sleep(0))
            self.assertEqual(store.writes, [])
            b = await self.process(open_store(), "suspend", lambda *_: "paid", later=HOUR)
            b.workflow("v")(v)
            for _ in range(5):
                await within(b.tick())
            calls = [(c["plan"], c["status"]) for c in await b.children("v1") if c["plan"].endswith("/pay")]
            await within(b.close())
            self.assertEqual((calls, pay.runs), ([("kairo.call/pay", "blocked")], 1))

        self.in_background(body)

    def test_close_does_not_wait_for_a_workflow_function(self) -> None:
        """A function that swallows its cancellation: close returns, and what
        it asks for later is refused, with nothing written."""

        async def body(open_store, mode, background) -> None:
            store, runs = Journal(open_store()), []
            k = await self.process(store, mode, lambda x, _: runs.append(x) or "paid")
            stuck, go, over = asyncio.Event(), asyncio.Event(), asyncio.Event()
            refused: list[str] = []

            @k.workflow("v")
            async def v(ctx, waits):
                if waits:
                    await ctx.wait_for("go")
                stuck.set()
                while not go.is_set():
                    try:
                        await go.wait()
                    except asyncio.CancelledError:
                        pass
                for ask in (lambda: ctx.call("pay", None), lambda: ctx.workflow("w"), lambda: ctx.wait_for("more")):
                    try:
                        await ask()
                    except Exception as e:
                        refused.append(type(e).__name__)
                over.set()

            under_way = await self.begin(k, mode, background)
            await within(stuck.wait())
            await within(k.close())
            await within(asyncio.gather(*under_way, return_exceptions=True))
            store.writes.clear()
            go.set()
            await within(over.wait())
            self.assertEqual((refused, store.writes, runs), (["StoppedError"] * 3, [], []))

        self.in_background(body)

    def test_close_ends_a_call_its_function_left(self) -> None:
        """A call made in a task of its own, by a function that is left
        behind, is about to take up what a stopped process left of it: close
        ends it, and nothing is written for it after."""

        async def body(open_store, mode) -> None:
            pay = Handler()
            a = await self.process(open_store(), mode, pay)
            ran = asyncio.ensure_future(a.run("w", None, id="w1"))
            await within(asyncio.to_thread(pay.started.wait, 10))
            await within(a.close())
            await within(asyncio.gather(ran, return_exceptions=True))

            store = Journal(open_store())
            b = await EmbeddedBackend.open(store, wasm=self.wasm, now=lambda: int(time.time() * 1000) + HOUR)
            k = Kairo(backend=b, mode=mode)
            k.action("pay", effect="real")(lambda x, _: "paid")
            left: list[asyncio.Future[Any]] = []

            @k.workflow("w")
            async def w(ctx, x):
                left.append(asyncio.ensure_future(ctx.call("pay", x)))
                while True:
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        return None

            store.armed = True
            await k.start()
            again = asyncio.ensure_future(k.run("w", None, id="w1"))
            await within(store.entered.wait())
            await within(k.close())
            await within(asyncio.gather(again, return_exceptions=True))
            store.writes.clear()
            store.go.set()
            await within(asyncio.gather(*left, return_exceptions=True))
            self.assertEqual(store.writes, [])

        self.each_mode(body)

    def test_close_waits_for_a_lease_renewal(self) -> None:
        """A renewal the database has already is over before close returns."""

        async def body(open_store, mode) -> None:
            store, pay = Renewing(open_store()), Handler()
            k = await self.process(store, mode, pay, lease_ms=30)
            ran = asyncio.ensure_future(k.run("w", None, id="w1"))
            await within(store.entered.wait())
            closed = await begun(k.close())
            closed.add_done_callback(lambda _: store.ended.append("closed"))
            await begun(asyncio.sleep(0))
            store.go.set()
            await within(asyncio.gather(closed, ran, return_exceptions=True))
            # Another may have come before it was stopped; none after close.
            self.assertEqual((store.ended[0], store.ended[-1]), ("renewal", "closed"))

        self.each_mode(body)

    def test_a_caller_cancelled_while_a_steps_intent_commits(self) -> None:
        """No close: the application stops waiting for its run (its task
        cancelled) as the call commits. The step runs, once, to its end."""

        async def body(open_store, mode) -> None:
            store = Gate(open_store())
            store.arm("w1/", committed=True)
            runs = []
            k = await self.process(store, mode, lambda x, _: runs.append(x) or "paid")
            ran = asyncio.ensure_future(k.run("w", None, id="w1"))
            await within(store.entered.wait())
            ran.cancel()
            await begun(asyncio.sleep(0))
            store.go.set()
            await within(asyncio.gather(ran, return_exceptions=True))
            await within(k.drain())
            calls = [c["status"] for c in await k.children("w1")]
            await within(k.close())
            self.assertEqual((calls, len(runs)), (["completed"], 1))

        self.each_mode(body)

    def test_a_caller_cancelled_while_a_step_runs(self) -> None:
        """No close: the application stops waiting for its run while the
        handler runs. Its outcome is recorded all the same."""

        async def body(open_store, mode) -> None:
            pay = Handler()
            k = await self.process(open_store(), mode, pay)
            ran = asyncio.ensure_future(k.run("w", None, id="w1"))
            await within(asyncio.to_thread(pay.started.wait, 10))
            ran.cancel()
            await within(asyncio.gather(ran, return_exceptions=True))
            pay.go.set()
            await within(k.drain())
            calls = [c["status"] for c in await k.children("w1")]
            await within(k.close())
            self.assertEqual((calls, pay.runs), (["completed"], 1))

        self.each_mode(body)

    def test_a_caller_cancelled_while_its_workflow_starts(self) -> None:
        """No close: the application stops waiting for its run as the start
        commits, with this process's drive lease. A tick here drives
        the workflow, without waiting for that lease to expire."""

        async def body(open_store, mode) -> None:
            store = Gate(open_store())
            store.arm("w1", committed=True)
            runs = []
            k = await self.process(store, mode, lambda x, _: runs.append(x) or "paid")
            ran = asyncio.ensure_future(k.run("w", None, id="w1"))
            await within(store.entered.wait())
            ran.cancel()
            await begun(asyncio.sleep(0))
            store.go.set()
            with self.assertRaises(StoppedError if mode == "wait" else asyncio.CancelledError):
                await within(ran)
            await within(k.backend.idle())
            await within(k.tick())
            out = await within(k.result("w1"))
            await within(k.close())
            self.assertEqual((out, len(runs)), ("paid", 1))

        self.each_mode(body)

    def test_a_run_after_close_starts_no_step(self) -> None:
        async def body(open_store, mode) -> None:
            pay = Handler()
            k = await self.process(open_store(), mode, pay)
            await within(k.close())
            # On SQLite the store is closed too; on PostgreSQL the
            # application's pool is not, and the start may be recorded.
            with self.assertRaises((StoppedError, WorkflowRetryError, sqlite3.ProgrammingError)):
                await within(k.run("w", None, id="w1"))
            runs = []
            b = await self.process(open_store(), "suspend", lambda x, _: runs.append(x) or "paid", later=HOUR)
            self.assertEqual(await within(b.run("w", None, id="w1")), "paid")
            await within(b.close())
            self.assertEqual((pay.runs, len(runs)), (0, 1))

        self.each_mode(body)

    def test_a_handler_cut_off_by_close_is_left_for_review(self) -> None:
        async def body(open_store, mode) -> None:
            pay = Handler()
            k = await self.process(open_store(), mode, pay)
            ran = asyncio.ensure_future(k.run("w", None, id="w1"))
            await within(asyncio.to_thread(pay.started.wait, 10))
            await within(k.close())
            await within(asyncio.gather(ran, return_exceptions=True))
            self.assertEqual(await pay.ended(), (1, [True]))
            self.assertEqual(await self.finish_elsewhere(open_store(), "w1"), ("blocked", 0))

        self.each_mode(body)

    def test_close_with_a_call_stopped_for_review(self) -> None:
        async def body(open_store, mode) -> None:
            def pay(_, ctx):
                raise UnknownOutcomeError("no answer")

            k = await self.process(open_store(), mode, pay)
            ran = asyncio.ensure_future(k.run("w", None, id="w1"))
            while [c["status"] for c in await k.children("w1")] != ["blocked"]:
                await asyncio.sleep(0)
            await within(k.close())
            with self.assertRaises((StoppedError, Suspended)):
                await within(ran)

        self.each_mode(body)


@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime missing")
class CloseTest(CloseCases, unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-close-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    def with_stores(self, body) -> None:
        path = os.path.join(tempfile.mkdtemp(dir=self.dir), "k.db")
        asyncio.run(body(lambda: SQLiteStore(path)))


@unittest.skipUnless(HAS_GO and HAS_WASMTIME and HAS_PSYCOPG and DSN, "go, wasmtime, psycopg_pool or KAIRO_SDK_PG_DSN missing")
class ClosePostgresTest(CloseCases, unittest.TestCase):
    """The same on PostgreSQL, where a transaction's COMMIT is waited for."""

    made = 0

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-close-pg-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    def with_stores(self, body) -> None:
        from psycopg_pool import AsyncConnectionPool

        from kairo_sdk.store import PostgresStore

        ClosePostgresTest.made += 1
        prefix = f"kclose{os.getpid()}_{self.made}_"

        async def main() -> None:
            pool = AsyncConnectionPool(DSN, min_size=1, max_size=8, open=False)
            await pool.open()
            try:
                await body(lambda: PostgresStore(pool, prefix=prefix))
            finally:
                async with pool.connection() as c:
                    for t in ("run", "event", "timer", "lease", "counter", "rate"):
                        await c.execute(f"DROP TABLE IF EXISTS {prefix}{t}")
                await pool.close()

        asyncio.run(main())

    def test_the_answer_to_the_commit_of_an_intent_is_lost(self) -> None:
        """The database is asked what became of it: committed, the step has
        its handler started; rolled back, it does not, and is run later."""
        from kairo_sdk.store import PostgresStore

        for what, committed, asks, limit in (("committed", True, 0, 0), ("committed, not told at once", True, 2, 0),
                                             ("committed on its own (ADR 0085)", True, 0, 1), ("rolled back", False, 0, 0)):

            async def body(open_store, committed=committed, asks=asks, limit=limit) -> None:
                plain, first, runs = open_store(), Handler(), []
                losing = Losing(plain.pool, committed=committed, asks=asks)
                losing.lost = bool(limit)  # armed below
                k = await self.process(PostgresStore(losing, prefix=plain.p), "suspend",
                                       lambda x, ctx: first(x, ctx) if x == "first" else runs.append(x) or "paid", limit=limit)
                one = None
                if limit:
                    one = asyncio.ensure_future(k.run("w", "first", id="w1"))
                    await within(asyncio.to_thread(first.started.wait, 10))
                    losing.lost = False
                ran = asyncio.ensure_future(k.run("w", "second", id="w2"))
                if one is not None:
                    while not await k.children("w2"):
                        await asyncio.sleep(0)
                    first.go.set()
                    await within(one)
                await within(asyncio.gather(ran, return_exceptions=True))
                self.assertTrue(losing.lost, "no answer was lost")
                await within(k.close())
                self.assertEqual(len(runs), 1 if committed else 0, "handlers started")
                self.assertEqual(await self.finish_elsewhere(open_store(), "w2"), ("completed", 0 if committed else 1))

            with self.subTest(what=what):
                self.with_stores(body)


if __name__ == "__main__":
    unittest.main()
