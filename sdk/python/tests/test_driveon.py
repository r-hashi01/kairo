"""ADR 0107: a workflow whose call settled is driven on, whatever drives it as
it settles, and whichever process stops or loses its drive lease; the same as
sdk/go/kairotest/driveon.go and sdk/go/storetest/takeover_test.go. In memory,
on SQLite files and, with KAIRO_SDK_PG_DSN (and psycopg_pool), on PostgreSQL;
needs go (to build kairo.wasm) and wasmtime."""

from __future__ import annotations

import asyncio
import collections
import dataclasses
import os
import shutil
import tempfile
import threading
import time
import unittest
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from kairo_sdk.backend import EmbeddedBackend
from kairo_sdk.store import Changes, LeaseRow, RunRow, SQLiteStore, WorkflowRetryError
from kairo_sdk.workflow import Kairo, RetryableError, Suspended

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

LEASE = 60_000
BRIEF = 300  # a lease that expires during a test
FOR_EVER = 1 << 60
LOST = WorkflowRetryError("the store's answer was lost")


async def until(cond: Callable[[], Awaitable[bool]], otherwise: str) -> None:
    deadline = time.monotonic() + 10
    while not await cond():
        if time.monotonic() > deadline:
            raise AssertionError(f"condition not reached: {otherwise}")
        await asyncio.sleep(0.005)


async def reaches(what: str, event: asyncio.Event) -> None:
    try:
        await asyncio.wait_for(event.wait(), 10)
    except TimeoutError:
        raise AssertionError(f"not reached: {what}") from None


async def suspends(res: asyncio.Future[Any]) -> None:
    try:
        out = await asyncio.wait_for(res, 20)
    except Suspended:
        return
    raise AssertionError(f"want suspended: {out!r}")


def left(aw: Awaitable[Any]) -> asyncio.Future[Any]:
    """aw, of a process that may die meanwhile: what it comes to is not looked at."""
    f = asyncio.ensure_future(aw)
    f.add_done_callback(lambda f: f.cancelled() or f.exception())
    return f


class Hold:
    def __init__(self, match: Callable[[str, RunRow], bool], die: bool) -> None:
        self.match, self.die = match, die
        self.lose = False  # the operation is done, and its answer lost
        self.held, self.go = asyncio.Event(), asyncio.Event()


class HeldStore:
    """Holds the first operation a hold matches ("get" or "commit" of a run,
    as read or written), once it is done, and fails all from then on if the
    process died."""

    CUT = {"hand_over", "renew_leases", "expire_leases", "expired_leases", "due_timers"}

    def __init__(self, store: Any) -> None:
        self._store = store
        self._holds: list[Hold] = []  # not hit yet
        self._all: list[Hold] = []
        self.dead = False
        self.fail_end = 0  # end_drive fails this many times
        self.ends = 0
        self.die_at_end = False  # the process stops as it has ended a drive
        self.lose_claim = False  # the next claim made is answered with an error
        self.parents = 0  # the drive leases a run that settled left its parent

    def hold(self, match: Callable[[str, RunRow], bool], *, die: bool = False) -> Hold:
        h = Hold(match, die)
        self._holds.append(h)
        self._all.append(h)
        return h

    def lose(self, match: Callable[[str, RunRow], bool]) -> None:
        """The first operation match says fails once it is done."""
        h = self.hold(match)
        h.lose = True
        h.go.set()

    def let_all_go(self) -> None:
        self._holds.clear()
        for h in self._all:
            h.go.set()

    def _alive(self) -> None:
        if self.dead:
            raise OSError("the process stopped")

    async def _at(self, op: str, row: RunRow | None) -> None:
        hit = next((h for h in self._holds if row is not None and h.match(op, row)), None)
        if hit is not None:
            self._holds.remove(hit)
            self.dead = self.dead or hit.die
            hit.held.set()
            await hit.go.wait()
            if hit.lose:
                raise LOST
        self._alive()

    async def get(self, id: str) -> RunRow | None:
        self._alive()
        row = await self._store.get(id)
        await self._at("get", row)
        return row

    async def with_run(self, id: str, fn: Callable[[RunRow | None], Changes[Any]]) -> Any:
        self._alive()
        wrote: list[Changes[Any]] = []

        def seen(row: RunRow | None) -> Changes[Any]:
            wrote[:] = [fn(row)]
            return wrote[0]

        out = await self._store.with_run(id, seen)
        ch = wrote[0]
        self.parents += sum(1 for x in ch.set_leases if x.act == 0 and x.run != id and not getattr(ch, "read", False))
        await self._at("commit", ch.row)
        return out

    async def claim_drive(self, *args: Any) -> bool:
        self._alive()
        claimed = await self._store.claim_drive(*args)
        if claimed and self.lose_claim:
            self.lose_claim = False
            raise LOST
        return claimed

    async def end_drive(self, *args: Any) -> None:
        self._alive()
        self.ends += 1
        if self.fail_end > 0:
            self.fail_end -= 1
            raise OSError("the store failed")
        await self._store.end_drive(*args)
        self.dead = self.dead or self.die_at_end

    def __getattr__(self, name: str) -> Any:
        v = getattr(self._store, name)
        if name not in self.CUT:
            return v

        async def cut(*args: Any, **kw: Any) -> Any:
            self._alive()
            return await v(*args, **kw)

        return cut


def call_of(name: str, op: str, settled: bool) -> Callable[[str, RunRow], bool]:
    """Matches op on the run of a call or child workflow named name."""
    return lambda o, r: o == op and bool(r.parent) and (name in r.plan or r.workflow == name) and (r.status != "running") == settled


class SharedMemory(SQLiteStore):
    """One database in memory, for all the processes of a test."""

    def __init__(self) -> None:
        super().__init__(":memory:")

    async def init(self) -> None:
        if self.db is None:
            await super().init()

    async def close(self) -> None:
        pass


class World:
    """One database, the processes on it, and their clock."""

    def __init__(self, open_: Callable[[], Any], wasm: str) -> None:
        self.open, self.wasm = open_, wasm
        self.look = open_()  # the test's own
        # Ends each owner's name in the store: PostgreSQL knows owners alive by
        # name, in the whole database (ADR 0086), other test runs' too.
        self.tag = "-" + uuid.uuid4().hex
        self.skew = 0
        self.runs: collections.Counter[str] = collections.Counter()  # of the step's handler, and of the workflow by process
        self._processes: list[tuple[Kairo, HeldStore]] = []
        self._steps: list[threading.Event] = []

    def now(self) -> int:
        return int(time.time() * 1000) + self.skew

    async def leases(self, at: int = FOR_EVER) -> list[LeaseRow]:
        return [dataclasses.replace(x, owner=x.owner.removesuffix(self.tag)) for x in await self.look.expired_leases(at, 100) if x.act == 0]

    async def process(self, owner: str, define: Callable[[Kairo], None], *, lease_ms: int = LEASE, start: bool = True) -> tuple[Kairo, HeldStore]:
        """A process named owner with what define defines, on a store of its
        own that the test can hold."""
        s = HeldStore(self.open())
        k = Kairo(backend=await EmbeddedBackend.open(s, wasm=self.wasm, owner=owner + self.tag, lease_ms=lease_ms, now=self.now), mode="suspend")
        self._processes.append((k, s))
        define(k)
        if start:
            await k.start()
        return k, s

    async def close(self) -> None:
        for e in self._steps:
            e.set()
        for _, s in self._processes:
            s.let_all_go()
        for k, _ in self._processes:
            if not k._closing:
                await k.close()
        await self.look.close()

    def run(self, k: Kairo, name: str, id: str, **kw: Any) -> asyncio.Future[Any]:
        return left(k.run(name, None, id=id, **kw))

    async def completed(self, id: str) -> bool:
        return (await self.look.get(id)).status == "completed"

    async def goes_on(self, id: str) -> None:
        """Workflow id completes with no tick and no run."""
        await until(lambda: self.completed(id), f"{id} is not driven on")

    async def ticked_on(self, k: Kairo, id: str) -> None:
        """Workflow id completes by what ticks of k find, a lease period having passed."""
        self.skew += 2 * LEASE
        for _ in range(4):
            await k.tick()
            if await self.completed(id):
                return
        raise AssertionError(f"no tick drives {id} on: {await self.leases()}")

    async def busy(self, k: Kairo) -> None:
        """Has process k (made by busy_too) drive a workflow of its own, a
        step of it running, until the test ends: it renews its leases."""
        self.run(k, "busy", "b1")
        await reaches("the long step", self.long)

    def busy_too(self, define: Callable[[Kairo], None]) -> Callable[[Kairo], None]:
        """define, and what busy runs."""
        let_go, loop, self.long = threading.Event(), asyncio.get_running_loop(), asyncio.Event()
        self._steps.append(let_go)

        def both(k: Kairo) -> None:
            define(k)

            @k.action("long", effect="unprotected")
            def long(_x, _ctx):
                loop.call_soon_threadsafe(self.long.set)
                let_go.wait(30)

            @k.workflow("busy")
            async def busy(ctx, _):
                await ctx.call("long")

        return both

    async def ticked_on_beside(self, k: Kairo, id: str) -> None:
        """Workflow id completes by what ticks of k find as leases of BRIEF
        expire, while a busy process lives."""

        async def ticked() -> bool:
            await k.tick()
            return await self.completed(id)

        await until(ticked, f"ticks drive {id} on")

    async def p_ended(self, owner: str = "p") -> None:
        """No drive of p's, or owner's, holds a lease."""

        async def none() -> bool:
            return all(x.owner != owner for x in await self.leases())

        await until(none, f"{owner}'s drive ends")

    async def made(self, n: int) -> None:
        """Workflow w1 has made n calls."""

        async def all_made() -> bool:
            return len(await self.look.children("w1")) == n

        await until(all_made, f"w1 makes {n} calls")

    def step_until(self) -> tuple[threading.Event, asyncio.Event, Callable[[Kairo], None]]:
        """An action step that runs until let go: what lets it, whether it
        runs, and what defines it."""
        let_go, running, loop = threading.Event(), asyncio.Event(), asyncio.get_running_loop()
        self._steps.append(let_go)

        def define(k: Kairo) -> None:
            @k.action("step", effect="real")
            def step(_x, _ctx):
                self.runs["step"] += 1
                loop.call_soon_threadsafe(running.set)
                let_go.wait(30)
                return "stepped"

        return let_go, running, define

    def asks(self) -> tuple[Callable[[Kairo], None], threading.Event, asyncio.Event]:
        """Defines w: it waits for "approved", and beside that runs step, then
        asks for the approval. It answers with how the wait ended."""
        let_go, running, step = self.step_until()

        def define(k: Kairo) -> None:
            step(k)

            @k.action("ask", effect="real")
            def ask(_x, _ctx):
                self.runs["ask"] += 1

            @k.workflow("w")
            async def w(ctx, _):
                async def work() -> None:
                    await ctx.call("step")
                    await ctx.call("ask")

                for e in await asyncio.gather(ctx.wait_for("approved"), work(), return_exceptions=True):
                    if isinstance(e, BaseException):
                        raise e
                return "done"

        return define, let_go, running

    async def asked(self, k: Kairo) -> None:
        """The approval is asked for, once, by what ticks of k find."""
        self.skew += 2 * LEASE
        for _ in range(4):
            await k.tick()
        if (self.runs["step"], self.runs["ask"]) != (1, 1):
            raise AssertionError(f"ran {dict(self.runs)}: {await self.leases()}")

    async def external(self, k: Kairo) -> None:
        """Runs w as w1 under a workflow that does not call it (ADR 0065)."""
        await suspends(self.run(k, "root", "root1"))
        await suspends(self.run(k, "w", "w1", parent="root1"))

    def waits_under_root(self, k: Kairo) -> None:
        waits("go")(k)

        @k.workflow("root")
        async def root(ctx, _):
            self.runs["root"] += 1
            return await ctx.wait_for("end")

    def wait_and_step(self, within: bool = False) -> tuple[Callable[[str], Callable[[Kairo], None]], threading.Event, asyncio.Event]:
        """Defines w: at once a wait for "go", and a step that runs until let
        go, begun once the replay has read the wait; it waits for both.
        within: the two are of a child workflow."""
        let_go, running, step = self.step_until()
        first = [True]

        def by(owner: str) -> Callable[[Kairo], None]:
            def define(k: Kairo) -> None:
                step(k)

                async def both(ctx, _):
                    self.runs[f"w at {owner}"] += 1
                    mine, first[0] = first[0], False
                    waited = asyncio.Event()

                    async def wait() -> None:
                        try:
                            await ctx.wait_for("go")
                        finally:
                            waited.set()

                    async def work() -> None:
                        if mine:
                            await waited.wait()
                        await ctx.call("step")

                    for e in await asyncio.gather(wait(), work(), return_exceptions=True):
                        if e is not None:
                            raise e
                    return "both"

                k.workflow("both" if within else "w")(both)
                if within:

                    @k.workflow("w")
                    async def w(ctx, _):
                        return await ctx.workflow("both")

            return define

        return by, let_go, running


def waits(name: str) -> Callable[[Kairo], None]:
    def define(k: Kairo) -> None:
        @k.workflow("w")
        async def w(ctx, _):
            return await ctx.wait_for(name)

    return define


class Cases:
    """Tests of a World, on the stores of a class below."""

    dir: str
    wasm: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-driveon-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    def with_stores(self, body: Callable[[Callable[[], Any]], Awaitable[None]]) -> None:
        raise NotImplementedError

    def world(self, body: Callable[[World], Awaitable[None]]) -> None:
        async def run(open_: Callable[[], Any]) -> None:
            w = World(open_, self.wasm)
            await w.look.init()
            try:
                await body(w)
            finally:
                await w.close()

        self.with_stores(run)


class OnMemory:
    def with_stores(self, body) -> None:
        shared = SharedMemory()
        try:
            asyncio.run(body(lambda: shared))
        finally:
            if shared.db is not None:
                shared.db.close()


class OnSQLite:
    def with_stores(self, body) -> None:
        path = os.path.join(tempfile.mkdtemp(dir=self.dir), "k.db")
        asyncio.run(body(lambda: SQLiteStore(path)))


class OnPostgres:
    made = 0

    def with_stores(self, body) -> None:
        async def run(open_: Callable[[], Any], _pool: Any, _prefix: str) -> None:
            await body(open_)

        self.with_pool(run)

    def with_pool(self, body: Callable[[Callable[[], Any], Any, str], Awaitable[None]]) -> None:
        from psycopg_pool import AsyncConnectionPool

        from kairo_sdk.store import PostgresStore

        OnPostgres.made += 1
        prefix = f"kdon{os.getpid()}_{self.made}_"

        async def main() -> None:
            pool = AsyncConnectionPool(DSN, min_size=1, max_size=10, open=False)
            await pool.open()
            try:
                await body(lambda: PostgresStore(pool, prefix=prefix), pool, prefix)
            finally:
                async with pool.connection() as c:
                    for t in ("run", "event", "timer", "lease", "counter", "rate"):
                        await c.execute(f"DROP TABLE IF EXISTS {prefix}{t}")
                    await c.execute(f"DROP FUNCTION IF EXISTS {prefix}hold()")
                await pool.close()

        asyncio.run(main())


class DriveOnCases(Cases):
    def test_drive_on_after_a_signal(self) -> None:
        """The signal settles the wait after the replay of the application's
        own run read it: the request to drive on comes during that drive."""

        async def body(w: World) -> None:
            k, s = await w.process("p", waits("go"))
            read = s.hold(call_of("go", "get", False))
            res = w.run(k, "w", "w1")
            await reaches("the replay's read", read.held)
            await k.signal("w1", "go", "s")
            read.go.set()
            await suspends(res)
            await w.goes_on("w1")

        self.world(body)

    def test_drive_on_after_a_timer(self) -> None:
        async def body(w: World) -> None:
            def define(k: Kairo) -> None:
                @k.workflow("w")
                async def sleeps(ctx, _):
                    await ctx.sleep(3600)

            k, s = await w.process("p", define)
            read = s.hold(lambda op, r: op == "get" and r.parent == "w1" and r.status == "running")
            res = w.run(k, "w", "w1")
            await reaches("the replay's read", read.held)
            w.skew += 2 * 3600 * 1000
            await k.tick()
            read.go.set()
            await suspends(res)
            await w.goes_on("w1")

        self.world(body)

    def test_drive_on_after_a_stop(self) -> None:
        """The process stops once the signal's transaction committed, and the
        drive has ended: nothing in it drives on."""

        async def body(w: World) -> None:
            k, s = await w.process("p", waits("go"))
            read = s.hold(call_of("go", "get", False))
            signalled = s.hold(call_of("go", "commit", True))
            res = w.run(k, "w", "w1")
            await reaches("the replay's read", read.held)
            left(k.signal("w1", "go", "s"))
            await reaches("the signal's commit", signalled.held)
            read.go.set()
            await suspends(res)
            s.dead = True
            q, _ = await w.process("q", waits("go"))
            await w.ticked_on(q, "w1")

        self.world(body)

    def test_drive_on_after_a_child_and_a_stop(self) -> None:
        """The child workflow, driven on its own, finishes; the process stops."""

        async def body(w: World) -> None:
            def define(k: Kairo) -> None:
                @k.workflow("kid")
                async def kid(ctx, _):
                    return await ctx.wait_for("go")

                @k.workflow("w")
                async def parent(ctx, _):
                    return await ctx.workflow("kid")

            k, s = await w.process("p", define)
            await suspends(w.run(k, "w", "w1"))
            (kid,) = await k.children("w1")
            died = s.hold(call_of("kid", "commit", True), die=True)
            left(k.signal(kid["run_id"], "go", "s"))
            await reaches("the child's end", died.held)
            q, _ = await w.process("q", define)
            await w.ticked_on(q, "w1")

        self.world(body)

    def test_drive_on_after_a_retry(self) -> None:
        """A step's second attempt settles it after the replay read it between
        the two: that replay does not read the outcome."""

        async def body(w: World) -> None:
            def define(k: Kairo) -> None:
                # The backoff is longer than the test: no real timer drives on.
                @k.action("step", effect="unprotected", max_attempts=3, backoff=f"{LEASE // 2}ms")
                def step(_x, _ctx):
                    w.runs["step"] += 1
                    if w.runs["step"] == 1:
                        raise RetryableError("again")
                    return "done"

                @k.workflow("w")
                async def steps(ctx, _):
                    return await ctx.call("step")

            k, s = await w.process("p", define)
            read = s.hold(call_of("step", "get", False))
            res = w.run(k, "w", "w1")
            await reaches("the replay's read", read.held)
            w.skew += LEASE * 3 // 4  # past the backoff, within the drive's lease
            await k.tick()

            async def settled() -> bool:
                (call,) = await k.children("w1")
                return call["status"] == "completed"

            await until(settled, "the step's second attempt settles it")
            read.go.set()
            await suspends(res)
            await w.goes_on("w1")
            self.assertEqual(w.runs["step"], 2)

        self.world(body)

    def test_drive_on_across_processes(self) -> None:
        """A signal comes to another process while this one drives the
        workflow, its replay past the wait: that process does not take the
        lease, nor drive."""

        async def body(w: World) -> None:
            define, let_go, running = w.wait_and_step()
            p, _ = await w.process("p", define("p"))
            q, _ = await w.process("q", define("q"))
            res = w.run(p, "w", "w1")
            await reaches("the step", running)
            (before,) = await w.leases()
            await q.signal("w1", "go", "s")
            (after,) = await w.leases()
            self.assertEqual((after.owner, after.until), ("p", before.until))
            self.assertNotEqual(after.attempt, before.attempt)
            self.assertEqual(w.runs["w at q"], 0, "q drove the workflow p drives")
            let_go.set()
            await suspends(res)
            await w.p_ended()
            await w.ticked_on(q, "w1")
            self.assertEqual(w.runs["step"], 1)

        self.world(body)

    def test_drive_on_across_processes_in_a_child(self) -> None:
        """The same, the wait and the step being a child workflow's, replayed
        within the drive of its parent. The process the signal came to drives
        the child alone, and reads the step unfinished: each replay misses one
        of the two."""

        async def body(w: World) -> None:
            define, let_go, running = w.wait_and_step(within=True)
            p, _ = await w.process("p", define("p"))
            q, _ = await w.process("q", define("q"))
            res = w.run(p, "w", "w1")
            await reaches("the step", running)
            (kid,) = await p.children("w1")
            await q.signal(kid["run_id"], "go", "s")
            let_go.set()
            await suspends(res)
            await w.p_ended()
            await w.ticked_on(q, "w1")
            self.assertEqual(w.runs["step"], 1)

        self.world(body)

    def test_drive_on_after_a_lost_lease(self) -> None:
        """The process that runs the step lost its drive lease, and knows
        nothing of it: the one that took it over read the step unfinished, and
        suspended."""

        async def body(w: World) -> None:
            define, let_go, running = w.wait_and_step()
            p, ps = await w.process("p", define("p"))
            q, _ = await w.process("q", define("q"))
            w.run(p, "w", "w1")
            await reaches("the step", running)
            await q.signal("w1", "go", "s")
            # Only the drive lease is over: the step's was written later, and
            # is renewed apart.
            (lease,) = await w.leases()
            await w.look.hand_over(dataclasses.replace(lease, owner="p" + w.tag, until=w.now() - 1))
            await q.tick()
            self.assertGreater(w.runs["w at q"], 0, "q did not take the drive over")
            self.assertEqual(await w.leases(), [])
            # p dies as its step has settled: nothing in it drives on.
            died = ps.hold(call_of("step", "commit", True), die=True)
            let_go.set()
            await reaches("the step's outcome", died.held)
            await w.ticked_on(q, "w1")
            self.assertEqual(w.runs["step"], 1)

        self.world(body)

    def test_drive_on_external_child(self) -> None:
        """A child workflow started from outside is not driven for a lease that
        only expired (ADR 0065), but for a run that settled during its drive
        it is."""

        async def body(w: World) -> None:
            by, let_go, running = w.wait_and_step()

            def define(owner: str) -> Callable[[Kairo], None]:
                def both(k: Kairo) -> None:
                    by(owner)(k)

                    @k.workflow("root")
                    async def root(ctx, _):
                        return await ctx.wait_for("end")

                return both

            p, _ = await w.process("p", define("p"))
            q, _ = await w.process("q", define("q"))
            await suspends(w.run(p, "root", "root1"))
            res = w.run(p, "w", "w1", parent="root1")
            await reaches("the step", running)
            await q.signal("w1", "go", "s")
            let_go.set()
            await suspends(res)
            await w.p_ended()
            await w.ticked_on(q, "w1")

        self.world(body)

    def test_drive_on_without_the_workflow(self) -> None:
        """The process the signal came to cannot drive the workflow: it keeps
        no lease that others would wait for."""

        async def body(w: World) -> None:
            def define(k: Kairo) -> None:
                @k.workflow("x")
                async def x(_ctx, _):
                    return ""

            p, _ = await w.process("p", waits("go"))
            await suspends(w.run(p, "w", "w1"))
            other, _ = await w.process("other", w.busy_too(define), lease_ms=BRIEF)
            await w.busy(other)
            left(other.signal("w1", "go", "s"))
            await w.ticked_on_beside(p, "w1")

        self.world(body)

    def test_drive_on_without_a_wait(self) -> None:
        """What a process that does not drive left is taken up at once by who
        runs the workflow, a lease period not having passed."""

        async def body(w: World) -> None:
            p, _ = await w.process("p", waits("go"))
            await suspends(w.run(p, "w", "w1"))
            other, _ = await w.process("other", lambda _k: None)
            await other.signal("w1", "go", "s")
            self.assertEqual(await w.run(p, "w", "w1"), "s")

        self.world(body)

    def test_drive_on_after_a_failed_end(self) -> None:
        """A drive lease the store did not end is ended later: the process,
        alive, would renew it, and no other would drive the workflow on."""

        async def body(w: World) -> None:
            k, s = await w.process("p", waits("go"), lease_ms=150)
            s.fail_end = 1
            await suspends(w.run(k, "w", "w1"))

            async def ended() -> bool:
                return not await w.leases()

            await until(ended, "the drive lease ends")
            self.assertEqual(s.ends, 2)

        self.world(body)

    def test_drive_on_after_a_lost_commit(self) -> None:
        """The signal is committed, but the process it came to does not hear
        so. It lives, and does not drive the workflow on."""

        async def body(w: World) -> None:
            p, ps = await w.process("p", w.busy_too(waits("go")), lease_ms=BRIEF)
            q, _ = await w.process("q", waits("go"))
            await suspends(w.run(p, "w", "w1"))
            await w.busy(p)
            ps.lose(call_of("go", "commit", True))
            with self.assertRaises(WorkflowRetryError):
                await p.signal("w1", "go", "s")
            await w.ticked_on_beside(q, "w1")

        self.world(body)

    def test_drive_on_after_a_lost_claim(self) -> None:
        """A process claims the workflow without hearing so: it does not drive
        it, nor renew that lease."""

        async def body(w: World) -> None:
            p, ps = await w.process("p", w.busy_too(waits("go")), lease_ms=BRIEF)
            q, _ = await w.process("q", waits("go"))
            await suspends(w.run(p, "w", "w1"))
            await w.busy(p)
            ps.lose_claim = True
            with self.assertRaises(WorkflowRetryError):
                await w.run(p, "w", "w1")
            self.assertFalse(ps.lose_claim)
            await q.signal("w1", "go", "s")
            await w.ticked_on_beside(q, "w1")

        self.world(body)

    def test_drive_on_after_a_lost_start(self) -> None:
        """The same of the start itself, which leases the workflow to its
        process."""

        async def body(w: World) -> None:
            def define(k: Kairo) -> None:
                @k.workflow("w")
                async def done(_ctx, _):
                    return "done"

            p, ps = await w.process("p", w.busy_too(define), lease_ms=BRIEF)
            q, _ = await w.process("q", define)
            await w.busy(p)
            ps.lose(lambda op, r: op == "commit" and r.id == "w1")
            ps.lose(lambda op, r: op == "get" and r.id == "w1")  # as it looks whether it started
            with self.assertRaises(WorkflowRetryError):
                await w.run(p, "w", "w1")
            await w.ticked_on_beside(q, "w1")

        self.world(body)

    def test_drive_on_after_a_restart(self) -> None:
        """A process that drove the workflow stopped. Another of its name does
        other work, and does not renew that drive's lease."""

        async def body(w: World) -> None:
            q, _ = await w.process("q", waits("go"))
            await suspends(w.run(q, "w", "w1"))
            now, gen = w.now(), (await w.look.get("w1")).generation
            self.assertTrue(await w.look.claim_drive(LeaseRow("w1", 0, 7, "p" + w.tag, now + BRIEF, gen), now))
            p, _ = await w.process("p", w.busy_too(lambda _k: None), lease_ms=BRIEF)
            await w.busy(p)
            await q.signal("w1", "go", "s")
            await w.ticked_on_beside(q, "w1")

        self.world(body)

    def test_drive_on_after_halves_of_a_child(self) -> None:
        """Two processes replay one child workflow at once: q alone, for a
        signal, and p within its parent. Each runs one of its two steps, and
        reads the other's as unfinished: neither goes on by itself."""

        async def body(w: World) -> None:
            loop = asyncio.get_running_loop()
            runs = {"x": asyncio.Event(), "y": asyncio.Event()}
            missed = {"x": asyncio.Event(), "y": asyncio.Event()}  # read, by the process that does not run it
            let_go = threading.Event()
            w._steps.append(let_go)

            def by(owner: str) -> Callable[[Kairo], None]:
                def define(k: Kairo) -> None:
                    for name in runs:

                        @k.action(name, effect="real")
                        def run(_x, _ctx, name=name):
                            w.runs[name] += 1
                            loop.call_soon_threadsafe(runs[name].set)
                            let_go.wait(30)

                    async def step(ctx, name: str, runner: str) -> None:
                        if owner == runner:
                            return await ctx.call(name)
                        await runs[name].wait()
                        call = asyncio.ensure_future(ctx.call(name))
                        await asyncio.sleep(0)

                        async def suspended() -> bool:
                            return ctx._going_on == 1  # the other step's call only

                        await until(suspended, f"{owner} reads {name}")
                        missed[name].set()
                        await call

                    @k.workflow("kid")
                    async def kid(ctx, _):
                        await ctx.wait_for("begin")
                        await asyncio.gather(step(ctx, "x", "q"), step(ctx, "y", "p"))

                    @k.workflow("w")
                    async def parent(ctx, _):
                        await ctx.workflow("kid")

                return define

            p, _ = await w.process("p", by("p"))
            q, _ = await w.process("q", by("q"))
            await suspends(w.run(p, "w", "w1"))
            (kid,) = await p.children("w1")
            sent = left(q.signal(kid["run_id"], "begin", "s"))
            await reaches("the step q runs", runs["x"])
            res = w.run(p, "w", "w1")
            await reaches("p's read of q's step", missed["x"])
            await reaches("q's read of p's step", missed["y"])
            let_go.set()
            await suspends(res)
            await sent
            await w.p_ended("q")
            await w.ticked_on(p, "w1")
            self.assertEqual((w.runs["x"], w.runs["y"]), (1, 1))

        self.world(body)

    def test_drive_on_after_a_run_before_start(self) -> None:
        """A workflow without actions is run before start: what settles for it
        then has it driven on too."""

        async def body(w: World) -> None:
            p, _ = await w.process("p", waits("go"), start=False)
            await suspends(w.run(p, "w", "w1"))
            await p.signal("w1", "go", "s")
            q, _ = await w.process("q", waits("go"))
            await w.ticked_on(q, "w1")

        self.world(body)

    def test_drive_lease_is_renewed(self) -> None:
        """The lease of a workflow is renewed as long as it is driven."""
        self.renews(True)

    def test_drive_lease_is_renewed_before_start(self) -> None:
        self.renews(False)

    def renews(self, start: bool) -> None:
        async def body(w: World) -> None:
            running, let_go = asyncio.Event(), asyncio.Event()

            def define(k: Kairo) -> None:
                @k.workflow("w")
                async def works(_ctx, _):
                    running.set()
                    await let_go.wait()

            p, _ = await w.process("p", define, lease_ms=BRIEF, start=start)
            res = w.run(p, "w", "w1")
            await reaches("the workflow", running)
            (first,) = await w.leases()

            async def renewed() -> bool:
                (x,) = await w.leases()
                return x.until > first.until

            await until(renewed, "its lease is renewed")
            let_go.set()
            await res

        self.world(body)

    def test_a_busy_process_holds_no_workflow_that_waits(self) -> None:
        """A process runs a long step of another workflow. One that waits is
        suspended all the same, and another process drives it on."""

        async def body(w: World) -> None:
            p, _ = await w.process("p", w.busy_too(waits("go")))
            q, _ = await w.process("q", waits("go"))
            await w.busy(p)
            await suspends(w.run(p, "w", "w1"))
            self.assertEqual([x.run for x in await w.leases()], ["b1"])
            await q.signal("w1", "go", "s")
            await w.goes_on("w1")
            self.assertFalse(await w.completed("b1"))

        self.world(body)

    def test_drive_on_after_a_drain(self) -> None:
        """The process drains as the step runs: the branch beside the wait
        stops there."""

        async def body(w: World) -> None:
            define, let_go, running = w.asks()
            p, ps = await w.process("p", define)
            res = w.run(p, "w", "w1")
            await reaches("the step", running)
            settled = ps.hold(call_of("step", "commit", True))
            let_go.set()
            await reaches("the step's outcome", settled.held)
            drained = asyncio.ensure_future(p.drain())
            await asyncio.sleep(0)  # draining
            settled.go.set()
            await drained
            await asyncio.wait({res})
            await p.close()
            q, _ = await w.process("q", define)
            await w.asked(q)

        self.world(body)

    def test_drive_on_after_a_caller_left(self) -> None:
        """Who ran the workflow leaves as the step runs. The process goes on,
        and so does the workflow, with no tick."""

        async def body(w: World) -> None:
            define, let_go, running = w.asks()
            p, _ = await w.process("p", define)
            res = w.run(p, "w", "w1")
            await reaches("the step", running)
            res.cancel()
            let_go.set()
            await asyncio.wait({res})

            async def asked() -> bool:
                return w.runs["ask"] == 1

            await until(asked, "the approval is asked for")
            self.assertEqual(w.runs["step"], 1)

        self.world(body)

    def test_drive_on_after_a_caller_left_as_it_settled(self) -> None:
        """The same, as the step's outcome, left to that replay, is written."""

        async def body(w: World) -> None:
            define, let_go, running = w.asks()
            p, ps = await w.process("p", define)
            res = w.run(p, "w", "w1")
            await reaches("the step", running)
            settled = ps.hold(call_of("step", "commit", True))
            let_go.set()
            await reaches("the step's outcome", settled.held)
            res.cancel()
            await asyncio.wait({res})
            settled.go.set()

            async def asked() -> bool:
                return w.runs["ask"] == 1

            await until(asked, "the approval is asked for")
            self.assertEqual(w.runs["step"], 1)

        self.world(body)

    def test_drive_on_after_a_failed_read(self) -> None:
        """The step's outcome, left for the replay to read, is not read, and
        the function answers that it waits."""

        async def body(w: World) -> None:
            define, let_go, running = w.asks()
            p, ps = await w.process("p", define)
            res = w.run(p, "w", "w1")
            await reaches("the step", running)
            ps.lose(call_of("step", "get", True))
            let_go.set()
            await suspends(res)
            (left_,) = await w.leases()
            self.assertEqual(left_.owner, "")
            self.assertGreater(left_.until, w.now(), "driven again at once after an error")
            await w.asked(p)

        self.world(body)

    def test_drive_on_after_a_child_not_here(self) -> None:
        """A child workflow is another process's to drive, and the function
        answers that it waits: the drive is left for that process to take."""

        async def body(w: World) -> None:
            def define(*versions: str) -> Callable[[Kairo], None]:
                def of(k: Kairo) -> None:
                    async def kid(_ctx, _):
                        return "done"

                    for v in versions:
                        k.workflow("kid", version=v)(kid)

                    @k.workflow("w")
                    async def parent(ctx, _):
                        for e in await asyncio.gather(ctx.wait_for("go"), ctx.workflow("kid"), return_exceptions=True):
                            if isinstance(e, BaseException):
                                raise e

                return of

            q, qs = await w.process("q", define("2"))
            made = qs.hold(lambda op, r: op == "commit" and r.workflow == "kid", die=True)
            w.run(q, "w", "w1")
            await reaches("the child made", made.held)
            w.skew += 2 * LEASE
            p, _ = await w.process("p", define("1"))
            await suspends(w.run(p, "w", "w1"))

            async def to_take() -> bool:
                return any(x.run == "w1" and not x.owner for x in await w.leases(w.now()))

            await until(to_take, "the lease is left expired")

        self.world(body)

    def test_drive_on_after_two_drives_in_one(self) -> None:
        """Two drives of one run at once in one process, the lease the later
        one's. Each reads one of two steps between its attempts, and the
        outcome of the other: none reads both."""

        async def body(w: World) -> None:
            let_go = threading.Event()
            w._steps.append(let_go)
            others = [asyncio.Event(), asyncio.Event()]
            drives = [0]

            def define(k: Kairo) -> None:
                for name in ("x", "y"):

                    def step(_x, _ctx, name=name):
                        w.runs[name] += 1
                        if w.runs[name] == 1:
                            raise RetryableError("again")
                        let_go.wait(30)
                        return "done"

                    k.action(name, effect="unprotected", max_attempts=3, backoff=f"{LEASE // 2}ms")(step)

                @k.workflow("w")
                async def both(ctx, _):
                    n = drives[0]
                    drives[0] += 1

                    async def call(i: int, name: str) -> None:
                        if n < 2 and n != i:
                            await others[n].wait()
                        await ctx.call(name)

                    for e in await asyncio.gather(call(0, "x"), call(1, "y"), return_exceptions=True):
                        if e is not None:
                            raise e

            p, ps = await w.process("p", define)
            res, missed = [], []
            for name in ("x", "y"):
                missed.append(ps.hold(call_of(name, "get", False)))
                res.append(w.run(p, "w", "w1"))
                await reaches(f"the read of {name}", missed[-1].held)
            w.skew += LEASE * 3 // 4  # past the backoffs, within the lease
            await p.backend.tick()

            async def again() -> bool:
                return (w.runs["x"], w.runs["y"]) == (2, 2)

            await until(again, "the second attempts")
            for i, name in enumerate(("y", "x")):
                found = ps.hold(call_of(name, "get", False))
                others[i].set()
                await reaches(f"the find of {name}", found.held)
                found.go.set()
            let_go.set()

            async def settled() -> bool:
                calls = await p.children("w1")
                return len(calls) == 2 and all(c["status"] == "completed" for c in calls)

            await until(settled, "the steps settle")
            for i in (1, 0):  # the later one first: the lease is its
                missed[i].go.set()
                await suspends(res[i])
            await w.ticked_on(p, "w1")
            self.assertEqual((w.runs["x"], w.runs["y"]), (2, 2))

        self.world(body)

    def test_drive_on_external_child_after_a_stop(self) -> None:
        """The process stops as it has the signal of a child started from
        outside, which nobody drives then: a tick drives it on."""

        async def body(w: World) -> None:
            p, ps = await w.process("p", w.waits_under_root)
            q, _ = await w.process("q", w.waits_under_root)
            await w.external(p)
            died = ps.hold(call_of("go", "commit", True), die=True)
            left(p.signal("w1", "go", "s"))
            await reaches("the signal's commit", died.held)
            await w.ticked_on(q, "w1")

        self.world(body)

    def test_drive_on_external_child_after_an_error(self) -> None:
        """The store fails as such a child is driven on: it is driven again,
        by this process."""

        async def body(w: World) -> None:
            k, s = await w.process("p", w.waits_under_root, lease_ms=150)
            await w.external(k)
            s.lose(call_of("go", "get", True))
            await k.signal("w1", "go", "s")
            await w.goes_on("w1")

        self.world(body)

    def test_drive_on_external_child_after_a_lost_claim(self) -> None:
        async def body(w: World) -> None:
            k, s = await w.process("p", w.waits_under_root, lease_ms=150)
            await w.external(k)
            s.lose_claim = True
            await k.signal("w1", "go", "s")
            await w.goes_on("w1")
            self.assertFalse(s.lose_claim)

        self.world(body)

    def test_child_that_fails_waits_for_a_tick(self) -> None:
        """A child workflow of a replay's, driven on its own, is not driven
        again after an error of the store without a tick; nor is a child
        started from outside whose drive is stuck."""

        async def body(w: World) -> None:
            later: list[float] = []

            def define(k: Kairo) -> None:
                w.waits_under_root(k)

                @k.workflow("parent")
                async def parent(ctx, _):
                    return await ctx.workflow("w")

                @k.workflow("strays")
                async def strays(ctx, _):
                    w.runs["strays"] += 1
                    if w.runs["strays"] == 1:
                        await ctx.workflow("w")
                    await ctx.workflow("w", "another")

            k, s = await w.process("p", define)
            k.backend.runtime.later = lambda ms, _do: later.append(ms)
            await suspends(w.run(k, "parent", "p1"))
            (kid,) = await k.children("p1")
            s.lose(call_of("go", "get", True))
            await k.signal(kid["run_id"], "go", "s")
            await k._settle()
            self.assertEqual([x.owner for x in await w.leases()], [""], "not handed over")
            await suspends(w.run(k, "root", "root1"))
            await suspends(w.run(k, "strays", "s1", parent="root1"))
            await suspends(w.run(k, "strays", "s1", parent="root1"))
            self.assertEqual((w.runs["strays"], later), (2, []))

        self.world(body)

    def test_expired_external_drive_is_ended(self) -> None:
        """The lease of such a child that only expired is ended by the first
        tick, its parent not replayed for it."""

        async def body(w: World) -> None:
            p, _ = await w.process("p", w.waits_under_root)
            await w.external(p)
            now = w.now()
            gen = (await w.look.get("w1")).generation
            self.assertTrue(await w.look.claim_drive(LeaseRow("w1", 0, 7, "gone", now - 1, gen), now))
            await p.tick()
            self.assertEqual((await w.leases(), w.runs["root"]), ([], 1))

        self.world(body)

    def test_expired_child_drive_is_ended(self) -> None:
        """The drive lease of a child workflow whose process stopped is ended
        by the replay of its parent that reaches it: it does not call for
        ticks for ever."""

        async def body(w: World) -> None:
            def define(k: Kairo) -> None:
                @k.workflow("kid")
                async def kid(ctx, _):
                    w.runs["kid"] += 1
                    await ctx.wait_for("one")
                    return await ctx.wait_for("two")

                @k.workflow("w")
                async def parent(ctx, _):
                    return await ctx.workflow("kid")

            k, s = await w.process("p", define)
            await suspends(w.run(k, "w", "w1"))
            (kid,) = await k.children("w1")
            died = s.hold(call_of("one", "commit", True), die=True)
            left(k.signal(kid["run_id"], "one", "s"))
            await reaches("the signal's commit", died.held)
            q, _ = await w.process("q", define)
            w.skew += 2 * LEASE
            for _ in range(3):
                await q.tick()
            self.assertEqual(await w.leases(), [])
            n = w.runs["kid"]
            self.assertGreaterEqual(n, 2)
            await q.tick()
            self.assertEqual(w.runs["kid"], n, "the child is replayed by each tick")
            await q.signal(kid["run_id"], "two", "s")
            await w.goes_on("w1")

        self.world(body)

    def test_steps_of_a_drive_write_no_drive_lease(self) -> None:
        """A drive reads the outcomes of the steps it runs, its child
        workflows' too: they write no drive lease, and ask for no other
        drive."""

        async def body(w: World) -> None:
            def define(k: Kairo) -> None:
                @k.action("step", effect="real")
                def step(_x, _ctx):
                    return "done"

                async def steps(ctx) -> None:
                    await ctx.call("step", 1)
                    await asyncio.gather(ctx.call("step", 2), ctx.call("step", 3))

                @k.workflow("kid")
                async def kid(ctx, _):
                    await steps(ctx)

                @k.workflow("w")
                async def parent(ctx, _):
                    w.runs["w"] += 1
                    await steps(ctx)
                    await ctx.workflow("kid")
                    return await ctx.wait_for("go")

            k, s = await w.process("p", define)
            await suspends(w.run(k, "w", "w1"))
            self.assertEqual((s.parents, await w.leases(), w.runs["w"]), (0, [], 1))
            # The signal comes after the drive: one lease, one more drive.
            await k.signal("w1", "go", "s")
            await w.goes_on("w1")
            self.assertEqual((s.parents, w.runs["w"]), (1, 2))

        self.world(body)

    def test_drive_on_after_a_step_left_unread(self) -> None:
        self.leaves_a_step_unread(False)

    def test_drive_on_after_a_step_left_unread_and_a_stop(self) -> None:
        self.leaves_a_step_unread(True)

    def leaves_a_step_unread(self, stops: bool) -> None:
        """The function gives a call up as its step has settled, and suspends:
        what settled was left to that replay, which never reads it."""

        async def body(w: World) -> None:
            let_go, _, step = w.step_until()
            settled = asyncio.Event()

            def define(k: Kairo) -> None:
                step(k)

                @k.workflow("w")
                async def gives_up(ctx, _):
                    w.runs["w"] += 1
                    call = asyncio.ensure_future(ctx.call("step"))
                    if w.runs["w"] == 1:
                        await settled.wait()
                        call.cancel()
                        await asyncio.wait({call})
                        return await ctx.wait_for("never")
                    return await call

            k, s = await w.process("p", define)
            outcome = s.hold(call_of("step", "commit", True))
            let_go.set()
            res = w.run(k, "w", "w1")
            await reaches("the step's outcome", outcome.held)
            s.die_at_end = stops
            settled.set()
            await w.made(2)
            outcome.go.set()
            await suspends(res)
            if stops:
                q, _ = await w.process("q", define)
                await w.ticked_on(q, "w1")
            else:
                await w.goes_on("w1")
            self.assertEqual(w.runs["step"], 1)

        self.world(body)

    def test_settled_run_leaves_the_parents_lease(self) -> None:
        """The store's part, each rule by itself."""

        async def body(open_: Callable[[], Any]) -> None:
            s = open_()
            await s.init()

            async def put(id: str, parent: str | None, **ch: Any) -> Changes[Any]:
                c: Changes[Any] = Changes(None, generation="g", **ch)
                c.row = RunRow(id, "p", "h", b"\1", None, "running", None, None, 0, 1, 1, parent=parent, workflow="w", generation="g")
                await s.with_run(id, lambda _: c)
                return c

            def lease(run: str, owner: str, attempt: int, until: int) -> LeaseRow:
                return LeaseRow(run, 0, attempt, owner, until, "g")

            async def settle(attempt: int, until: int, read_by: LeaseRow | None = None, clear: bool = False) -> bool:
                return (await put("call", "mid", set_leases=[lease("mid", "", attempt, until)], read_by=read_by, read_nested=True, clear=clear)).read

            async def held(*want: LeaseRow) -> None:
                got = await s.expired_leases(FOR_EVER, 100)
                self.assertEqual(sorted(got, key=lambda x: (x.run, x.act)), list(want))

            async def claim(x: LeaseRow, now: int, want: bool) -> None:
                self.assertEqual(await s.claim_drive(x, now), want)

            await put("top", None)
            await put("mid", "top")
            await put("call", "mid")
            # None there: left for whoever takes it up, now or once expired.
            await settle(1, 500)
            await held(lease("mid", "", 0, 500))
            await settle(2, 550)  # not put off
            await held(lease("mid", "", 0, 500))
            await settle(2, 450)
            await held(lease("mid", "", 0, 450))
            await claim(lease("mid", "p", 3, 500), 100, True)
            # Held, by whomever and expired or not, it is so still; its token
            # tells, and that of the one held above it.
            await settle(4, 600)
            await held(lease("mid", "p", 4, 500))
            await claim(lease("top", "q", 5, 50), 100, True)
            await settle(6, 600)
            await held(lease("mid", "p", 6, 500), lease("top", "q", 6, 50))
            # Read by the replay under a lease its owner holds: that one is not
            # noted, any other held is, for the replay under it may have missed it.
            for clear in (False, True):
                self.assertTrue(await settle(7 + clear, 600, lease("mid", "p", 0, 0), clear), "not read under a lease held")
                await held(lease("mid", "p", 6, 500), lease("top", "q", 7 + clear, 50))
            for clear in (False, True):
                self.assertTrue(await settle(9 + clear, 600, lease("top", "q", 0, 0), clear), "not read under a lease held")
                await held(lease("mid", "p", 9 + clear, 500), lease("top", "q", 8, 50))
            for clear in (False, True):
                self.assertFalse(await settle(7, 600, lease("top", "p", 0, 0), clear), "read under a lease lost")
                await held(lease("mid", "p", 7, 500), lease("top", "q", 7, 50))
            # Ended: kept, expired and owned by none, if a run settled meanwhile.
            await s.end_drive(lease("mid", "p", 6, 0), 101, False)
            await held(lease("mid", "", 0, 100), lease("top", "q", 7, 50))
            await s.end_drive(lease("top", "p", 7, 0), 101, False)  # not its owner
            await held(lease("mid", "", 0, 100), lease("top", "q", 7, 50))
            await s.end_drive(lease("top", "q", 7, 0), 101, False)
            await held(lease("mid", "", 0, 100))
            # Held, it is claimed by its owner only; expired, by any.
            await claim(lease("mid", "r", 8, 200), 100, True)
            await claim(lease("mid", "p", 8, 600), 100, False)
            await claim(lease("mid", "p", 9, 600), 201, True)
            await held(lease("mid", "p", 9, 600))
            await s.end_drive(lease("mid", "p", 9, 0), 101, True)
            await held(lease("mid", "", 9, 100))
            await claim(lease("mid", "q", 10, 600), 101, True)
            await s.end_drive(lease("mid", "q", 10, 0), 101, False)
            await held()
            # Handed to none to be driven later (ADR 0063): not before.
            await claim(lease("mid", "p", 11, 600), 100, True)
            await s.hand_over(lease("mid", "", 11, 700))
            await claim(lease("mid", "q", 12, 900), 650, False)
            await claim(lease("mid", "q", 12, 900), 701, True)
            await s.end_drive(lease("mid", "q", 12, 0), 701, False)
            # Renewed: its steps', and those of the workflows it drives.
            step = LeaseRow("mid", 3, 1, "p", 300, "g")
            await put("mid", "top", set_leases=[step])
            await claim(lease("mid", "p", 14, 300), 100, True)
            await claim(lease("top", "p", 15, 300), 100, True)
            await s.renew_leases("p", 700, ["top", "none"])
            await held(lease("mid", "p", 14, 300), dataclasses.replace(step, until=700), lease("top", "p", 15, 700))
            await s.renew_leases("p", 800, [])
            await held(lease("mid", "p", 14, 300), dataclasses.replace(step, until=800), lease("top", "p", 15, 700))
            await put("mid", "top", clear=True)
            await s.end_drive(lease("top", "p", 15, 0), 101, False)
            # A lease of another generation is left alone (ADR 0097).
            other = LeaseRow("mid", 0, 11, "p", 500, "g2")
            await s.with_run("mid", lambda _: Changes(None, set_leases=[other], generation="g"))
            await settle(13, 600)
            await held(other)
            await s.close()

        self.with_stores(body)


@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime missing")
class DriveOnMemoryTest(OnMemory, DriveOnCases, unittest.TestCase):
    pass


@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime missing")
class DriveOnSQLiteTest(OnSQLite, DriveOnCases, unittest.TestCase):
    pass


@unittest.skipUnless(HAS_GO and HAS_WASMTIME and HAS_PSYCOPG and DSN, "go, wasmtime, psycopg_pool or KAIRO_SDK_PG_DSN missing")
class DriveOnPostgresTest(OnPostgres, DriveOnCases, unittest.TestCase):
    def commits(self, body: Callable[[World, Committing], Awaitable[None]]) -> None:
        async def run(open_: Callable[[], Any], pool: Any, prefix: str) -> None:
            w = World(open_, self.wasm)
            await w.look.init()
            async with pool.connection() as holder:
                await holder.set_autocommit(True)
                c = Committing(holder, prefix, (os.getpid() << 20) + self.made)
                try:
                    await body(w, c)
                finally:
                    await c.let_go()
                    await w.close()
                    await holder.set_autocommit(False)

        self.with_pool(run)

    def test_take_over_reads_the_outcome_under_way(self) -> None:
        """A process takes a drive lease over while the outcome of a step, run
        by the process that had it, is being committed: that transaction found
        the lease held, and left out what tells to drive on. The replay of the
        process that took over waits for it, and reads the outcome."""

        async def body(w: World, c: Committing) -> None:
            define, let_go, running = w.wait_and_step()
            p, _ = await w.process("p", define("p"))
            q, _ = await w.process("q", define("q"))
            w.run(p, "w", "w1")
            await reaches("the step", running)
            await q.signal("w1", "go", "s")
            await c.hold("step")
            let_go.set()
            await until(c.waiting, "the outcome's COMMIT waits")
            # The drive lease alone is over, and q takes it.
            await c.holder.execute(f"UPDATE {c.prefix}lease SET until = 1 WHERE run = 'w1' AND act = 0")
            ticked = left(q.tick())

            async def blocked() -> bool:
                self.assertFalse(ticked.done(), "q's tick did not wait")
                return await c.blocked("run")

            await until(blocked, "q's replay waits for the outcome")
            await c.let_go()
            await ticked
            await w.goes_on("w1")

        self.commits(body)

    def test_settlements_and_renewals_do_not_deadlock(self) -> None:
        """Runs settle at once under each of three workflows, one within
        another, whose leases another process holds, and renews: each renewal
        takes, whatever is being written. Half are read by a replay under the
        parent's lease."""

        async def body(open_: Callable[[], Any], _pool: Any, _prefix: str) -> None:
            s = open_()
            await s.init()

            async def put(id: str, parent: str | None, *leases: LeaseRow, read_by: LeaseRow | None = None) -> None:
                row = RunRow(id, "p", "h", b"\1", None, "running", None, None, 0, 1, 1, parent=parent, workflow="w", generation="g")
                await s.with_run(id, lambda _: Changes(None, row=row, generation="g", set_leases=list(leases), read_by=read_by, read_nested=True))

            tree = {"root": None, "w": "root", "kid": "w"}
            for id, parent in tree.items():
                await put(id, parent)
            for n, id in enumerate(tree):  # from the root down: the order they are found in
                self.assertTrue(await s.claim_drive(LeaseRow(id, 0, n + 1, "q", 1 << 40, "g"), 1))
            settling = [3 * 2]

            async def settle(id: str, parent: str, read_by: LeaseRow | None) -> None:
                try:
                    await put(id, parent)
                    for n in range(150):
                        await put(id, parent, LeaseRow(parent, 0, n + 10, "", 5, "g"), read_by=read_by)
                finally:
                    settling[0] -= 1

            async def renew() -> None:
                until = 1 << 40
                while settling[0]:
                    until += 1
                    await s.renew_leases("q", until, list(tree))
                    self.assertEqual({x.until for x in await s.expired_leases(FOR_EVER, 100)}, {until}, "a renewal was skipped")

            await asyncio.gather(renew(), *(settle(f"{parent}/{i}", parent, LeaseRow(parent, 0, 0, "q", 0, "g") if i else None) for parent in tree for i in range(2)))
            self.assertEqual({x.owner for x in await s.expired_leases(FOR_EVER, 100)}, {"q"})
            await s.close()

        self.with_pool(body)

    def test_settlements_with_no_lease_yet_do_not_deadlock(self) -> None:
        """Two runs of one workflow, whose drive lease is made between them,
        settle while the lease above is locked: they do not wait for each
        other in a circle."""

        async def body(open_: Callable[[], Any], pool: Any, prefix: str) -> None:
            s = open_()
            await s.init()

            async def put(id: str, parent: str | None, *leases: LeaseRow) -> None:
                row = RunRow(id, "p", "h", b"\1", None, "running", None, None, 0, 1, 1, parent=parent, workflow="w", generation="g")
                await s.with_run(id, lambda _: Changes(None, row=row, generation="g", set_leases=list(leases)))

            async def claim(id: str) -> None:
                await s.claim_drive(LeaseRow(id, 0, 1, "q", 1 << 50, "g"), 1)

            async def settle(id: str) -> None:
                await put(id, "mid", LeaseRow("mid", 0, 7, "", 5, "g"))

            async def claim_and_settle() -> None:
                await claim("mid")
                await settle("b")

            for id, parent in (("top", None), ("mid", "top"), ("a", "mid"), ("b", "mid")):
                await put(id, parent)
            await claim("top")
            async with pool.connection() as look:
                await look.set_autocommit(True)

                async def wait(n: int) -> None:
                    async def waiting() -> bool:
                        cur = await look.execute(f"SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%{prefix}lease%'")
                        return (await cur.fetchone())[0] == n

                    await until(waiting, f"{n} wait")

                async with pool.connection() as other:
                    await other.execute(f"SELECT 1 FROM {prefix}lease WHERE run = 'top' FOR UPDATE")
                    first = left(settle("a"))
                    await wait(1)
                    second = left(claim_and_settle())
                    await wait(2)
                await asyncio.gather(first, second)
                await look.set_autocommit(False)
            await s.close()

        self.with_pool(body)

    def test_signal_under_way_as_the_replay_reads(self) -> None:
        """A signal, begun once the replay found the wait, is being committed
        as it reads it: it is not left to that replay to read."""

        async def body(w: World, c: Committing) -> None:
            p, ps = await w.process("p", waits("go"))
            await suspends(w.run(p, "w", "w1"))
            found = ps.hold(call_of("go", "get", False))
            res = w.run(p, "w", "w1")
            await reaches("the replay's find", found.held)
            await c.hold("go")
            sent = left(p.signal("w1", "go", "s"))
            await until(c.waiting, "the signal's COMMIT waits")
            found.go.set()

            # The replay read the wait, unsettled: its drive ends, or waits to
            # end for the lease the signal's transaction wrote.
            async def ends() -> bool:
                return res.done() or await c.blocked("lease")

            await until(ends, "the drive ends")
            await c.let_go()
            await suspends(res)
            await sent
            await w.goes_on("w1")

        self.commits(body)


class Committing:
    """Has the COMMIT that settles a call wait for the test."""

    def __init__(self, holder: Any, prefix: str, key: int) -> None:
        self.holder, self.prefix, self.key = holder, prefix, key
        self._held = False

    async def hold(self, plan: str) -> None:
        p = self.prefix
        await self.holder.execute(f"SELECT pg_advisory_lock({self.key})")
        self._held = True
        await self.holder.execute(f"CREATE FUNCTION {p}hold() RETURNS trigger LANGUAGE plpgsql AS "
                                  f"$$ BEGIN PERFORM pg_advisory_xact_lock({self.key}); RETURN NULL; END $$")
        await self.holder.execute(f"CREATE CONSTRAINT TRIGGER hold AFTER UPDATE ON {p}run DEFERRABLE INITIALLY DEFERRED "
                                  f"FOR EACH ROW WHEN (NEW.status = 'completed' AND NEW.plan LIKE '%{plan}%') EXECUTE FUNCTION {p}hold()")

    async def let_go(self) -> None:
        if self._held:
            self._held = False
            await self.holder.execute(f"SELECT pg_advisory_unlock({self.key})")

    async def _any(self, q: str) -> bool:
        return bool((await (await self.holder.execute(f"SELECT EXISTS ({q})")).fetchone())[0])

    async def waiting(self) -> bool:
        """A COMMIT waits for the test."""
        return await self._any("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                               f"AND ((classid::bigint << 32) | objid::bigint) = {self.key}")

    async def blocked(self, table: str) -> bool:
        """A statement on the store's table waits for a transaction."""
        return await self._any("SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'transactionid' "
                               f"AND query LIKE '%{self.prefix}{table}%'")


if __name__ == "__main__":
    unittest.main()
