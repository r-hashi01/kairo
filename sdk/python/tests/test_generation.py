"""ADR 0097: an id used again, after its earlier run's tree was removed (ADR
0054), is another run. What was begun for the earlier run and comes late (a
handler's outcome, a callback, a timer, a recovery read before, the earlier
run's workflow drive) changes nothing of the new run. The same cases as
sdk/go/generation_internal_test.go, on SQLite and, with KAIRO_SDK_PG_DSN
(and psycopg_pool), on PostgreSQL; needs go and wasmtime."""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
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
from kairo_sdk.client import KairoError
from kairo_sdk.embedded import Embedded
from kairo_sdk.http import sign
from kairo_sdk.identity import call_request
from kairo_sdk.protocol import Result
from kairo_sdk.store import Changes, LeaseRow, ParentUnavailableError, PostgresStore, SQLiteStore, StaleRunError, TimerRow
from kairo_sdk.workflow import CALLBACK_GENERATION_PARAM, PLAN_CALL, Kairo, RetryableError

try:
    from .test_workflow import HAS_GO, HAS_WASMTIME, build_wasm
except ImportError:  # discovered from tests/ as a top-level module
    from test_workflow import HAS_GO, HAS_WASMTIME, build_wasm

HOUR = 3600 * 1000
REUSED = "reused"
SECRET = "s3cret"


class Clock:
    def __init__(self) -> None:
        self.skew = 0

    def __call__(self) -> int:
        return int(time.time() * 1000) + self.skew


class Gate:
    """An action's handler: the first attempt (the earlier run's) returns
    what old is given, and ignores its run's cancellation; the later ones
    what next is given."""

    def __init__(self) -> None:
        self.calls = 0
        self._lock = threading.Lock()
        self.old, self.next = threading.Event(), threading.Event()
        self.old_value: Any = None
        self.next_value: Any = None

    def __call__(self, x: Any, ctx: Any) -> Any:
        with self._lock:
            self.calls += 1
            first = self.calls == 1
        if first:
            self.old.wait(30)
            return self.old_value
        self.next.wait(30)
        return self.next_value

    def release(self) -> None:
        self.old.set()
        self.next.set()


class Logged(logging.Handler):
    """The messages logged, for a test to see what the runtime reported."""

    def __init__(self) -> None:
        super().__init__()
        self.seen: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.seen.append(record.getMessage())

    def has(self, part: str) -> bool:
        return any(part in m for m in self.seen)


def logged(name: str) -> tuple[logging.Logger, Logged]:
    log = logging.getLogger(f"kairo_sdk.test_generation.{name}")
    log.propagate = False
    h = Logged()
    log.handlers = [h]
    return log, h


async def until(cond: Any) -> None:
    for _ in range(400):
        got = cond()
        if asyncio.iscoroutine(got):
            got = await got
        if got:
            return
        await asyncio.sleep(0.025)
    raise AssertionError("condition not reached")


async def step_lease(store: Any, run: str) -> LeaseRow:
    leases = [x for x in await store.expired_leases(2**62, 100) if x.run == run and x.act != 0]
    assert len(leases) == 1, leases
    return leases[0]


async def callback(k: Kairo, run_id: str, act: int, attempt: int, gen: str, output: Any) -> tuple[int, Any]:
    """Posts an action's outcome to k's /callback, signed, as the action posts
    it to the URL it was given (with the generation, if any)."""
    body = json.dumps({"run_id": run_id, "act": act, "attempt": attempt, "result": {"output": output}}).encode()
    query = f"{CALLBACK_GENERATION_PARAM}={gen}".encode() if gen else b""
    sent: dict[str, Any] = {}

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(m: dict[str, Any]) -> None:
        if m["type"] == "http.response.start":
            sent["status"] = m["status"]
        else:
            sent["body"] = json.loads(m.get("body", b"null"))

    scope = {"type": "http", "method": "POST", "path": "/kairo/callback", "query_string": query,
             "headers": [(b"kairo-signature", sign(SECRET, body).encode())]}
    await k.asgi_app()(scope, receive, send)
    return sent["status"], sent.get("body")


class GenerationCases:
    """The cases, on a store of the class's kind: open_store gives a store on
    the database name (each call a new store on the same data, as a new
    process opens it), sql runs a statement there ({p}: the table prefix,
    ? its parameters), and run_async runs a case's main."""

    dir: str
    wasm: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-sdk-py-generation-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    async def open_store(self, name: str) -> Any:
        raise NotImplementedError

    async def sql(self, name: str, statement: str, params: tuple[Any, ...] = ()) -> None:
        raise NotImplementedError

    def run_async(self, main: Any) -> None:
        raise NotImplementedError

    async def reuse(self, name: str, clock: Clock, **kw: Any) -> tuple[Kairo, Embedded, Any]:
        """A process whose finished trees are removed an hour after they
        finish, with leases that do not expire in a test."""
        store = await self.open_store(name)
        b = await EmbeddedBackend.open(store, wasm=self.wasm, now=clock, keep_finished=HOUR, lease_ms=HOUR)
        return Kairo(backend=b, **kw), b.runtime, store

    async def again(self, k: Kairo, rt: Embedded, clock: Clock) -> None:
        """Cancels workflow REUSED's run, lets its tree be removed, and starts
        workflow w again with the same id and input."""
        await k.cancel(REUSED)
        clock.skew += 2 * HOUR
        await rt.tick()
        with self.assertRaises(KairoError, msg="the earlier run was not removed"):
            await rt.get(REUSED)
        await k.submit("w", "x", id=REUSED)

    async def only_call(self, k: Kairo) -> dict[str, Any]:
        kids = await k.children(REUSED)
        self.assertEqual(len(kids), 1, kids)
        return kids[0]

    def test_a_late_outcome_of_an_earlier_run_changes_nothing(self) -> None:
        async def main() -> None:
            clock = Clock()
            log, seen = logged("outcome")
            k, rt, store = await self.reuse("outcome.db", clock, logger=log)
            gate = Gate()
            k.action("held", effect="unprotected")(gate)

            @k.workflow("w")
            async def w(ctx, x):
                return await ctx.call("held", x)

            await k.start()
            try:
                await k.submit("w", "x", id=REUSED)
                await until(lambda: gate.calls == 1)
                await self.again(k, rt, clock)
                await until(lambda: gate.calls == 2)
                call = (await self.only_call(k))["run_id"]
                held = await step_lease(store, call)
                gate.old_value = "old"
                gate.old.set()  # the earlier run's handler returns now
                await until(lambda: seen.has("earlier run"))
                self.assertEqual((await self.only_call(k))["status"], "running", "the new run's call after the earlier outcome")
                self.assertEqual(await step_lease(store, call), held, "the new attempt's lease changed")
                gate.next_value = "new"
                gate.next.set()
                self.assertEqual(await asyncio.wait_for(k.result(REUSED), 10), "new")
                self.assertEqual(gate.calls, 2)
            finally:
                gate.release()
                await k.close()

        self.run_async(main)

    def test_a_callback_of_an_earlier_run_changes_nothing(self) -> None:
        async def main() -> None:
            clock = Clock()
            k, rt, store = await self.reuse("callback.db", clock, secret=SECRET)
            gate = Gate()
            k.action("held", effect="unprotected")(gate)

            @k.workflow("w")
            async def w(ctx, x):
                return await ctx.call("held", x)

            await k.start()
            try:
                await k.submit("w", "x", id=REUSED)
                await until(lambda: gate.calls == 1)
                call = (await self.only_call(k))["run_id"]
                old_gen = (await rt.row(call)).generation
                await self.again(k, rt, clock)
                await until(lambda: gate.calls == 2)
                new_gen = (await rt.row(call)).generation
                self.assertTrue(new_gen and old_gen and new_gen != old_gen, (old_gen, new_gen))
                lease = await step_lease(store, call)
                # The earlier run's (a callback URL made for it), and one made
                # before generations (no generation): neither applies.
                for gen in (old_gen, ""):
                    status, body = await callback(k, call, lease.act, lease.attempt, gen, "old")
                    self.assertEqual(status, 404, f"callback of generation {gen!r}: {body}")
                    self.assertIn("no such run", body["error"])
                    self.assertEqual((await self.only_call(k))["status"], "running", f"after a callback of generation {gen!r}")
                    self.assertEqual(await step_lease(store, call), lease)
                # The new run's own applies.
                status, body = await callback(k, call, lease.act, lease.attempt, new_gen, "cb")
                self.assertEqual(status, 200, body)
                self.assertEqual(await asyncio.wait_for(k.result(REUSED), 10), "cb")
            finally:
                gate.release()
                await k.close()

        self.run_async(main)

    def test_a_timer_of_an_earlier_run_changes_nothing(self) -> None:
        async def main() -> None:
            clock = Clock()
            k, rt, store = await self.reuse("timer.db", clock)
            calls = {"n": 0}

            @k.action("flaky", effect="unprotected", max_attempts=3, backoff="1h")
            def flaky(x, ctx):
                calls["n"] += 1
                raise RetryableError("not yet")

            @k.workflow("w")
            async def w(ctx, x):
                return await ctx.call("flaky", x)

            async def timers() -> list[TimerRow]:
                return await store.due_timers(2**62, 100)

            await k.start()
            try:
                await k.submit("w", "x", id=REUSED)
                await until(lambda: calls["n"] == 1)
                await until(lambda: timers())
                earlier = await timers()
                self.assertEqual(len(earlier), 1, "the earlier run's backoff timer")
                await self.again(k, rt, clock)
                await until(lambda: calls["n"] == 2)
                await until(lambda: timers())
                armed = await timers()
                self.assertEqual(len(armed), 1, armed)
                self.assertEqual(armed[0].timer, earlier[0].timer, "the same timer, numbered anew")
                self.assertNotEqual(armed[0].generation, earlier[0].generation)
                # The earlier run's timer, fired late (as its process held it).
                with self.assertRaises(StaleRunError):
                    await rt._fire(earlier[0])
                await rt.idle()
                self.assertEqual(calls["n"], 2, "the new run's second attempt started early")
                self.assertEqual(await timers(), armed, "the new run's timer")
            finally:
                await k.close()

        self.run_async(main)

    def test_a_recovery_read_for_an_earlier_run_changes_nothing(self) -> None:
        async def main() -> None:
            clock = Clock()
            k, rt, store = await self.reuse("recovery.db", clock)
            gate = Gate()
            k.action("held", effect="unprotected")(gate)

            @k.workflow("w")
            async def w(ctx, x):
                return await ctx.call("held", x)

            await k.start()
            try:
                await k.submit("w", "x", id=REUSED)
                await until(lambda: gate.calls == 1)
                # A sweep read the earlier run's step lease (as expired) ...
                read = await step_lease(store, (await self.only_call(k))["run_id"])
                await self.again(k, rt, clock)
                await until(lambda: gate.calls == 2)
                held = await step_lease(store, read.run)
                self.assertNotEqual(held.generation, read.generation)
                # ... and takes it up only now, or puts it off.
                with self.assertRaises(StaleRunError):
                    await rt._recover(read)
                await store.hand_over(dataclasses.replace(read, owner="", until=1))
                self.assertEqual(await step_lease(store, read.run), held, "the new attempt's lease")
                self.assertEqual((await self.only_call(k))["status"], "running")
                self.assertEqual(gate.calls, 2)
                gate.next_value = "new"
                gate.next.set()
                self.assertEqual(await asyncio.wait_for(k.result(REUSED), 10), "new")
            finally:
                gate.release()
                await k.close()

        self.run_async(main)

    def test_a_drive_of_an_earlier_run_changes_nothing(self) -> None:
        async def main() -> None:
            clock = Clock()
            k, rt, store = await self.reuse("drive.db", clock)
            drives = {"n": 0}
            old_drive, new_drive = asyncio.Event(), asyncio.Event()
            old_err: list[BaseException] = []
            calls: list[str] = []
            answer = threading.Event()

            @k.action("a", effect="unprotected")
            def a(x, ctx):
                calls.append(x)
                answer.wait(30)
                return "from " + x

            @k.workflow("w")
            async def w(ctx, x):
                drives["n"] += 1
                if drives["n"] == 1:
                    await old_drive.wait()  # the earlier run's drive, past its run's end
                    try:
                        return await ctx.call("a", "earlier")
                    except BaseException as e:
                        old_err.append(e)
                        raise
                await new_drive.wait()
                return await ctx.call("a", "new")

            await k.start()
            try:
                await k.submit("w", "x", id=REUSED)
                await until(lambda: drives["n"] == 1)
                old_gen = (await rt.row(REUSED)).generation
                # The earlier run ends while its drive here goes on (as when
                # another process drove it to its end), and its tree goes.
                await rt.signal_gen(REUSED, old_gen, "done", {"ok": True, "value": "earlier"})
                clock.skew += 2 * HOUR
                await rt.tick()
                with self.assertRaises(KairoError):
                    await rt.get(REUSED)
                await k.submit("w", "x", id=REUSED)
                await until(lambda: drives["n"] == 2)  # not kept from it by the earlier run's drive
                old_drive.set()
                await until(lambda: old_err)
                self.assertIsInstance(old_err[0], StaleRunError)
                self.assertEqual(await k.children(REUSED), [], "children of the new run made by the earlier run's drive")
                self.assertEqual((await rt.get(REUSED))["status"], "running")
                self.assertEqual(calls, [])
                # What that drive does when it ends: it finishes, cancels,
                # makes children of the run it drove, not of the new one.
                with self.assertRaises(StaleRunError):
                    await rt.signal_gen(REUSED, old_gen, "done", {"ok": True, "value": "earlier"})
                with self.assertRaises(StaleRunError):
                    await rt.cancel_gen(REUSED, old_gen)
                with self.assertRaises(StaleRunError):
                    await rt.run(PLAN_CALL + "a", {"in": "earlier"}, run_id=REUSED + "/made-by-earlier", parent=REUSED, parent_gen=old_gen,
                                 request=call_request(PLAN_CALL + "a", '"earlier"'))
                new_drive.set()
                await until(lambda: calls == ["new"])
                call = await self.only_call(k)
                await k._settle_descendants(REUSED, old_gen)
                self.assertEqual((await self.only_call(k))["status"], call["status"], "the new run's call after settling the earlier run's tree")
                answer.set()
                self.assertEqual(await asyncio.wait_for(k.result(REUSED), 10), "from new")
            finally:
                old_drive.set()
                new_drive.set()
                answer.set()
                await k.close()

        self.run_async(main)

    def test_a_run_made_before_generations_takes_one_with_what_it_holds(self) -> None:
        async def open_(owner: str, clock: Clock) -> tuple[Kairo, Embedded, Any]:
            store = await self.open_store("legacy.db")
            b = await EmbeddedBackend.open(store, wasm=self.wasm, owner=owner, now=clock, lease_ms=60_000)
            return Kairo(backend=b), b.runtime, store

        async def main() -> None:
            clock = Clock()
            # A process of a version before generations made the run, and
            # stopped with its call's step out.
            k1, _, _ = await open_("k1", clock)
            entered = threading.Event()

            @k1.action("held", effect="unprotected")
            def held1(x, ctx):
                entered.set()
                ctx.cancelled.wait(30)
                raise RuntimeError("stopped")

            @k1.workflow("w")
            async def w1(ctx, x):
                return await ctx.call("held", x)

            await k1.start()
            await k1.submit("w", "x", id=REUSED)
            await until(entered.is_set)
            call = (await self.only_call(k1))["run_id"]
            await k1.close()
            await self.sql("legacy.db", "UPDATE {p}run SET generation = NULL, parent_generation = NULL WHERE id IN (?, ?)", (REUSED, call))
            for t in ("timer", "lease"):
                await self.sql("legacy.db", "UPDATE {p}" + t + " SET generation = NULL WHERE run IN (?, ?)", (REUSED, call))

            k2, rt2, store2 = await open_("k2", clock)
            calls = {"n": 0}

            @k2.action("held", effect="unprotected")
            def held2(x, ctx):
                calls["n"] += 1
                return "done"

            @k2.workflow("w")
            async def w2(ctx, x):
                return await ctx.call("held", x)

            await k2.start()
            try:
                # A callback the earlier version made carries no generation:
                # it applies to no run. The call is given its generation,
                # with its lease.
                lease = await step_lease(store2, call)
                with self.assertRaises(StaleRunError):
                    await rt2.complete(call, lease.act, lease.attempt, Result(output="old"))
                row = await rt2.row(call)
                self.assertTrue(row.generation, row)
                self.assertEqual(row.status, "running")
                self.assertEqual((await step_lease(store2, call)).generation, row.generation, "its lease")
                # The leases of the stopped process expire. The sweep gives the
                # workflow its generation (and its call its parent's), drives
                # it, and its replay takes the call's step up.
                clock.skew += 2 * 60_000
                await rt2.tick()
                self.assertEqual(await asyncio.wait_for(k2.result(REUSED), 10), "done")
                wf = await rt2.row(REUSED)
                self.assertTrue(wf.generation, wf)
                done = await rt2.row(call)
                self.assertEqual(done.parent_generation, wf.generation, "its call's parent generation")
                self.assertEqual(done.output, '"done"')
                self.assertEqual(calls["n"], 1, "attempts here")
            finally:
                await k2.close()

        self.run_async(main)

    def test_a_lease_of_no_run_ends(self) -> None:
        """A lease whose run is gone, with no generation (left by a version
        before generations) or with one, is no run's: a sweep ends it."""

        async def main() -> None:
            store = await self.open_store("orphan.db")
            rt = await Embedded(store, wasm=self.wasm, lease_ms=HOUR).open()
            try:
                for run, gen in (("ghost-1", ""), ("ghost-2", "f" * 32)):
                    await store.with_run(run, lambda _, run=run, gen=gen: Changes(None, set_leases=[LeaseRow(run, 1, 1, "gone", 1, gen)]))
                self.assertEqual(len(await store.expired_leases(2**62, 100)), 2)
                await rt.tick()
                self.assertEqual(await store.expired_leases(2**62, 100), [], "leases of no run")
            finally:
                await rt.close()

        self.run_async(main)

    def test_a_run_started_under_a_parent_is_made_under_its_run_now(self) -> None:
        """A run started with a parent (not by the parent's drive) is made
        under the parent's run now: one made before generations is given its
        generation first (a drive lease set on it as the child settles is
        that run's). Made for another run of the parent's id, it is not made:
        the parent is unavailable (ADR 0097)."""

        async def main() -> None:
            clock = Clock()
            k, rt, store = await self.reuse("parent.db", clock, mode="suspend")

            @k.workflow("hold")
            async def hold(ctx, _):
                return await ctx.wait_for("go")

            await k.start()
            try:
                await k.submit("hold", None, id="parent")
                await self.sql("parent.db", "UPDATE {p}run SET generation = NULL WHERE id = 'parent'")
                await k.submit("hold", None, id="child", parent="parent")
                parent_gen = (await rt.row("parent")).generation
                self.assertTrue(parent_gen, "the parent made before generations was given one")
                self.assertEqual((await rt.row("child")).parent_generation, parent_gen)

                current = k._parent_generation

                async def earlier(id: str) -> tuple[str, bool]:
                    return ("0" * 32, False) if id == "parent" else await current(id)

                k._parent_generation = earlier  # type: ignore[method-assign]
                with self.assertRaises(ParentUnavailableError):
                    await k.submit("hold", None, id="child-2", parent="parent")
                with self.assertRaises(KairoError):
                    await rt.get("child-2")
            finally:
                await k.close()

        self.run_async(main)

    def test_a_reach_of_an_earlier_run_does_not_advance_the_new_run(self) -> None:
        """A child is advanced only once its parent's replay reached it (ADR
        0062), and reaching it for an earlier run of the parent's id is not
        reaching it for the run now (ADR 0097). Process A drives the earlier
        run: its drive stays at the call (suspend mode: it waits for this
        process to be idle, and the earlier call's handler goes on), marked
        as reaching it. B removes that tree, runs the id again under a
        version of w that A has not (so A cannot replay it), and stops with
        the new call's step out. A's sweep must not take the new call up: no
        replay of the new run reached it."""

        async def main() -> None:
            clock = Clock()
            held_in_a = {"n": 0}
            earlier = threading.Event()
            entered_b = threading.Event()

            async def open_(owner: str, version: str, held: Any) -> tuple[Kairo, Embedded]:
                b = await EmbeddedBackend.open(await self.open_store("reach.db"), wasm=self.wasm, owner=owner, now=clock,
                                               keep_finished=HOUR, lease_ms=60_000)
                k = Kairo(backend=b, mode="suspend")
                k.action("held", effect="unprotected")(held)

                @k.workflow("w", version=version)
                async def w(ctx, x):
                    return await ctx.call("held", x)

                await k.start()
                return k, b.runtime

            def held_a(x, ctx):
                held_in_a["n"] += 1
                if held_in_a["n"] == 1:
                    earlier.wait(30)  # the earlier run's handler: goes on past its run
                return "from a"

            def held_b(x, ctx):
                entered_b.set()
                ctx.cancelled.wait(30)  # runs until b stops
                raise RuntimeError("stopped")

            a, rt_a = await open_("a", "v1", held_a)
            driving_a = asyncio.ensure_future(a.run("w", "x", id=REUSED))
            try:
                await until(lambda: held_in_a["n"] == 1)
                b, rt_b = await open_("b", "v2", held_b)
                driving_b: asyncio.Future[Any] | None = None
                try:
                    await b.cancel(REUSED)
                    clock.skew += 2 * HOUR
                    await rt_b.tick()
                    with self.assertRaises(KairoError, msg="the earlier run was not removed"):
                        await rt_b.get(REUSED)
                    driving_b = asyncio.ensure_future(b.run("w", "x", id=REUSED))
                    await until(entered_b.is_set)
                    call = (await self.only_call(b))["run_id"]
                finally:
                    await b.close()
                    if driving_b is not None:
                        await asyncio.gather(driving_b, return_exceptions=True)

                async def events() -> int:
                    tree = await rt_a.tree(call)
                    assert tree is not None
                    return len(tree[0][1])

                before = await events()
                clock.skew += 2 * 60_000  # b's leases expire
                await rt_a.tick()
                self.assertEqual(await events(), before, "the new run's call, which no replay of the new run reached, went on")
                self.assertEqual(held_in_a["n"], 1, "held ran again in a")
            finally:
                earlier.set()
                await asyncio.gather(driving_a, return_exceptions=True)
                await a.close()

        self.run_async(main)

    def test_a_drive_of_a_removed_run_makes_no_run(self) -> None:
        """A drive begun for a run of an id (its generation given) that goes
        on after that run's tree was removed makes no run of the id (ADR
        0097): what it would make is a new run, which the drive is not of.
        Its run's existence and generation are checked in the transaction
        that would make one. The id is then free for a new run as usual."""

        async def main() -> None:
            clock = Clock()
            k, rt, _ = await self.reuse("removed.db", clock)
            drives = {"n": 0}

            @k.workflow("w")
            async def w(ctx, x):
                drives["n"] += 1
                return "done " + x

            await k.start()
            try:
                self.assertEqual(await k.run("w", "x", id=REUSED), "done x")
                earlier_gen = (await rt.row(REUSED)).generation
                clock.skew += 2 * HOUR
                await rt.tick()
                with self.assertRaises(KairoError, msg="the earlier run was not removed"):
                    await rt.get(REUSED)
                # The earlier run's drive goes on now (as one begun with its
                # start, holding the drive lease's token).
                with self.assertRaises(StaleRunError):
                    await k._drive(REUSED, "w", "x", None, 1, earlier_gen)
                with self.assertRaises(KairoError, msg="the earlier run's drive made a run of the id"):
                    await rt.get(REUSED)
                self.assertEqual(drives["n"], 1, "the workflow ran again")
                # A new run of the id is made and goes on as usual.
                self.assertEqual(await k.run("w", "y", id=REUSED), "done y")
                new_gen = (await rt.row(REUSED)).generation
                self.assertTrue(new_gen and new_gen != earlier_gen, (earlier_gen, new_gen))
            finally:
                await k.close()

        self.run_async(main)


@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime not found")
class GenerationTest(GenerationCases, unittest.TestCase):
    """On SQLite: a file per database name."""

    async def open_store(self, name: str) -> Any:
        return SQLiteStore(os.path.join(self.dir, name))

    async def sql(self, name: str, statement: str, params: tuple[Any, ...] = ()) -> None:
        db = sqlite3.connect(os.path.join(self.dir, name))
        try:
            db.execute(statement.replace("{p}", "kairo_"), params)
            db.commit()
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
class GenerationPostgresTest(GenerationCases, unittest.TestCase):
    """On PostgreSQL: tables under a prefix of their own per database name and
    case, through one pool a case; dropped when the case ends."""

    pool: Any = None
    prefixes: set[str]

    def prefix(self, name: str) -> str:
        # At most 31 characters: the case and the name, hashed.
        h = hashlib.sha256(f"{self.id()}/{name}".encode()).hexdigest()[:12]
        return f"kg{os.getpid()}_{h}_"

    async def open_store(self, name: str) -> Any:
        p = self.prefix(name)
        self.prefixes.add(p)
        return PostgresStore(self.pool, prefix=p)

    async def sql(self, name: str, statement: str, params: tuple[Any, ...] = ()) -> None:
        async with self.pool.connection() as c:
            await c.execute(statement.replace("{p}", self.prefix(name)).replace("?", "%s"), params)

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
