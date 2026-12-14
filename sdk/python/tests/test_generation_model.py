"""The SDK generation model (scripts/qualification/tla/SdkGeneration.tla) on
the Python runtime, in suspend mode, with an unprotected action: the same
world and operations as sdk/go/generation_model_test.go, replaying the same
TLC traces (sdk/testdata/models/generation/) and fixed seeds.

    cancel           the application cancels w (run 1)
    remove           kept long enough, run 1's finished tree is removed
    submit B         B runs w again (run 2) under a version A has not; its
                     handler runs the call's attempt
    stop B           B closes, its handler with it
    late-outcome A   A's handler of run 1 returns, late
    sweep A          the leases B left expire; A's sweep runs
    resume-drive A   A's drive of run 1 goes on: a drive of w of run 1's
                     generation, holding its drive lease's token
    complete B       B's handler returns

After each of A's operations (what A holds of run 1), the model's
invariants hold, as observed in the store: no row of another run of the id
(its generation, status, events, leases and timers) changes or goes
(LateWorkChangesNoOtherRun, AdvanceOnlyReached: A cannot replay run 2), and
no run is made (NoRunMadeByAnEarlierDrive).

Run with KAIRO_QUALIFICATION=1 (as Go's qualification tag); KAIRO_MODEL_SEEDS
sets the number of seeds (30). SQLite; PostgreSQL too with KAIRO_SDK_PG_DSN.
Needs go and wasmtime."""

from __future__ import annotations

import asyncio
import glob
import hashlib
import json
import os
import random
import shutil
import sys
import tempfile
import threading
import time
import unittest
from typing import Any

from kairo_sdk.backend import EmbeddedBackend
from kairo_sdk.embedded import Embedded
from kairo_sdk.store import LeaseRow, PostgresStore, SQLiteStore, TimerRow
from kairo_sdk.worker import Flag
from kairo_sdk.workflow import Kairo

try:
    from .test_workflow import HAS_GO, HAS_WASMTIME, REPO, build_wasm
except ImportError:  # discovered from tests/ as a top-level module
    from test_workflow import HAS_GO, HAS_WASMTIME, REPO, build_wasm

QUALIFICATION = os.environ.get("KAIRO_QUALIFICATION") == "1"
TRACES = os.path.join(REPO, "sdk", "testdata", "models", "generation")
MINUTE = 60_000
ID = "w"
ENV = [["cancel"], ["remove"], ["submit", "B"], ["stop", "B"], ["late-outcome", "A"], ["sweep", "A"], ["resume-drive", "A"], ["complete", "B"]]


class Clock:
    """The processes' clock: the machine's, moved on by the test."""

    def __init__(self) -> None:
        self.skew = 0

    def __call__(self) -> int:
        return int(time.time() * 1000) + self.skew


class Unwatched:
    """A store without what tells owners' liveness (ADR 0086) or settled runs:
    as Go's MemStore, a lease expires only with time (the model's sweep finds
    B's lease expired as B stopped), and a sweep does not take it up earlier."""

    def __init__(self, store: Any) -> None:
        self._store = store

    def __getattr__(self, name: str) -> Any:
        if name in ("liveness", "listen"):
            raise AttributeError(name)
        return getattr(self._store, name)


class Handler:
    """A process's handler of the action: A's (of run 1) runs until its gate
    opens, whatever happens to its run; B's until its gate opens or B stops.
    inside: its attempts running now."""

    def __init__(self, stops: bool) -> None:
        self.stops = stops
        self.gate = Flag()
        self.inside = 0
        self.calls = 0
        self._lock = threading.Lock()

    def __call__(self, x: Any, ctx: Any) -> Any:
        with self._lock:
            self.inside += 1
            self.calls += 1
        try:
            if not self.stops:
                self.gate.wait(60)
                return "from a"
            wake = threading.Event()
            self.gate.on_set(wake.set)
            ctx.cancelled.on_set(wake.set)
            wake.wait(60)
            if self.gate.is_set():
                return "from b"
            raise RuntimeError("stopped")
        finally:
            with self._lock:
                self.inside -= 1


# A run as kept: its generation, status and events, and its leases and
# timers (by act and by timer).
Row = tuple[str, str, int, dict[int, LeaseRow], dict[int, TimerRow]]


class World:
    """Two processes on one store, in suspend mode: A (w of version v1) and B
    (w of version v2); and the model's state, for what is enabled."""

    def __init__(self, case: ModelCases, name: str) -> None:
        self.case, self.name = case, name
        self.clock = Clock()
        self.ha, self.hb = Handler(False), Handler(True)
        self.drive_a: asyncio.Future[Any] | None = None
        self.drive_b: asyncio.Future[Any] | None = None
        self.gen1 = ""
        self.run1: set[str] = set()
        # the model's state
        self.w_gen, self.w_status = "", ""
        self.handler_a = self.up_b = self.handler_b = self.c_out = False
        self.drive_waits = False  # A's drive of run 1 waits
        self.lease_b = False  # the call's step lease is B's
        self.submitted_b = False  # B has run the id again (once: two runs of the id)

    async def open(self) -> None:
        self.a, self.rt_a = await self._process("a", "v1", self.ha)
        self.b, self.rt_b = await self._process("b", "v2", self.hb)
        # The application's cancel comes from a process of its own, with w of
        # a version neither A nor B has: it drives no run of w. (Go cancels
        # through B, which works on after B closed; a Python process closed
        # its store.)
        self.hc = Handler(True)
        self.app, _ = await self._process("app", "v0", self.hc)
        # What reads the store, and removes finished trees as a third
        # process's sweep would.
        self.store = await self.case.open_store(self.name)
        await self.store.init()

    async def _process(self, owner: str, version: str, handler: Handler) -> tuple[Kairo, Embedded]:
        store = Unwatched(await self.case.open_store(self.name))
        b = await EmbeddedBackend.open(store, wasm=self.case.wasm, owner=owner, now=self.clock, lease_ms=MINUTE, keep_finished=MINUTE)
        k = Kairo(backend=b, mode="suspend")
        k.action("act", effect="unprotected")(handler)

        @k.workflow("w", version=version)
        async def w(ctx, x):
            return await ctx.call("act", x)

        await k.start()
        return k, b.runtime

    async def settle(self, k: Kairo, handler: Handler) -> None:
        """Waits until what k's process does is done, but for the attempts its
        handler is running (as synctest.Wait, which Python has not)."""
        rt = k._rt
        assert rt is not None
        quiet = 0
        for _ in range(4000):
            busy = [f for f in rt._busy if not f.done()]
            redrives = [f for f in k._redrives if not f.done()]
            quiet = quiet + 1 if len(busy) <= handler.inside and not redrives else 0
            if quiet >= 3:
                return
            await asyncio.sleep(0.002)
        raise AssertionError(f"{self.name}: the process did not settle")

    async def until(self, cond: Any, what: str) -> None:
        for _ in range(4000):
            if cond():
                return
            await asyncio.sleep(0.002)
        raise AssertionError(f"{self.name}: {what}")

    async def begin(self) -> None:
        """A runs w (run 1): its handler runs the call's attempt, and its drive
        waits at the call."""
        self.drive_a = asyncio.ensure_future(self.a.run("w", "x", id=ID))
        await self.until(lambda: self.ha.inside == 1, "A's handler did not start")
        await self.settle(self.a, self.ha)
        row = await self.rt_a.row(ID)
        self.case.assertTrue(row.generation, row)
        self.gen1 = row.generation
        self.run1 = {r[0] for r in (await self.snapshot()).values()}
        self.w_gen, self.w_status = "1", "running"
        self.handler_a = self.up_b = self.c_out = self.drive_waits = True

    async def end(self) -> None:
        self.ha.gate.set()
        self.hb.gate.set()
        for k, up in ((self.a, True), (self.b, self.up_b), (self.app, True)):
            if up:
                await k.close()
        await asyncio.gather(*(f for f in (self.drive_a, self.drive_b) if f is not None), return_exceptions=True)
        await self.store.close()

    async def snapshot(self) -> dict[str, Row]:
        tree = await self.store.tree(ID) or []
        leases = await self.store.expired_leases(2**62, 1000)
        timers = await self.store.due_timers(2**62, 1000)
        return {t.run.id: (t.run.generation, t.run.status, len(t.events), {x.act: x for x in leases if x.run == t.run.id},
                           {x.timer: x for x in timers if x.run == t.run.id}) for t in tree}

    def generations_apart(self, op: str, before: dict[str, Row], after: dict[str, Row]) -> None:
        """An operation of A (what it holds of run 1) changed no run but run
        1's, removed none, and made none."""
        for id, b in before.items():
            if id not in after and b[0] not in self.run1:
                raise AssertionError(f"LateWorkChangesNoOtherRun/AdvanceOnlyReached: {op} removed run {id} (generation {b[0]})")
        for id, a in after.items():
            if id not in before:
                raise AssertionError(f"NoRunMadeByAnEarlierDrive: {op} made run {id} (generation {a[0]})")
            b = before[id]
            if b[0] in self.run1:
                continue  # of run 1's tree
            if a != b:
                raise AssertionError(f"LateWorkChangesNoOtherRun/AdvanceOnlyReached: {op} changed run {id}: {a}, was {b}")

    async def step(self, op: list[str]) -> bool:
        """Applies op if the model enables it: whether it did."""
        name = "".join(op)
        before = await self.snapshot()
        by_a = False
        if name == "cancel":
            if self.w_gen != "1" or self.w_status != "running":
                return False
            await self.app.cancel(ID)
            await self.settle(self.app, self.hc)
            self.w_status, self.c_out = "cancelled", False
        elif name == "remove":
            if not self.w_gen or self.w_status == "running":
                return False
            # The store's removal of finished trees (ADR 0054), as a sweep of
            # a third process would do it: no sweep of A or B with it.
            self.clock.skew += 2 * MINUTE
            await self.store.remove_finished(self.clock() - MINUTE, 100)
            self.case.assertIsNone(await self.store.get(ID), "run 1 was not removed")
            self.w_gen, self.w_status, self.c_out, self.lease_b = "", "", False, False
        elif name == "submitB":
            if self.w_gen or not self.up_b or self.handler_b or self.submitted_b:
                return False
            self.drive_b = asyncio.ensure_future(self.b.run("w", "x", id=ID))
            await self.until(lambda: self.hb.inside == 1, "B's handler did not start")
            await self.settle(self.b, self.hb)
            self.w_gen, self.w_status, self.handler_b, self.c_out, self.lease_b, self.submitted_b = "2", "running", True, True, True, True
        elif name == "stopB":
            if not self.up_b:
                return False
            await self.b.close()  # its handler returns as B closes: its outcome is not applied
            if self.drive_b is not None:
                await asyncio.gather(self.drive_b, return_exceptions=True)
            self.up_b, self.handler_b = False, False
        elif name == "late-outcomeA":
            if not self.handler_a:
                return False
            by_a = True
            self.ha.gate.set()
            await self.until(lambda: self.ha.inside == 0, "A's handler did not return")
            # A's drive of run 1 ends with it: run 1's outcome, or as stale,
            # or waiting for a call not its.
            assert self.drive_a is not None
            await asyncio.wait({self.drive_a}, timeout=30)
            self.case.assertTrue(self.drive_a.done(), "A's drive of run 1 did not end")
            await self.settle(self.a, self.ha)
            self.handler_a = False
            if self.c_out and self.w_gen == "1":
                # Of run 1's call: A's drive of run 1 goes on, and run 1 completes.
                self.c_out, self.w_status, self.drive_waits = False, "done", False
        elif name == "sweepA":
            if not self.lease_b or self.up_b or not self.c_out:
                return False
            by_a = True
            self.clock.skew += 2 * MINUTE
            await self.rt_a.tick()
            await self.settle(self.a, self.ha)
        elif name == "resume-driveA":
            if not self.drive_waits or self.handler_a:
                return False
            by_a = True
            # A drive of run 1 is of run 1 only: it ends with run 1's outcome,
            # or as stale, or finding nothing to do. What it changes, the
            # invariants check; what it returns is run 1's.
            try:
                await self.a._drive(ID, "w", "x", None, 1, self.gen1)
            except Exception:
                pass
            await self.settle(self.a, self.ha)
            self.drive_waits = False
        elif name == "completeB":
            if not self.handler_b or not self.up_b or self.w_gen != "2" or not self.c_out:
                return False
            self.hb.gate.set()
            await self.until(lambda: self.hb.inside == 0, "B's handler did not return")
            assert self.drive_b is not None
            self.case.assertEqual(await asyncio.wait_for(self.drive_b, 30), "from b")
            await self.settle(self.b, self.hb)
            self.handler_b, self.c_out, self.lease_b, self.w_status = False, False, False, "done"
        else:
            raise AssertionError(f"unknown operation {op}")
        if by_a:
            self.generations_apart(name, before, await self.snapshot())
        return True

    async def run2_completed(self) -> None:
        if self.w_gen == "2" and self.w_status == "done":
            row = await self.store.get(ID)
            self.case.assertTrue(row is not None and row.status == "completed" and row.generation != self.gen1, f"run 2 did not complete: {row}")


class ModelCases:
    """The traces and seeds, on a store of the class's kind: open_store gives
    a store on the database name (each call a new store on the same data, as
    a new process opens it), and drop removes that database."""

    dir: str
    wasm: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-sdk-py-generation-model-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    async def open_store(self, name: str) -> Any:
        raise NotImplementedError

    async def drop(self, name: str) -> None:
        raise NotImplementedError

    def run_async(self, main: Any) -> None:
        raise NotImplementedError

    async def world(self, name: str, body: Any) -> None:
        w = World(self, name)  # type: ignore[arg-type]
        await w.open()
        try:
            await w.begin()
            await body(w)
        finally:
            await w.end()
            await self.drop(name)

    def trace(self, file: str) -> None:
        # Each of the four traces of scripts/qualification/tlc-sdk-generation.sh
        # is required: #204, the two defects found in its review, and run 2
        # completing.
        path = os.path.join(TRACES, file)
        if not os.path.exists(path):
            self.fail(f"the TLC trace {path} is required")  # type: ignore[attr-defined]
        with open(path) as f:
            ops = json.load(f)
        if not ops:
            self.fail(f"the TLC trace {path}: no operations")  # type: ignore[attr-defined]

        async def body(w: World) -> None:
            for i, op in enumerate(ops):
                try:
                    ok = await w.step(op)
                except AssertionError as e:
                    raise AssertionError(f"{file}, step {i + 1} {op}: {e}") from None
                if not ok:
                    raise AssertionError(f"{file}, step {i + 1} {op}: not enabled")
            await w.run2_completed()

        self.run_async(lambda: self.world(file.removesuffix(".json"), body))

    def test_old204(self) -> None:
        self.trace("sdk-generation-old204.json")

    def test_oldreach(self) -> None:
        self.trace("sdk-generation-oldreach.json")

    def test_oldmake(self) -> None:
        self.trace("sdk-generation-oldmake.json")

    def test_completes(self) -> None:
        self.trace("sdk-generation-completes.json")
        # (run2_completed above: completes ends with run 2 done.)

    def test_seeds(self) -> None:
        n = int(os.environ.get("KAIRO_MODEL_SEEDS") or 30)
        steps = 0

        async def main() -> None:
            nonlocal steps
            for seed in range(n):
                rng = random.Random(seed * 0x10000 + 0x204)
                done: list[str] = []

                async def body(w: World) -> None:
                    nonlocal steps
                    for _ in range(40):
                        if len(done) >= 8:
                            break
                        op = ENV[rng.randrange(len(ENV))]
                        # Operations the model does not enable are skipped,
                        # as a generator over enabled steps would.
                        try:
                            ok = await w.step(op)
                        except AssertionError as e:
                            raise AssertionError(f"seed {seed} after {', '.join(done)}: {op}: {e}") from None
                        if ok:
                            done.append("".join(op))
                            steps += 1
                    await w.run2_completed()

                await self.world(f"seed-{seed}", body)

        self.run_async(main)
        print(f"\n{type(self).__name__}: {n} seeds, {steps} steps", file=sys.stderr)


@unittest.skipUnless(QUALIFICATION, "KAIRO_QUALIFICATION=1 runs the model's qualification")
@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime not found")
class GenerationModelTest(ModelCases, unittest.TestCase):
    """On SQLite: a file per world."""

    async def open_store(self, name: str) -> Any:
        return SQLiteStore(os.path.join(self.dir, name + ".db"))

    async def drop(self, name: str) -> None:
        for f in glob.glob(os.path.join(self.dir, name + ".db*")):
            os.remove(f)

    def run_async(self, main: Any) -> None:
        asyncio.run(main())


DSN = os.environ.get("KAIRO_SDK_PG_DSN", "")

try:
    import psycopg_pool  # noqa: F401

    HAS_PSYCOPG = True
except ImportError:
    HAS_PSYCOPG = False


@unittest.skipUnless(QUALIFICATION, "KAIRO_QUALIFICATION=1 runs the model's qualification")
@unittest.skipUnless(HAS_GO and HAS_WASMTIME and HAS_PSYCOPG and DSN, "go, wasmtime, psycopg_pool or KAIRO_SDK_PG_DSN missing")
class GenerationModelPostgresTest(ModelCases, unittest.TestCase):
    """On PostgreSQL: tables under a prefix of their own per world, through
    one pool a case; dropped as the world ends."""

    pool: Any = None

    def prefix(self, name: str) -> str:
        # At most 31 characters: the case and the name, hashed.
        h = hashlib.sha256(f"{self.id()}/{name}".encode()).hexdigest()[:12]
        return f"km{os.getpid()}_{h}_"

    async def open_store(self, name: str) -> Any:
        return PostgresStore(self.pool, prefix=self.prefix(name))

    async def drop(self, name: str) -> None:
        p = self.prefix(name)
        async with self.pool.connection() as c:
            for t in ("run", "event", "timer", "lease", "rate", "counter"):
                await c.execute(f"DROP TABLE IF EXISTS {p}{t}")

    def run_async(self, main: Any) -> None:
        from psycopg_pool import AsyncConnectionPool

        async def run() -> None:
            self.pool = AsyncConnectionPool(DSN, min_size=1, max_size=8, open=False)
            await self.pool.open()
            try:
                await main()
            finally:
                await self.pool.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
