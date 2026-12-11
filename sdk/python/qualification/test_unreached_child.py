"""The unreached-child contract of ADR 0062 (wait mode, issue #193), on the
operations of scripts/qualification/tla/UnreachedChild.tla, as
sdk/go/recovery_unreached_test.go applies them (see there for each
operation). Not part of the SDK's tests: run by
scripts/qualification/compare-sdk-recovery.sh (KAIRO_RECOVERY_SDKS=python),
or `python3 -m unittest discover -s qualification` in sdk/python.
Needs go and wasmtime: without them it fails, not skips."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from typing import Any

from kairo_sdk.backend import EmbeddedBackend
from kairo_sdk.client import finished
from kairo_sdk.store import SQLiteStore
from kairo_sdk.workflow import Kairo, WorkflowError

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
TRACES = os.path.join(REPO, "scripts", "qualification", "traces")
WINDOW = 0.3  # how long elapse waits for held to be called (its backoff is a millisecond)
GUARDS = ("root", "parent")


class World:
    def __init__(self, path: str, wasm: str) -> None:
        self.path, self.wasm = path, wasm
        self.k: Kairo | None = None
        self.backend: EmbeddedBackend | None = None
        self.answer = {"root": False, "parent": False}
        self.answered = {"root": False, "parent": False}
        self.held = 0  # held's calls in the second process
        self.entered = {g: threading.Event() for g in GUARDS}
        self.gates = {g: threading.Event() for g in GUARDS}

    async def open(self, proc: int, held_runs: threading.Event | None = None) -> tuple[Kairo, EmbeddedBackend]:
        b = await EmbeddedBackend.open(SQLiteStore(self.path), wasm=self.wasm, owner="unreached-child")
        k = Kairo(backend=b)

        @k.action("held", effect="unprotected", max_attempts=5, backoff="1ms")
        def held(x, ctx):
            if proc == 1:
                held_runs.set()  # type: ignore[union-attr]
                ctx.cancelled.wait(30)  # runs until the process closes
                raise RuntimeError("closed")
            self.held += 1
            return "ok"

        @k.action("guard", effect="unprotected")
        def guard(x, ctx):
            who = x.split("/")[0]
            if proc == 1:
                return True
            self.entered[who].set()
            while not self.gates[who].wait(0.005):
                if ctx.cancelled.is_set():
                    raise RuntimeError("closed")
            return self.answer[who]

        def step(who: str, nxt: str):
            async def fn(ctx, x):
                if not await ctx.call("guard", f"{who}/{proc}"):
                    raise RuntimeError(f"{who} went another way")  # never reaches nxt
                return await ctx.workflow(nxt, x)

            return fn

        k.workflow("root")(step("root", "parent"))
        k.workflow("parent")(step("parent", "child"))

        @k.workflow("child")
        async def child(ctx, x):
            return await ctx.call("held", x)

        return k, b

    async def begin(self) -> None:
        """The first process: root -> parent -> child -> held, stopped while held runs."""
        running = threading.Event()
        k1, _ = await self.open(1, running)
        await k1.start()
        await k1.submit("root", "x", id="unreached")
        await self.wait("held started in the first process", running.is_set)
        await k1.close()

    async def end(self) -> None:
        for g in GUARDS:
            self.gates[g].set()
        if self.k is not None:
            await self.k.close()

    async def wait(self, what: str, cond: Any) -> None:
        deadline = time.monotonic() + 10
        while True:
            r = cond()
            if asyncio.iscoroutine(r):
                r = await r
            if r:
                return
            if time.monotonic() > deadline:
                raise AssertionError(f"{what} never happened")
            await asyncio.sleep(0.002)

    async def root_done(self) -> bool:
        return finished(await self.backend.get("unreached"))  # type: ignore[union-attr]

    def waiting(self) -> str | None:
        return next((g for g in GUARDS if self.entered[g].is_set() and not self.answered[g]), None)

    def allowed(self) -> bool:
        return self.answered["root"] and self.answer["root"] and self.answered["parent"] and self.answer["parent"]

    def guards(self) -> str:
        return "; ".join(f"{g}'s guard says {self.answer[g]}, {'answered' if self.answered[g] else 'not answered'}" for g in GUARDS)

    async def apply(self, op: list[Any]) -> None:
        kind = op[0]
        if kind == "init":
            self.answer["root"], self.answer["parent"] = op[1], op[2]
        elif kind == "sweep":
            self.k, self.backend = await self.open(2)
            await self.k.start()
            await self.wait("root's guard asked", self.entered["root"].is_set)
        elif kind == "elapse":
            before, deadline = self.held, time.monotonic() + WINDOW
            while self.held == before and time.monotonic() < deadline:
                await asyncio.sleep(0.002)
        elif kind == "answer":
            g = op[1]
            if g != self.waiting():
                raise AssertionError(f"{g}'s guard is not waiting")
            self.answered[g] = True
            self.gates[g].set()
            if not self.answer[g]:
                await self.wait(f"{g}'s end ending root", self.root_done)
            elif g == "root":
                await self.wait("parent's guard asked", self.entered["parent"].is_set)
        elif kind in ("drive", "call"):
            pass  # the runtime's own: what the model says the implementation does
        else:
            raise AssertionError(f"unknown operation {op}")

    def contract(self) -> None:
        if self.held > 0 and not self.allowed():
            raise AssertionError(f"held was called {self.held} times before a replay from the root reached child ({self.guards()})")
        if self.held > 1:
            raise AssertionError(f"held was called {self.held} times")

    async def finish(self) -> None:
        while not await self.root_done():
            g = self.waiting()
            if g:
                await self.apply(["answer", g])
                try:
                    self.contract()
                except AssertionError as e:
                    raise AssertionError(f"answer {g} (to end): {e}") from None
                continue
            await self.wait("root's end", self.root_done)
        self.contract()
        # The workflow's outcome is its result (its run ends either way).
        out: Any = None
        err: BaseException | None = None
        try:
            out = await asyncio.wait_for(self.k.result("unreached"), 10)  # type: ignore[union-attr]
        except WorkflowError as e:
            err = e
        if self.allowed():
            if self.held != 1 or err is not None or out != "ok":
                raise AssertionError(f"a replay from the root reached child: held ran {self.held} times, root gave {out!r}, {err}; want once, 'ok'")
            return
        if err is None:
            raise AssertionError(f"root gave {out!r}, though its replay did not reach child; want its failure")

        async def walk(id: str) -> None:
            for c in await self.k.children(id):  # type: ignore[union-attr]
                if not finished(c):
                    raise AssertionError(f"{c['run_id']} is {c['status']} after root ended")
                await walk(c["run_id"])

        await walk("unreached")

    async def step(self, ops: list[list[Any]], op: list[Any]) -> None:
        ops.append(op)
        try:
            await self.apply(op)
            self.contract()
        except AssertionError as e:
            raise AssertionError(f"step {len(ops)} {json.dumps(op)} first broke the contract: {e}") from None


class Rng:
    """A small LCG, fixed by seed (the same sequences each run)."""

    def __init__(self, seed: int) -> None:
        self.s = (seed * 6364136223846793005 + 1442695040888963407) % 2**64

    def pick(self, n: int) -> int:
        self.s = (self.s * 6364136223846793005 + 1442695040888963407) % 2**64
        return (self.s >> 33) % n


class UnreachedChildTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        try:
            import wasmtime  # noqa: F401
        except ImportError:
            raise AssertionError("wasmtime is needed: pip install wasmtime") from None
        cls.dir = tempfile.mkdtemp(prefix="kairo-unreached-")
        cls.wasm = os.environ.get("KAIRO_WASM") or os.path.join(cls.dir, "kairo.wasm")
        if not os.environ.get("KAIRO_WASM"):
            env = dict(os.environ, GOOS="wasip1", GOARCH="wasm")
            subprocess.run(["go", "build", "-buildmode=c-shared", "-o", cls.wasm, "./cmd/kairo-wasm"], cwd=REPO, check=True, env=env)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    async def world(self, name: str) -> World:
        w = World(os.path.join(self.dir, f"{name}.db"), self.wasm)
        await w.begin()
        return w

    def test_traces(self) -> None:
        files = sorted(f for f in os.listdir(TRACES) if f.endswith("-child-tlc.json"))
        self.assertTrue(files, "no TLC traces")
        for file in files:
            with self.subTest(trace=file):
                with open(os.path.join(TRACES, file)) as f:
                    trace = json.load(f)

                async def main() -> None:
                    w = await self.world(file)
                    ops: list[list[Any]] = []
                    try:
                        for op in trace:
                            await w.step(ops, op)
                        await w.finish()
                    except AssertionError as e:
                        raise AssertionError(f"SDK python, trace {file} {json.dumps(trace)}: {e}") from None
                    finally:
                        await w.end()

                asyncio.run(main())

    def test_seeds(self) -> None:
        n = int(os.environ.get("KAIRO_UNREACHED_SEEDS", "8"))
        for seed in range(n):

            async def main() -> None:
                rng = Rng(seed)
                w = await self.world(f"seed-{seed}")
                ops: list[list[Any]] = []
                try:
                    await w.step(ops, ["init", rng.pick(2) == 0, rng.pick(2) == 0])
                    await w.step(ops, ["sweep"])
                    # Then, until root ends: the backoff passes, or the guard waiting answers.
                    while len(ops) < 8 and not await w.root_done():
                        g = w.waiting()
                        await w.step(ops, ["answer", g] if g and rng.pick(2) == 0 else ["elapse"])
                    await w.finish()
                except AssertionError as e:
                    raise AssertionError(f"SDK python, seed {seed}, operations {json.dumps(ops)}: {e}") from None
                finally:
                    await w.end()

            asyncio.run(main())


if __name__ == "__main__":
    unittest.main()
