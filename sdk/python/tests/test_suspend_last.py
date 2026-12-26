"""A call that suspends raises only once none of its workflow's other calls
goes on (issue #286): asyncio.gather raises as its first branch does, and
would end the drive while another branch could go on, with nothing to drive
it on. On the stores of test_driveon."""

from __future__ import annotations

import asyncio
import json
import threading
import unittest
from collections.abc import Awaitable, Callable
from typing import Any

from kairo_sdk.identity import RequestMismatchError, call_request
from kairo_sdk.workflow import PLAN_CALL, Cancelled, Kairo, StoppedError, Suspended, WorkflowError, _call_id

try:
    from . import test_driveon as on
except ImportError:  # discovered from tests/ as a top-level module
    import test_driveon as on


def counting(w: on.World, k: Kairo) -> None:
    @k.action("step", effect="real")
    def step(x, _ctx):
        w.runs[f"step {x}"] += 1


class SuspendLastCases(on.Cases):
    def goes_as_far(self, beside_a_wait: Callable[[Any, Callable[[], Awaitable[None]]], Awaitable[None]]) -> None:
        """beside_a_wait(ctx, steps) waits for "go" beside steps. With no
        signal, a drive runs all the steps, a child workflow's too, once."""

        async def body(w: on.World) -> None:
            def define(k: Kairo) -> None:
                counting(w, k)

                async def branches(ctx, of: str) -> None:
                    async def steps() -> None:
                        for i in range(3):
                            await asyncio.gather(ctx.call("step", f"{of}{i}"))

                    await beside_a_wait(ctx, steps)

                k.workflow("kid")(branches)

                @k.workflow("w")
                async def parent(ctx, _):
                    w.runs["w"] += 1
                    await asyncio.gather(ctx.workflow("kid", "kid"), branches(ctx, "w"))

            k, s = await w.process("p", define)
            await on.suspends(w.run(k, "w", "w1"))
            steps = {f"step {of}{i}": 1 for of in ("kid", "w") for i in range(3)}
            self.assertEqual(dict(w.runs), {**steps, "w": 1})
            self.assertEqual((s.parents, await w.leases()), (0, []))
            (kid,) = [c for c in await k.children("w1") if c.get("workflow")]
            await k.signal(kid["run_id"], "go")
            await k.signal("w1", "go")
            await w.goes_on("w1")
            self.assertEqual({n: c for n, c in w.runs.items() if n != "w"}, steps)

        self.world(body)

    def test_gather(self) -> None:
        async def branches(ctx, steps) -> None:
            await asyncio.gather(ctx.wait_for("go"), steps())

        self.goes_as_far(branches)

    def test_gather_of_two_waits(self) -> None:
        """Two that are to suspend do not wait for each other."""

        async def body(w: on.World) -> None:
            def define(k: Kairo) -> None:
                @k.workflow("w")
                async def both(ctx, _):
                    await asyncio.gather(ctx.wait_for("a"), ctx.wait_for("b"))

            k, _ = await w.process("p", define)
            await on.suspends(w.run(k, "w", "w1"))
            await k.signal("w1", "a")
            await k.signal("w1", "b")
            await w.goes_on("w1")

        self.world(body)

    def test_task_group(self) -> None:
        async def branches(ctx, steps) -> None:
            try:
                async with asyncio.TaskGroup() as g:
                    g.create_task(ctx.wait_for("go"))
                    g.create_task(steps())
            except* Suspended as e:
                suspended = e.exceptions[0]
            else:
                return
            raise suspended

        self.goes_as_far(branches)

    def deferring(self, body: Callable[[on.World, Kairo, asyncio.Future[Any], threading.Event, asyncio.Event], Awaitable[None]],
                  beside: Callable[[Any, asyncio.Event], Awaitable[None]] | None = None) -> None:
        """body(w, k, res, let_go, now), run res of w1 having a wait that is to
        suspend, and a step that runs until let_go. beside(ctx, now), if any,
        is a third branch, which waits for now."""

        async def run(w: on.World) -> None:
            let_go, running, step = w.step_until()
            now = asyncio.Event()
            waiting: list[asyncio.Future[Any]] = []

            def define(k: Kairo) -> None:
                step(k)
                k.action("other", effect="real")(lambda x, _ctx: x)

                @k.workflow("w")
                async def branches(ctx, _):
                    async def work() -> None:
                        await read.held.wait()
                        await ctx.call("step")

                    waiting[:] = [asyncio.ensure_future(ctx.wait_for("go"))]
                    await asyncio.gather(waiting[0], work(), *([beside(ctx, now)] if beside is not None else []))

            k, s = await w.process("p", define)
            read = s.hold(on.call_of("go", "get", False))
            res = w.run(k, "w", "w1")
            await on.reaches("the step", running)
            read.go.set()
            for _ in range(50):  # turns, for the wait to come to suspend
                await asyncio.sleep(0)
            self.assertFalse(res.done(), "suspended while the step runs")
            await body(w, k, res, let_go, now)
            await asyncio.wait_for(asyncio.wait(waiting), 10)  # nor does the wait stay

        self.world(run)

    def test_goes_on_as_the_step_ends(self) -> None:
        async def body(w, k, res, let_go, _now) -> None:
            let_go.set()
            await on.suspends(res)
            await k.signal("w1", "go")
            await w.goes_on("w1")
            self.assertEqual(w.runs["step"], 1)

        self.deferring(body)

    def ends(self, error: type[Exception] | tuple[type[Exception], ...], end: Callable[[Kairo, asyncio.Event], Awaitable[None]],
             beside: Callable[[Any, asyncio.Event], Awaitable[None]] | None = None) -> None:
        """end(k, now) ends the run with error, though the step runs on."""

        async def body(w, k, res, let_go, now) -> None:
            await asyncio.wait_for(end(k, now), 10)
            with self.assertRaises(error):
                await asyncio.wait_for(res, 10)

        self.deferring(body, beside)

    def test_close_ends_it(self) -> None:
        self.ends(StoppedError, lambda k, _: k.close())

    def test_cancellation_ends_it(self) -> None:
        async def end(k: Kairo, _now) -> None:
            await k.cancel("w1")
            self.assertEqual((await k.backend.get("w1"))["status"], "cancelled")

        # StoppedError: cancel returned before the drive saw it (a store that
        # answers at once), as without a wait.
        self.ends((Cancelled, StoppedError), end)

    def test_an_error_ends_it(self) -> None:
        async def fails(_ctx, now: asyncio.Event) -> None:
            await now.wait()
            raise ValueError("no")

        async def end(_k, now: asyncio.Event) -> None:
            now.set()

        self.ends(WorkflowError, end, fails)

    def test_a_refused_call_ends_it(self) -> None:
        """Even one the function caught: the drive is over (ADR 0099)."""

        async def refused(ctx, now: asyncio.Event) -> None:
            await now.wait()
            try:
                await ctx.call("other", 1)
            except RequestMismatchError:
                await asyncio.Event().wait()

        async def end(k: Kairo, now: asyncio.Event) -> None:
            gen = (await k.backend.runtime.row("w1")).generation
            plan = PLAN_CALL + "other"
            await k.backend.run(plan, {"in": 2}, run_id=_call_id("w1", plan, 1, 0), parent="w1", parent_gen=gen, request=call_request(plan, json.dumps(2)))
            now.set()

        self.ends(Suspended, end, refused)

    def test_a_branch_that_awaits_something_else(self) -> None:
        """The limit: a branch that awaits something of its own between two
        calls does not hold the suspension, and is cut there. The drive ends,
        no tick replays the workflow, and the signal drives it on."""

        async def body(w: on.World) -> None:
            own = asyncio.Event()

            def define(k: Kairo) -> None:
                counting(w, k)

                @k.workflow("w")
                async def branches(ctx, _):
                    w.runs["w"] += 1

                    async def steps() -> None:
                        await ctx.call("step", 0)
                        await own.wait()
                        await ctx.call("step", 1)

                    await asyncio.gather(ctx.wait_for("go"), steps())

            k, _ = await w.process("p", define)
            await on.suspends(w.run(k, "w", "w1"))
            own.set()
            for _ in range(3):
                w.skew += 2 * on.LEASE
                await k.tick()
            self.assertEqual((dict(w.runs), await w.leases()), ({"w": 1, "step 0": 1}, []))
            await k.signal("w1", "go")
            await w.goes_on("w1")
            self.assertEqual(dict(w.runs), {"w": 2, "step 0": 1, "step 1": 1})

        self.world(body)


@unittest.skipUnless(on.HAS_GO and on.HAS_WASMTIME, "go or wasmtime missing")
class SuspendLastMemoryTest(on.OnMemory, SuspendLastCases, unittest.TestCase):
    pass


@unittest.skipUnless(on.HAS_GO and on.HAS_WASMTIME, "go or wasmtime missing")
class SuspendLastSQLiteTest(on.OnSQLite, SuspendLastCases, unittest.TestCase):
    pass


@unittest.skipUnless(on.HAS_GO and on.HAS_WASMTIME and on.HAS_PSYCOPG and on.DSN, "go, wasmtime, psycopg_pool or KAIRO_SDK_PG_DSN missing")
class SuspendLastPostgresTest(on.OnPostgres, SuspendLastCases, unittest.TestCase):
    pass


if __name__ == "__main__":
    unittest.main()
