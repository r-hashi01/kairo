"""ADR 0105: on kairod, a workflow that started more than kairod's retention
ago is not resumed, and a call of it whose record is gone is not made again,
whether its drive was taken within the retention or not. The workflow stops,
running, and run.stuck tells why; nothing acts twice. kairod's clock is the
test's (internal/testkairod): nothing waits for real time to pass."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import subprocess
import tempfile
import unittest
import urllib.error
import urllib.parse
import urllib.request
import warnings

from kairo_sdk import RUN_STUCK, Kairo, ResultLostError, ResumeExpiredError, StoppedError, Suspended

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
TTL = 3600_000  # testkairod's default


class Kairod:
    """A testkairod of its own; it stops when its standard input ends."""

    def __init__(self, bin: str, dir: str) -> None:
        self._p = subprocess.Popen([bin, "-dir", dir], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        assert self._p.stdout is not None
        at = json.loads(self._p.stdout.readline())
        self.url, self.sock = at["url"], at["sock"]

    def _ask(self, method: str, path: str) -> bytes:
        with urllib.request.urlopen(urllib.request.Request(self.url + path, method=method), timeout=60) as r:
            return r.read()

    async def ask(self, method: str, path: str) -> bytes:
        return await asyncio.to_thread(self._ask, method, path)

    async def get(self, run: str) -> dict | None:
        """Run run, or None: kairod has none."""
        try:
            return json.loads(await self.ask("GET", "/v1/runs/" + urllib.parse.quote(run, safe="")))
        except urllib.error.HTTPError as e:
            with e:
                if e.code != 404:
                    raise
            return None

    def close(self) -> None:
        assert self._p.stdin is not None and self._p.stdout is not None
        self._p.stdin.close()
        self._p.wait()
        self._p.stdout.close()


def why_of(e: BaseException | None) -> ResumeExpiredError | None:
    while e is not None and not isinstance(e, ResumeExpiredError):
        e = e.__cause__
    return e


@unittest.skipUnless(shutil.which("go"), "go not found")
class ResumeExpiredTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kx")  # short: a unix socket's path is
        cls.bin = os.path.join(cls.dir, "testkairod")
        subprocess.run(["go", "build", "-o", cls.bin, "./internal/testkairod"], cwd=REPO, check=True)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    async def _process(self, d: Kairod, mode: str) -> Kairo:
        def observer(o) -> None:
            if o.kind == RUN_STUCK:
                self.stuck.append((o.run_id, o.error))

        logger = logging.getLogger("test_resume_expired")
        logger.propagate = False
        logger.handlers = [logging.NullHandler()]
        k = Kairo(d.url, worker=d.sock, mode=mode, observe=observer, logger=logger)

        @k.action("write")
        def write(input, ctx):
            self.ran["write"] += 1
            return input

        @k.workflow("child")
        async def child(ctx, input):
            self.ran["child"] += 1
            return await ctx.call("write", input)

        @k.workflow("unfinished")
        async def unfinished(ctx, input):
            return await ctx.wait_for("child-go")

        @k.workflow("parent")
        async def parent(ctx, input):
            try:
                if input["calls"] == "child":
                    await ctx.workflow("child", "x")
                elif input["calls"] == "action":
                    await ctx.call("write", "x")
                else:
                    await ctx.workflow("unfinished")
                await ctx.wait_for("go")
            except Exception as e:
                # (A wait is not caught.)
                if not input["catches"] or isinstance(e, Suspended):
                    raise
            return "done"

        @k.workflow("echo")
        async def echo(ctx, input):
            return input

        await k.start()
        return k

    async def _case(self, mode: str, crosses: bool, calls: str, catches: bool) -> None:
        self.ran = {"write": 0, "child": 0}
        self.stuck: list[tuple[str, str]] = []
        d = Kairod(self.bin, tempfile.mkdtemp(dir=self.dir))
        k = await self._process(d, "suspend")
        try:
            input = {"calls": calls, "catches": catches}
            # The first drive goes to a wait, within the retention.
            with self.assertRaises(Suspended):
                await k.run("parent", input, id="p")
            call = next(b["run_id"] for b in json.loads(await d.ask("GET", "/test/posted")) if b.get("parent") == "p")
            want = dict(self.ran)
            gone = calls != "unfinished child"
            self.assertEqual(want["write"], 1 if gone else 0)
            await k.run("echo", "x", id="fill")  # moves the finished runs out of the recent ones
            await k.close()
            k = await self._process(d, mode)
            self.stuck.clear()

            async def expire() -> None:
                await d.ask("POST", f"/test/advance?ms={TTL + 1000}")

            async def resume() -> BaseException:
                try:
                    out = await k.run("parent", input, id="p")
                except Exception as e:
                    return e
                raise AssertionError(f"p finished: {out}")

            if not crosses:
                await expire()
                again = await resume()
            else:
                # The replay's submission of the call, held before it
                # reaches kairod: the drive is taken within the retention.
                await d.ask("POST", "/test/hold?run=" + urllib.parse.quote(call, safe=""))
                done = asyncio.ensure_future(resume())
                held = asyncio.ensure_future(d.ask("GET", "/test/held"))
                await asyncio.wait({done, held}, return_when=asyncio.FIRST_COMPLETED)
                self.assertTrue(held.done(), "not held")
                await expire()
                await d.ask("POST", "/test/release")
                again = await done

            self.assertEqual(self.ran, want, "made again")
            self.assertEqual((await d.get("p"))["status"], "running", f"p was not left running: {again!r}")
            if gone:
                self.assertIsNone(await d.get(call), "the call was made again")
            self.assertIsInstance(again, Suspended if mode == "suspend" else StoppedError)
            why = why_of(again)
            self.assertIsNotNone(why, f"no ResumeExpiredError in {again!r}")
            # Caught as before (ADR 0105, decision 5), naming no call.
            self.assertIsInstance(why, ResultLostError)
            self.assertEqual(why.run_id, "")
            if mode == "suspend":
                self.assertIsInstance(again, ResumeExpiredError)
            # The workflow refused: p, or its child, whose own drive is.
            self.assertEqual(why.workflow, call if crosses and not gone else "p")
            # With kairod's reason: which of its cases it is (ADR 0106).
            self.assertIn("it started more than IdempotencyTTL ago", str(why))
            self.assertIn(("p", str(why)), self.stuck)
            # Not failed: an operator can cancel it.
            await k.cancel("p")
            self.assertEqual((await d.get("p"))["status"], "cancelled")
        finally:
            await d.ask("POST", "/test/release")
            await k.close()
            d.close()

    def test_a_workflow_past_its_retention_is_not_resumed(self) -> None:
        for mode in ("suspend", "wait"):
            for crosses in (False, True):
                for calls in ("child", "action", "unfinished child"):
                    for catches in (False, True):
                        with self.subTest(mode=mode, crosses=crosses, calls=calls, catches=catches):
                            asyncio.run(asyncio.wait_for(self._case(mode, crosses, calls, catches), 60))

    def test_the_retention_is_kairods(self) -> None:
        """The SDK's idempotency_ttl refuses nothing, and says so."""

        async def main() -> None:
            d = Kairod(self.bin, tempfile.mkdtemp(dir=self.dir))
            with warnings.catch_warnings(record=True) as told:
                warnings.simplefilter("always")
                k = Kairo(d.url, worker=d.sock, mode="suspend", idempotency_ttl=0.0)
            self.assertEqual([w.category for w in told], [DeprecationWarning])

            @k.workflow("waits")
            async def waits(ctx, input):
                return await ctx.wait_for("go")

            try:
                await k.start()
                with self.assertRaises(Suspended):
                    await k.run("waits", None, id="p")
                await k.signal("p", "go", "now")
                self.assertEqual(await k.run("waits", None, id="p"), "now")
            finally:
                await k.close()
                d.close()

        asyncio.run(asyncio.wait_for(main(), 60))


if __name__ == "__main__":
    unittest.main()
