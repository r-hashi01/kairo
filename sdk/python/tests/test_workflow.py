"""Workflows written as code (ADR 0049), one suite against each backend:
kairod (built from this repository) and the runtime embedded here with
SQLite (ADR 0051; its WASM core built from this repository, and wasmtime).
Needs go. Also the serverless mode (suspend)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from kairo_sdk.backend import EmbeddedBackend, HttpBackend, KairodOutdatedError
from kairo_sdk.identity import RequestMismatchError, RequestUnverifiableError
from kairo_sdk.observe import STEP_FINISHED, STEP_UNKNOWN
from kairo_sdk.store import ParentUnavailableError, SQLiteStore, StaleRunError
from kairo_sdk.client import KairoError
from kairo_sdk.metrics import Metric, MetricEmitter
from kairo_sdk.workflow import CallError, Cancelled, Kairo, ResultLostError, RunSettledError, StoppedError, Suspended, UnknownOutcomeError

try:
    import wasmtime  # noqa: F401

    HAS_WASMTIME = True
except ImportError:
    HAS_WASMTIME = False

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
HAS_GO = shutil.which("go") is not None


def build_wasm(dir: str) -> str:
    """kairo.wasm: the one scripts/check.sh built (KAIRO_WASM), or built here."""
    if os.environ.get("KAIRO_WASM"):
        return os.environ["KAIRO_WASM"]
    wasm = os.path.join(dir, "kairo.wasm")
    env = dict(os.environ, GOOS="wasip1", GOARCH="wasm")
    subprocess.run(["go", "build", "-buildmode=c-shared", "-o", wasm, "./cmd/kairo-wasm"], cwd=REPO, check=True, env=env)
    return wasm


def checking(backend: HttpBackend) -> HttpBackend:
    """backend, connecting to a kairod that checks a resubmission's request
    (ADR 0103) without asking one."""
    backend.client.features = lambda: {"resubmission_check": 1}  # type: ignore[method-assign]
    return backend


class FakeKairod:
    """An HTTP server on a free local port answering with handle(method,
    path, body) -> (status, body); each request's method, path and body
    (JSON, or None) is in seen."""

    def __init__(self, handle) -> None:
        self.seen: list[tuple[str, str, object]] = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def _serve(self) -> None:
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n) if n else b""
                try:
                    body = json.loads(raw) if raw else None
                except ValueError:
                    body = None
                fake.seen.append((self.command, self.path, body))
                status, out = handle(self.command, self.path, raw)
                self.send_response(status)
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

            do_GET = do_POST = _serve

            def log_message(self, *args: object) -> None:
                pass

        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.srv.server_address[1]}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()


class KairodConnectTest(unittest.TestCase):
    def test_a_kairod_that_does_not_check_is_not_connected_to(self) -> None:
        """ADR 0103, decision 4: a kairod that does not check a
        resubmission's request is found when connecting, before anything is
        sent to it."""
        for what, answer in (("has no features", (404, b"404 page not found\n")), ("does not check", (200, b'{"resubmission_check":0}'))):
            with self.subTest(what):
                old = FakeKairod(lambda *_: answer)

                async def main() -> None:
                    k = Kairo(old.url)

                    @k.action("act", effect="unprotected")
                    def act(input, ctx):
                        return input

                    @k.workflow("w")
                    async def w(ctx, input):
                        return await ctx.call("act", "x")

                    try:
                        with self.assertRaises(KairodOutdatedError):
                            await k.start()
                        with self.assertRaises(KairodOutdatedError):
                            await k.run("w", None, id="w")
                        with self.assertRaises(KairodOutdatedError):
                            await k.signal("w", "go", None)
                    finally:
                        await k.close()

                try:
                    asyncio.run(main())
                    self.assertIn(("GET", "/v1/features", None), old.seen, "asked what it does")
                    self.assertEqual([r for r in old.seen if r[0] != "GET"], [], "sent to it")
                finally:
                    old.close()

    def test_a_submission_kairod_cannot_check_is_refused_as_unverifiable(self) -> None:
        """ADR 0103, decision 1: a submission kairod cannot check against the
        run of its id is refused with the same error as embedded (ADR 0099)."""

        def handle(method: str, path: str, _body: bytes) -> tuple[int, bytes]:
            if path == "/v1/features":
                return 200, b'{"resubmission_check":1}'
            return 422, json.dumps({"error": "run r cannot be checked", "code": "request_unverifiable", "run_id": "r",
                                    "reason": "its input digest is malformed"}).encode()

        kairod = FakeKairod(handle)
        try:
            with self.assertRaises(RequestUnverifiableError) as cm:
                asyncio.run(HttpBackend(kairod.url).run("plan", None, run_id="r"))
            self.assertEqual((cm.exception.run_id, cm.exception.reason), ("r", "its input digest is malformed"))
            self.assertEqual(len([r for r in kairod.seen if r[0] == "POST"]), 1, "submitted once, not retried")
        finally:
            kairod.close()


class CancelBeforeDone:
    """Cancels a workflow durably immediately before its driver sends done."""

    def __init__(self, backend) -> None:
        self.backend = backend
        self.once = False

    def __getattr__(self, name):
        return getattr(self.backend, name)

    async def finish(self, run_id: str, payload, **kw) -> None:
        if not self.once:
            self.once = True
            await self.backend.cancel(run_id)
            await self.backend.wait(run_id)
        await self.backend.finish(run_id, payload, **kw)


class DriveClaims:
    """Counts the drive claims kairod grants a process, by workflow. One
    claimed more than limit times fails at once, with why: a drive released
    to be claimed again at once would be claimed without end (it is stopped
    by count, not by time)."""

    def __init__(self, backend, limit: int = 10) -> None:
        self.n: dict[str, int] = {}
        claim = backend.claim

        async def counted(*args, **kw):
            c = await claim(*args, **kw)
            if c is not None:
                id = c["run"]["run_id"]
                self.n[id] = self.n.get(id, 0) + 1
                if self.n[id] > limit:
                    await backend.release(c, False)
                    raise AssertionError(f"workflow {id} claimed {self.n[id]} times: its drive spins (released to be claimed again at once)")
            return c

        backend.claim = counted

    def since(self, before: dict[str, int], *ids: str) -> dict[str, int]:
        """The claims of ids since before."""
        return {id: self.n.get(id, 0) - before.get(id, 0) for id in ids}


class CancelDuringLateReplay:
    """Holds descendant cancellation while a late replay registers."""

    def __init__(self, backend) -> None:
        self.backend = backend
        self._cancel = backend.cancel
        backend.cancel = self.cancel
        self.child_id = ""
        self.child_entered = asyncio.Event()
        self.release_child = asyncio.Event()

    async def cancel(self, run_id: str, **kw) -> None:
        if run_id == self.child_id:
            self.child_entered.set()
            await self.release_child.wait()
        await self._cancel(run_id, **kw)


class TickSerializationTest(unittest.TestCase):
    def test_remote_drain_uses_the_backend(self) -> None:
        class Backend:
            def __init__(self) -> None:
                self.drained = False

            async def drain(self) -> None:
                self.drained = True

            async def close(self) -> None:
                pass

        async def main() -> None:
            backend = Backend()
            measured: list[Metric] = []
            ready = threading.Event()

            def metric(value: Metric) -> None:
                measured.append(value)
                if len(measured) == 4:
                    ready.set()

            k = Kairo(backend=backend, metrics=metric)
            await k.drain()
            self.assertTrue(backend.drained)
            self.assertTrue(await asyncio.to_thread(ready.wait, 1))
            self.assertEqual(
                {m.name for m in measured},
                {"kairo_drain_total", "kairo_drain_seconds", "kairo_drain_starting_tasks", "kairo_drain_starting_drives"},
            )
            await k.close()

        asyncio.run(main())

    def test_concurrent_ticks_take_turns(self) -> None:
        class Backend:
            def __init__(self) -> None:
                self.entered = asyncio.Event()
                self.release = asyncio.Event()
                self.active = 0
                self.maximum = 0

            async def tick(self) -> None:
                self.active += 1
                self.maximum = max(self.maximum, self.active)
                self.entered.set()
                await self.release.wait()
                self.active -= 1

            async def idle(self) -> None: pass

            async def next_wake(self): return None

        async def main() -> None:
            backend = Backend()
            k = Kairo(backend=backend, mode="suspend")
            first = asyncio.create_task(k.tick())
            await backend.entered.wait()
            second = asyncio.create_task(k.tick())
            await asyncio.sleep(0)
            self.assertEqual(backend.maximum, 1)
            backend.release.set()
            await asyncio.gather(first, second)
            self.assertEqual(backend.maximum, 1)

        asyncio.run(main())

    def test_unconfirmed_start_is_retried_with_same_id(self) -> None:
        async def main() -> None:
            measured: list[Metric] = []
            ready = threading.Event()

            def metric(value: Metric) -> None:
                measured.append(value)
                if len(measured) == 3:
                    ready.set()

            backend = HttpBackend(metrics=MetricEmitter(metric))
            calls: list[str] = []

            def run(_plan, _input, **opts):
                calls.append(opts["run_id"])
                if len(calls) == 1:
                    raise KairoError(504, "start not confirmed")
                return {"run_id": opts["run_id"], "existing": True}

            backend.client.run = run  # type: ignore[method-assign]
            checking(backend)
            out = await backend.run("plan", None, run_id="same")
            self.assertTrue(out["existing"])
            self.assertEqual(calls, ["same", "same"])
            self.assertTrue(await asyncio.to_thread(ready.wait, 1))
            self.assertEqual(
                {m.name for m in measured},
                {
                    "kairo_run_start_unconfirmed_total",
                    "kairo_run_start_confirmation_retries_total",
                    "kairo_run_start_confirmation_seconds",
                },
            )
            self.assertTrue(all("run_id" not in m.labels for m in measured))

        asyncio.run(main())

    def test_overloaded_start_is_retried_with_same_id(self) -> None:
        async def main() -> None:
            backend = HttpBackend()
            calls: list[str] = []

            def run(_plan, _input, **opts):
                calls.append(opts["run_id"])
                if len(calls) == 1:
                    raise KairoError(429, "busy", 0)
                return {"run_id": opts["run_id"], "existing": False}

            backend.client.run = run  # type: ignore[method-assign]
            checking(backend)
            out = await backend.run("plan", None, run_id="same")
            self.assertFalse(out["existing"])
            self.assertEqual(calls, ["same", "same"])

        asyncio.run(main())

    def test_cancelling_unconfirmed_start_stops_retries(self) -> None:
        async def main() -> None:
            backend = HttpBackend(request_timeout=0.25)
            self.assertEqual(backend.client.timeout, 0.25)
            calls = 0
            second = threading.Event()

            def run(_plan, _input, **_opts):
                nonlocal calls
                calls += 1
                if calls == 2:
                    second.set()
                if calls > 2:
                    return {"run_id": "cancelled", "existing": True}
                raise KairoError(504, "start not confirmed")

            backend.client.run = run  # type: ignore[method-assign]
            checking(backend)
            running = asyncio.create_task(backend.run("plan", None, run_id="cancelled"))
            self.assertTrue(await asyncio.to_thread(second.wait, 1))
            running.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await running
            stopped_at = calls
            await asyncio.sleep(0.1)
            self.assertEqual(calls, stopped_at)
            self.assertTrue((await backend.run("plan", None, run_id="cancelled"))["existing"])
            self.assertEqual(calls, 3)

        asyncio.run(main())

    def test_drain_stops_and_waits_for_unconfirmed_start(self) -> None:
        async def main() -> None:
            backend = HttpBackend()
            entered = threading.Event()

            def run(_plan, _input, **_opts):
                entered.set()
                raise KairoError(504, "start not confirmed")

            backend.client.run = run  # type: ignore[method-assign]
            checking(backend)
            running = asyncio.create_task(backend.run("plan", None, run_id="drained"))
            self.assertTrue(await asyncio.to_thread(entered.wait, 1))
            await backend.drain()
            with self.assertRaises(asyncio.CancelledError):
                await running

        asyncio.run(main())


@unittest.skipUnless(HAS_GO, "go not found")
class WorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-sdk-py-")
        bin = os.path.join(cls.dir, "kairod")
        subprocess.run(["go", "build", "-o", bin, "./cmd/kairod"], cwd=REPO, check=True)
        port = 19420 + os.getpid() % 1000
        cls.url = f"http://127.0.0.1:{port}"
        cls.sock = os.path.join(cls.dir, "worker.sock")
        cls.kairod = subprocess.Popen(
            [bin, "-data", os.path.join(cls.dir, "data"), "-http", f"127.0.0.1:{port}", "-socket", cls.sock, "-nosync"],
            stderr=subprocess.DEVNULL,
        )
        for _ in range(200):
            try:
                urllib.request.urlopen(cls.url + "/v1/stats", timeout=1)
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("kairod did not start")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.kairod.terminate()
        cls.kairod.wait()
        shutil.rmtree(cls.dir, ignore_errors=True)

    def setUp(self) -> None:
        self.runs = {"write": 0, "llm": 0, "slow": 0}
        self.unknown_calls: list[str] = []
        self.hang = True
        self.slow_cancelled = threading.Event()

    async def backend(self):
        return None  # kairod (the default)

    async def raw_backend(self):
        return await self.backend() or HttpBackend(self.url, worker=self.sock, concurrency=8)

    async def kairo(self) -> Kairo:
        b = await self.backend()

        def observer(o) -> None:
            if o.kind == STEP_FINISHED and o.status == STEP_UNKNOWN:
                self.unknown_calls.append(o.run_id)

        k = Kairo(self.url, worker=self.sock, concurrency=8, observe=observer) if b is None else Kairo(backend=b, observe=observer)

        @k.action("write")
        def write(input, ctx):
            self.runs["write"] += 1
            return {"wrote": input["path"]}

        @k.action("llm", effect="unprotected")
        async def llm(input, ctx):
            self.runs["llm"] += 1
            return {"answer": input["q"].upper()}

        @k.action("slow")
        def slow(input, ctx):
            self.runs["slow"] += 1
            ctx.cancelled.wait(30)
            self.slow_cancelled.set()
            return None

        @k.action("lost")
        def lost(input, ctx):
            raise UnknownOutcomeError("connection lost")

        @k.workflow("edit")
        async def edit(ctx, input):
            answers = await asyncio.gather(*(ctx.call("llm", {"q": f}) for f in input["files"]))
            w = await ctx.call("write", {"path": input["files"][0]})
            if self.hang:
                await asyncio.Event().wait()  # as a process that stopped here
            again = await ctx.call("llm", {"q": "done"})
            return {"answers": list(answers), "w": w, "again": again}

        @k.workflow("timed")
        async def timed(ctx, input):
            t0 = await ctx.now()
            await ctx.sleep(0.3)
            t1 = await ctx.now()
            approval = await ctx.wait_for("approve")
            return {"slept": t1 - t0, "by": approval["by"]}

        @k.workflow("long")
        async def long(ctx, input):
            return await ctx.call("slow")

        @k.workflow("parent")
        async def parent(ctx, n):
            return await ctx.workflow("child", n)

        @k.workflow("child")
        async def child(ctx, n):
            return (await ctx.call("llm", {"q": f"c{n}"}))["answer"]

        @k.workflow("uncertain")
        async def uncertain(ctx, input):
            try:
                return await ctx.call("lost")
            except CallError as e:
                return f"failed: {e.message}"

        @k.workflow("tree-hold")
        async def tree_hold(ctx, input):
            await asyncio.Event().wait()

        @k.workflow("listed")
        async def listed(ctx, input):
            return input

        await k.start()
        return k

    async def wait_until(self, cond) -> None:
        for _ in range(400):
            if cond():
                return
            await asyncio.sleep(0.025)
        raise TimeoutError

    def test_resumed_elsewhere_runs_nothing_twice(self) -> None:
        async def main() -> None:
            k1 = await self.kairo()
            first = asyncio.ensure_future(k1.run("edit", {"files": ["a", "b", "c"]}, id="py-edit-1"))
            await self.wait_until(lambda: self.runs["write"] == 1)
            self.assertEqual(self.runs["llm"], 3)
            await k1.close()  # the first process "stops"
            with self.assertRaises(StoppedError):  # not cancelled: it goes on elsewhere (ADR 0059)
                await first

            self.hang = False
            k2 = await self.kairo()
            out = await k2.run("edit", {"files": ["a", "b", "c"]}, id="py-edit-1")
            self.assertEqual(
                out,
                {"answers": [{"answer": "A"}, {"answer": "B"}, {"answer": "C"}], "w": {"wrote": "a"}, "again": {"answer": "DONE"}},
            )
            self.assertEqual(self.runs["write"], 1, "the real action ran once")
            self.assertEqual(self.runs["llm"], 4)
            self.assertEqual(await k2.run("edit", {"files": ["a", "b", "c"]}, id="py-edit-1"), out)
            self.assertEqual(self.runs["llm"], 4)
            self.assertEqual(await k2.run("parent", 7, id="py-parent-1"), "C7")
            await k2.close()

        asyncio.run(main())

    def test_sleep_and_signal(self) -> None:
        async def main() -> None:
            k = await self.kairo()
            done = asyncio.ensure_future(k.run("timed", None, id="py-timed-1"))
            for _ in range(400):
                try:
                    await k.signal("py-timed-1", "approve", {"by": "alice"})
                    break
                except LookupError:
                    await asyncio.sleep(0.025)
            out = await done
            self.assertGreaterEqual(out["slept"], 300)
            self.assertEqual(out["by"], "alice")
            await k.close()

        asyncio.run(main())

    def test_signal_ahead_receipt_is_idempotent(self) -> None:
        async def main() -> None:
            entered = threading.Event()
            release = threading.Event()
            k = Kairo(self.url, worker=self.sock, concurrency=4)

            @k.action("py-signal-gate", effect="unprotected")
            def gate(input, ctx):
                entered.set()
                release.wait(10)
                return None

            @k.workflow("py-early-signal")
            async def early(ctx, input):
                await ctx.call("py-signal-gate")
                return await ctx.wait_for("message")

            await k.start()
            run = asyncio.create_task(k.run("py-early-signal", None, id="py-remote-signal-1"))
            self.assertTrue(await asyncio.to_thread(entered.wait, 10))
            first = await k.send_signal("py-remote-signal-1", "message", "hello", signal_id="py-logical-signal-1")
            self.assertEqual((first.index, first.early), (0, True))
            retry = await k.send_signal("py-remote-signal-1", "message", "hello", signal_id="py-logical-signal-1")
            self.assertEqual(retry, first)
            with self.assertRaises((ValueError, KairoError)):
                await k.send_signal("py-remote-signal-1", "message", "different", signal_id="py-logical-signal-1")
            release.set()
            self.assertEqual(await asyncio.wait_for(run, 10), "hello")
            await k.close()

        asyncio.run(main())

    def test_resolve_unknown_call(self) -> None:
        if type(self) is not WorkflowTest:
            self.skipTest("kairod only")

        async def main() -> None:
            k = await self.kairo()
            key = type(self).__name__
            succeeded = asyncio.ensure_future(k.run("uncertain", None, id=f"py-resolve-ok-{key}"))

            async def blocked() -> bool:
                return bool(self.unknown_calls) and (await k.backend.get(self.unknown_calls[0]))["status"] == "blocked"

            for _ in range(400):
                if await blocked():
                    break
                await asyncio.sleep(0.025)
            else:
                raise TimeoutError
            call = self.unknown_calls.pop(0)
            await k.resolve(call, "confirmed")
            self.assertEqual(await succeeded, "confirmed")
            await k.resolve(call, "confirmed")  # an HTTP retry is idempotent

            failed = asyncio.ensure_future(k.run("uncertain", None, id=f"py-resolve-failed-{key}"))
            for _ in range(400):
                if await blocked():
                    break
                await asyncio.sleep(0.025)
            else:
                raise TimeoutError
            await k.resolve_failed(self.unknown_calls.pop(0), "not paid")
            self.assertIn("not paid", await failed)
            await k.close()

        asyncio.run(main())

    def test_recorded_cancellation_wins_over_local_outcome(self) -> None:
        async def main() -> None:
            async def success(ctx, input):
                return "local value"

            async def failure(ctx, input):
                raise RuntimeError("local failure")

            for outcome, fn in (("success", success), ("failure", failure)):
                k = Kairo(backend=CancelBeforeDone(await self.raw_backend()))
                k.workflow("race")(fn)
                await k.start()
                id = f"py-cancel-before-done-{type(self).__name__}-{outcome}"
                with self.assertRaises(Cancelled):
                    await k.run("race", None, id=id)
                with self.assertRaises(Cancelled):
                    await k.run("race", None, id=id)
                await k.cancel(id)  # repeated cancellation is idempotent
                await k.close()

        asyncio.run(main())

    def test_cancel_reports_a_workflow_that_already_completed(self) -> None:
        async def main() -> None:
            k = Kairo(backend=await self.raw_backend())

            @k.workflow("quick")
            async def quick(ctx, input):
                return "done"

            await k.start()
            id = f"py-already-complete-{type(self).__name__}"
            self.assertEqual(await k.run("quick", None, id=id), "done")
            with self.assertRaises(RunSettledError):
                await k.cancel(id)
            await k.close()

        asyncio.run(main())

    def test_cancel(self) -> None:
        async def main() -> None:
            k = await self.kairo()
            done = asyncio.ensure_future(k.run("long", None, id="py-long-1"))
            await self.wait_until(lambda: self.runs["slow"] == 1)
            await k.cancel("py-long-1")
            with self.assertRaises(Cancelled):
                await done
            await asyncio.to_thread(self.slow_cancelled.wait, 10)
            self.assertTrue(self.slow_cancelled.is_set())
            await k.close()

        asyncio.run(main())

    def test_cancel_stops_replay_started_after_initial_driver_scan(self) -> None:
        async def main() -> None:
            backend = await self.raw_backend()
            gate = CancelDuringLateReplay(backend)
            k = Kairo(backend=backend, mode="suspend")
            invocations = 0
            replay_started = asyncio.Event()
            replay_stopped = asyncio.Event()

            @k.workflow("cancel-replay")
            async def cancel_replay(ctx, input):
                nonlocal invocations
                invocations += 1
                late = invocations == 2
                if late:
                    replay_started.set()
                try:
                    return await ctx.wait_for("go")
                finally:
                    if late:
                        replay_stopped.set()

            await k.start()
            id = f"py-cancel-replay-{type(self).__name__}"
            with self.assertRaises(Suspended):
                await k.run("cancel-replay", None, id=id)
            children = await k.children(id)
            self.assertEqual(len(children), 1)
            gate.child_id = children[0]["run_id"]
            k.suspend = False

            cancelling = asyncio.create_task(k.cancel(id))
            await asyncio.wait_for(gate.child_entered.wait(), 10)
            replay = asyncio.create_task(k.run("cancel-replay", None, id=id))
            try:
                await asyncio.wait_for(replay_started.wait(), 10)
                await asyncio.wait_for(replay_stopped.wait(), 10)
            finally:
                gate.release_child.set()
            await cancelling
            with self.assertRaises(Cancelled):
                await replay
            self.assertEqual((await k.backend.get(id))["status"], "cancelled")
            await k.close()

        asyncio.run(main())

    def test_external_workflow_belongs_to_parent_tree(self) -> None:
        async def main() -> None:
            key = type(self).__name__
            parent = f"py-tree-parent-{key}"
            child = f"py-tree-child-{key}"
            k = await self.kairo()
            await k.submit("tree-hold", None, id=parent)
            await k.submit("tree-hold", None, id=child, parent=parent)
            self.assertEqual([(r["run_id"], r.get("parent")) for r in await k.children(parent)], [(child, parent)])
            with self.assertRaises(ParentUnavailableError):
                await k.submit("tree-hold", None, id=f"{child}-orphan", parent=f"{parent}-missing")
            await k.cancel(parent)
            self.assertEqual((await k.backend.get(child))["status"], "cancelled")
            await k.close()

        asyncio.run(main())

    def test_lists_roots_with_metadata_and_pagination(self) -> None:
        async def main() -> None:
            key = type(self).__name__
            ids = [f"py-list-{key}-1", f"py-list-{key}-2"]
            k = await self.kairo()
            await k.run("listed", 1, id=ids[0], meta={"owner": "alice"})
            await k.run("listed", 2, id=ids[1], meta={"owner": "bob"})
            rows = await k.list(workflow="listed", status="completed")
            self.assertEqual([r["run_id"] for r in rows], ids)
            self.assertEqual([r["meta"] for r in rows], [{"owner": "alice"}, {"owner": "bob"}])
            self.assertTrue(all(r.get("created_at") is not None and r.get("updated_at") is not None for r in rows))
            page = await k.list(workflow="listed", after=ids[0], limit=1)
            self.assertEqual([r["run_id"] for r in page], [ids[1]])
            await k.close()

        asyncio.run(main())

    def test_a_run_goes_on_with_the_version_it_started_with(self) -> None:
        """ADR 0060; through kairod too, which gives a run's input back when
        asked (GetInput)."""
        seen: list[str] = []

        async def versioned(*versions: str) -> Kairo:
            b = await self.backend()
            k = Kairo(self.url, worker=self.sock, concurrency=8) if b is None else Kairo(backend=b)

            @k.action("mark", effect="unprotected")
            def mark(v, ctx):
                seen.append(v)
                return v

            for i, v in enumerate(versions):

                async def ver(ctx, _, v=v):
                    await ctx.call("mark", v)
                    return f"{v}:{await ctx.wait_for('go')}"

                k.workflow("ver", version=v, draining=i < len(versions) - 1)(ver)
            await k.start()
            return k

        async def main() -> None:
            id = f"wf-ver-{type(self).__name__}"
            k1 = await versioned("1")
            first = asyncio.ensure_future(k1.run("ver", None, id=id))
            for _ in range(400):
                if "1" in seen:
                    break
                await asyncio.sleep(0.025)
            await k1.close()
            # It stopped with the process: the workflow goes on in k2.
            with self.assertRaises((StoppedError, asyncio.CancelledError)):
                await first
            k2 = await versioned("1", "2")
            out = asyncio.ensure_future(k2.run("ver", None, id=id))
            for _ in range(400):
                try:
                    await k2.signal(id, "go", "x")
                    break
                except LookupError:
                    await asyncio.sleep(0.025)
            self.assertEqual(await asyncio.wait_for(out, 30), "1:x")
            self.assertEqual(seen, ["1"], "version 2 did not run it, and its call ran once")
            await k2.close()

        asyncio.run(main())

    def test_a_resubmission_drives_the_run_with_the_input_it_started_with(self) -> None:
        """ADR 0099, decision 1; through kairod too: a submission that finds
        the run does not drive it with its own workflow and input, so the
        approval the run waits for is not skipped. (Embedded, the submission
        is refused: decision 2, in test_identity.)"""
        if type(self) is not WorkflowTest:
            self.skipTest("kairod only")
        seen: list[str] = []

        async def approving() -> Kairo:
            b = await self.backend()
            k = Kairo(self.url, worker=self.sock, concurrency=8) if b is None else Kairo(backend=b)
            for name in ("pay", "refund"):

                async def pay(ctx, input, name=name):
                    seen.append(f"{name}:{'approved' if input['approved'] else 'unapproved'}")
                    if input["approved"]:
                        return f"{name} without approval"
                    return f"{name} approved by {await ctx.wait_for('approve')}"

                k.workflow(name)(pay)
            await k.start()
            return k

        async def main() -> None:
            id = f"wf-start-input-{type(self).__name__}"
            k1 = await approving()
            first = asyncio.ensure_future(k1.run("pay", {"approved": False}, id=id))
            for _ in range(400):
                if seen:
                    break
                await asyncio.sleep(0.025)
            await k1.close()
            with self.assertRaises((StoppedError, asyncio.CancelledError)):
                await first
            # Submitted again by another process, approved, and under another
            # workflow's name: kairod refuses each, changing nothing, as the
            # request the run was started for differs (ADR 0103), and the run
            # still waits for its approval.
            k2 = await approving()
            for name, differs in (("pay", ["input"]), ("refund", ["name", "input"])):
                with self.assertRaises(RequestMismatchError, msg=f"approved resubmission as {name}") as cm:
                    await k2.run(name, {"approved": True}, id=id)
                self.assertEqual((cm.exception.run_id, cm.exception.differs), (id, differs), name)
            out = asyncio.ensure_future(k2.run("pay", {"approved": False}, id=id))
            for _ in range(400):
                try:
                    await k2.signal(id, "approve", "alice")
                    break
                except LookupError:
                    await asyncio.sleep(0.025)
            self.assertEqual(await asyncio.wait_for(out, 30), "pay approved by alice")
            self.assertTrue(all(s == "pay:unapproved" for s in seen), seen)
            await k2.close()

        asyncio.run(main())

    def test_the_runs_made_under_a_workflow_name_its_run_by_its_generation(self) -> None:
        """ADR 0103, decision 3: a workflow's drive on kairod makes and
        reaches its calls, waits and children naming the parent run it
        drives, by its generation; so do a wait made by a signal sent ahead
        of it and a run attached under the workflow from outside. A run
        kairod gave a process to drive is not submitted again: no submission
        names a parent without its generation."""
        if type(self) is not WorkflowTest:
            self.skipTest("kairod only")
        target = self.url

        def forward(method: str, path: str, body: bytes) -> tuple[int, bytes]:
            req = urllib.request.Request(target + path, data=body or None, method=method)
            if body:
                req.add_header("Content-Type", "application/json")
            try:
                with urllib.request.urlopen(req, timeout=90) as res:
                    return res.status, res.read()
            except urllib.error.HTTPError as e:
                with e:
                    return e.code, e.read()

        proxy = FakeKairod(forward)
        id, sub = "py-parent-gen", "py-parent-gen-sub"
        acting = threading.Event()
        release = threading.Event()

        async def main() -> None:
            k = Kairo(backend=HttpBackend(proxy.url, worker=self.sock, concurrency=8))

            @k.action("py-parent-gen-act", effect="unprotected")
            def act(input, ctx):
                acting.set()
                release.wait(30)
                return f"did {input}"

            @k.workflow("py-parent-gen-child")
            async def child(ctx, input):
                return "child"

            @k.workflow("py-parent-gen-sub")
            async def attached(ctx, input):
                return "sub"

            @k.workflow("py-parent-gen")
            async def wf(ctx, input):
                did = await ctx.call("py-parent-gen-act", "x")
                kid = await ctx.workflow("py-parent-gen-child", None)
                return f"{did} {kid} {await ctx.wait_for('go')}"

            try:
                await k.start()
                out = asyncio.ensure_future(k.run("py-parent-gen", None, id=id))
                self.assertTrue(await asyncio.to_thread(acting.wait, 30))
                # While its call runs: a signal ahead of its wait, and a run
                # attached under it from outside.
                await k.signal(id, "go", "early")
                self.assertEqual(await k.run("py-parent-gen-sub", None, id=sub, parent=id), "sub")
                release.set()
                self.assertEqual(await asyncio.wait_for(out, 30), "did x child early")
            finally:
                release.set()
                await k.close()

        try:
            asyncio.run(main())
        finally:
            proxy.close()
        with urllib.request.urlopen(f"{target}/v1/runs/{id}", timeout=10) as res:
            generation = json.load(res).get("generation")
        self.assertTrue(generation, "the workflow has a generation")
        submits = [b for m, p, b in proxy.seen if m == "POST" and p == "/v1/runs" and isinstance(b, dict)]
        for b in submits:
            if "parent" in b:
                self.assertTrue(b.get("parent_gen"), f"submitted naming a parent without its generation: {b}")
        made = {
            "call": [b for b in submits if b.get("plan") == "kairo.call/py-parent-gen-act"],
            "wait": [b for b in submits if b.get("plan") == "kairo.wait/go" and not b.get("initial_signal")],
            "signal ahead": [b for b in submits if b.get("plan") == "kairo.wait/go" and b.get("initial_signal")],
            "child": [b for b in submits if b.get("drive") and (b.get("input") or {}).get("workflow") == "py-parent-gen-child"],
            "attached": [b for b in submits if b.get("drive") and b.get("run_id") == sub],
        }
        for what, bodies in made.items():
            self.assertTrue(bodies, f"no {what} submitted")
            for b in bodies:
                self.assertEqual((b.get("parent"), b.get("parent_gen")), (id, generation), f"{what} submitted as {b}")

    def _rewriting(self, rewrite) -> FakeKairod:
        """A proxy to kairod giving back what kairod answered, through
        rewrite(method, path, json): what it returns is answered instead,
        None keeps kairod's."""
        target = self.url

        def forward(method: str, path: str, body: bytes) -> tuple[int, bytes]:
            req = urllib.request.Request(target + path, data=body or None, method=method)
            if body:
                req.add_header("Content-Type", "application/json")
            try:
                with urllib.request.urlopen(req, timeout=90) as res:
                    status, out = res.status, res.read()
            except urllib.error.HTTPError as e:
                with e:
                    status, out = e.code, e.read()
            try:
                changed = rewrite(method, path, json.loads(out))
            except ValueError:
                changed = None
            return status, out if changed is None else json.dumps(changed).encode()

        return FakeKairod(forward)

    def test_another_run_of_the_id_where_the_result_is_read_is_the_result_lost(self) -> None:
        """ADR 0103, decision 2: on kairod, run returns the result of the run
        kairod made or checked its request with, not another's. Another run
        of the id read where the result is read (one made once that run
        finished and its id was free again; here, an answer naming another
        generation) is the result lost: ResultLostError. So too for submit,
        which gives no result."""
        if type(self) is not WorkflowTest:
            self.skipTest("kairod only")
        cases = [
            ("answered", "suspend", "run", lambda m, p, n: m == "POST" and p == "/v1/runs"),
            ("answered to submit", "suspend", "submit", lambda m, p, n: m == "POST" and p == "/v1/runs"),
            # The second read of its input: the drive's, after run's own.
            ("read for its drive", "suspend", "run", lambda m, p, n: m == "GET" and p.endswith("?input=true") and n == 2),
            ("read for its drive, waiting", "wait", "run", lambda m, p, n: m == "GET" and p.endswith("?input=true") and n == 2),
        ]
        for where, mode, how, at in cases:
            with self.subTest(where):
                id = "py-gen-" + where.replace(" ", "-").replace(",", "")
                state = {"armed": False, "reads": 0}

                def rewrite(m: str, p: str, j: object, id=id, at=at, state=state) -> object:
                    if not state["armed"] or not isinstance(j, dict) or j.get("run_id") != id or not j.get("generation"):
                        return None
                    if m == "GET" and p.endswith("?input=true"):
                        state["reads"] += 1
                    if not at(m, p, state["reads"]):
                        return None
                    state["armed"] = False
                    return dict(j, generation="another-run")

                proxy = self._rewriting(rewrite)

                async def main(id=id, mode=mode, how=how, state=state) -> None:
                    k = Kairo(backend=HttpBackend(proxy.url, worker=self.sock, concurrency=8), mode=mode, wake=self._no_wake if mode == "suspend" else None)

                    @k.workflow(id)
                    async def wf(ctx, input):
                        return input

                    try:
                        await k.start()
                        self.assertEqual(await k.run(id, "first", id=id), "first")
                        state["armed"] = True
                        with self.assertRaises(ResultLostError) as cm:
                            if how == "submit":
                                await k.submit(id, "first", id=id)
                            else:
                                await k.run(id, "first", id=id)
                        self.assertFalse(cm.exception.of_call)
                        self.assertEqual(cm.exception.run_id, id)
                        self.assertFalse(state["armed"], "not read")
                    finally:
                        await k.close()

                try:
                    asyncio.run(main())
                finally:
                    proxy.close()

    def test_a_later_run_of_the_id_given_to_drive_is_not_driven_for_it(self) -> None:
        """ADR 0103, decision 2: once the drive of the run checked claims it,
        kairod gives another run of the id, and says it is the run of the id
        now: it is not driven for this request, whose result is lost."""
        if type(self) is not WorkflowTest:
            self.skipTest("kairod only")
        id = "py-gen-claimed"
        state = {"armed": False, "later": False}

        def rewrite(m: str, p: str, j: object) -> object:
            if not isinstance(j, dict):
                return None
            run = (j.get("claim") or {}).get("run") if isinstance(j.get("claim"), dict) else None
            if state["armed"] and m == "POST" and p == "/v1/workflow-drives/claim" and isinstance(run, dict) and run.get("run_id") == id:
                state["armed"], state["later"] = False, True
                return dict(j, claim=dict(j["claim"], run=dict(run, generation="a-later-run")))
            if state["later"] and m == "GET" and j.get("run_id") == id:
                return dict(j, generation="a-later-run")
            return None

        proxy = self._rewriting(rewrite)
        went: list[str] = []

        async def main() -> None:
            k = Kairo(backend=HttpBackend(proxy.url, worker=self.sock, concurrency=8), mode="suspend", wake=self._no_wake)

            @k.workflow(id)
            async def wf(ctx, input):
                went.append(input)
                if len(went) > 1:
                    return "driven again"
                return f"{input} {await ctx.wait_for('go')}"

            try:
                await k.start()
                with self.assertRaises(Suspended):
                    await k.run(id, "first", id=id)
                state["armed"] = True
                with self.assertRaises(ResultLostError):
                    await k.run(id, "first", id=id)
                self.assertTrue(state["later"], "not claimed")
            finally:
                state["later"] = False
                await k.close()

        try:
            asyncio.run(main())
        finally:
            proxy.close()
        self.assertEqual(went, ["first"], "driven for another run of its id")

    def test_another_run_of_a_child_workflows_id_is_the_childs_result_lost(self) -> None:
        """ADR 0103, decision 2: so too for a child workflow a workflow's
        drive makes: its result is the child run kairod made or checked, not
        another run of its id, which is not driven for it; the child's result
        is lost, as a call's."""
        if type(self) is not WorkflowTest:
            self.skipTest("kairod only")
        id = "py-gen-child"
        state = {"armed": False}

        def rewrite(m: str, p: str, j: object) -> object:
            if state["armed"] and m == "POST" and p == "/v1/runs" and isinstance(j, dict) and str(j.get("run_id", "")).startswith(id + "/") and j.get("generation"):
                state["armed"] = False
                return dict(j, generation="another-run")
            return None

        proxy = self._rewriting(rewrite)
        lost: list[BaseException] = []
        ran: list[str] = []

        async def main() -> None:
            k = Kairo(backend=HttpBackend(proxy.url, worker=self.sock, concurrency=8), mode="suspend", wake=self._no_wake)

            @k.workflow(f"{id}-echo")
            async def echo(ctx, input):
                ran.append(input)
                return input

            @k.workflow(id)
            async def wf(ctx, input):
                state["armed"] = True
                try:
                    return await ctx.workflow(f"{id}-echo", "first")
                except BaseException as e:
                    lost.append(e)
                    raise

            try:
                await k.start()
                with self.assertRaises(BaseException):
                    await asyncio.wait_for(k.run(id, None, id=id), 30)
            finally:
                await k.close()

        try:
            asyncio.run(main())
        finally:
            proxy.close()
        self.assertEqual(ran, [], "driven for another run of its id")
        self.assertEqual(len(lost), 1, lost)
        e = lost[0]
        self.assertIsInstance(e, ResultLostError)
        assert isinstance(e, ResultLostError)
        self.assertTrue(e.of_call)
        self.assertEqual(e.workflow, id)
        self.assertTrue(e.run_id.startswith(id + "/"), e.run_id)

    def test_another_run_of_a_calls_id_is_the_calls_result_lost(self) -> None:
        """ADR 0103, decision 2: so too for a call a workflow's drive reaches:
        its result is the call's run kairod made or checked, not another run
        of its id; the call's result is lost, in both modes."""
        if type(self) is not WorkflowTest:
            self.skipTest("kairod only")
        for mode in ("suspend", "wait"):
            with self.subTest(mode):
                id = f"py-gen-call-{mode}"
                state = {"armed": False}
                prefix = f"/v1/runs/{urllib.parse.quote(id + '/', safe='')}"

                def rewrite(m: str, p: str, j: object, prefix=prefix, state=state) -> object:
                    if state["armed"] and m == "GET" and p.startswith(prefix) and ("/quiescent" in p or "/wait" in p) and isinstance(j, dict) and j.get("generation"):
                        state["armed"] = False
                        return dict(j, generation="another-run")
                    return None

                proxy = self._rewriting(rewrite)
                lost: list[BaseException] = []
                saw: list[str] = []

                async def main(id=id, mode=mode, state=state) -> None:
                    k = Kairo(backend=HttpBackend(proxy.url, worker=self.sock, concurrency=8), mode=mode, wake=self._no_wake if mode == "suspend" else None)

                    @k.action(f"{id}-act", effect="unprotected")
                    def act(input, ctx):
                        return f"did {input}"

                    @k.workflow(id)
                    async def wf(ctx, input):
                        state["armed"] = True
                        try:
                            saw.append(await ctx.call(f"{id}-act", "x"))
                        except BaseException as e:
                            lost.append(e)
                            raise
                        return saw[0]

                    try:
                        await k.start()
                        with self.assertRaises(BaseException):
                            await asyncio.wait_for(k.run(id, None, id=id), 30)
                    finally:
                        await k.close()

                try:
                    asyncio.run(main())
                finally:
                    proxy.close()
                self.assertEqual(saw, [], "went on with another run's result")
                self.assertEqual(len(lost), 1, lost)
                e = lost[0]
                self.assertIsInstance(e, ResultLostError)
                assert isinstance(e, ResultLostError)
                self.assertTrue(e.of_call)
                self.assertEqual(e.workflow, id)
                self.assertTrue(e.run_id.startswith(id + "/"), e.run_id)

    def test_a_drive_given_for_another_run_of_the_id_is_stopped(self) -> None:
        """ADR 0103: a run kairod gave a process to drive is driven only as
        the run of that generation; another run of its id is not driven for
        it. Given with the run (a claim of its id), or by the drives' loop
        (a tick, without one)."""
        if type(self) is not WorkflowTest:
            self.skipTest("kairod only")
        for by in ("run", "tick"):
            with self.subTest(by):
                went = 0
                id = f"py-stale-{by}"

                async def main() -> None:
                    nonlocal went
                    backend = HttpBackend(self.url, worker=self.sock, concurrency=8)
                    claim = backend.claim

                    async def tampered(workflows, run_id="", timeout_ms=0):
                        c = await claim(workflows, run_id, timeout_ms)
                        if c is not None and (by == "run") == bool(run_id):
                            c["run"] = dict(c["run"], generation="an-earlier-run")
                        return c

                    backend.claim = tampered  # type: ignore[method-assign]
                    k = Kairo(backend=backend, mode="wait" if by == "run" else "suspend", wake=None if by == "run" else self._no_wake)

                    @k.workflow(id)
                    async def wf(ctx, input):
                        nonlocal went
                        if by == "tick":
                            await ctx.wait_for("go")
                        went += 1
                        return went

                    try:
                        await k.start()
                        if by == "run":
                            with self.assertRaises(StaleRunError):
                                await k.run(id, None, id=id)
                        else:
                            with self.assertRaises(Suspended):
                                await k.run(id, None, id=id)
                            with self.assertRaises(StaleRunError):
                                await k.signal(id, "go", None)
                    finally:
                        await k.close()

                asyncio.run(main())
                self.assertEqual(went, 0, "driven for another run of its id")

    @staticmethod
    async def _no_wake(_at: int) -> None:
        pass

    def test_a_run_without_its_saved_input_is_not_driven(self) -> None:
        """ADR 0102, decision 4: a run whose saved workflow and input kairod
        does not give is not driven, with the caller's input in their place
        or none. A start record always holds its input, None when there is
        none: one without is not read. One with a None input and no version
        is driven."""
        if type(self) is not WorkflowTest:
            self.skipTest("kairod only")

        def no_input(info: dict) -> None:
            info.pop("input", None)

        def without_its_input(info: dict) -> None:
            if "input" in info:
                info["input"] = {"workflow": "pay-unread"}

        def none_and_no_version(info: dict) -> None:
            if "input" in info:
                info["input"] = {"workflow": "pay-unread", "input": None}

        for i, (rewrite, driven) in enumerate([(no_input, False), (without_its_input, False), (none_and_no_version, True)]):
            with self.subTest(rewrite.__name__):
                evaluated: list[object] = []

                async def main() -> None:
                    k = Kairo(self.url, worker=self.sock, concurrency=8)
                    get = k.backend.get

                    async def rewritten(run_id: str, *, input: bool = False) -> dict:
                        info = await get(run_id, input=input)
                        rewrite(info)
                        return info

                    k.backend.get = rewritten  # type: ignore[method-assign]

                    @k.workflow("pay-unread")
                    async def pay(ctx, input):
                        evaluated.append(input)
                        return "paid"

                    await k.start()
                    try:
                        run = k.run("pay-unread", {"approved": True}, id=f"wf-unread-{i}-{type(self).__name__}")
                        if driven:
                            self.assertEqual(await asyncio.wait_for(run, 30), "paid")
                            self.assertTrue(evaluated)
                            self.assertTrue(all(e is None for e in evaluated), evaluated)
                        else:
                            with self.assertRaises(RuntimeError):
                                await asyncio.wait_for(run, 30)
                            self.assertEqual(evaluated, [])
                    finally:
                        await k.close()

                asyncio.run(main())

    def test_record_only_replay_reads_saved_calls_and_stops_at_boundary(self) -> None:
        if type(self) is WorkflowTest:
            self.skipTest("embedded only")

        async def main() -> None:
            k = await self.kairo()

            @k.workflow("replay-records")
            async def replay_records(ctx, q):
                return (await ctx.call("llm", {"q": q}))["answer"] + "!"

            before_calls = self.runs["llm"]
            self.assertEqual(await k.run("replay-records", "hello", id="py-replay-records-1"), "HELLO!")
            root = await k.backend.get("py-replay-records-1")
            replay = await k.replay("py-replay-records-1")
            self.assertEqual((replay.outcome, replay.output), ("completed", "HELLO!"))
            self.assertEqual(
                [(call.kind, call.name, call.status) for call in replay.calls],
                [("call", "llm", "completed")],
            )
            self.assertEqual(self.runs["llm"], before_calls + 1, "the action did not run during replay")

            @k.workflow("replay-records", draining=True)
            async def changed(ctx, q):
                await ctx.call("llm", {"q": q})
                try:
                    await ctx.call("new-call", q)
                except Exception:
                    pass
                return "caught"

            boundary = await k.replay("py-replay-records-1")
            self.assertEqual(boundary.outcome, "boundary")
            self.assertIsNotNone(boundary.boundary)
            self.assertEqual((boundary.boundary.name, boundary.boundary.status), ("new-call", "missing"))
            self.assertEqual(self.runs["llm"], before_calls + 1, "the action did not run during boundary replay")
            after = await k.backend.get("py-replay-records-1")
            self.assertEqual(after.get("status"), root.get("status"))
            self.assertEqual(after.get("updated_at"), root.get("updated_at"))
            self.assertEqual(after.get("output"), root.get("output"))
            await k.close()

        asyncio.run(main())

    def test_call_id_rule_over_kairod(self) -> None:
        """ADR 0101 over kairod: a new run keeps call-id rule version 1 and is
        driven; a run without a version (started before ADR 0101) is driven
        with the JSON rule, as before; run and submit of one of a version
        unknown here raise CallIdRuleError at once, in either mode: nothing
        of it is made, and it is not failed."""

        async def main() -> None:
            if await self.backend() is not None:
                self.skipTest("kairod only")
            from kairo_sdk.callrule import CALL_ID_RULE_KEY, CALL_ID_RULE_UNKNOWN, CallIdRuleError
            from kairo_sdk.workflow import PLAN_CALL, PLAN_WORKFLOW, _call_id

            calls: list[str] = []
            for mode in ("wait", "suspend"):
                k = Kairo(self.url, worker=self.sock, mode=mode)

                @k.action("rule-echo", effect="unprotected")
                def echo(value, ctx):
                    calls.append(value)
                    return value

                @k.workflow("rule-job")
                async def job(ctx, value):
                    return await ctx.call("rule-echo", value)

                @k.workflow("rule-hold")
                async def hold(ctx, value):
                    return await ctx.wait_for("go")

                await k.start()
                try:
                    self.assertEqual(await k.run("rule-job", "x", id=f"python-kairod-rule-run-{mode}"), "x")
                    # (kairod gives the input of a run that has not finished.)
                    new = await k.submit("rule-hold", None, id=f"python-kairod-rule-new-{mode}")
                    self.assertEqual((await k.backend.get(new, input=True))["input"][CALL_ID_RULE_KEY], 1)
                    await k.cancel(new)

                    old = f"python-kairod-rule-none-{mode}"
                    await k.backend.run(PLAN_WORKFLOW, {"workflow": "rule-job", "input": "y"}, run_id=old,
                                        vars={"started_at": int(time.time() * 1000)}, workflow="rule-job")
                    self.assertEqual(await asyncio.wait_for(k.run("rule-job", "y", id=old), 30), "y")
                    self.assertEqual([c["run_id"] for c in await k.children(old)], [_call_id(old, PLAN_CALL + "rule-echo", "y", 0)])

                    before = list(calls)
                    unknown = f"python-kairod-rule-v2-{mode}"
                    await k.backend.run(PLAN_WORKFLOW, {"workflow": "rule-job", "input": "z", CALL_ID_RULE_KEY: 2}, run_id=unknown,
                                        vars={"started_at": int(time.time() * 1000)}, workflow="rule-job")
                    for join in (k.run, k.submit):
                        with self.assertRaises(CallIdRuleError) as e:
                            await asyncio.wait_for(join("rule-job", "z", id=unknown), 30)
                        self.assertEqual((e.exception.run_id, e.exception.kind), (unknown, CALL_ID_RULE_UNKNOWN), str(e.exception))
                    self.assertEqual((await k.backend.get(unknown))["status"], "running")
                    self.assertEqual(await k.children(unknown), [])
                    self.assertEqual(calls, before)
                finally:
                    await k.close()

        asyncio.run(main())

    def test_lost_results_over_kairod(self) -> None:
        """ResultLostError over kairod, which reports a run it no longer
        keeps as trimmed (ADR 0099). A call's lost result (an action call,
        whether or not the workflow catches the error; a child workflow's)
        stops the drive with a ResultLostError of the call, its id and its
        workflow's, in suspend mode also a Suspended: the workflow is not
        failed, the call is not made again, and the stop is reported
        (run.stuck) with the workflow's id, the call's id, why and that it is
        not made again. A workflow's own lost result is of no call."""

        async def main() -> None:
            if await self.backend() is not None:
                self.skipTest("kairod only")
            from kairo_sdk.observe import RUN_STUCK
            from kairo_sdk.workflow import PLAN_CALL, ResultLostError, _call_id

            stuck: list[str] = []
            k = Kairo(self.url, worker=self.sock, mode="suspend",
                      observe=lambda o: stuck.append(o.error or "") if o.kind == RUN_STUCK else None)
            made: list[str] = []

            @k.action("lost-pay")
            def pay(x, ctx):
                made.append(f"pay {x}")
                return "paid"

            @k.workflow("lost-call")
            async def call(ctx, catches):
                try:
                    a = await ctx.call("lost-pay", catches)
                except ResultLostError:
                    if not catches:
                        raise
                    return "caught"
                await ctx.wait_for("go")
                return a

            @k.workflow("lost-kid")
            async def kid(ctx, _):
                made.append("kid")
                return "kid"

            @k.workflow("lost-parent")
            async def parent(ctx, _):
                c = await ctx.workflow("lost-kid", None)
                await ctx.wait_for("go")
                return c

            await k.start()
            get, quiescent = k.backend.get, k.backend.wait_quiescent
            lost: set[str] = set()

            async def get_lost(run_id, **kw):
                r = await get(run_id, **kw)
                return dict(r, trimmed=True, output=None) if run_id in lost else r

            async def quiescent_lost(run_id):
                r = await quiescent(run_id)
                return dict(r, trimmed=True, output=None) if run_id in lost else r

            k.backend.get, k.backend.wait_quiescent = get_lost, quiescent_lost
            try:
                cases = [(f"python-lost-call-{catches}", "lost-call", catches,
                          lambda id, catches=catches: _call_id(id, PLAN_CALL + "lost-pay", catches, 0), "call")
                         for catches in (False, True)]
                cases.append(("python-lost-child", "lost-parent", None,
                              lambda id: _call_id(id, "kairo.workflow/lost-kid", None, 0), "child workflow"))
                for id, name, input, call_of, what in cases:
                    with self.subTest(id=id):
                        with self.assertRaises(Suspended):
                            await k.run(name, input, id=id)
                        before, children = list(made), await k.children(id)
                        lost.add(call_of(id))
                        with self.assertRaises(ResultLostError) as e:
                            await k.run(name, input, id=id)
                        err = e.exception
                        self.assertIsInstance(err, Suspended)
                        self.assertEqual((err.of_call, err.run_id, err.workflow), (True, call_of(id), id), str(err))
                        self.assertIn(f"{what} {call_of(id)} of workflow {id}: its result is lost", str(err))
                        self.assertEqual((await get(id))["status"], "running", "the workflow was failed for a lost result")
                        self.assertEqual(made, before, "the call was made again")
                        self.assertEqual(await k.children(id), children)
                        reports = [x for x in stuck if call_of(id) in x]
                        self.assertTrue(reports, stuck)
                        for want in (f"workflow {id}", call_of(id), "kairo no longer keeps its result", "not made again", "not failed"):
                            self.assertIn(want, reports[-1])
                        await k.cancel(id)
                own = "python-lost-own"
                self.assertEqual(await k.run("lost-kid", None, id=own), "kid")
                lost.add(own)
                with self.assertRaises(ResultLostError) as e:
                    await k.result(own)
                self.assertEqual((e.exception.of_call, e.exception.run_id, e.exception.workflow), (False, own, None))
            finally:
                await k.close()

        asyncio.run(main())

    def test_suspend_over_kairod(self) -> None:
        async def main() -> None:
            if await self.backend() is not None:
                self.skipTest("kairod only")
            wakes: list[int] = []

            async def wake(at: int) -> None:
                wakes.append(at)

            k = Kairo(self.url, worker=self.sock, mode="suspend", wake=wake)
            calls = 0

            @k.action("suspend-upper", effect="unprotected")
            async def upper(value, ctx):
                nonlocal calls
                await asyncio.sleep(0.04)
                calls += 1
                return value.upper()

            @k.workflow("suspend-job")
            async def job(ctx, value):
                out = await ctx.call("suspend-upper", value)
                # kairod has no injectable clock: the timer is long enough that the
                # early-tick checks below come before it is due on a loaded machine (issue #89).
                await ctx.sleep(1.5)
                return out

            await k.start()
            began = time.monotonic()
            with self.assertRaises(Suspended):
                await k.run("suspend-job", "hi", id="python-kairod-suspend")
            self.assertGreaterEqual(time.monotonic() - began, 0.035)
            self.assertEqual(calls, 1)
            self.assertTrue(wakes and wakes[-1] > int(time.time() * 1000))
            deadline = await k.tick()
            self.assertEqual(deadline, wakes[-1])
            await asyncio.sleep(max(0, deadline / 1000 - time.time()) + 0.04)
            for _ in range(50):
                await k.tick()
                try:
                    self.assertEqual(await k.result("python-kairod-suspend"), "HI")
                    break
                except Suspended:
                    await asyncio.sleep(0.01)
            else:
                self.fail("workflow did not finish after its timer")
            self.assertEqual(calls, 1)
            await k.close()

        asyncio.run(main())

    def test_stopped_drives_are_not_claimed_again_in_the_tick_over_kairod(self) -> None:
        """Suspend mode over kairod: a drive that stops for good (a call's
        lost result, a call-id rule version unknown here, ADR 0101; a replay
        that left its record, ADR 0084) is released not to be claimed again
        until something happens to the workflow. A tick with such workflows
        returns, claims each once (run.stuck once each), and completes another
        workflow; they stay running, and no call is made again. A submission
        of the id with its drive makes one ready again, for one claim; cancel
        cancels it. (kairod does not check requests: ADR 0099's refusals do
        not come from it.)"""

        async def main() -> None:
            if await self.backend() is not None:
                self.skipTest("kairod only")
            from kairo_sdk.callrule import CALL_ID_RULE_KEY, CallIdRuleError
            from kairo_sdk.observe import RUN_STUCK
            from kairo_sdk.workflow import PLAN_CALL, PLAN_WORKFLOW, ResultLostError, _call_id, _workflow_input

            stuck: dict[str, int] = {}

            def observe(o) -> None:
                if o.kind == RUN_STUCK:
                    stuck[o.run_id] = stuck.get(o.run_id, 0) + 1

            k = Kairo(self.url, worker=self.sock, mode="suspend", observe=observe)
            made = {"pay": 0, "a": 0, "b": 0}
            left = False  # the divergent workflow's replay leaves its record

            @k.action("spin-pay")
            def pay(x, ctx):
                made["pay"] += 1
                return "paid"

            @k.action("spin-a")
            def a(x, ctx):
                made["a"] += 1
                return "a"

            @k.action("spin-b")
            def b(x, ctx):
                made["b"] += 1
                return "b"

            @k.action("spin-echo", effect="unprotected")
            def echo(x, ctx):
                return x

            @k.workflow("spin-lost")
            async def lost_wf(ctx, x):
                await ctx.call("spin-pay", x)
                return await ctx.wait_for("go")

            @k.workflow("spin-rule")
            async def rule_wf(ctx, x):
                return await ctx.call("spin-echo", x)

            @k.workflow("spin-div")
            async def div_wf(ctx, x):
                await ctx.call("spin-b" if left else "spin-a", x)
                return await ctx.wait_for("go")

            @k.workflow("spin-ok")
            async def ok_wf(ctx, x):
                return await ctx.call("spin-echo", x)

            await k.start()
            claims = DriveClaims(k.backend)
            lost, rule, div, ok = "python-spin-lost", "python-spin-rule", "python-spin-div", "python-spin-ok"
            gone: set[str] = set()
            get, quiescent = k.backend.get, k.backend.wait_quiescent

            async def get_lost(run_id, **kw):
                r = await get(run_id, **kw)
                return dict(r, trimmed=True, output=None) if run_id in gone else r

            async def quiescent_lost(run_id):
                r = await quiescent(run_id)
                return dict(r, trimmed=True, output=None) if run_id in gone else r

            k.backend.get, k.backend.wait_quiescent = get_lost, quiescent_lost

            def start(name: str, id: str, x, drive: int = 0, **kw):
                """Starts workflow id, or (drive) submits it again with its
                drive: ready to be claimed by a tick."""
                return k.backend.run(PLAN_WORKFLOW, dict(_workflow_input(name, k._current_version(name), x), **kw), run_id=id,
                                     vars={"started_at": int(time.time() * 1000)}, workflow=name, drive=drive)

            try:
                # Their calls made and settled (which makes a workflow ready
                # again, once): then the result of lost's is lost, and div's
                # replay leaves its record.
                for name, id in (("spin-lost", lost), ("spin-div", div)):
                    with self.assertRaises(Suspended):
                        await k.run(name, "x", id=id)
                gone.add(_call_id(lost, PLAN_CALL + "spin-pay", "x", 0))
                left = True
                await start("spin-lost", lost, "x", drive=1)
                await start("spin-div", div, "x", drive=1)
                await start("spin-rule", rule, "z", **{CALL_ID_RULE_KEY: 2})
                await start("spin-ok", ok, "y")
                before = dict(claims.n)
                await k.tick()
                self.assertEqual(claims.since(before, lost, rule, div, ok), {lost: 1, rule: 1, div: 1, ok: 1})
                self.assertEqual(stuck, {lost: 1, rule: 1, div: 1})
                self.assertEqual(await k.result(ok), "y")
                self.assertEqual(made, {"pay": 1, "a": 1, "b": 0})
                for id in (lost, rule, div):
                    self.assertEqual((await get(id))["status"], "running", id)

                # Something happens to each: its id submitted with its drive
                # (run): claimed once more, by the run or by the next tick.
                before = dict(claims.n)
                with self.assertRaises(ResultLostError):
                    await k.run("spin-lost", "x", id=lost)
                with self.assertRaises(CallIdRuleError):
                    await k.run("spin-rule", "z", id=rule)  # refused before its drive; the tick claims it
                with self.assertRaises(Suspended):
                    await k.run("spin-div", "x", id=div)
                await k.tick()
                self.assertEqual(claims.since(before, lost, rule, div), {lost: 1, rule: 1, div: 1})
                self.assertEqual(stuck, {lost: 2, rule: 2, div: 2})
                before = dict(claims.n)
                await k.tick()
                self.assertEqual(claims.since(before, lost, rule, div), {lost: 0, rule: 0, div: 0})
                self.assertEqual(made, {"pay": 1, "a": 1, "b": 0}, "a call was made again")

                for id in (lost, rule, div):
                    await k.cancel(id)
                    self.assertEqual((await get(id))["status"], "cancelled", id)
            finally:
                await k.close()

        asyncio.run(main())

    def test_explicit_workflow_retry_is_claimed_again_over_kairod(self) -> None:
        """Suspend mode over kairod: a workflow that raises WorkflowRetryError
        is released to be claimed again at once (ADR 0063): driven by its
        run, the next tick takes it up; claimed by a tick, the same tick
        claims it again. It completes on its second drive."""

        async def main() -> None:
            if await self.backend() is not None:
                self.skipTest("kairod only")
            from kairo_sdk import WorkflowRetryError
            from kairo_sdk.workflow import PLAN_WORKFLOW, _workflow_input

            k = Kairo(self.url, worker=self.sock, mode="suspend")
            drives: dict[str, int] = {}

            @k.action("rspin-echo", effect="unprotected")
            def echo(x, ctx):
                return x

            @k.workflow("rspin-retry")
            async def retry(ctx, x):
                drives[x] = drives.get(x, 0) + 1
                if drives[x] == 1:
                    raise WorkflowRetryError(f"{x}: not yet")
                return await ctx.call("rspin-echo", x)

            await k.start()
            claims = DriveClaims(k.backend)
            by_run, by_tick = "python-rspin-run", "python-rspin-tick"
            try:
                with self.assertRaises(Suspended):
                    await k.run("rspin-retry", "run", id=by_run)
                await k.tick()
                self.assertEqual((drives.get("run"), claims.n.get(by_run)), (2, 2))
                self.assertEqual(await k.result(by_run), "run")

                await k.backend.run(PLAN_WORKFLOW, _workflow_input("rspin-retry", k._current_version("rspin-retry"), "tick"),
                                    run_id=by_tick, vars={"started_at": int(time.time() * 1000)}, workflow="rspin-retry")
                await k.tick()
                self.assertEqual((drives.get("tick"), claims.n.get(by_tick)), (2, 2))
                self.assertEqual(await k.result(by_tick), "tick")
            finally:
                await k.close()

        asyncio.run(main())

    def test_stopped_drive_is_not_ready_again_in_wait_mode_over_kairod(self) -> None:
        """Wait mode over kairod: a drive that stops for good (a call's lost
        result) is released not to be claimed again until something happens
        to the workflow. After another workflow, run after it, completed, it
        was claimed once (run.stuck once), and a claim of any ready workflow
        of the process (as a resident claim loop, or another process's tick,
        makes) does not take it. It stays running, the call is not made
        again; a run of its id claims it once more; cancel cancels it."""

        async def main() -> None:
            if await self.backend() is not None:
                self.skipTest("kairod only")
            from kairo_sdk.observe import RUN_STUCK
            from kairo_sdk.workflow import PLAN_CALL, ResultLostError, _call_id

            stuck: dict[str, int] = {}
            made = {"pay": 0}

            def observe(o) -> None:
                if o.kind == RUN_STUCK:
                    stuck[o.run_id] = stuck.get(o.run_id, 0) + 1

            # What the processes warn of: a stopped drive is not logged as a
            # retry.
            warned: list[str] = []

            class Warned(logging.Handler):
                def emit(self, record: logging.LogRecord) -> None:
                    warned.append(record.getMessage())

            log = logging.getLogger("kairo.test.wspin")
            log.propagate = False
            log.addHandler(Warned())

            def process(mode: str) -> Kairo:
                k = Kairo(self.url, worker=self.sock, mode=mode, observe=observe, logger=log)

                @k.action("wspin-pay")
                def pay(x, ctx):
                    made["pay"] += 1
                    return "paid"

                @k.action("wspin-echo", effect="unprotected")
                def echo(x, ctx):
                    return x

                @k.workflow("wspin-lost")
                async def lost_wf(ctx, x):
                    await ctx.call("wspin-pay", x)
                    return await ctx.wait_for("go")

                @k.workflow("wspin-ok")
                async def ok_wf(ctx, x):
                    return await ctx.call("wspin-echo", x)

                return k

            lost, ok = "python-wspin-lost", "python-wspin-ok"
            # Its call made and settled by another process (which makes the
            # workflow ready again, once), before its result is lost.
            first = process("suspend")
            await first.start()
            try:
                with self.assertRaises(Suspended):
                    await first.run("wspin-lost", "x", id=lost)
            finally:
                await first.close()
            k = process("wait")
            await k.start()
            claims = DriveClaims(k.backend)
            gone = {_call_id(lost, PLAN_CALL + "wspin-pay", "x", 0)}
            wait = k.backend.wait

            async def wait_lost(run_id):
                r = await wait(run_id)
                return dict(r, trimmed=True, output=None) if run_id in gone else r

            k.backend.wait = wait_lost
            try:
                with self.assertRaises(StoppedError) as e:
                    await k.run("wspin-lost", "x", id=lost)
                self.assertNotIn("transient", str(e.exception))
                self.assertEqual([m for m in warned if "retrying" in m], [])
                cause: BaseException | None = e.exception
                while cause is not None and not isinstance(cause, ResultLostError):
                    cause = cause.__cause__
                self.assertIsNotNone(cause, repr(e.exception))
                self.assertEqual(await k.run("wspin-ok", "y", id=ok), "y")
                self.assertEqual((claims.n.get(lost), claims.n.get(ok)), (1, 1))
                self.assertEqual(stuck, {lost: 1})
                probe = await k.backend.claim(k._supported_workflows())
                if probe is not None:
                    await k.backend.release(probe)
                self.assertIsNone(probe and probe["run"]["run_id"], "the stopped workflow is ready to be claimed again at once")
                self.assertEqual((await k.backend.get(lost))["status"], "running")
                self.assertEqual(made, {"pay": 1})

                with self.assertRaises(StoppedError):
                    await k.run("wspin-lost", "x", id=lost)
                self.assertEqual((claims.n.get(lost), stuck), (2, {lost: 2}))
                self.assertEqual(made, {"pay": 1}, "the call was made again")
                await k.cancel(lost)
                self.assertEqual((await k.backend.get(lost))["status"], "cancelled")
            finally:
                await k.close()

        asyncio.run(main())


@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime not found")
class EmbeddedWorkflowTest(WorkflowTest):
    """The same suite on the runtime embedded here, with SQLite (one file: a
    new backend on it is a new process)."""

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.wasm = build_wasm(cls.dir)
        cls.db = os.path.join(cls.dir, "embedded.db")

    async def backend(self):
        return await EmbeddedBackend.open(SQLiteStore(self.db), wasm=self.wasm)


@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime not found")
class ServerlessTest(unittest.TestCase):
    """Suspend mode: each invocation is a new process that goes as far as it
    can and returns; a scheduler's tick and a signal drive the workflow on."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-sdk-py-sl-")
        cls.wasm = build_wasm(cls.dir)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.dir, ignore_errors=True)

    def test_across_invocations(self) -> None:
        path = os.path.join(self.dir, "serverless.db")
        runs = {"llm": 0, "write": 0}

        async def invocation() -> Kairo:
            k = Kairo(backend=await EmbeddedBackend.open(SQLiteStore(path), wasm=self.wasm), mode="suspend")

            @k.action("llm", effect="unprotected")
            def llm(i, ctx):
                runs["llm"] += 1
                return i["q"].upper()

            @k.action("write")
            def write(i, ctx):
                runs["write"] += 1
                return f"wrote {i['v']}"

            @k.workflow("job")
            async def job(ctx, inp):
                a = await ctx.call("llm", {"q": inp["q"]})
                await ctx.sleep(0.3)
                w = await ctx.call("write", {"v": a})
                ok = await ctx.wait_for("approve")
                return {"a": a, "w": w, "by": ok["by"]}

            await k.start()
            return k

        async def main() -> None:
            k = await invocation()
            with self.assertRaises(Suspended):
                await k.run("job", {"q": "hi"}, id="sl-1")
            self.assertEqual(runs, {"llm": 1, "write": 0})
            await k.close()

            await asyncio.sleep(0.35)
            k = await invocation()
            await k.tick()
            self.assertEqual(runs, {"llm": 1, "write": 1})
            await k.close()

            k = await invocation()
            await k.signal("sl-1", "approve", {"by": "alice"})
            self.assertEqual(await k.run("job", {"q": "hi"}, id="sl-1"), {"a": "HI", "w": "wrote HI", "by": "alice"})
            self.assertEqual(runs, {"llm": 1, "write": 1}, "no call ran twice")
            await k.close()

        asyncio.run(main())


if __name__ == "__main__":
    unittest.main()
