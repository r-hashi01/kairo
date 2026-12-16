"""ADR 0101: a run keeps the call-id rule version it started with. A new
run's start record keeps version 1 (the JSON rule). A run without a version
goes on with this SDK's rule before ADR 0101, which is the JSON rule too: the
Python SDK drives it as it drives version 1. A run of a version it does not
know is not driven (call_id_rule_unknown): nothing of it is made, a replay
stops with a diagnosis, and its result can still be read. ResultLostError
tells a call's lost result from a workflow's own (ADR 0099; over kairod,
where results are lost, test_workflow.py).

On SQLite files and, with KAIRO_SDK_PG_DSN (and psycopg_pool), on
PostgreSQL, as test_identity.py: Python has no store in memory. Needs go
and wasmtime."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import threading
import unittest
from typing import Any

from kairo_sdk import CALL_ID_RULE_UNKNOWN, CallIdRuleError
from kairo_sdk.backend import EmbeddedBackend
from kairo_sdk.callrule import CALL_ID_RULE_KEY, check_call_id_rule
from kairo_sdk.observe import RUN_STUCK
from kairo_sdk.store import PostgresStore, SQLiteStore, StaleRunError, WorkflowRetryError
from kairo_sdk.workflow import (
    PLAN_CALL,
    Kairo,
    ResultLostError,
    Suspended,
    _call_id,
    _call_result,
    _done,
    _lost_call_result,
    _lost_run,
    _workflow_input,
)

try:
    from .test_identity import Clock, Counts, snapshot_tree
    from .test_workflow import HAS_GO, HAS_WASMTIME, build_wasm
except ImportError:  # discovered from tests/ as a top-level module
    from test_identity import Clock, Counts, snapshot_tree
    from test_workflow import HAS_GO, HAS_WASMTIME, build_wasm

# The same date as a Date (in TypeScript) and as its ISO string: under the
# JSON rule, both of the parallel calls are this string.
ISO = "1970-01-01T00:00:00.000Z"
STAMP = PLAN_CALL + "stamp"

# Start records of workflow pair, as JSON values: without a version (a run
# started before ADR 0101), of version 1, and the versions unknown here.
UNVERSIONED = {"workflow": "pair", "input": None}
V1 = {"workflow": "pair", "input": None, CALL_ID_RULE_KEY: 1}
UNKNOWN = {"v2": 2, "v0": 0, "string": "1", "true": True, "null": None}


class CallIdRuleVersionTest(unittest.TestCase):
    """The version a start record keeps, read as a JSON value."""

    def test_versions(self) -> None:
        """No version, and the number 1 however it is written, are rules this
        SDK has; any other value is a version unknown here."""
        for raw in ('{"workflow":"w","input":null}', '{"workflow":"w","input":null,"call_id_rule":1}',
                    '{"call_id_rule": 1.0, "workflow": "w"}', '{"workflow":"w","call_id_rule":1e0}'):
            with self.subTest(raw):
                check_call_id_rule("r", json.loads(raw))
        for v in ("0", "2", "-1", "1.5", '"1"', "true", "null", "[1]", "{}"):
            raw = '{"workflow": "w", "input": null, "call_id_rule": ' + v + "}"
            with self.subTest(raw):
                with self.assertRaises(CallIdRuleError) as e:
                    check_call_id_rule("r", json.loads(raw))
                self.assertEqual((e.exception.run_id, e.exception.kind), ("r", CALL_ID_RULE_UNKNOWN))
                self.assertIn(CALL_ID_RULE_UNKNOWN, str(e.exception))

    def test_new_start_records_keep_version_1(self) -> None:
        for w in (_workflow_input("w", "", None), _workflow_input("w", "v1", [1], True)):
            self.assertEqual(json.loads(json.dumps(w))[CALL_ID_RULE_KEY], 1, w)


class ResultLostTest(unittest.TestCase):
    """ResultLostError tells a workflow's own lost result from a call's."""

    def test_own_and_call(self) -> None:
        trimmed = {"status": "completed", "trimmed": True}
        own: list[ResultLostError] = []
        with self.assertRaises(ResultLostError) as e:
            _done("wf", trimmed)
        own.append(e.exception)
        own.append(_lost_run("wf", StaleRunError("gone")))
        for err in own:
            self.assertEqual((err.of_call, err.run_id, err.workflow), (False, "wf", None), err)
            self.assertIn("workflow wf: its own result is lost", str(err))
        call = "wf/0123456789abcdef01234567.0"
        cases = []
        with self.assertRaises(ResultLostError) as e:
            _call_result(call, STAMP, trimmed, "wf")
        cases.append((e.exception, "call"))
        with self.assertRaises(ResultLostError) as e:
            _call_result(call, "kairo.wait/go", trimmed, "wf")
        cases.append((e.exception, "wait"))
        # (A child's, as Kairo._run_child_as makes it of the child's own.)
        cases.append((_lost_call_result(call, "wf", "child workflow", "it finished, but kairo no longer keeps its result"), "child workflow"))
        for err, what in cases:
            self.assertEqual((err.of_call, err.run_id, err.workflow), (True, call, "wf"), err)
            self.assertIn(f"{what} {call} of workflow wf: its result is lost", str(err))
            self.assertIn("not failed", str(err))
            self.assertIn("not made again", str(err))


class _Order:
    """Numbers the handler runs: 1, 2, ... in the order they run."""

    def __init__(self) -> None:
        self.n = 0
        self._lock = threading.Lock()

    def next(self) -> int:
        with self._lock:
            self.n += 1
            return self.n


class CallIdRuleCases:
    """The cases, on a store of the class's kind (see IdentityCases)."""

    dir: str
    wasm: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.dir = tempfile.mkdtemp(prefix="kairo-sdk-py-callrule-")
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

    async def process(self, name: str, mode: str = "suspend", **kw: Any) -> Kairo:
        b = await EmbeddedBackend.open(await self.open_store(name), wasm=self.wasm, **kw)
        return Kairo(backend=b, mode=mode)

    async def reader(self, name: str) -> Any:
        s = await self.open_store(name)
        await s.init()
        return s

    async def set_start(self, name: str, id: str, start: dict[str, Any]) -> None:
        """Writes run id's start record as start: as an SDK before ADR 0101,
        or one of a version unknown here, would have."""
        await self.sql(name, "UPDATE {p}run SET input = ? WHERE id = ?", (json.dumps(start), id))

    async def start_of(self, name: str, id: str) -> Any:
        row = await (await self.reader(name)).get(id)
        assert row is not None and row.input is not None
        return json.loads(row.input)

    async def outputs(self, name: str, id: str) -> dict[str, Any]:
        """The result each call of workflow id keeps, by the call's id."""
        tree = await (await self.reader(name)).tree(id) or []
        return {t.run.id: json.loads(t.run.output) if t.run.output is not None else None for t in tree if t.run.id != id}

    async def prepare_pair(self, name: str, id: str) -> None:
        """Workflow pair's run id stopped with the first of its two parallel
        calls (of the same input) recorded, its result "first"."""
        k0 = await self.process(name)

        @k0.action("stamp")
        def stamp(x: Any, ctx: Any) -> str:
            return "first"

        @k0.workflow("pair")
        async def pair(ctx: Any, _: Any) -> Any:
            await ctx.call("stamp", ISO)
            raise WorkflowRetryError("the process stops")

        await k0.start()
        try:
            with self.assertRaises(Suspended):  # type: ignore[attr-defined]
                await k0.run("pair", None, id=id)
        finally:
            await k0.close()

    async def pair_process(self, name: str, mode: str = "suspend", define: Any = None, **kw: Any) -> tuple[Kairo, Counts, list[str]]:
        """A process that has workflow pair: its two calls at once; and what
        define(k) declares."""
        stuck: list[str] = []
        k = await self.process(name, mode, observe=lambda o: stuck.append(o.error or "") if o.kind == RUN_STUCK else None, **kw)
        made = Counts()

        @k.action("stamp")
        def stamp(x: Any, ctx: Any) -> str:
            made.add(x)
            return "second"

        @k.workflow("pair")
        async def pair(ctx: Any, _: Any) -> Any:
            return list(await asyncio.gather(ctx.call("stamp", ISO), ctx.call("stamp", ISO)))

        if define is not None:
            define(k)
        await k.start()
        return k, made, stuck

    async def settle(self, k: Kairo) -> None:
        """Waits for what a tick or a call that settles started."""
        await k._settle()
        await asyncio.wait_for(asyncio.gather(*list(k._drives), *list(k._redrives), return_exceptions=True), 10)

    # ---- new runs keep version 1, and are driven with the JSON rule ----

    def test_new_runs_keep_version_1(self) -> None:
        """Every run started now keeps version 1 in its start record: a run,
        a child, a run attached to a parent from outside. A run of version 1
        is driven with the JSON rule: its two parallel calls of one input are
        the JSON rule's ids; the workflow's result is each call's kept
        result, in the order the workflow called them, whichever handler ran
        first."""
        self.run_async(self._new_runs)

    async def _new_runs(self) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name = "new"
        order = _Order()

        def define(k: Kairo) -> None:
            @k.action("count")
            def count(x: Any, ctx: Any) -> int:
                return order.next()

            @k.workflow("ordered")
            async def ordered(ctx: Any, _: Any) -> Any:
                return list(await asyncio.gather(ctx.call("count", 0), ctx.call("count", 0)))

            @k.workflow("outer")
            async def outer(ctx: Any, _: Any) -> Any:
                return await ctx.workflow("pair", None)

            @k.workflow("holder")
            async def holder(ctx: Any, _: Any) -> Any:
                return await ctx.wait_for("go")

        k, _, _ = await self.pair_process(name, define=define)
        try:
            tc.assertEqual(await k.run("pair", None, id="top"), ["second", "second"])
            tc.assertEqual(await k.run("outer", None, id="outer"), ["second", "second"])
            with tc.assertRaises(Suspended):
                await k.run("holder", None, id="holder")
            tc.assertEqual(await k.run("pair", None, id="attached", parent="holder"), ["second", "second"])
            child = _call_id("outer", "kairo.workflow/pair", None, 0)
            for id in ("top", "outer", child, "attached"):
                tc.assertEqual((await self.start_of(name, id))[CALL_ID_RULE_KEY], 1, id)
            tc.assertIs((await self.start_of(name, "attached"))["external_parent"], True)
            for id in ("top", child, "attached"):
                tc.assertEqual(await self.outputs(name, id), {_call_id(id, STAMP, ISO, 0): "second", _call_id(id, STAMP, ISO, 1): "second"}, id)
            got = await k.run("ordered", None, id="ordered")
            outs = await self.outputs(name, "ordered")
            ids = [_call_id("ordered", PLAN_CALL + "count", 0, i) for i in range(2)]
            tc.assertEqual(set(outs), set(ids))
            tc.assertEqual(got, [outs[ids[0]], outs[ids[1]]], "the results are not the calls' in the order they were called")
        finally:
            await k.close()

    # ---- runs without a version, and of version 1, are driven alike ----

    def test_unversioned_and_v1_runs_are_driven_with_the_json_rule(self) -> None:
        """A run without a version (started before ADR 0101) and one of
        version 1, each stopped with the first of its parallel calls
        recorded: a submission, a takeover of its expired drive (suspend and
        wait mode) and a replay find the recorded call by its JSON rule id
        (its own result), make the second once, and keep the start record as
        it is."""
        for case, start in (("unversioned", UNVERSIONED), ("v1", V1)):
            for how in ("run", "takeover-suspend", "takeover-wait", "replay"):
                with self.subTest(case=case, how=how):  # type: ignore[attr-defined]
                    self.run_async(lambda: self._driven(start, how))

    async def _driven(self, start: dict[str, Any], how: str) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name = f"driven-{hashlib.sha256((json.dumps(start) + how).encode()).hexdigest()[:10]}"
        id = "pair-1"
        await self.prepare_pair(name, id)
        await self.set_start(name, id, start)
        first, second = _call_id(id, STAMP, ISO, 0), _call_id(id, STAMP, ISO, 1)
        clock = Clock()
        clock.now += 10 * 60_000  # the stopped process's drive lease expired long ago
        k, made, stuck = await self.pair_process(name, "wait" if how == "takeover-wait" else "suspend", now=clock)
        try:
            if how == "replay":
                r = await k.replay(id)
                tc.assertEqual(r.outcome, "boundary", r)
                # The two calls are read in parallel: by id, whichever was
                # answered first.
                tc.assertEqual({c.run_id: (c.status, c.output) for c in r.calls}, {first: ("completed", "first"), second: ("missing", None)})
                tc.assertEqual(len(r.calls), 2, r.calls)
                tc.assertEqual(r.boundary.run_id if r.boundary else None, second)
                tc.assertEqual(made.m, {})
                return
            if how == "run":
                tc.assertEqual(await asyncio.wait_for(k.run("pair", None, id=id), 10), ["first", "second"])
            else:
                await k.tick()
                await self.settle(k)
                tc.assertEqual(await asyncio.wait_for(k.result(id), 10), ["first", "second"], stuck)
            tc.assertEqual(made.m, {ISO: 1})
            tc.assertEqual(await self.outputs(name, id), {first: "first", second: "second"})
            tc.assertEqual(await self.start_of(name, id), start, "the start record was written again")
        finally:
            await k.close()

    # ---- a version unknown here: not driven ----

    def test_unknown_version_is_not_joined(self) -> None:
        """A run of a version unknown here, stopped with one of its calls
        recorded (written to the store as a later SDK would): run and submit
        of its id, in wait and suspend mode, raise CallIdRuleError
        (call_id_rule_unknown) at once, and nothing of it changes, its drive
        lease included. result still waits for it (wait mode) or says it has
        not finished (suspend mode)."""
        for case, v in UNKNOWN.items():
            for how in ("run", "submit"):
                for mode in ("wait", "suspend"):
                    with self.subTest(case=case, how=how, mode=mode):  # type: ignore[attr-defined]
                        self.run_async(lambda: self._not_joined(v, how, mode))

    async def _not_joined(self, version: Any, how: str, mode: str) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name = f"unjoined-{hashlib.sha256((json.dumps(version) + how + mode).encode()).hexdigest()[:10]}"
        id = "pair-1"
        await self.prepare_pair(name, id)
        await self.set_start(name, id, dict(UNVERSIONED, **{CALL_ID_RULE_KEY: version}))
        k, made, stuck = await self.pair_process(name, mode)
        try:
            reader = await self.reader(name)
            before = await snapshot_tree(reader, id)
            with tc.assertRaises(CallIdRuleError) as e:
                if how == "submit":
                    await asyncio.wait_for(k.submit("pair", None, id=id), 10)
                else:
                    await asyncio.wait_for(k.run("pair", None, id=id), 10)
            tc.assertNotIsInstance(e.exception, Suspended)
            tc.assertEqual((e.exception.run_id, e.exception.kind), (id, CALL_ID_RULE_UNKNOWN))
            await self.settle(k)
            tc.assertEqual((made.m, stuck), ({}, []), "it was driven")
            tc.assertEqual(await snapshot_tree(reader, id), before, "a run of an unknown version was written")
            if mode == "suspend":
                with tc.assertRaises(Suspended):
                    await k.result(id)
            else:
                waiting = asyncio.ensure_future(k.result(id))
                done, _ = await asyncio.wait({waiting}, timeout=0.5)
                tc.assertEqual(done, set(), "result of a run that has not finished returned")
                waiting.cancel()
                await asyncio.gather(waiting, return_exceptions=True)
        finally:
            await k.close()

    def test_unknown_version_is_not_driven(self) -> None:
        """A run of a version unknown here, stopped with one of its calls
        recorded: a takeover of its expired drive (suspend and wait mode) and
        a drive on of it (a call that settles) do not drive it. Nothing is
        made, nothing of its tree but its drive lease changes, it is not
        failed, and it is reported (run.stuck) once with
        call_id_rule_unknown. A replay stops before evaluating it, with the
        diagnosis."""
        for case, v in UNKNOWN.items():
            for how in ("takeover-suspend", "takeover-wait", "redrive", "replay"):
                with self.subTest(case=case, how=how):  # type: ignore[attr-defined]
                    self.run_async(lambda: self._not_driven(v, how))

    async def _not_driven(self, version: Any, how: str) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name = f"unknown-{hashlib.sha256((json.dumps(version) + how).encode()).hexdigest()[:10]}"
        id = "pair-1"
        await self.prepare_pair(name, id)
        await self.set_start(name, id, dict(UNVERSIONED, **{CALL_ID_RULE_KEY: version}))
        clock = Clock()
        clock.now += 10 * 60_000  # its drive lease expired long ago
        mode = "wait" if how.endswith("wait") else "suspend"
        k, made, stuck = await self.pair_process(name, mode, now=clock)
        try:
            reader = await self.reader(name)
            before = (await snapshot_tree(reader, id)).without_drive()
            if how == "replay":
                r = await k.replay(id)
                tc.assertEqual((r.outcome, r.calls), ("boundary", []), r)
                assert r.boundary is not None and r.error is not None
                tc.assertEqual((r.boundary.run_id, r.boundary.kind, r.boundary.name, r.boundary.status), (id, "workflow", "pair", CALL_ID_RULE_UNKNOWN))
                tc.assertIsInstance(r.error, CallIdRuleError)
                tc.assertEqual(stuck, [])
            else:
                if how == "redrive":
                    k._redrive(id)  # what a call of it that settles does
                else:
                    await k.tick()
                await self.settle(k)
                reports = [x for x in stuck if CALL_ID_RULE_UNKNOWN in x and id in x]
                tc.assertEqual(len(reports), 1, stuck)
            tc.assertEqual(made.m, {}, "a run of an unknown version made calls")
            tc.assertEqual((await snapshot_tree(reader, id)).without_drive(), before, "a run of an unknown version was written")
            tc.assertEqual((await k.backend.get(id))["status"], "running")
        finally:
            await k.close()

    def test_unknown_version_result_is_read(self) -> None:
        """A finished run of a version unknown here: its result is read
        (result, and run of the same request, which joins it), and so are its
        calls."""
        self.run_async(self._result_read)

    async def _result_read(self) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name, id = "unknown-finished", "pair-1"
        k, _, _ = await self.pair_process(name)
        try:
            tc.assertEqual(await k.run("pair", None, id=id), ["second", "second"])
            await self.set_start(name, id, dict(UNVERSIONED, **{CALL_ID_RULE_KEY: 2}))
            tc.assertEqual(await k.result(id), ["second", "second"])
            tc.assertEqual(await k.run("pair", None, id=id), ["second", "second"])
            tc.assertEqual(len(await k.children(id)), 2)
        finally:
            await k.close()

    def test_child_is_judged_by_its_own_record(self) -> None:
        """A child workflow runs with the version of its own start record,
        not its parent's: a child of a version unknown here under a parent of
        version 1 stops the parent's drive (an error both a Suspended and the
        child's CallIdRuleError); the parent is not failed, the child is not
        driven, and nothing but the drive lease changes. A child without a
        version under a parent of version 1 is driven: its call made once.
        (What is counted is the call's effect, not the child's function: a
        function may be evaluated by more than one drive, and gives its
        effects once.)"""
        for child_version in (2, None):
            with self.subTest(child=child_version):  # type: ignore[attr-defined]
                self.run_async(lambda: self._child(child_version))

    def test_finished_child_of_unknown_version_gives_its_result(self) -> None:
        """A child of a version unknown here that finished: its parent's
        replay takes its result as it is."""
        self.run_async(self._finished_child)

    async def _finished_child(self) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name, parent = "finished-child", "parent-1"
        k = await self.process(name)
        ran = Counts()

        @k.workflow("parent")
        async def parent1(ctx: Any, _: Any) -> Any:
            c = await ctx.workflow("child", None)
            await ctx.wait_for("go")
            return c

        @k.workflow("child")
        async def child1(ctx: Any, _: Any) -> Any:
            ran.add("child")
            return "done"

        await k.start()
        try:
            with tc.assertRaises(Suspended):
                await k.run("parent", None, id=parent)
            child = _call_id(parent, "kairo.workflow/child", None, 0)
            await self.set_start(name, child, {"workflow": "child", "input": None, CALL_ID_RULE_KEY: 2})
            await k.signal(parent, "go")
            await k.tick()
            await self.settle(k)
            tc.assertEqual(await k.result(parent), "done")
            tc.assertEqual(ran.m, {"child": 1})
        finally:
            await k.close()

    async def _child(self, version: Any) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name, parent = f"child-{version}", "parent-1"
        k0 = await self.process(name)

        @k0.workflow("parent")
        async def parent0(ctx: Any, _: Any) -> Any:
            return await ctx.workflow("child", None)

        @k0.workflow("child")
        async def child0(ctx: Any, _: Any) -> Any:
            raise WorkflowRetryError("the process stops")

        await k0.start()
        try:
            with tc.assertRaises(Suspended):
                await k0.run("parent", None, id=parent)
        finally:
            await k0.close()
        child = _call_id(parent, "kairo.workflow/child", None, 0)
        tc.assertEqual((await self.start_of(name, parent))[CALL_ID_RULE_KEY], 1)
        start: dict[str, Any] = {"workflow": "child", "input": None}
        if version is not None:
            start[CALL_ID_RULE_KEY] = version
        await self.set_start(name, child, start)

        clock = Clock()
        clock.now += 10 * 60_000  # the stopped process's drive lease expired long ago
        k = await self.process(name, now=clock)
        ran, made = Counts(), Counts()

        @k.action("mark")
        def mark(x: Any, ctx: Any) -> str:
            made.add("mark")
            return "done"

        @k.workflow("parent")
        async def parent1(ctx: Any, _: Any) -> Any:
            return await ctx.workflow("child", None)

        @k.workflow("child")
        async def child1(ctx: Any, _: Any) -> Any:
            ran.add("child")
            return await ctx.call("mark", None)

        await k.start()
        try:
            reader = await self.reader(name)
            before = (await snapshot_tree(reader, parent)).without_drive()
            if version is None:
                tc.assertEqual(await k.run("parent", None, id=parent), "done")
                tc.assertEqual(made.m, {"mark": 1})
                return
            with tc.assertRaises(CallIdRuleError) as e:
                await k.run("parent", None, id=parent)
            tc.assertIsInstance(e.exception, Suspended)
            tc.assertEqual((e.exception.run_id, e.exception.kind), (child, CALL_ID_RULE_UNKNOWN))
            tc.assertEqual((ran.m, made.m), ({}, {}), "the child was driven")
            tc.assertEqual(((await k.backend.get(parent))["status"], (await k.backend.get(child))["status"]), ("running", "running"))
            tc.assertEqual((await snapshot_tree(reader, parent)).without_drive(), before, "the stopped drive changed the tree")
        finally:
            await k.close()


@unittest.skipUnless(HAS_GO and HAS_WASMTIME, "go or wasmtime not found")
class CallIdRuleTest(CallIdRuleCases, unittest.TestCase):
    """On SQLite: a file per database name."""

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

    def run_async(self, main: Any) -> None:
        asyncio.run(main())


DSN = os.environ.get("KAIRO_SDK_PG_DSN", "")

try:
    import psycopg_pool  # noqa: F401

    HAS_PSYCOPG = True
except ImportError:
    HAS_PSYCOPG = False


@unittest.skipUnless(HAS_GO and HAS_WASMTIME and HAS_PSYCOPG and DSN, "go, wasmtime, psycopg_pool or KAIRO_SDK_PG_DSN missing")
class CallIdRulePostgresTest(CallIdRuleCases, unittest.TestCase):
    """On PostgreSQL: tables under a prefix of their own per database name
    and case, through one pool a case; dropped when the case ends."""

    pool: Any = None
    prefixes: set[str]

    def prefix(self, name: str) -> str:
        h = hashlib.sha256(f"{self.id()}/{name}".encode()).hexdigest()[:12]
        return f"kc{os.getpid()}_{h}_"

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
