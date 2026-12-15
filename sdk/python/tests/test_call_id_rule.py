"""ADR 0100: a run keeps the call-id rule it started with. A new run's start
record keeps rule version 1 (the JSON rule); a run without a version is
driven with the rule of the SDK family that wrote its start record, read
from the record's original text as the store keeps it. The Python SDK has
the JSON rule only: it drives version 1 and the Go and Python families, and
refuses the TypeScript family (call_id_rule_unsupported), a family it cannot
tell and a version it does not know (call_id_rule_unknown), in a drive, a
join and a replay, writing nothing. A call whose result is lost does not
fail its workflow, and is not made again (ResultLostError, of a call or of
a workflow's own).

The start records the released SDKs (v0.1.0 to v0.6.1) wrote are
sdk/testdata/start-records.jsonl, made by running each tag's code.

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
import unittest
import unittest.mock
from typing import Any

from kairo_sdk import CALL_ID_RULE_UNKNOWN, CALL_ID_RULE_UNSUPPORTED, CallIdRuleError
from kairo_sdk.backend import EmbeddedBackend
from kairo_sdk.callrule import CALL_ID_RULE_KEY, FAMILY_JSON, FAMILY_TS, check_start_record, check_start_value, family_of
from kairo_sdk.identity import _members
from kairo_sdk.observe import RUN_STUCK
from kairo_sdk.store import PostgresStore, SQLiteStore, StaleRunError, WorkflowRetryError
from kairo_sdk.workflow import (
    PLAN_CALL,
    Kairo,
    ResultLostError,
    Suspended,
    WorkflowError,
    _call_id,
    _call_result,
    _done,
    _lost_run,
    _workflow_input,
)

try:
    from .test_identity import Clock, Counts, snapshot_tree
    from .test_workflow import HAS_GO, HAS_WASMTIME, REPO, build_wasm
except ImportError:  # discovered from tests/ as a top-level module
    from test_identity import Clock, Counts, snapshot_tree
    from test_workflow import HAS_GO, HAS_WASMTIME, REPO, build_wasm

START_RECORDS = os.path.join(REPO, "sdk", "testdata", "start-records.jsonl")

# A Date the TypeScript SDK's old rule keys as {} (its own keys), and its
# JSON text, the ISO string, that both of the parallel calls store.
ISO = "1970-01-01T00:00:00.000Z"
STAMP = PLAN_CALL + "stamp"

TS_RAW = '{"workflow":"pair","input":null}'
PY_RAW = '{"workflow": "pair", "input": null}'
GO_RAW = '{"input":null,"workflow":"pair"}'


def start_records() -> list[dict[str, Any]]:
    """The start records of the released SDKs. Lines end at "\n" only: the
    records keep U+2028 and U+2029 as they are."""
    with open(START_RECORDS, encoding="utf-8", newline="") as f:
        return [json.loads(line) for line in f.read().split("\n") if line]


class StartRecordTest(unittest.TestCase):
    """The family of a start record without a version, and the rule a start
    record gives (ADR 0100, decision 5)."""

    def test_released_start_records(self) -> None:
        """Every start record a released SDK wrote is read as the family that
        wrote it; the TypeScript family's is refused here, the others' are
        driven with the JSON rule."""
        rows = start_records()
        self.assertEqual({r["sdk"] for r in rows}, {"ts", "go", "python"})
        self.assertEqual({r["family"] for r in rows}, {FAMILY_TS, FAMILY_JSON})
        for r in rows:
            with self.subTest(sdk=r["sdk"], version=r["version"], variant=r["variant"]):
                raw = r["raw"]
                self.assertNotIn(CALL_ID_RULE_KEY, json.loads(raw), "a record from before ADR 0100 has no version")
                self.assertEqual(family_of(raw), r["family"], raw)
                if r["family"] == FAMILY_TS:
                    with self.assertRaises(CallIdRuleError) as e:
                        check_start_record("r", raw)
                    self.assertEqual((e.exception.kind, e.exception.run_id), (CALL_ID_RULE_UNSUPPORTED, "r"))
                else:
                    check_start_record("r", raw)

    def test_the_original_text_tells_the_family(self) -> None:
        """Read back and written again, a record is another family's: the
        family is read from the text the store keeps."""
        for raw in (PY_RAW, '{"workflow": "w", "input": [1, 2], "version": "v1", "external_parent": true}'):
            again = json.dumps(json.loads(raw), separators=(",", ":"))
            self.assertEqual((family_of(raw), family_of(again)), (FAMILY_JSON, FAMILY_TS), raw)
        again = json.dumps(json.loads(TS_RAW))
        self.assertEqual((family_of(TS_RAW), family_of(again)), (FAMILY_TS, FAMILY_JSON))

    def test_normalized_records_are_of_no_family(self) -> None:
        """A record moved to a store that reads it back and writes it again
        (PostgreSQL's JSONB: keys sorted, a space after each colon) starts as
        Go's would, but with a space: it is of no family, not the JSON one
        (the TypeScript SDK may have written it)."""
        for r in start_records():
            normalized = json.dumps(json.loads(r["raw"]), sort_keys=True)
            with self.subTest(sdk=r["sdk"], version=r["version"], variant=r["variant"]):
                self.assertIsNone(family_of(normalized), normalized)
                with self.assertRaises(CallIdRuleError) as e:
                    check_start_record("r", normalized)
                self.assertEqual(e.exception.kind, CALL_ID_RULE_UNKNOWN)

    def test_versions(self) -> None:
        """Version 1, the JSON integer, is the JSON rule whatever the shape of
        the record; any other value is a version unknown here."""
        for raw in ('{"workflow":"w","input":null,"call_id_rule":1}', '{"workflow": "w", "input": null, "call_id_rule": 1}',
                    '{"call_id_rule":1,"input":null,"workflow":"w"}', '  {"x": 0, "call_id_rule" : 1 }'):
            with self.subTest(raw):
                check_start_record("r", raw)
        for v in ("0", "2", "-1", "1.0", "1e0", '"1"', "true", "null", "[1]", "{}"):
            raw = '{"workflow": "w", "input": null, "call_id_rule": ' + v + "}"
            with self.subTest(raw):
                with self.assertRaises(CallIdRuleError) as e:
                    check_start_record("r", raw)
                self.assertEqual(e.exception.kind, CALL_ID_RULE_UNKNOWN)

    def test_families_that_cannot_be_told(self) -> None:
        for raw in (None, "", "null", "[]", '"w"', "{}", " " + PY_RAW, '{"version":"v1","workflow":"w","input":null}',
                    '{"workflow" : "w", "input": null}', '{ "workflow": "w", "input": null}', "{\n" + GO_RAW[1:], "{not json"):
            with self.subTest(raw):
                if raw is not None:
                    self.assertIsNone(family_of(raw), raw)
                with self.assertRaises(CallIdRuleError) as e:
                    check_start_record("r", raw)
                self.assertEqual(e.exception.kind, CALL_ID_RULE_UNKNOWN, raw)

    def test_new_start_records_keep_version_1(self) -> None:
        for w in (_workflow_input("w", "", None), _workflow_input("w", "v1", [1], True)):
            raw = json.dumps(w)  # as the embedded runtime writes it
            self.assertEqual(_members(raw)[CALL_ID_RULE_KEY], "1", raw)  # type: ignore[index]
            check_start_record("r", raw)
            check_start_value("r", json.loads(raw))

    def test_kairod_value(self) -> None:
        """Over kairod the start record is a value only: version 1 is driven;
        any other, and none (no text to tell the family by), are not."""
        check_start_value("r", {"workflow": "w", "input": None, CALL_ID_RULE_KEY: 1})
        for v in ({"workflow": "w", "input": None}, {"workflow": "w", CALL_ID_RULE_KEY: True}, {"workflow": "w", CALL_ID_RULE_KEY: 1.0},
                  {"workflow": "w", CALL_ID_RULE_KEY: 2}, None, [1]):
            with self.subTest(v):
                with self.assertRaises(CallIdRuleError) as e:
                    check_start_value("r", v)
                self.assertEqual(e.exception.kind, CALL_ID_RULE_UNKNOWN)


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
        with self.assertRaises(ResultLostError) as e:
            _done(call, trimmed, workflow="wf")
        cases.append((e.exception, "child workflow"))
        for err, what in cases:
            self.assertEqual((err.of_call, err.run_id, err.workflow), (True, call, "wf"), err)
            self.assertIn(f"{what} {call} of workflow wf: its result is lost", str(err))
            self.assertIn("not failed", str(err))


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

    async def dump(self, name: str) -> list[tuple[Any, ...]]:
        raise NotImplementedError

    def run_async(self, main: Any) -> None:
        raise NotImplementedError

    async def process(self, name: str, mode: str = "suspend", **kw: Any) -> Kairo:
        b = await EmbeddedBackend.open(await self.open_store(name), wasm=self.wasm, **kw)
        return Kairo(backend=b, mode=mode)

    async def set_input(self, name: str, id: str, raw: str) -> None:
        """Writes run id's start record as raw: as an SDK before ADR 0100 (or
        another writer) left it."""
        await self.sql(name, "UPDATE {p}run SET input = ? WHERE id = ?", (raw, id))

    async def rename(self, name: str, old: str, new: str) -> None:
        """Gives run old (and what is of it) the id new."""
        await self.sql(name, "UPDATE {p}run SET id = ? WHERE id = ?", (new, old))
        for t in ("event", "timer", "lease"):
            await self.sql(name, f"UPDATE {{p}}{t} SET run = ? WHERE run = ?", (new, old))

    async def raw_input(self, name: str, id: str) -> str:
        s = await self.open_store(name)
        await s.init()
        row = await s.get(id)
        assert row is not None and row.input is not None
        return row.input

    async def prepare_pair(self, name: str, id: str, recorded: str) -> None:
        """Workflow pair's run id stopped with one of its two parallel calls
        (a Date and the same date's ISO string) recorded: "s" (the ISO
        string's, its id the same under both rules) or "d" (the Date's, its
        id the TypeScript SDK's old one: the canon {}). Its start record is
        rewritten after."""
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
        if recorded == "d":
            await self.rename(name, _call_id(id, STAMP, ISO, 0), _call_id(id, STAMP, {}, 0))

    async def pair_process(self, name: str, mode: str = "suspend", **kw: Any) -> tuple[Kairo, Counts, list[str]]:
        """A process that has workflow pair: its two calls at once."""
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

        await k.start()
        return k, made, stuck

    def refused(self, e: BaseException, id: str, kind: str) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        tc.assertIsInstance(e, CallIdRuleError, repr(e))
        assert isinstance(e, CallIdRuleError)
        tc.assertEqual((e.run_id, e.kind), (id, kind), str(e))
        tc.assertIn(kind, str(e))

    # ---- refused: nothing of the run changes ----

    def test_typescript_family_is_refused(self) -> None:
        """A run the TypeScript SDK started before ADR 0100, stopped with one
        of its parallel calls recorded under the old rule: the Python SDK
        does not have that rule. A submission of it (wait and suspend mode),
        a takeover of its expired drive and a replay are refused with
        call_id_rule_unsupported; nothing is made or written, and it is not
        failed (a TypeScript process may still drive it)."""
        for recorded in ("s", "d"):
            for how in ("run-suspend", "run-wait", "submit", "takeover", "replay"):
                with self.subTest(recorded=recorded, how=how):  # type: ignore[attr-defined]
                    self.run_async(lambda: self._refused(TS_RAW, CALL_ID_RULE_UNSUPPORTED, recorded, how))

    def test_unknown_rules_are_refused(self) -> None:
        """A start record whose family cannot be told, or of a rule version
        unknown here, is refused with call_id_rule_unknown: driven by no SDK."""
        raws = {
            "no-family": '{"version":"","workflow":"pair","input":null}',
            "rewritten": '{\n  "workflow": "pair",\n  "input": null\n}',
            "jsonb": '{"input": null, "workflow": "pair"}',
            "version-2": '{"workflow": "pair", "input": null, "call_id_rule": 2}',
            "version-0": '{"workflow":"pair","input":null,"call_id_rule":0}',
            "version-true": '{"workflow": "pair", "input": null, "call_id_rule": true}',
        }
        for case, raw in raws.items():
            for how in ("run-suspend", "takeover", "replay"):
                with self.subTest(case=case, how=how):  # type: ignore[attr-defined]
                    self.run_async(lambda: self._refused(raw, CALL_ID_RULE_UNKNOWN, "s", how))

    async def _refused(self, raw: str, kind: str, recorded: str, how: str) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name = f"refused-{hashlib.sha256((raw + recorded + how).encode()).hexdigest()[:10]}"
        id = "pair-1"
        await self.prepare_pair(name, id, recorded)
        await self.set_input(name, id, raw)
        clock = Clock()
        if how == "takeover":
            clock.now += 10 * 60_000  # its drive lease expired long ago
        k, made, stuck = await self.pair_process(name, "wait" if how == "run-wait" else "suspend", now=clock)
        try:
            before = await self.dump(name)
            if how in ("run-suspend", "run-wait", "submit"):
                with tc.assertRaises(CallIdRuleError) as e:
                    if how == "submit":
                        await k.submit("pair", None, id=id)
                    else:
                        await asyncio.wait_for(k.run("pair", None, id=id), 10)
                self.refused(e.exception, id, kind)
            elif how == "takeover":
                await k.tick()
                tc.assertTrue(stuck and kind in stuck[-1] and id in stuck[-1], f"the refusal is not reported as stuck: {stuck}")
            else:
                r = await k.replay(id)
                tc.assertEqual((r.outcome, r.calls), ("boundary", []), r)
                assert r.boundary is not None
                tc.assertEqual((r.boundary.run_id, r.boundary.kind, r.boundary.name, r.boundary.status), (id, "workflow", "pair", kind))
                assert r.error is not None
                self.refused(r.error, id, kind)
            tc.assertEqual(made.m, {}, "a refused run made calls")
            tc.assertEqual(await self.dump(name), before, "a refusal changed the store")
            tc.assertEqual((await k.backend.get(id))["status"], "running")
        finally:
            await k.close()

    def test_child_is_judged_by_its_own_record(self) -> None:
        """A child workflow runs with the rule of its own start record, not
        its parent's: a TypeScript family child under a version 1 parent
        stops the parent's drive (call_id_rule_unsupported), which is not
        failed; the child is not driven, and nothing but the drive lease
        changes."""
        self.run_async(self._child)

    async def _child(self) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name, parent = "child", "parent-1"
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
        check_start_record(parent, await self.raw_input(name, parent))  # version 1
        await self.set_input(name, child, '{"workflow":"child","input":null}')

        clock = Clock()
        clock.now += 10 * 60_000  # the stopped process's drive lease expired long ago
        k = await self.process(name, now=clock)
        ran = Counts()

        @k.workflow("parent")
        async def parent1(ctx: Any, _: Any) -> Any:
            return await ctx.workflow("child", None)

        @k.workflow("child")
        async def child1(ctx: Any, _: Any) -> Any:
            ran.add("child")
            return "done"

        await k.start()
        try:
            store = await self.open_store(name)
            await store.init()
            before = (await snapshot_tree(store, parent)).without_drive()
            with tc.assertRaises(CallIdRuleError) as e:
                await k.run("parent", None, id=parent)
            tc.assertIsInstance(e.exception, Suspended)
            self.refused(e.exception, child, CALL_ID_RULE_UNSUPPORTED)
            tc.assertEqual(ran.m, {}, "the child was driven")
            tc.assertEqual(((await k.backend.get(parent))["status"], (await k.backend.get(child))["status"]), ("running", "running"))
            tc.assertEqual((await snapshot_tree(store, parent)).without_drive(), before, "the stopped drive changed the tree")
        finally:
            await k.close()

    def test_rows_before_generations_refuse_without_writing(self) -> None:
        """A run refused whose rows were made before generations (ADR 0097)
        is not given one, nor anything else, on any way it is taken up: a
        submission of it (suspend and wait mode), a sweep of its expired
        drive lease (suspend and wait mode), and a drive on of it (a call
        that settles, a signal, a child's lost step: suspend and wait mode).
        The whole store, every column of every row, is the same before and
        after."""
        raws = {"ts": (TS_RAW, CALL_ID_RULE_UNSUPPORTED), "no-family": (' ' + PY_RAW, CALL_ID_RULE_UNKNOWN),
                "version-2": ('{"workflow": "pair", "input": null, "call_id_rule": 2}', CALL_ID_RULE_UNKNOWN)}
        for case, (raw, kind) in raws.items():
            for how in ("run-suspend", "run-wait", "submit", "sweep-suspend", "sweep-wait", "redrive-suspend", "redrive-wait"):
                with self.subTest(case=case, how=how):  # type: ignore[attr-defined]
                    self.run_async(lambda: self._before_generations(raw, kind, how))

    async def _before_generations(self, raw: str, kind: str, how: str) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name = f"oldgen-{hashlib.sha256((raw + how).encode()).hexdigest()[:10]}"
        id = "pair-1"
        await self.prepare_pair(name, id, "s")
        await self.set_input(name, id, raw)
        # As an SDK before ADR 0097 left them: no generations.
        await self.sql(name, "UPDATE {p}run SET generation = NULL, parent_generation = NULL")
        for t in ("lease", "timer"):
            await self.sql(name, f"UPDATE {{p}}{t} SET generation = NULL")
        clock = Clock()
        if how.startswith("sweep"):
            clock.now += 10 * 60_000  # its drive lease expired long ago
        mode = how.rsplit("-", 1)[1] if how != "submit" else "suspend"
        k, made, stuck = await self.pair_process(name, mode, now=clock)
        try:
            reader = await self.open_store(name)
            await reader.init()
            tree = await reader.tree(id) or []
            tc.assertTrue(len(tree) == 2 and all(not t.run.generation for t in tree), "the rows have generations")
            before = await self.dump(name)
            if how.startswith("run") or how == "submit":
                with tc.assertRaises(CallIdRuleError) as e:
                    if how == "submit":
                        await k.submit("pair", None, id=id)
                    else:
                        await asyncio.wait_for(k.run("pair", None, id=id), 10)
                self.refused(e.exception, id, kind)
            else:
                if how.startswith("sweep"):
                    await k.tick()
                else:
                    # What a call that settles (suspend mode) or a child's
                    # lost step (wait mode) does: drives the workflow on.
                    k._redrive(id)
                    await k._settle()
                # Wait mode: the drives the sweep started in the background.
                await asyncio.wait_for(asyncio.gather(*list(k._drives), return_exceptions=True), 10)
                tc.assertTrue(any(kind in x and id in x for x in stuck), f"the refusal is not reported as stuck: {stuck}")
            tc.assertEqual(made.m, {}, "a refused run made calls")
            tc.assertEqual(await self.dump(name), before, "a refusal changed the store")
        finally:
            await k.close()

    # ---- driven with the JSON rule ----

    def test_json_families_are_driven(self) -> None:
        """A run started before ADR 0100 by the Go or the Python SDK, and one
        of version 1 (whatever the shape of its record), are driven with the
        JSON rule: the recorded call is taken for the first of the two calls
        (its own result), the second is made once; a replay reads them as
        the drive does."""
        for case, raw in (("python", PY_RAW), ("go", GO_RAW), ("v1-ts-shaped", '{"workflow":"pair","input":null,"call_id_rule":1}')):
            for how in ("run", "takeover", "replay"):
                with self.subTest(case=case, how=how):  # type: ignore[attr-defined]
                    self.run_async(lambda: self._driven(raw, how))

    async def _driven(self, raw: str, how: str) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name = f"driven-{hashlib.sha256((raw + how).encode()).hexdigest()[:10]}"
        id = "pair-1"
        await self.prepare_pair(name, id, "s")
        await self.set_input(name, id, raw)
        clock = Clock()
        clock.now += 10 * 60_000  # the stopped process's drive lease expired long ago
        k, made, stuck = await self.pair_process(name, now=clock)
        try:
            if how == "replay":
                r = await k.replay(id)
                tc.assertEqual(r.outcome, "boundary", r)
                tc.assertEqual([(c.run_id, c.status, c.output) for c in r.calls],
                               [(_call_id(id, STAMP, ISO, 0), "completed", "first"), (_call_id(id, STAMP, ISO, 1), "missing", None)])
                tc.assertEqual(made.m, {})
                return
            if how == "run":
                tc.assertEqual(await k.run("pair", None, id=id), ["first", "second"])
            else:
                await k.tick()
                tc.assertEqual(await k.result(id), ["first", "second"], stuck)
            tc.assertEqual(made.m, {ISO: 1})
            ids = sorted(c["run_id"] for c in await k.children(id))
            tc.assertEqual(ids, sorted([_call_id(id, STAMP, ISO, 0), _call_id(id, STAMP, ISO, 1)]))
            tc.assertEqual(await self.raw_input(name, id), raw, "the start record was written again")
        finally:
            await k.close()

    def test_new_runs_keep_version_1(self) -> None:
        """Every run started now keeps version 1 in its start record, as the
        store keeps it: one run, one attached to a parent from outside, a
        child; and they are driven with the JSON rule."""
        self.run_async(self._new_runs)

    async def _new_runs(self) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name = "new"
        k, made, _ = await self.pair_process(name)

        @k.workflow("outer")
        async def outer(ctx: Any, _: Any) -> Any:
            return await ctx.workflow("pair", None)

        try:
            tc.assertEqual(await k.run("pair", None, id="top"), ["second", "second"])
            tc.assertEqual(await k.run("outer", None, id="outer"), ["second", "second"])
            child = _call_id("outer", "kairo.workflow/pair", None, 0)
            for id in ("top", "outer", child):
                raw = await self.raw_input(name, id)
                tc.assertEqual(_members(raw)[CALL_ID_RULE_KEY], "1", raw)  # type: ignore[index]
            tc.assertEqual(sorted(c["run_id"] for c in await k.children("top")),
                           sorted([_call_id("top", STAMP, ISO, 0), _call_id("top", STAMP, ISO, 1)]))
        finally:
            await k.close()

    def test_externally_attached_run_keeps_version_1(self) -> None:
        self.run_async(self._attached)

    async def _attached(self) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name = "attached"
        k = await self.process(name)

        @k.workflow("holder")
        async def holder(ctx: Any, _: Any) -> Any:
            return await ctx.wait_for("go")

        @k.workflow("leaf")
        async def leaf(ctx: Any, x: Any) -> Any:
            return x

        await k.start()
        try:
            with tc.assertRaises(Suspended):
                await k.run("holder", None, id="holder")
            tc.assertEqual(await k.run("leaf", 1, id="leaf", parent="holder"), 1)
            raw = await self.raw_input(name, "leaf")
            members = _members(raw)
            assert members is not None
            tc.assertEqual((members[CALL_ID_RULE_KEY], members["external_parent"]), ("1", "true"), raw)
        finally:
            await k.close()

    # ---- a lost result ----

    def test_lost_call_result(self) -> None:
        """A call (here an action call) whose result is lost, as kairod
        reports a run it no longer keeps: the drive stops with a
        ResultLostError of the call (its id and its workflow's), whether or
        not the workflow catches it; the workflow is not failed, and the call
        is not made again."""
        for catches in (False, True):
            with self.subTest(catches=catches):  # type: ignore[attr-defined]
                self.run_async(lambda: self._lost_call(catches))

    async def _lost_call(self, catches: bool) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name, id = f"lost-call-{catches}", "w-1"
        k = await self.process(name)
        paid = Counts()

        @k.action("pay")
        def pay(x: Any, ctx: Any) -> str:
            paid.add(str(x))
            return "paid"

        @k.workflow("w")
        async def w(ctx: Any, _: Any) -> Any:
            try:
                a = await ctx.call("pay", 1)
            except ResultLostError:
                if not catches:
                    raise
                return "caught"
            await ctx.wait_for("go")
            return a

        await k.start()
        try:
            with tc.assertRaises(Suspended):
                await k.run("w", None, id=id)
            call = _call_id(id, PLAN_CALL + "pay", 1, 0)
            assert k._rt is not None
            get_gen = k._rt.get_gen

            async def lost(run_id: str, gen: str) -> dict[str, Any]:
                info = await get_gen(run_id, gen)
                return dict(info, trimmed=True, output=None) if run_id == call else info

            k._rt.get_gen = lost  # type: ignore[method-assign]
            store = await self.open_store(name)
            await store.init()
            before = (await snapshot_tree(store, id)).without_drive()
            with tc.assertRaises(ResultLostError) as e:
                await k.run("w", None, id=id)
            err = e.exception
            tc.assertIsInstance(err, Suspended)
            tc.assertEqual((err.of_call, err.run_id, err.workflow), (True, call, id), str(err))
            tc.assertIn(f"call {call} of workflow {id}: its result is lost", str(err))
            tc.assertEqual((await k.backend.get(id))["status"], "running", "the workflow was failed for a lost call result")
            tc.assertEqual(paid.m, {"1": 1}, "the call was made again")
            tc.assertEqual((await snapshot_tree(store, id)).without_drive(), before, "the stopped drive changed the tree")
        finally:
            await k.close()

    def test_lost_child_result(self) -> None:
        """A child workflow whose result is lost: as a call's. The parent is
        not failed, and the child is not run again."""
        self.run_async(self._lost_child)

    async def _lost_child(self) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        name, id = "lost-child", "p-1"
        k = await self.process(name)
        ran = Counts()

        @k.workflow("p")
        async def p(ctx: Any, _: Any) -> Any:
            c = await ctx.workflow("kid", None)
            await ctx.wait_for("go")
            return c

        @k.workflow("kid")
        async def kid(ctx: Any, _: Any) -> Any:
            ran.add("kid")
            return "kid"

        await k.start()
        try:
            with tc.assertRaises(Suspended):
                await k.run("p", None, id=id)
            child = _call_id(id, "kairo.workflow/kid", None, 0)
            import kairo_sdk.workflow as wf

            run_info = wf.run_info

            def lost(row: Any) -> dict[str, Any]:
                info = run_info(row)
                return dict(info, trimmed=True, output=None) if row.id == child else info

            store = await self.open_store(name)
            await store.init()
            before = (await snapshot_tree(store, id)).without_drive()
            with unittest.mock.patch.object(wf, "run_info", lost):
                with tc.assertRaises(ResultLostError) as e:
                    await k.run("p", None, id=id)
            err = e.exception
            tc.assertIsInstance(err, Suspended)
            tc.assertEqual((err.of_call, err.run_id, err.workflow), (True, child, id), str(err))
            tc.assertIn(f"child workflow {child} of workflow {id}: its result is lost", str(err))
            tc.assertEqual((await k.backend.get(id))["status"], "running", "the parent was failed for a lost child result")
            tc.assertEqual(ran.m, {"kid": 1}, "the child was run again")
            tc.assertEqual((await snapshot_tree(store, id)).without_drive(), before, "the stopped drive changed the tree")
        finally:
            await k.close()

    def test_lost_own_result(self) -> None:
        """A workflow's own result lost: of_call False, its id."""
        self.run_async(self._lost_own)

    async def _lost_own(self) -> None:
        tc: unittest.TestCase = self  # type: ignore[assignment]
        k = await self.process("lost-own")

        @k.workflow("w")
        async def w(ctx: Any, _: Any) -> Any:
            return 1

        await k.start()
        try:
            tc.assertEqual(await k.run("w", None, id="w-1"), 1)
            get = k.backend.get

            async def lost(run_id: str, **kw: Any) -> dict[str, Any]:
                return dict(await get(run_id, **kw), trimmed=True)

            k.backend.get = lost  # type: ignore[method-assign]
            with tc.assertRaises(ResultLostError) as e:
                await k.result("w-1")
            tc.assertEqual((e.exception.of_call, e.exception.run_id, e.exception.workflow), (False, "w-1", None))
            tc.assertNotIsInstance(e.exception, WorkflowError)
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

    async def dump(self, name: str) -> list[tuple[Any, ...]]:
        db = sqlite3.connect(self.path(name))
        try:
            out: list[tuple[Any, ...]] = []
            for t in ("run", "event", "timer", "lease"):
                out += [(t, *r) for r in db.execute(f"SELECT * FROM kairo_{t} ORDER BY 1, 2").fetchall()]
            return out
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

    async def dump(self, name: str) -> list[tuple[Any, ...]]:
        p = self.prefix(name)
        out: list[tuple[Any, ...]] = []
        async with self.pool.connection() as c:
            for t in ("run", "event", "timer", "lease"):
                cur = await c.execute(f"SELECT * FROM {p}{t} ORDER BY 1, 2")
                out += [(t, *r) for r in await cur.fetchall()]
        return out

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
