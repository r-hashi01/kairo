"""Starts workflow runs with the Python SDK of one released version (ADR 0100,
decision 5): the SDK checked out at that tag (on PYTHONPATH), its embedded
runtime on SQLite, its kairo.wasm built from the same tag. What the SDK wrote
is read back from the database by start-records.sh, not here.

    python3 driver.py <kairo.wasm> <directory>

What the version has (a workflow's version, a run's parent) is read from its
API, and variants that need what it lacks are left out. Each variant gets a
database of its own; one line per variant goes to stdout: {"variant", "db", "id"}, id being
the run whose start record is wanted ("child_of" in its place: the one
workflow run under that one).

Only API every version from v0.1.0 has is used, and the rest only when
the version has it: an argument an older version does not know would fail.
"""

import asyncio
import inspect
import json
import os
import sys

import kairo_sdk
from kairo_sdk import EmbeddedBackend, Kairo, SQLiteStore, Suspended

VERSION = "2026-01"

# JSON values only: json.dumps refuses a datetime, so there is no date here
# (a date reaches the Python SDK as its ISO string, the string input).
OBJECT = {"b": 1, "a": "x", "nested": {"z": [1, 2.5, None, True], "y": "é"}}
INPUTS = {
    "object": OBJECT,
    "null": None,
    "empty": {},
    "string": "1970-01-01T00:00:00.000Z",
    "number": 42,
    "array": [1, "two", {"three": 3}],
    "escape": {"s": '<&>"\\   日本語 \U0001f600'},
}


async def settle(aw):
    try:
        await aw
    except Suspended:
        pass


async def external(k, name, v):
    """A run started from outside under a workflow that has not finished."""
    await settle(k.run("holder", None, id="holder"))
    await k.run(name, v, id="external", parent="holder")
    return {"id": "external"}


async def top(k, name, v):
    await k.run(name, v, id="top")
    return {"id": "top"}


async def child(k, name, v):
    await k.run(name, v, id="parent")
    return {"child_of": "parent"}


def variants():
    for kind, v in INPUTS.items():
        yield f"top/{kind}", (), lambda k, v=v: top(k, "w", v)
    yield "top/unicode-name", (), lambda k: top(k, "注文.処理", OBJECT)
    yield "versioned/object", ("version",), lambda k: top(k, "wv", OBJECT)
    yield "child/object", (), lambda k: child(k, "parent", OBJECT)
    yield "child/string", (), lambda k: child(k, "parent", "1970-01-01T00:00:00.000Z")
    yield "child-versioned/object", ("version",), lambda k: child(k, "parent-v", OBJECT)
    yield "external_parent/object", ("parent",), lambda k: external(k, "w", OBJECT)
    yield "external_parent-versioned/object", ("parent", "version"), lambda k: external(k, "wv", OBJECT)
    yield "external_parent/null", ("parent",), lambda k: external(k, "w", None)


def features():
    has = set()
    if "version" in inspect.signature(Kairo.workflow).parameters:
        has.add("version")
    if "parent" in inspect.signature(Kairo.run).parameters:
        has.add("parent")
    return has


async def main(wasm, directory):
    has = features()
    print(f"features: {','.join(sorted(has)) or '-'}", file=sys.stderr)
    for name, needs, run in variants():
        if any(f not in has for f in needs):
            continue
        db = os.path.join(directory, f"python-{name.replace('/', '_')}.db")
        k = Kairo(backend=await EmbeddedBackend.open(SQLiteStore(db), wasm=wasm), mode="suspend")

        async def echo(ctx, input):
            return input

        for w in ("w", "注文.処理", "child"):
            k.workflow(w)(echo)

        async def parent(ctx, input):
            return await ctx.workflow("child", input)

        async def holder(ctx, input):
            return await ctx.wait_for("go")

        k.workflow("parent")(parent)
        k.workflow("holder")(holder)
        if "version" in has:
            k.workflow("wv", version=VERSION)(echo)
            k.workflow("child-v", version=VERSION)(echo)

            async def parent_v(ctx, input):
                return await ctx.workflow("child-v", input)

            k.workflow("parent-v")(parent_v)
        await k.start()
        where = await run(k)
        await k.close()
        print(json.dumps({"variant": name, "db": db, **where}), flush=True)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: driver.py <kairo.wasm> <directory>")
    print(f"kairo_sdk from {os.path.dirname(kairo_sdk.__file__)}", file=sys.stderr)
    asyncio.run(main(*sys.argv[1:]))
