"""Turns a driver's lines into lines of sdk/testdata/start-records.jsonl.

    python3 assemble.py <sdk> <version> < driver-output >> start-records.jsonl

A driver line names where the start record is: {"variant", "raw_hex"} (Go,
the bytes from its store), or {"variant", "db", "id" | "child_of"} (TypeScript
and Python: a SQLite database the SDK wrote). From the database the run row's
input is read as a BLOB, so the bytes are the ones the SDK wrote, not a
reading of them. Each output line:

    {"sdk", "version", "variant", "raw", "family"}

raw is the bytes as a JSON string (they are UTF-8); family is the SDK's own
(ts for TypeScript, json for Go and Python), not what the bytes look like:
check.py compares the two.
"""

import json
import sqlite3
import sys

PLAN_WORKFLOW = "kairo.workflow"
FAMILY = {"ts": "ts", "go": "json", "python": "json"}


def from_db(path, id=None, child_of=None):
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        tables = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE '%run'")]
        if len(tables) != 1:
            raise SystemExit(f"{path}: run tables {tables}")
        t = tables[0]
        if id is not None:
            rows = db.execute(f"SELECT CAST(input AS BLOB) FROM {t} WHERE id = ? AND plan = ?", (id, PLAN_WORKFLOW)).fetchall()
        else:
            rows = db.execute(f"SELECT CAST(input AS BLOB) FROM {t} WHERE parent = ? AND plan = ?", (child_of, PLAN_WORKFLOW)).fetchall()
        if len(rows) != 1 or rows[0][0] is None:
            raise SystemExit(f"{path}: {len(rows)} workflow start records for {id or 'the child of ' + child_of}")
        return bytes(rows[0][0])
    finally:
        db.close()


def line(sdk, version, variant, raw, how=None):
    d = {"sdk": sdk, "version": version, "variant": variant, "raw": raw.decode("utf-8"), "family": FAMILY[sdk]}
    if how:
        d["how"] = how
    s = json.dumps(d, ensure_ascii=False, separators=(",", ":"))
    # Line separators stay escaped: some line readers split on them.
    return s.replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")


def main(sdk, version):
    if sdk not in FAMILY:
        raise SystemExit(f"unknown sdk {sdk}")
    n = 0
    for text in sys.stdin:
        if not text.strip():
            continue
        d = json.loads(text)
        if "raw_hex" in d:
            raw = bytes.fromhex(d["raw_hex"])
        else:
            raw = from_db(d["db"], d.get("id"), d.get("child_of"))
        print(line(sdk, version, d["variant"], raw, d.get("how")))
        n += 1
    if n == 0:
        raise SystemExit(f"{sdk} {version}: no records")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: assemble.py <sdk> <version>")
    main(*sys.argv[1:])
