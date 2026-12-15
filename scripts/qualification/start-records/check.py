"""Checks sdk/testdata/start-records.jsonl against the rule ADR 0100 reads a
start record's family by (decision 5): every record a released SDK wrote must
be read as that SDK's family, from its bytes as they are.

    python3 check.py [start-records.jsonl]

The rule, on the bytes (raw), not on a JSON reading of them:

    TypeScript  {"workflow":"           (JSON.stringify: no space)
    Python      {"workflow": "          (json.dumps: a space after the colon)
    Go          {"external_parent":  or  {"input":   (json.Marshal sorts keys),
                not followed by a space
    otherwise   not known

TypeScript is family ts, Go and Python family json. This checks the data,
not an SDK's implementation of the rule: each SDK's tests read the same file.
Exit status 1 on any record the rule reads otherwise, or a malformed line.
"""

import json
import os
import sys

DEFAULT = os.path.join(os.path.dirname(__file__), "..", "..", "..", "sdk", "testdata", "start-records.jsonl")
SDKS = {"ts": "ts", "go": "json", "python": "json"}


def writer(raw: bytes) -> str | None:
    """The SDK whose way of writing raw is, by the rule; None: not known."""
    if raw.startswith(b'{"workflow":"'):
        return "ts"
    if raw.startswith(b'{"workflow": "'):
        return "python"
    for key in (b'{"external_parent":', b'{"input":'):
        # Go writes no space after a colon: a record read back and written
        # again (a JSONB column, say) has one, and is of no known writer.
        if raw.startswith(key) and len(raw) > len(key) and raw[len(key)] not in b" \t\r\n":
            return "go"
    return None


def main(path: str) -> int:
    bad = []
    seen: dict[tuple[str, str], int] = {}
    with open(path, encoding="utf-8", newline="") as f:
        lines = f.read().split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    for n, text in enumerate(lines, 1):
        try:
            d = json.loads(text)
            sdk, version, variant, raw, family = d["sdk"], d["version"], d["variant"], d["raw"], d["family"]
        except (ValueError, KeyError, TypeError) as e:
            bad.append(f"line {n}: {e}")
            continue
        where = f"line {n} ({sdk} {version} {variant})"
        if sdk not in SDKS or family != SDKS[sdk]:
            bad.append(f"{where}: family {family!r} is not {sdk}'s")
            continue
        b = raw.encode("utf-8")
        w = writer(b)
        if w is None or SDKS[w] != family:
            bad.append(f"{where}: the rule reads {SDKS.get(w, 'not known')}, the record is {family}: {raw[:40]!r}")
        elif w != sdk:
            # Same family, but not the SDK's own shape: worth knowing.
            bad.append(f"{where}: written as {w} writes, not as {sdk}: {raw[:40]!r}")
        # The bytes are a start record: a JSON object naming its workflow.
        try:
            v = json.loads(b)
            if not isinstance(v, dict) or not isinstance(v.get("workflow"), str) or "input" not in v:
                bad.append(f"{where}: not a workflow start record")
        except ValueError as e:
            bad.append(f"{where}: not JSON: {e}")
        seen[(sdk, version)] = seen.get((sdk, version), 0) + 1
    for b in bad:
        print(b, file=sys.stderr)
    for sdk in SDKS:
        versions = sorted((v for s, v in seen if s == sdk), key=lambda v: tuple(int(x) for x in v.lstrip("v").split(".")))
        print(f"{sdk}: {sum(seen[(sdk, v)] for v in versions)} records, {len(versions)} versions ({', '.join(versions)})")
    if bad:
        print(f"{len(bad)} problems in {path}", file=sys.stderr)
        return 1
    if not seen:
        print(f"no records in {path}", file=sys.stderr)
        return 1
    print("every record is read as its SDK's family")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else DEFAULT))
