"""The inputs scripts/qualification/sdk-digests.sh gives every SDK (ADR 0099,
decisions 3 and 6), from a fixed seed:

    python3 sdk-digests-cases.py SEED COUNT CASES EXPECT

CASES gets one case a line, {"kind", "name", "destination", "input"}: the
request is made at random too (the kinds "workflow", "action" and "wait",
and others; names and destinations with NULs, quotes and characters beyond
the BMP; destination null or a string, "" among them; in some, a
surrogate given as UTF-16 code units, alone or two of them a pair, under
"utf16" in place of the field's JSON string). input is JSON text,
written in one of many ways (whitespace, member order, escapes, where a
number's point and exponent go). Some are broken on purpose: a key twice, a
lone surrogate escape, an exponent beyond ±10^15, or an edit (a character
deleted, inserted or replaced; the text cut short) that may or may not
leave JSON.

EXPECT gets, for each case, what any SDK must answer when it is known from
the value itself: "ok <digest> <canonical>" or "error <kind>"; "?" for the
edits, whose answer only has to be the same in every SDK.
"""

from __future__ import annotations

import hashlib
import json
import random
import sys

MAX = 10**15
RUNES = ["a", "B", "z", "0", " ", '"', "\\", "/", "\0", "\x01", "\x1f", "\b", "\n", "\t", "\x7f",
         "\u00e9", "\u2028", "\ue000", "\uff61", "\uffff", "\U0001f600", "\U00010000", "\U0010ffff"]
KEY_RUNES = ["a", "b", "B", "\u00e9", "\ue000", "\uff61", "\U0001f600", "\U0010ffff"]
SHORT = {'"': '\\"', "\\": "\\\\", "\b": "\\b", "\f": "\\f", "\n": "\\n", "\r": "\\r", "\t": "\\t"}
REQUEST_RUNES = ["a", "b", "/", "\0", '"', "\\", "\u00e9", "\u2028", "\U0001f600"]
# A high and a low surrogate: alone, or a pair when the high one comes just
# before the low one (U+10000).
REQUEST_SURROGATES = REQUEST_RUNES + ["\ud800", "\udc00", "\ufffd"]
EDIT_CHARS = '{}[],:"\\ 0123456789eE.-+tfnul'


def js_string(s: str) -> str:
    return json.dumps(s, ensure_ascii=False)


def request(r: random.Random) -> tuple[str, str, str | None]:
    """A request: kind, name and destination, as UTF-16 code units (a str
    whose surrogates are code points of their own)."""
    pool = REQUEST_SURROGATES if r.randrange(8) == 0 else REQUEST_RUNES
    k = r.randrange(8)
    if k < 3:
        kind = "workflow"
    elif k < 6:
        kind = "action"
    elif k < 7:
        kind = "wait"
    else:
        kind = gen_string(r, pool, 4)
    name = gen_string(r, pool, 5)
    dest = gen_string(r, pool, 3) if r.randrange(4 if kind == "action" else 10) == 0 else None
    return kind, name, dest


def units(s: str) -> list[int]:
    b = s.encode("utf-16-be", "surrogatepass")
    return [int.from_bytes(b[i : i + 2], "big") for i in range(0, len(b), 2)]


def unicode(s: str) -> str | None:
    """s as Unicode text (a high surrogate just before a low one is their
    character), or None when a surrogate is not in a pair."""
    t = s.encode("utf-16-be", "surrogatepass").decode("utf-16-be", "surrogatepass")
    return None if any("\ud800" <= c <= "\udfff" for c in t) else t


def has_surrogate(s: str | None) -> bool:
    return s is not None and any("\ud800" <= c <= "\udfff" for c in s)


def digest(kind: str, name: str, dest: str | None, canon: str) -> str:
    """sha256 of the JSON array [kind,name,destination,canonical]."""
    text = "[" + js_string(kind) + "," + js_string(name) + "," + ("null" if dest is None else js_string(dest)) + "," + canon + "]"
    return hashlib.sha256(text.encode()).hexdigest()


def utf16(s: str) -> bytes:
    return s.encode("utf-16-be")


def ws(r: random.Random) -> str:
    s = ""
    while r.randrange(4) == 0:
        s += " \t\n\r"[r.randrange(4)]
    return s


def gen_digits(r: random.Random, n: int) -> str:
    return str(1 + r.randrange(9)) + "".join(str(r.randrange(10)) for _ in range(n - 1))


def gen_string(r: random.Random, pool: list[str], most: int) -> str:
    return "".join(pool[r.randrange(len(pool))] for _ in range(r.randrange(most + 1)))


# A value: ("lit", "null"), ("num", neg, digits, exp) with digits c (no
# leading or trailing zeros) or "0", ("str", s), ("arr", [v]), ("obj",
# [(k, v)]).


def gen_number(r: random.Random, exp_range: str = "") -> tuple:
    if not exp_range and r.randrange(12) == 0:
        return ("num", False, "0", 0)
    if r.randrange(6) == 0:
        digits = gen_digits(r, 17 + r.randrange(24))  # beyond 2^53
    elif r.randrange(4) == 0:
        digits = str(1 + r.randrange(999))
    else:
        digits = gen_digits(r, 1 + r.randrange(25))
    digits = digits.rstrip("0")
    sign = -1 if r.randrange(2) == 0 else 1
    k = r.randrange(5)
    if exp_range == "out":
        exp = sign * (MAX + 1 + r.randrange(3)) if r.randrange(4) else sign * 10 ** (20 + r.randrange(10))
    elif k == 2:
        exp = r.randrange(41) - 20
    elif k == 3:
        exp = r.randrange(801) - 400
    elif k == 4:
        exp = sign * (MAX - r.randrange(4))
    else:
        exp = 0
    return ("num", r.randrange(3) == 0, digits, exp)


def gen_value(r: random.Random, depth: int) -> tuple:
    k = r.randrange(10)
    if depth >= 3 and k >= 8:
        k = r.randrange(8)
    if k == 0:
        return ("lit", "null")
    if k == 1:
        return ("lit", "true" if r.randrange(2) == 0 else "false")
    if k <= 4:
        return gen_number(r)
    if k <= 7:
        return ("str", gen_string(r, RUNES, 6))
    if k == 8:
        return ("arr", [gen_value(r, depth + 1) for _ in range(r.randrange(5))])
    members: list = []
    for _ in range(r.randrange(5)):
        key = gen_string(r, KEY_RUNES, 3)
        if any(k == key for k, _ in members):
            continue
        members.append((key, gen_value(r, depth + 1)))
    return ("obj", members)


def canonical(v: tuple) -> str:
    t = v[0]
    if t == "lit":
        return v[1]
    if t == "num":
        _, neg, digits, exp = v
        if digits == "0":
            return "0"
        return ("-" if neg else "") + digits + (f"e{exp}" if exp else "")
    if t == "str":
        return js_string(v[1])
    if t == "arr":
        return "[" + ",".join(canonical(e) for e in v[1]) + "]"
    return "{" + ",".join(js_string(k) + ":" + canonical(e) for k, e in sorted(v[1], key=lambda m: utf16(m[0]))) + "}"


def write_number(r: random.Random, v: tuple) -> str:
    _, neg, digits, exp = v
    if digits == "0":
        return ["0", "-0", "0.0", "0e5", "-0.000E-3", "0E+0", "0e99999999999999999999"][r.randrange(7)]
    zeros = r.randrange(4)
    d = digits + "0" * zeros
    frac = r.randrange(len(d) + 3)
    e = exp - zeros + frac
    if frac >= len(d):
        s = "0." + "0" * (frac - len(d)) + d
    elif frac > 0:
        s = d[: len(d) - frac] + "." + d[len(d) - frac :]
    else:
        s = d
    if neg:
        s = "-" + s
    if e != 0 or r.randrange(3) == 0:
        s += ("e" if r.randrange(2) == 0 else "E") + ("-" if e < 0 else "+" if r.randrange(2) == 0 else "")
        s += "0" * r.randrange(3) + str(abs(e))
    return s


def hex4(r: random.Random, u: int) -> str:
    h = f"{u:04x}"
    return "\\u" + (h.upper() if r.randrange(2) == 0 else h)


def write_string(r: random.Random, s: str) -> str:
    out = ['"']
    for ch in s:
        c = ord(ch)
        if ch in SHORT and r.randrange(3) > 0:
            out.append(SHORT[ch])
        elif c < 0x20 or ch in ('"', "\\") or r.randrange(5) == 0:
            if c >= 0x10000:
                out.append(hex4(r, 0xD800 + ((c - 0x10000) >> 10)) + hex4(r, 0xDC00 + ((c - 0x10000) & 0x3FF)))
            else:
                out.append(hex4(r, c))
        elif ch == "/" and r.randrange(2) == 0:
            out.append("\\/")
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


def write(r: random.Random, v: tuple) -> str:
    s = ws(r)
    t = v[0]
    if t == "lit":
        return s + v[1]
    if t == "num":
        return s + write_number(r, v)
    if t == "str":
        return s + write_string(r, v[1])
    if t == "arr":
        body = ",".join(write(r, e) + ws(r) for e in v[1]) if v[1] else ws(r)
        return s + "[" + body + "]"
    members = list(v[1])
    r.shuffle(members)
    body = ",".join(ws(r) + write_string(r, k) + ws(r) + ":" + write(r, e) + ws(r) for k, e in members)
    return s + "{" + (body if members else ws(r)) + "}"


def lone_surrogate(r: random.Random) -> str:
    """A string whose escape of a surrogate is not in a pair."""
    hi, lo = 0xD800 + r.randrange(0x400), 0xDC00 + r.randrange(0x400)
    after = ["", "x", "\\u0041", hex4(r, hi), "\\u12", '"'][r.randrange(6)]
    bad = hex4(r, lo) if r.randrange(3) == 0 else hex4(r, hi) + after
    body = '"' + write_string(r, gen_string(r, RUNES, 3))[1:-1] + bad
    return body if body.endswith('"') else body + '"'


def case(r: random.Random) -> tuple[str, str | None]:
    """A JSON text and what it must give: its canonical form, an error kind
    ("!kind"), or None (only the same in every SDK)."""
    v = gen_value(r, 0)
    text = write(r, v) + ws(r)
    k = r.randrange(20)
    if k == 0:
        # A key twice (written apart), the rest valid.
        key = gen_string(r, KEY_RUNES, 3)
        first = ws(r) + write_string(r, key) + ws(r) + ":" + write(r, gen_value(r, 1))
        second = ws(r) + write_string(r, key) + ws(r) + ":" + text
        return "{" + first + "," + second + "}", "!duplicate_key"
    if k == 1:
        return "[" + ws(r) + lone_surrogate(r) + ws(r) + "," + text + "]", "!lone_surrogate"
    if k == 2:
        return "[" + write_number(r, gen_number(r, "out")) + ws(r) + "," + text + "]", "!exponent_out_of_range"
    if k <= 6 and text:
        # An edit: JSON or not, the same answer from every SDK.
        i = r.randrange(len(text) + 1)
        op = k - 3
        if op == 0 and i < len(text):
            return text[:i] + text[i + 1 :], None
        if op == 1:
            return text[:i] + EDIT_CHARS[r.randrange(len(EDIT_CHARS))] + text[i:], None
        if op == 2 and i < len(text):
            return text[:i] + EDIT_CHARS[r.randrange(len(EDIT_CHARS))] + text[i + 1 :], None
        return text[:i], None
    return text, canonical(v)


def main() -> None:
    seed, count, cases_path, expect_path = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4]
    r = random.Random(seed)
    with open(cases_path, "w", encoding="utf-8", newline="\n") as cases, open(
        expect_path, "w", encoding="utf-8", newline="\n"
    ) as expect:
        for _ in range(count):
            kind, name, dest = request(r)
            text, want = case(r)
            line: dict = {"kind": kind, "name": name, "destination": dest, "input": text}
            # A field with a surrogate is given as UTF-16 code units: some
            # SDKs' JSON readers make a lone one U+FFFD, or refuse it.
            for f in ("kind", "name", "destination"):
                if has_surrogate(line[f]):
                    line.setdefault("utf16", {})[f] = units(line.pop(f))
            cases.write(json.dumps(line) + "\n")
            text_of = [unicode(x) if x is not None else None for x in (kind, name, dest)]
            if any(x is not None and t is None for x, t in zip((kind, name, dest), text_of)):
                # The request is checked before the input.
                expect.write("error request_not_unicode\n")
                continue
            kind, name, dest = text_of
            if want is None:
                expect.write("?\n")
            elif want.startswith("!"):
                expect.write(f"error {want[1:]}\n")
            else:
                expect.write(f"ok {digest(kind, name, dest, want)} {want}\n")


if __name__ == "__main__":
    main()
