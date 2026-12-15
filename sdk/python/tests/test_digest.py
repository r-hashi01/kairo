"""The digests every SDK makes of an input (ADR 0099, decision 6): the cases
in sdk/testdata/digests.jsonl (shared with the Go, TypeScript and Rust
SDKs' tests), and properties on JSON values made from a fixed seed."""

from __future__ import annotations

import json
import os
import random
import unittest
from dataclasses import dataclass, field

from kairo_sdk.digest import InputError, canonical_input, digest_of, input_digest

CASES = os.path.join(os.path.dirname(__file__), "..", "..", "testdata", "digests.jsonl")


def error_kind(text: str | bytes) -> str:
    return raised(lambda: canonical_input(text))


def raised(f) -> str:
    try:
        f()
    except InputError as e:
        return e.kind
    return ""


def request(c: dict) -> tuple[str, str, str | None]:
    """The request of a line of sdk/testdata/digests.jsonl, or of a case of
    scripts/qualification/sdk-digests.sh: "utf16" gives a field as UTF-16
    code units in place of its JSON string, as the Go and Rust SDKs need it
    for a surrogate not in a pair (a pair is its character)."""

    def field(name: str) -> str | None:
        units = c.get("utf16", {}).get(name)
        if units is None:
            return c.get(name)
        return b"".join(u.to_bytes(2, "big") for u in units).decode("utf-16-be", "surrogatepass")

    return field("kind"), field("name"), field("destination")


class DigestTest(unittest.TestCase):
    def test_testdata(self) -> None:
        with open(CASES, encoding="utf-8") as f:
            cases = [json.loads(line) for line in f if line.strip()]
        valid = rejected = requests = 0
        for c in cases:
            with self.subTest(case=c):
                if "error" in c:
                    rejected += 1
                    if "kind" not in c:
                        self.assertEqual(error_kind(c["input"]), c["error"])
                    else:
                        requests += 1
                        self.assertEqual(raised(lambda: input_digest(*request(c), c["input"])), c["error"])
                    continue
                valid += 1
                self.assertEqual(canonical_input(c["input"]), c["canonical"])
                self.assertEqual(input_digest(*request(c), c["input"]), c["digest"])
                self.assertEqual(input_digest(*request(c), c["input"].encode()), c["digest"])
        self.assertGreaterEqual(valid, 100)
        self.assertGreaterEqual(rejected, 50)
        self.assertGreaterEqual(requests, 10)

    def test_request_not_unicode(self) -> None:
        """A request with a surrogate code point has no digest: it has no
        UTF-8 form (encoding it raised UnicodeEncodeError). A name with
        U+FFFD is a name like any other."""
        for bad in ["\ud800", "\udc00", "a\ud800b", "\ude00\ud83d", "\ud83d\ude00", "\ud83d\ud83d\ude00"]:
            for kind, name, dest in [(bad, "order", None), ("workflow", bad, None), ("action", "pay", bad)]:
                with self.subTest(kind=kind, name=name, destination=dest):
                    self.assertEqual(raised(lambda: input_digest(kind, name, dest, "1")), "request_not_unicode")
                    self.assertEqual(raised(lambda: digest_of(kind, name, dest, "1")), "request_not_unicode")
                    # Checked before the input.
                    self.assertEqual(raised(lambda: input_digest(kind, name, dest, "{")), "request_not_unicode")
                    self.assertEqual(raised(lambda: input_digest(kind, name, dest, b"\xff")), "request_not_unicode")
        digests = {input_digest("action", n, "bank", "1") for n in ["\ufffd", "\ufffd\ufffd", "a\ufffdb", "\U0001f600"]}
        self.assertEqual(len(digests), 4)

    def test_text_beyond_unicode(self) -> None:
        """A str can hold a surrogate code point; bytes can be other than
        UTF-8."""
        # Two surrogate code points are two code points, not a pair.
        for t in ['"\ud800"', '"a\udc00"', '{"' + chr(0xD83D) + chr(0xDE00) + '":1}']:
            self.assertEqual(error_kind(t), "lone_surrogate", repr(t))
        for b in [b'"\xff"', b'"\xed\xa0\x80"']:
            self.assertEqual(error_kind(b), "invalid_json", repr(b))

    def test_deep_nesting(self) -> None:
        """The parser keeps its own stack: Python's recursion limit does not
        bound the nesting."""
        n = 50_000
        self.assertEqual(
            canonical_input('{"a":[' * n + "1.0" + "]}" * n),
            '{"a":[' * n + "1" + "]}" * n,
        )

    def test_properties(self) -> None:
        """The canonical form is the value's (written out from the value
        itself), canonicalizing it again changes nothing, any writing of the
        value has the same digest, and an integer beyond 2^53 one apart has
        another."""
        r = random.Random(20261215)
        for i in range(2000):
            v = gen_value(r, 0)
            want = v.canonical()
            a, b = v.write(r) + ws(r), v.write(r) + ws(r)
            ca = canonical_input(a)
            self.assertEqual(ca, want, f"case {i}: {a!r}")
            self.assertEqual(canonical_input(ca), ca, f"case {i}: not idempotent")
            json.loads(ca)  # JSON, as the digest's array embeds it
            self.assertEqual(input_digest("workflow", "w", None, a), input_digest("workflow", "w", None, b), f"case {i}: {a!r} {b!r}")
        for i in range(500):
            n = ("-" if r.randrange(2) == 0 else "") + gen_digits(r, 17 + r.randrange(24))
            m = str(int(n) - 1) if n.startswith("-") else str(int(n) + 1)
            dn = input_digest("workflow", "w", None, n)
            self.assertNotEqual(input_digest("workflow", "w", None, m), dn, f"case {i}: {n} and {m}")
            sign, abs_ = ("-", n[1:]) if n.startswith("-") else ("", n)
            for same in [n + ".0", n + "e0", n + "0e-1", f"{sign}0.{abs_}e{len(abs_)}"]:
                self.assertEqual(input_digest("workflow", "w", None, same), dn, f"case {i}: {n} and {same}")

    def test_requests(self) -> None:
        """The request is part of the digest, its strings unambiguous:
        requests made of the same characters, split otherwise or with a NUL
        inside, a destination or none, have other digests."""
        r = random.Random(7)
        pool = ["a", "b", "\0", "/", '"', "\\", "\U0001f600"]
        seen: dict[str, tuple] = {}
        for _ in range(3000):
            q = (gen_string(r, pool, 3), gen_string(r, pool, 3), gen_string(r, pool, 2) if r.randrange(2) == 0 else None)
            d = digest_of(*q, "1")
            self.assertEqual(seen.setdefault(d, q), q)

    @unittest.skipUnless(
        os.environ.get("KAIRO_DIGEST_CASES") and os.environ.get("KAIRO_DIGEST_OUT"),
        "KAIRO_DIGEST_CASES and KAIRO_DIGEST_OUT are for scripts/qualification/sdk-digests.sh",
    )
    def test_driver(self) -> None:
        """The cases scripts/qualification/sdk-digests.sh writes, computed
        for the SDKs to compare."""
        out: list[str] = []
        with open(os.environ["KAIRO_DIGEST_CASES"], encoding="utf-8", newline="\n") as f:
            for line in f:
                if not line.strip("\n"):
                    continue
                c = json.loads(line)
                try:
                    d = input_digest(*request(c), c["input"])
                except InputError as e:
                    out.append(f"error {e.kind}\n")
                    continue
                out.append(f"ok {d} {canonical_input(c['input'])}\n")
        with open(os.environ["KAIRO_DIGEST_OUT"], "w", encoding="utf-8", newline="\n") as f:
            f.write("".join(out))


# A JSON value for the properties: numbers as c×10^e (digits without leading
# or trailing zeros, or "0"), strings as code points.

RUNES = ["a", "B", "z", "0", " ", '"', "\\", "/", "\0", "\x01", "\x1f", "\b", "\n", "\t", "\x7f",
         "é", "\u2028", "\ue000", "\uff61", "\uffff", "\U0001f600", "\U00010000", "\U0010ffff"]
KEY_RUNES = ["a", "b", "B", "é", "\ue000", "\uff61", "\U0001f600", "\U0010ffff"]
MAX = 10**15
SHORT = {'"': '\\"', "\\": "\\\\", "\b": "\\b", "\f": "\\f", "\n": "\\n", "\r": "\\r", "\t": "\\t"}


def ws(r: random.Random) -> str:
    s = ""
    while r.randrange(4) == 0:
        s += " \t\n\r"[r.randrange(4)]
    return s


def gen_digits(r: random.Random, n: int) -> str:
    return str(1 + r.randrange(9)) + "".join(str(r.randrange(10)) for _ in range(n - 1))


def gen_string(r: random.Random, pool: list[str], most: int) -> str:
    return "".join(pool[r.randrange(len(pool))] for _ in range(r.randrange(most + 1)))


def js_string(s: str) -> str:
    return json.dumps(s, ensure_ascii=False)


@dataclass
class Value:
    t: str  # null true false num str arr obj
    neg: bool = False
    digits: str = ""
    exp: int = 0
    s: str = ""
    items: list[Value] = field(default_factory=list)
    keys: list[str] = field(default_factory=list)

    def canonical(self) -> str:
        if self.t in ("null", "true", "false"):
            return self.t
        if self.t == "num":
            if self.digits == "0":
                return "0"
            return ("-" if self.neg else "") + self.digits + (f"e{self.exp}" if self.exp else "")
        if self.t == "str":
            return js_string(self.s)
        if self.t == "arr":
            return "[" + ",".join(e.canonical() for e in self.items) + "]"
        idx = sorted(range(len(self.keys)), key=lambda i: self.keys[i].encode("utf-16-be"))
        return "{" + ",".join(js_string(self.keys[i]) + ":" + self.items[i].canonical() for i in idx) + "}"

    def write(self, r: random.Random) -> str:
        """One of the ways to write the value: whitespace, member order,
        escapes, where a number's point and exponent go."""
        s = ws(r)
        if self.t in ("null", "true", "false"):
            return s + self.t
        if self.t == "num":
            return s + write_number(r, self)
        if self.t == "str":
            return s + write_string(r, self.s)
        if self.t == "arr":
            body = ",".join(e.write(r) + ws(r) for e in self.items) if self.items else ws(r)
            return s + "[" + body + "]"
        order = list(range(len(self.keys)))
        r.shuffle(order)
        members = [ws(r) + write_string(r, self.keys[i]) + ws(r) + ":" + self.items[i].write(r) + ws(r) for i in order]
        return s + "{" + (",".join(members) if members else ws(r)) + "}"


def gen_number(r: random.Random) -> Value:
    if r.randrange(12) == 0:
        return Value("num", digits="0")
    digits = str(1 + r.randrange(999)) if r.randrange(4) == 0 else gen_digits(r, 1 + r.randrange(25))
    digits = digits.rstrip("0")
    k = r.randrange(5)
    exp = 0
    if k == 2:
        exp = r.randrange(41) - 20
    elif k == 3:
        exp = r.randrange(801) - 400
    elif k == 4:
        exp = (MAX - r.randrange(4)) * (-1 if r.randrange(2) == 0 else 1)
    return Value("num", neg=r.randrange(3) == 0, digits=digits, exp=exp)


def gen_value(r: random.Random, depth: int) -> Value:
    k = r.randrange(10)
    if depth >= 3 and k >= 8:
        k = r.randrange(8)
    if k == 0:
        return Value("null")
    if k == 1:
        return Value("true" if r.randrange(2) == 0 else "false")
    if k <= 4:
        return gen_number(r)
    if k <= 7:
        return Value("str", s=gen_string(r, RUNES, 6))
    if k == 8:
        return Value("arr", items=[gen_value(r, depth + 1) for _ in range(r.randrange(5))])
    v = Value("obj")
    for _ in range(r.randrange(5)):
        key = gen_string(r, KEY_RUNES, 3)
        if key in v.keys:
            continue
        v.keys.append(key)
        v.items.append(gen_value(r, depth + 1))
    return v


def write_number(r: random.Random, v: Value) -> str:
    if v.digits == "0":
        return ["0", "-0", "0.0", "0e5", "-0.000E-3", "0E+0"][r.randrange(6)]
    zeros = r.randrange(4)
    d = v.digits + "0" * zeros
    frac = r.randrange(len(d) + 3)
    e = v.exp - zeros + frac
    if frac >= len(d):
        s = "0." + "0" * (frac - len(d)) + d
    elif frac > 0:
        s = d[: len(d) - frac] + "." + d[len(d) - frac :]
    else:
        s = d
    if v.neg:
        s = "-" + s
    if e != 0 or r.randrange(3) == 0:
        s += ("e" if r.randrange(2) == 0 else "E") + ("-" if e < 0 else "+" if r.randrange(2) == 0 else "")
        s += "0" * r.randrange(3) + str(abs(e))
    return s


def write_string(r: random.Random, s: str) -> str:
    def hex4(u: int) -> str:
        h = f"{u:04x}"
        return "\\u" + (h.upper() if r.randrange(2) == 0 else h)

    out = ['"']
    for ch in s:
        c = ord(ch)
        if ch in SHORT and r.randrange(3) > 0:
            out.append(SHORT[ch])
        elif c < 0x20 or ch in ('"', "\\") or r.randrange(5) == 0:
            if c >= 0x10000:
                out.append(hex4(0xD800 + ((c - 0x10000) >> 10)) + hex4(0xDC00 + ((c - 0x10000) & 0x3FF)))
            else:
                out.append(hex4(c))
        elif ch == "/" and r.randrange(2) == 0:
            out.append("\\/")
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


if __name__ == "__main__":
    unittest.main()
