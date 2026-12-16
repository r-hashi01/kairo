"""The digest a run or a call keeps of its input (ADR 0099, decision 6), and
the canonical form of an input's JSON text it is made of (decision 3): the
same text and digest in every SDK (sdk/testdata/digests.jsonl)."""

from __future__ import annotations

import hashlib
import json
import re

#: The kinds of InputError: the same names in every SDK.
INVALID_JSON = "invalid_json"  # not JSON text (trailing data, a malformed number, a bad escape, ...)
DUPLICATE_KEY = "duplicate_key"  # an object has a key twice (after escapes are decoded)
LONE_SURROGATE = "lone_surrogate"  # a surrogate not in a pair: a \uXXXX escape, or a code point of the text
EXPONENT_OUT_OF_RANGE = "exponent_out_of_range"  # a number c×10^e with |e| > 10^15
REQUEST_NOT_UNICODE = "request_not_unicode"  # kind, name or destination is not Unicode text (a surrogate code point)

#: Bounds e in a number's canonical form c×10^e.
MAX_EXPONENT = 10**15


class InputError(ValueError):
    """Why an input has no digest: its JSON text has no canonical form, or
    the request is not Unicode text. kind is one of the names above."""

    def __init__(self, kind: str, detail: str) -> None:
        if kind == REQUEST_NOT_UNICODE:
            super().__init__(f"kairo: request is not Unicode text ({kind}): {detail}")
        else:
            super().__init__(f"kairo: input is not canonical JSON ({kind}): {detail}")
        self.kind = kind


def input_digest(kind: str, name: str, destination: str | None, text: str | bytes) -> str:
    """sha256 of the JSON array [kind,name,destination,canonical] (see
    digest_of), in lowercase hex. kind is "workflow" (a run of a workflow,
    at the top or a child: name is the workflow's), "action" (a call: name
    is the action's, destination its destination or None) or "wait" (name
    is the wait's); destination is None but for an action with one. It is
    not a call's id, which hashes the input as JavaScript numbers have it.

    The request is checked before the input: kind, name and destination
    that are not Unicode text are request_not_unicode whatever the input."""
    _check_request(kind, name, destination)
    return digest_of(kind, name, destination, canonical_input(text))


_SURROGATE = re.compile("[\ud800-\udfff]")


def _check_request(kind: str, name: str, destination: str | None) -> None:
    """Rejects kind, name and destination that are not Unicode text: a str
    can hold a surrogate code point (two of them are not a pair), which has
    no UTF-8 form. Every SDK rejects them with the same kind (Go: bytes that
    are not UTF-8; a Rust &str cannot hold one)."""
    for field, s in (("kind", kind), ("name", name), ("destination", destination)):
        if s is not None and _SURROGATE.search(s):
            raise InputError(REQUEST_NOT_UNICODE, f"{field} {s!r} has a surrogate code point")


def digest_of(kind: str, name: str, destination: str | None, canon: str) -> str:
    """The digest of an input already in canonical form: the array's
    strings as JSON.stringify writes them (a NUL as \\u0000), so that no two
    requests are the same text. A request that is not Unicode text is an
    InputError."""
    _check_request(kind, name, destination)
    dest = "null" if destination is None else _js_string(destination)
    request = "[" + _js_string(kind) + "," + _js_string(name) + "," + dest + "," + canon + "]"
    return hashlib.sha256(request.encode()).hexdigest()


def canonical_input(text: str | bytes) -> str:
    """JSON text in the form inputs are compared in, read from the text
    itself so that no number is rounded:

    - a number is its exact decimal value c×10^e (c an integer without
      trailing zeros): c alone when e is 0, else c, "e" and e (1e2, 25e-2,
      -15e-1); every zero is 0;
    - a string as JSON.stringify writes it;
    - object keys in UTF-16 code unit order, as call ids have them;
    - no whitespace.

    Text that is not JSON (bytes that are not UTF-8 too), an object with a
    key twice, a surrogate not in a pair and a number whose e is beyond
    ±10^15 raise InputError. The parser keeps its own stack: no nesting is
    too deep."""
    if isinstance(text, (bytes, bytearray)):
        try:
            text = bytes(text).decode("utf-8")
        except UnicodeDecodeError as e:
            raise InputError(INVALID_JSON, f"not UTF-8: {e}") from None
    p = _Parser(text)
    stack: list[_Node] = []
    p.ws()
    while True:
        v = p.value()
        if v.open:
            stack.append(v)
            if v.open == "{":
                p.member(v)
            continue
        # v is a whole value: it goes in its container, which may end here.
        while True:
            if not stack:
                p.ws()
                if p.pos != len(text):
                    raise InputError(INVALID_JSON, f"data after the value at {p.pos}")
                return _write(v)
            f = stack[-1]
            f.kids.append(v)
            p.ws()
            c = text[p.pos : p.pos + 1]
            if c == ",":
                p.pos += 1
                p.ws()
                if f.open == "{":
                    p.member(f)
                break
            if c == ("}" if f.open == "{" else "]"):
                p.pos += 1
                f.close()
                v = f
                stack.pop()
                continue
            raise p.unexpected()


class _Node:
    """A value read: a scalar's canonical text, or an array or object ({ or
    [ in open; empty ones are scalars)."""

    __slots__ = ("text", "open", "kids", "keys", "seen")

    def __init__(self, text: str = "", open: str = "") -> None:
        self.text = text
        self.open = open
        self.kids: list[_Node] = []
        self.keys: list[str] = []
        self.seen: set[str] | None = set() if open == "{" else None

    def close(self) -> None:
        """Sorts an object's members by key, in UTF-16 code units."""
        self.seen = None
        if self.open != "{":
            return
        idx = sorted(range(len(self.keys)), key=lambda i: self.keys[i].encode("utf-16-be"))
        self.keys = [self.keys[i] for i in idx]
        self.kids = [self.kids[i] for i in idx]


def _write(root: _Node) -> str:
    """The canonical form, written with its own stack."""
    out: list[str] = []
    stack: list[list] = [[root, 0]]
    while stack:
        top = stack[-1]
        n, i = top
        if not n.open:
            out.append(n.text)
            stack.pop()
            continue
        if i == 0:
            out.append(n.open)
        if i == len(n.kids):
            out.append("}" if n.open == "{" else "]")
            stack.pop()
            continue
        if i > 0:
            out.append(",")
        if n.open == "{":
            out.append(_js_string(n.keys[i]))
            out.append(":")
        top[1] = i + 1
        stack.append([n.kids[i], 0])
    return "".join(out)


def _js_string(s: str) -> str:
    """s as JSON.stringify writes it: only ", \\ and control characters
    escaped (\\u00xx in lowercase when there is no short form)."""
    return json.dumps(s, ensure_ascii=False)


_PLAIN = re.compile('[^"\\\\\x00-\x1f\ud800-\udfff]*')
_WS = re.compile("[ \t\n\r]*")
_DIGITS = re.compile("[0-9]*")
_HEX4 = re.compile("[0-9a-fA-F]{4}")
_ESCAPES = {'"': '"', "\\": "\\", "/": "/", "b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t"}


class _Parser:
    __slots__ = ("s", "pos")

    def __init__(self, s: str) -> None:
        self.s = s
        self.pos = 0

    def ws(self) -> None:
        self.pos = _WS.match(self.s, self.pos).end()

    def unexpected(self) -> InputError:
        if self.pos >= len(self.s):
            return InputError(INVALID_JSON, "unexpected end of the text")
        return InputError(INVALID_JSON, f"unexpected {self.s[self.pos]!r} at {self.pos}")

    def value(self) -> _Node:
        """A scalar, or a non-empty array or object it opens (its first
        member not read yet)."""
        s = self.s
        c = s[self.pos : self.pos + 1]
        if c in ("{", "["):
            self.pos += 1
            self.ws()
            end = "}" if c == "{" else "]"
            if s.startswith(end, self.pos):
                self.pos += 1
                return _Node(c + end)
            return _Node(open=c)
        if c == '"':
            return _Node(_js_string(self.string()))
        if c == "-" or (c and "0" <= c <= "9"):
            return _Node(self.number())
        for lit in ("true", "false", "null"):
            if s.startswith(lit, self.pos):
                self.pos += len(lit)
                return _Node(lit)
        raise self.unexpected()

    def member(self, f: _Node) -> None:
        """An object's key and the colon after it."""
        if not self.s.startswith('"', self.pos):
            raise self.unexpected()
        k = self.string()
        assert f.seen is not None
        if k in f.seen:
            raise InputError(DUPLICATE_KEY, f"key {json.dumps(k, ensure_ascii=False)} twice")
        f.seen.add(k)
        f.keys.append(k)
        self.ws()
        if not self.s.startswith(":", self.pos):
            raise self.unexpected()
        self.pos += 1
        self.ws()

    def string(self) -> str:
        """A string, its escapes decoded."""
        s = self.s
        self.pos += 1  # "
        parts: list[str] = []
        while True:
            end = _PLAIN.match(s, self.pos).end()
            parts.append(s[self.pos : end])
            self.pos = end
            if end >= len(s):
                raise InputError(INVALID_JSON, "unterminated string")
            c = s[end]
            if c == '"':
                self.pos += 1
                return "".join(parts)
            if "\ud800" <= c <= "\udfff":
                # A str holds code points: a surrogate in one is never in a pair.
                raise InputError(LONE_SURROGATE, f"a lone surrogate at {end}")
            if c < " ":
                raise InputError(INVALID_JSON, f"control character in a string at {end}")
            # A backslash.
            e = s[end + 1 : end + 2]
            self.pos += 2
            if e in _ESCAPES:
                parts.append(_ESCAPES[e])
            elif e == "u":
                u = self.hex4(self.pos)
                if u < 0:
                    raise InputError(INVALID_JSON, f"bad \\u escape at {self.pos - 2}")
                self.pos += 4
                if 0xD800 <= u <= 0xDBFF:
                    # A pair is \uD8xx\uDCxx: anything else after the high
                    # half leaves it alone.
                    lo = self.hex4(self.pos + 2) if s.startswith("\\u", self.pos) else -1
                    if not 0xDC00 <= lo <= 0xDFFF:
                        raise InputError(LONE_SURROGATE, f"\\u{u:x} not followed by a low surrogate")
                    self.pos += 6
                    parts.append(chr(0x10000 + ((u - 0xD800) << 10) + (lo - 0xDC00)))
                elif 0xDC00 <= u <= 0xDFFF:
                    raise InputError(LONE_SURROGATE, f"\\u{u:x} not after a high surrogate")
                else:
                    parts.append(chr(u))
            elif e == "":
                raise InputError(INVALID_JSON, "unterminated string")
            else:
                raise InputError(INVALID_JSON, f"bad escape at {end}")

    def hex4(self, i: int) -> int:
        """The value of the four hex digits at i, or -1 if there are not four."""
        m = _HEX4.match(self.s, i)
        return int(m.group(), 16) if m else -1

    def digits(self) -> int:
        start = self.pos
        self.pos = _DIGITS.match(self.s, self.pos).end()
        return self.pos - start

    def number(self) -> str:
        """A number (JSON's grammar), written as its exact value."""
        s = self.s
        neg = s.startswith("-", self.pos)
        if neg:
            self.pos += 1
        start = self.pos
        c = s[self.pos : self.pos + 1]
        if c == "0":
            self.pos += 1
        elif c and "1" <= c <= "9":
            self.digits()
        else:
            raise self.unexpected()
        whole = s[start : self.pos]
        frac = ""
        if s.startswith(".", self.pos):
            self.pos += 1
            fs = self.pos
            if self.digits() == 0:
                raise self.unexpected()
            frac = s[fs : self.pos]
        exp = 0
        if s[self.pos : self.pos + 1] in ("e", "E"):
            self.pos += 1
            eneg = False
            if s[self.pos : self.pos + 1] in ("+", "-"):
                eneg = s[self.pos] == "-"
                self.pos += 1
            es = self.pos
            if self.digits() == 0:
                raise self.unexpected()
            exp = _exponent_value(s[es : self.pos])
            if eneg:
                exp = -exp
        return _decimal_form(neg, whole + frac, exp - len(frac))


def _exponent_value(ds: str) -> int:
    """A written exponent's value, held at 10^17 when it is larger (as the
    other SDKs hold it: no text is long enough for its fraction or trailing
    zeros to bring that back within ±10^15)."""
    ds = ds.lstrip("0")
    if len(ds) > 17:
        return 10**17
    return int(ds) if ds else 0


def _decimal_form(neg: bool, digits: str, exp: int) -> str:
    """The value digits×10^exp as c×10^e, c without leading or trailing zeros."""
    digits = digits.lstrip("0")
    if not digits:
        return "0"
    c = digits.rstrip("0")
    exp += len(digits) - len(c)
    if exp > MAX_EXPONENT or exp < -MAX_EXPONENT:
        raise InputError(EXPONENT_OUT_OF_RANGE, f"the exponent of {c}e{exp} is beyond ±10^15")
    return ("-" if neg else "") + c + (f"e{exp}" if exp else "")
