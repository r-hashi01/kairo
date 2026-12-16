//! The digest a run or a call keeps of its input (ADR 0099, decision 6), and
//! the canonical form of an input's JSON text it is made of (decision 3):
//! the same text and digest in every SDK (`sdk/testdata/digests.jsonl`
//! holds the cases they share). It is not a call's id
//! ([`crate::canonical::call_id`]), which hashes the input as JavaScript
//! numbers have it.
//!
//! The canonical form is read from the text itself, so that no number is
//! rounded (serde_json would make it an f64 or a 64-bit integer):
//!
//! - a number is its exact decimal value c×10^e (c an integer without
//!   trailing zeros): c alone when e is 0, else c, `e` and e (`1e2`,
//!   `25e-2`, `-15e-1`); every zero is `0`;
//! - a string as `JSON.stringify` writes it;
//! - object keys in UTF-16 code unit order, as call ids have them;
//! - no whitespace.
//!
//! Text that is not JSON, an object with a key twice, an escaped surrogate
//! not in a pair and a number whose e is beyond ±10^15 are errors
//! ([`InputError`]). The parser keeps its own stack: no nesting is too deep.

use crate::canonical::write_string;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fmt::{self, Write};

/// Bounds e in a number's canonical form c×10^e.
pub const MAX_EXPONENT: i64 = 1_000_000_000_000_000;

/// The kinds of [`InputError`]: the same names in every SDK.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputErrorKind {
    /// Not JSON text (trailing data, a malformed number, a bad escape, ...).
    InvalidJson,
    /// An object has a key twice (after escapes are decoded).
    DuplicateKey,
    /// A `\uXXXX` escape of a surrogate not in a pair.
    LoneSurrogate,
    /// A number c×10^e with |e| > 10^15.
    ExponentOutOfRange,
}

impl InputErrorKind {
    /// The kind's name, as every SDK has it.
    pub fn as_str(self) -> &'static str {
        match self {
            InputErrorKind::InvalidJson => "invalid_json",
            InputErrorKind::DuplicateKey => "duplicate_key",
            InputErrorKind::LoneSurrogate => "lone_surrogate",
            InputErrorKind::ExponentOutOfRange => "exponent_out_of_range",
        }
    }
}

/// Why an input's JSON text has no canonical form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputError {
    pub kind: InputErrorKind,
    pub detail: String,
}

impl fmt::Display for InputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "kairo: input is not canonical JSON ({}): {}",
            self.kind.as_str(),
            self.detail
        )
    }
}

impl std::error::Error for InputError {}

fn err<T>(kind: InputErrorKind, detail: impl Into<String>) -> Result<T, InputError> {
    Err(InputError {
        kind,
        detail: detail.into(),
    })
}

/// sha256 of the JSON array `[kind,name,destination,canonical]` (see
/// [`digest_of`]), in lowercase hex. `kind` is `"workflow"` (a run of a
/// workflow, at the top or a child: `name` is the workflow's), `"action"` (a
/// call: `name` is the action's, `destination` its destination or `None`) or
/// `"wait"` (`name` is the wait's); `destination` is `None` but for an action
/// with one.
///
/// The other SDKs reject a request that is not Unicode text
/// (`request_not_unicode`: Go bytes that are not UTF-8, a TypeScript or
/// Python string with a surrogate not in a pair); a `&str` is always Unicode
/// text, so here the type rejects it before the call (`String::from_utf8`,
/// `String::from_utf16`).
pub fn input_digest(
    kind: &str,
    name: &str,
    destination: Option<&str>,
    text: &str,
) -> Result<String, InputError> {
    Ok(digest_of(kind, name, destination, &canonical_input(text)?))
}

/// The digest of an input already in canonical form: the array's strings as
/// `JSON.stringify` writes them (a NUL as `\u0000`), so that no two requests
/// are the same text.
pub fn digest_of(kind: &str, name: &str, destination: Option<&str>, canon: &str) -> String {
    let mut request = String::with_capacity(kind.len() + name.len() + canon.len() + 16);
    request.push('[');
    write_string(&mut request, kind);
    request.push(',');
    write_string(&mut request, name);
    request.push(',');
    match destination {
        None => request.push_str("null"),
        Some(d) => write_string(&mut request, d),
    }
    request.push(',');
    request.push_str(canon);
    request.push(']');
    let mut hex = String::with_capacity(64);
    for b in Sha256::digest(request.as_bytes()) {
        write!(hex, "{b:02x}").expect("writing to a String");
    }
    hex
}

/// A value read: a scalar's canonical text, or an array or object (`{` or
/// `[` in open; empty ones are scalars).
struct Node {
    text: String,
    open: u8,
    kids: Vec<Node>,
    keys: Vec<String>,
    seen: Option<HashSet<String>>,
}

impl Drop for Node {
    // Without its own stack, dropping deep nesting would overflow it.
    fn drop(&mut self) {
        let mut stack = std::mem::take(&mut self.kids);
        while let Some(mut n) = stack.pop() {
            stack.append(&mut n.kids);
        }
    }
}

impl Node {
    fn new(text: String, open: u8) -> Node {
        Node {
            text,
            open,
            kids: Vec::new(),
            keys: Vec::new(),
            seen: (open == b'{').then(HashSet::new),
        }
    }

    fn scalar(text: String) -> Node {
        Node::new(text, 0)
    }

    /// Sorts an object's members by key, in UTF-16 code units.
    fn close(&mut self) {
        self.seen = None;
        if self.open != b'{' {
            return;
        }
        let mut members: Vec<(String, Node)> = std::mem::take(&mut self.keys)
            .into_iter()
            .zip(std::mem::take(&mut self.kids))
            .collect();
        members.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
        for (k, v) in members {
            self.keys.push(k);
            self.kids.push(v);
        }
    }

    /// The canonical form, written with its own stack.
    fn write(&self) -> String {
        let mut out = String::new();
        let mut stack: Vec<(&Node, usize)> = vec![(self, 0)];
        while let Some(top) = stack.last_mut() {
            let (n, i) = (top.0, top.1);
            if n.open == 0 {
                out.push_str(&n.text);
                stack.pop();
                continue;
            }
            if i == 0 {
                out.push(n.open as char);
            }
            if i == n.kids.len() {
                out.push((n.open + 2) as char); // } or ]
                stack.pop();
                continue;
            }
            if i > 0 {
                out.push(',');
            }
            if n.open == b'{' {
                write_string(&mut out, &n.keys[i]);
                out.push(':');
            }
            top.1 += 1;
            stack.push((&n.kids[i], 0));
        }
        out
    }
}

/// `text` in the form inputs are compared in (see the module).
pub fn canonical_input(text: &str) -> Result<String, InputError> {
    let mut p = Parser { s: text, pos: 0 };
    let mut stack: Vec<Node> = Vec::new();
    p.ws();
    loop {
        let mut v = p.value()?;
        if v.open != 0 {
            if v.open == b'{' {
                p.member(&mut v)?;
            }
            stack.push(v);
            continue;
        }
        // v is a whole value: it goes in its container, which may end here.
        loop {
            let Some(f) = stack.last_mut() else {
                p.ws();
                if p.pos != text.len() {
                    return err(
                        InputErrorKind::InvalidJson,
                        format!("data after the value at byte {}", p.pos),
                    );
                }
                return Ok(v.write());
            };
            f.kids.push(v);
            p.ws();
            let c = p.peek();
            if c == Some(b',') {
                p.pos += 1;
                p.ws();
                if f.open == b'{' {
                    p.member(f)?;
                }
                break;
            }
            if c == Some(f.open + 2) {
                p.pos += 1;
                f.close();
                v = stack.pop().expect("the container just closed");
                continue;
            }
            return Err(p.unexpected());
        }
    }
}

struct Parser<'a> {
    s: &'a str,
    pos: usize,
}

impl Parser<'_> {
    fn bytes(&self) -> &[u8] {
        self.s.as_bytes()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes().get(self.pos).copied()
    }

    fn ws(&mut self) {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.peek() {
            self.pos += 1;
        }
    }

    fn unexpected(&self) -> InputError {
        let detail = match self.s[self.pos..].chars().next() {
            None => "unexpected end of the text".to_string(),
            Some(c) => format!("unexpected {c:?} at byte {}", self.pos),
        };
        InputError {
            kind: InputErrorKind::InvalidJson,
            detail,
        }
    }

    /// A scalar, or a non-empty array or object it opens (its first member
    /// not read yet).
    fn value(&mut self) -> Result<Node, InputError> {
        match self.peek() {
            Some(c @ (b'{' | b'[')) => {
                self.pos += 1;
                self.ws();
                if self.peek() == Some(c + 2) {
                    self.pos += 1;
                    let text = if c == b'{' { "{}" } else { "[]" };
                    return Ok(Node::scalar(text.to_string()));
                }
                Ok(Node::new(String::new(), c))
            }
            Some(b'"') => {
                let s = self.string()?;
                let mut out = String::with_capacity(s.len() + 2);
                write_string(&mut out, &s);
                Ok(Node::scalar(out))
            }
            Some(b'-' | b'0'..=b'9') => Ok(Node::scalar(self.number()?)),
            _ => {
                for lit in ["true", "false", "null"] {
                    if self.s[self.pos..].starts_with(lit) {
                        self.pos += lit.len();
                        return Ok(Node::scalar(lit.to_string()));
                    }
                }
                Err(self.unexpected())
            }
        }
    }

    /// An object's key and the colon after it.
    fn member(&mut self, f: &mut Node) -> Result<(), InputError> {
        if self.peek() != Some(b'"') {
            return Err(self.unexpected());
        }
        let k = self.string()?;
        let seen = f.seen.as_mut().expect("an open object");
        if seen.contains(&k) {
            return err(InputErrorKind::DuplicateKey, format!("key {k:?} twice"));
        }
        seen.insert(k.clone());
        f.keys.push(k);
        self.ws();
        if self.peek() != Some(b':') {
            return Err(self.unexpected());
        }
        self.pos += 1;
        self.ws();
        Ok(())
    }

    /// A string, its escapes decoded.
    fn string(&mut self) -> Result<String, InputError> {
        self.pos += 1; // "
        let mut out = String::new();
        loop {
            let start = self.pos;
            while let Some(c) = self.peek() {
                if c == b'"' || c == b'\\' || c < 0x20 {
                    break;
                }
                self.pos += 1;
            }
            // Stopped at an ASCII byte or the end: a char boundary.
            out.push_str(&self.s[start..self.pos]);
            let Some(c) = self.peek() else {
                return err(InputErrorKind::InvalidJson, "unterminated string");
            };
            if c == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            if c < 0x20 {
                return err(
                    InputErrorKind::InvalidJson,
                    format!("control character in a string at byte {}", self.pos),
                );
            }
            // A backslash.
            let Some(e) = self.bytes().get(self.pos + 1).copied() else {
                return err(InputErrorKind::InvalidJson, "unterminated string");
            };
            self.pos += 2;
            match e {
                b'"' | b'\\' | b'/' => out.push(e as char),
                b'b' => out.push('\u{08}'),
                b'f' => out.push('\u{0c}'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                b'u' => {
                    let Some(u) = self.hex4(self.pos) else {
                        return err(
                            InputErrorKind::InvalidJson,
                            format!("bad \\u escape at byte {}", self.pos - 2),
                        );
                    };
                    self.pos += 4;
                    match u {
                        0xd800..=0xdbff => {
                            // A pair is \uD8xx\uDCxx: anything else after the
                            // high half leaves it alone.
                            let lo = if self.s[self.pos..].starts_with("\\u") {
                                self.hex4(self.pos + 2)
                            } else {
                                None
                            };
                            let Some(lo @ 0xdc00..=0xdfff) = lo else {
                                return err(
                                    InputErrorKind::LoneSurrogate,
                                    format!("\\u{u:x} not followed by a low surrogate"),
                                );
                            };
                            self.pos += 6;
                            let c = 0x10000 + ((u - 0xd800) << 10) + (lo - 0xdc00);
                            out.push(char::from_u32(c).expect("a pair is a char"));
                        }
                        0xdc00..=0xdfff => {
                            return err(
                                InputErrorKind::LoneSurrogate,
                                format!("\\u{u:x} not after a high surrogate"),
                            );
                        }
                        _ => out.push(char::from_u32(u).expect("not a surrogate")),
                    }
                }
                _ => {
                    return err(
                        InputErrorKind::InvalidJson,
                        format!("bad escape at byte {}", self.pos - 2),
                    );
                }
            }
        }
    }

    /// The value of the four hex digits at i, if there are four.
    fn hex4(&self, i: usize) -> Option<u32> {
        let h = self.bytes().get(i..i + 4)?;
        let mut u = 0u32;
        for &c in h {
            u = u << 4 | (c as char).to_digit(16)?;
        }
        Some(u)
    }

    fn digits(&mut self) -> usize {
        let start = self.pos;
        while let Some(b'0'..=b'9') = self.peek() {
            self.pos += 1;
        }
        self.pos - start
    }

    /// A number (JSON's grammar), written as its exact value.
    fn number(&mut self) -> Result<String, InputError> {
        let neg = self.peek() == Some(b'-');
        if neg {
            self.pos += 1;
        }
        let start = self.pos;
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                self.digits();
            }
            _ => return Err(self.unexpected()),
        }
        let whole = &self.s[start..self.pos];
        let mut frac = "";
        if self.peek() == Some(b'.') {
            self.pos += 1;
            let fs = self.pos;
            if self.digits() == 0 {
                return Err(self.unexpected());
            }
            frac = &self.s[fs..self.pos];
        }
        let mut exp: i64 = 0;
        if let Some(b'e' | b'E') = self.peek() {
            self.pos += 1;
            let mut eneg = false;
            if let Some(c @ (b'+' | b'-')) = self.peek() {
                eneg = c == b'-';
                self.pos += 1;
            }
            let es = self.pos;
            if self.digits() == 0 {
                return Err(self.unexpected());
            }
            exp = exponent_value(&self.s[es..self.pos]);
            if eneg {
                exp = -exp;
            }
        }
        decimal_form(
            neg,
            &format!("{whole}{frac}"),
            exp - i64::try_from(frac.len()).expect("a length"),
        )
    }
}

/// A written exponent's value, held at 10^17 when it is larger: no text is
/// long enough for its fraction or trailing zeros to bring that back within
/// ±10^15.
fn exponent_value(ds: &str) -> i64 {
    let ds = ds.trim_start_matches('0');
    if ds.len() > 17 {
        return 100_000_000_000_000_000;
    }
    if ds.is_empty() {
        return 0;
    }
    ds.parse().expect("at most 17 digits")
}

/// The value digits×10^exp as c×10^e, c without leading or trailing zeros.
fn decimal_form(neg: bool, digits: &str, exp: i64) -> Result<String, InputError> {
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Ok("0".to_string());
    }
    let c = digits.trim_end_matches('0');
    let exp = exp + i64::try_from(digits.len() - c.len()).expect("a length");
    if !(-MAX_EXPONENT..=MAX_EXPONENT).contains(&exp) {
        return err(
            InputErrorKind::ExponentOutOfRange,
            format!("the exponent of {c}e{exp} is beyond ±10^15"),
        );
    }
    let mut out = String::with_capacity(c.len() + 8);
    if neg {
        out.push('-');
    }
    out.push_str(c);
    if exp != 0 {
        write!(out, "e{exp}").expect("writing to a String");
    }
    Ok(out)
}
