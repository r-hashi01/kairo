//! The digests every SDK makes of an input (ADR 0099, decision 6): the cases
//! in sdk/testdata/digests.jsonl (shared with the Go, TypeScript and Python
//! SDKs' tests), and properties on JSON values made from a fixed seed.

mod common;

use kairo_sdk::digest::{canonical_input, digest_of, input_digest, InputError, MAX_EXPONENT};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fmt::Write;

/// A line of sdk/testdata/digests.jsonl, or a case of
/// scripts/qualification/sdk-digests.sh. `utf16` gives a field of the request
/// as UTF-16 code units in place of its JSON string: a surrogate not in a pair,
/// which serde_json does not read into a `String`.
#[derive(Deserialize)]
struct Case {
    kind: Option<String>,
    name: Option<String>,
    destination: Option<String>,
    #[serde(default)]
    utf16: BTreeMap<String, Vec<u16>>,
    input: String,
    canonical: Option<String>,
    digest: Option<String>,
    error: Option<String>,
}

/// What the other SDKs reject a request that is not Unicode text with.
const REQUEST_NOT_UNICODE: &str = "request_not_unicode";

impl Case {
    /// The request's kind, name and destination, or `None` when a field
    /// given as UTF-16 is not Unicode text: a `&str` cannot hold it, so the
    /// conversion fails before any call (the other SDKs' request_not_unicode).
    fn request(&self) -> Option<(String, String, Option<String>)> {
        let mut kind = self.kind.clone().unwrap_or_default();
        let mut name = self.name.clone().unwrap_or_default();
        let mut destination = self.destination.clone();
        for (field, units) in &self.utf16 {
            let s = String::from_utf16(units).ok()?;
            match field.as_str() {
                "kind" => kind = s,
                "name" => name = s,
                "destination" => destination = Some(s),
                f => panic!("utf16 of {f}"),
            }
        }
        Some((kind, name, destination))
    }

    /// The answer: the digest and canonical form, or the error's kind.
    fn answer(&self) -> Result<(String, String), String> {
        let Some((kind, name, destination)) = self.request() else {
            return Err(REQUEST_NOT_UNICODE.to_string());
        };
        let d = input_digest(&kind, &name, destination.as_deref(), &self.input)
            .map_err(|e| e.kind.as_str().to_string())?;
        Ok((
            d,
            canonical_input(&self.input).expect("a digest has a canonical form"),
        ))
    }
}

fn kind_of(r: Result<String, InputError>) -> String {
    match r {
        Ok(c) => format!("no error ({c})"),
        Err(e) => e.kind.as_str().to_string(),
    }
}

#[test]
fn the_inputs_of_the_testdata() {
    let path = common::repo().join("sdk/testdata/digests.jsonl");
    let text = std::fs::read_to_string(&path).expect("sdk/testdata/digests.jsonl");
    let (mut valid, mut rejected, mut requests) = (0, 0, 0);
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let c: Case = serde_json::from_str(line).expect("a case");
        if let Some(want) = &c.error {
            rejected += 1;
            if c.kind.is_none() {
                assert_eq!(&kind_of(canonical_input(&c.input)), want, "{:?}", c.input);
            } else {
                requests += 1;
                assert_eq!(c.answer().err().as_ref(), Some(want), "{line}");
            }
            continue;
        }
        valid += 1;
        let canon = canonical_input(&c.input).unwrap_or_else(|e| panic!("{:?}: {e}", c.input));
        assert_eq!(Some(&canon), c.canonical.as_ref(), "{:?}", c.input);
        assert_eq!(
            c.answer().ok(),
            Some((c.digest.clone().unwrap(), canon)),
            "{line}"
        );
    }
    assert!(
        valid >= 100 && rejected >= 50 && requests >= 10,
        "{valid} valid and {rejected} rejected cases ({requests} requests)"
    );
}

/// A name with U+FFFD is a name like any other: its digest is not that of
/// another name.
#[test]
fn replacement_character_is_a_character() {
    let mut seen = std::collections::HashSet::new();
    for name in ["\u{fffd}", "\u{fffd}\u{fffd}", "a\u{fffd}b", "\u{1f600}"] {
        assert!(seen.insert(input_digest("action", name, Some("bank"), "1").unwrap()));
    }
    // Bytes that are not UTF-8 are not a &str: from_utf8_lossy would make
    // them U+FFFD, which is why a request is never converted that way.
    assert!(String::from_utf8(vec![0xff]).is_err());
    assert!(String::from_utf16(&[0xd800]).is_err());
}

#[test]
fn nesting_does_not_run_out_of_stack() {
    let n = 100_000;
    let text = "{\"a\":[".repeat(n) + "1.0" + &"]}".repeat(n);
    let want = "{\"a\":[".repeat(n) + "1" + &"]}".repeat(n);
    assert!(canonical_input(&text).unwrap() == want);
}

/// splitmix64: a fixed seed, the same values every run.
struct Rng(u64);

impl Rng {
    fn n(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        (z % n as u64) as usize
    }
}

/// A JSON value for the properties: numbers as c×10^e (digits without
/// leading or trailing zeros, or "0"), strings as code points.
enum Value {
    Lit(&'static str),
    Num { neg: bool, digits: String, exp: i64 },
    Str(String),
    Arr(Vec<Value>),
    Obj(Vec<(String, Value)>),
}

const RUNES: &[char] = &[
    'a',
    'B',
    'z',
    '0',
    ' ',
    '"',
    '\\',
    '/',
    '\0',
    '\u{1}',
    '\u{1f}',
    '\u{8}',
    '\n',
    '\t',
    '\u{7f}',
    '\u{e9}',
    '\u{2028}',
    '\u{e000}',
    '\u{ff61}',
    '\u{ffff}',
    '\u{1f600}',
    '\u{10000}',
    '\u{10ffff}',
];
const KEY_RUNES: &[char] = &[
    'a',
    'B',
    'b',
    '\u{e9}',
    '\u{e000}',
    '\u{ff61}',
    '\u{1f600}',
    '\u{10ffff}',
];

fn gen_string(r: &mut Rng, pool: &[char], most: usize) -> String {
    (0..r.n(most + 1)).map(|_| pool[r.n(pool.len())]).collect()
}

fn gen_digits(r: &mut Rng, n: usize) -> String {
    let mut s = (1 + r.n(9)).to_string();
    while s.len() < n {
        s.push(char::from(b'0' + r.n(10) as u8));
    }
    s
}

fn gen_number(r: &mut Rng) -> Value {
    if r.n(12) == 0 {
        return Value::Num {
            neg: false,
            digits: "0".into(),
            exp: 0,
        };
    }
    let digits = if r.n(4) == 0 {
        (1 + r.n(999)).to_string()
    } else {
        {
            let n = 1 + r.n(25);
            gen_digits(r, n)
        }
    };
    let digits = digits.trim_end_matches('0').to_string();
    let exp = match r.n(5) {
        2 => r.n(41) as i64 - 20,
        3 => r.n(801) as i64 - 400,
        4 => (MAX_EXPONENT - r.n(4) as i64) * if r.n(2) == 0 { -1 } else { 1 },
        _ => 0,
    };
    Value::Num {
        neg: r.n(3) == 0,
        digits,
        exp,
    }
}

fn gen_value(r: &mut Rng, depth: usize) -> Value {
    let mut k = r.n(10);
    if depth >= 3 && k >= 8 {
        k = r.n(8);
    }
    match k {
        0 => Value::Lit("null"),
        1 => Value::Lit(if r.n(2) == 0 { "true" } else { "false" }),
        2..=4 => gen_number(r),
        5..=7 => Value::Str(gen_string(r, RUNES, 6)),
        8 => Value::Arr((0..r.n(5)).map(|_| gen_value(r, depth + 1)).collect()),
        _ => {
            let mut members: Vec<(String, Value)> = Vec::new();
            for _ in 0..r.n(5) {
                let key = gen_string(r, KEY_RUNES, 3);
                if members.iter().any(|(k, _)| *k == key) {
                    continue;
                }
                let v = gen_value(r, depth + 1);
                members.push((key, v));
            }
            Value::Obj(members)
        }
    }
}

/// s as JSON.stringify writes it.
fn js_string(s: &str) -> String {
    let mut out = String::from('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => write!(out, "\\u{:04x}", c as u32).unwrap(),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

impl Value {
    /// The value's canonical form, from the value itself.
    fn canonical(&self) -> String {
        match self {
            Value::Lit(l) => l.to_string(),
            Value::Num { digits, .. } if digits == "0" => "0".into(),
            Value::Num { neg, digits, exp } => {
                let mut s = if *neg {
                    format!("-{digits}")
                } else {
                    digits.clone()
                };
                if *exp != 0 {
                    write!(s, "e{exp}").unwrap();
                }
                s
            }
            Value::Str(s) => js_string(s),
            Value::Arr(items) => {
                format!(
                    "[{}]",
                    items
                        .iter()
                        .map(Value::canonical)
                        .collect::<Vec<_>>()
                        .join(",")
                )
            }
            Value::Obj(members) => {
                let mut m: Vec<&(String, Value)> = members.iter().collect();
                m.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
                let parts: Vec<String> = m
                    .iter()
                    .map(|(k, v)| js_string(k) + ":" + &v.canonical())
                    .collect();
                format!("{{{}}}", parts.join(","))
            }
        }
    }

    /// One of the ways to write the value: whitespace, member order,
    /// escapes, where a number's point and exponent go.
    fn write(&self, r: &mut Rng) -> String {
        let mut s = ws(r);
        match self {
            Value::Lit(l) => s.push_str(l),
            Value::Num { neg, digits, exp } => s.push_str(&write_number(r, *neg, digits, *exp)),
            Value::Str(x) => s.push_str(&write_string(r, x)),
            Value::Arr(items) => {
                s.push('[');
                if items.is_empty() {
                    s.push_str(&ws(r));
                }
                for (i, e) in items.iter().enumerate() {
                    if i > 0 {
                        s.push(',');
                    }
                    s.push_str(&e.write(r));
                    s.push_str(&ws(r));
                }
                s.push(']');
            }
            Value::Obj(members) => {
                let mut order: Vec<usize> = (0..members.len()).collect();
                for i in (1..order.len()).rev() {
                    let j = r.n(i + 1);
                    order.swap(i, j);
                }
                s.push('{');
                if order.is_empty() {
                    s.push_str(&ws(r));
                }
                for (n, &i) in order.iter().enumerate() {
                    if n > 0 {
                        s.push(',');
                    }
                    s.push_str(&ws(r));
                    s.push_str(&write_string(r, &members[i].0));
                    s.push_str(&ws(r));
                    s.push(':');
                    s.push_str(&members[i].1.write(r));
                    s.push_str(&ws(r));
                }
                s.push('}');
            }
        }
        s
    }
}

fn ws(r: &mut Rng) -> String {
    let mut s = String::new();
    while r.n(4) == 0 {
        s.push([' ', '\t', '\n', '\r'][r.n(4)]);
    }
    s
}

fn write_number(r: &mut Rng, neg: bool, digits: &str, exp: i64) -> String {
    if digits == "0" {
        return ["0", "-0", "0.0", "0e5", "-0.000E-3", "0E+0"][r.n(6)].to_string();
    }
    let zeros = r.n(4);
    let d = digits.to_string() + &"0".repeat(zeros);
    let frac = r.n(d.len() + 3);
    let e = exp - zeros as i64 + frac as i64;
    let mut s = if frac >= d.len() {
        format!("0.{}{d}", "0".repeat(frac - d.len()))
    } else if frac > 0 {
        format!("{}.{}", &d[..d.len() - frac], &d[d.len() - frac..])
    } else {
        d
    };
    if neg {
        s.insert(0, '-');
    }
    if e != 0 || r.n(3) == 0 {
        s.push(if r.n(2) == 0 { 'e' } else { 'E' });
        if e < 0 {
            s.push('-');
        } else if r.n(2) == 0 {
            s.push('+');
        }
        s.push_str(&"0".repeat(r.n(3)));
        write!(s, "{}", e.abs()).unwrap();
    }
    s
}

fn write_string(r: &mut Rng, x: &str) -> String {
    let hex4 = |r: &mut Rng, u: u32| {
        let h = format!("{u:04x}");
        format!("\\u{}", if r.n(2) == 0 { h.to_uppercase() } else { h })
    };
    let mut out = String::from('"');
    for ch in x.chars() {
        let c = ch as u32;
        let short = match ch {
            '"' => Some("\\\""),
            '\\' => Some("\\\\"),
            '\u{8}' => Some("\\b"),
            '\u{c}' => Some("\\f"),
            '\n' => Some("\\n"),
            '\r' => Some("\\r"),
            '\t' => Some("\\t"),
            _ => None,
        };
        match short {
            Some(e) if r.n(3) > 0 => out.push_str(e),
            _ if c < 0x20 || ch == '"' || ch == '\\' || r.n(5) == 0 => {
                if c >= 0x10000 {
                    out.push_str(&hex4(r, 0xd800 + ((c - 0x10000) >> 10)));
                    out.push_str(&hex4(r, 0xdc00 + ((c - 0x10000) & 0x3ff)));
                } else {
                    out.push_str(&hex4(r, c));
                }
            }
            _ if ch == '/' && r.n(2) == 0 => out.push_str("\\/"),
            _ => out.push(ch),
        }
    }
    out.push('"');
    out
}

/// The integer n (decimal, maybe negative) one further from 0.
fn inc_decimal(n: &str) -> String {
    let (sign, abs) = n.strip_prefix('-').map_or(("", n), |a| ("-", a));
    let mut b = abs.as_bytes().to_vec();
    let mut i = b.len();
    loop {
        if i == 0 {
            b.insert(0, b'1');
            break;
        }
        i -= 1;
        if b[i] == b'9' {
            b[i] = b'0';
        } else {
            b[i] += 1;
            break;
        }
    }
    format!("{sign}{}", String::from_utf8(b).unwrap())
}

/// The canonical form is the value's (written out from the value itself),
/// canonicalizing it again changes nothing, any writing of the value has the
/// same digest, and an integer beyond 2^53 one apart has another.
#[test]
fn properties() {
    let mut r = Rng(20261215);
    for i in 0..2000 {
        let v = gen_value(&mut r, 0);
        let want = v.canonical();
        let a = v.write(&mut r) + &ws(&mut r);
        let b = v.write(&mut r) + &ws(&mut r);
        let ca = canonical_input(&a).unwrap_or_else(|e| panic!("case {i}: {a:?}: {e}"));
        assert_eq!(ca, want, "case {i}: {a:?}");
        assert_eq!(
            canonical_input(&ca).as_ref(),
            Ok(&ca),
            "case {i}: not idempotent"
        );
        assert_eq!(
            input_digest("workflow", "w", None, &a),
            input_digest("workflow", "w", None, &b),
            "case {i}: {a:?} and {b:?}"
        );
    }
    for i in 0..500 {
        let n = format!("{}{}", if r.n(2) == 0 { "-" } else { "" }, {
            let len = 17 + r.n(24);
            gen_digits(&mut r, len)
        });
        let m = inc_decimal(&n);
        let dn = input_digest("workflow", "w", None, &n).unwrap();
        assert_ne!(
            input_digest("workflow", "w", None, &m).unwrap(),
            dn,
            "case {i}: {n} and {m}"
        );
        let (sign, abs) = n.strip_prefix('-').map_or(("", n.as_str()), |a| ("-", a));
        for same in [
            format!("{n}.0"),
            format!("{n}e0"),
            format!("{n}0e-1"),
            format!("{sign}0.{abs}e{}", abs.len()),
        ] {
            assert_eq!(
                input_digest("workflow", "w", None, &same).as_ref(),
                Ok(&dn),
                "case {i}: {n} and {same}"
            );
        }
    }
}

/// The request is part of the digest, its strings unambiguous: requests made
/// of the same characters, split otherwise or with a NUL inside, a
/// destination or none, have other digests.
#[test]
fn requests() {
    let mut r = Rng(7);
    let pool = ['a', 'b', '\0', '/', '"', '\\', '\u{1f600}'];
    let mut seen = std::collections::HashMap::new();
    for _ in 0..3000 {
        let kind = gen_string(&mut r, &pool, 3);
        let name = gen_string(&mut r, &pool, 3);
        let dest = (r.n(2) == 0).then(|| gen_string(&mut r, &pool, 2));
        let d = digest_of(&kind, &name, dest.as_deref(), "1");
        let q = (kind, name, dest);
        let p = seen.entry(d).or_insert_with(|| q.clone());
        assert_eq!(*p, q, "the same digest");
    }
}

/// The cases scripts/qualification/sdk-digests.sh writes (KAIRO_DIGEST_CASES),
/// computed into KAIRO_DIGEST_OUT for the SDKs to compare; nothing without
/// them.
#[test]
fn driver() {
    let (Ok(cases), Ok(out)) = (
        std::env::var("KAIRO_DIGEST_CASES"),
        std::env::var("KAIRO_DIGEST_OUT"),
    ) else {
        return;
    };
    let text = std::fs::read_to_string(cases).expect("the cases");
    let mut w = String::new();
    for line in text.split('\n').filter(|l| !l.is_empty()) {
        let c: Case = serde_json::from_str(line).expect("a case");
        match c.answer() {
            Ok((d, canon)) => writeln!(w, "ok {d} {canon}").unwrap(),
            Err(kind) => writeln!(w, "error {kind}").unwrap(),
        }
    }
    std::fs::write(out, w).expect("writing the results");
}
