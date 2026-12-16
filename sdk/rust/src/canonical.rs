//! Call ids (ADR 0049): a workflow's id, a hash of the call's kind and of its
//! input in canonical JSON, and how many such calls came before. Canonical
//! JSON is, byte for byte, what the TypeScript SDK makes of the same value
//! (`JSON.stringify` of each leaf, object keys in JavaScript's default sort
//! order), as in the Go and Python SDKs (ADR 0058, 0098): equal values,
//! equal text, equal ids, in every SDK. `sdk/testdata/callids.jsonl` holds
//! the cases they share.

use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Write;

/// The canonical JSON of `v`.
pub fn canonical<T: Serialize + ?Sized>(v: &T) -> Result<String, serde_json::Error> {
    let value = serde_json::to_value(v)?;
    Ok(canonical_value(&value))
}

/// The canonical JSON of the value JSON text `raw` is: of the text a call's
/// input was made once into, so that its id is of the text its row keeps and
/// its handler gets (ADR 0099).
pub(crate) fn canonical_text(raw: &str) -> Result<String, serde_json::Error> {
    let value: Value = serde_json::from_str(raw)?;
    Ok(canonical_value(&value))
}

/// The canonical JSON of a JSON value.
pub fn canonical_value(v: &Value) -> String {
    let mut out = String::new();
    write_value(&mut out, v);
    out
}

/// A call's run id: `<workflow>/<first 24 hex of sha256(kind "\0" canon)>.<n>`.
pub fn call_id(workflow: &str, kind: &str, canon: &str, n: usize) -> String {
    let mut h = Sha256::new();
    h.update(kind.as_bytes());
    h.update([0u8]);
    h.update(canon.as_bytes());
    let digest = h.finalize();
    let mut hex = String::with_capacity(24);
    for b in &digest[..12] {
        write!(hex, "{b:02x}").expect("writing to a String");
    }
    format!("{workflow}/{hex}.{n}")
}

fn write_value(out: &mut String, v: &Value) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            // JSON.parse makes every number a double: so is this one.
            write_number(out, n.as_f64().unwrap_or(0.0));
        }
        Value::String(s) => write_string(out, s),
        Value::Array(a) => {
            out.push('[');
            for (i, e) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_value(out, e);
            }
            out.push(']');
        }
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            // JavaScript's default sort: by UTF-16 code units.
            keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (i, k) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_string(out, k);
                out.push(':');
                write_value(out, &m[k.as_str()]);
            }
            out.push('}');
        }
    }
}

/// A finite double as JavaScript's Number::toString writes it (ECMAScript
/// Number::toString): the shortest digits that read back as it, positional
/// for decimal exponents from -6 to 20 and scientific otherwise; -0 as 0.
pub(crate) fn write_number(out: &mut String, f: f64) {
    if f == 0.0 || !f.is_finite() {
        // -0 is 0. JSON has no NaN or infinity: serde_json never holds them.
        out.push('0');
        return;
    }
    if f < 0.0 {
        out.push('-');
    }
    let (digits, n) = shortest(f.abs());
    let k = digits.len() as i32;
    if k <= n && n <= 21 {
        out.push_str(&digits);
        for _ in 0..(n - k) {
            out.push('0');
        }
    } else if 0 < n && n <= 21 {
        out.push_str(&digits[..n as usize]);
        out.push('.');
        out.push_str(&digits[n as usize..]);
    } else if -6 < n && n <= 0 {
        out.push_str("0.");
        for _ in 0..(-n) {
            out.push('0');
        }
        out.push_str(&digits);
    } else {
        out.push_str(&digits[..1]);
        if k > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        let e = n - 1;
        out.push('e');
        out.push(if e < 0 { '-' } else { '+' });
        write!(out, "{}", e.abs()).expect("writing to a String");
    }
}

/// The digits of a positive finite double as ECMAScript chooses them, and n
/// such that it is 0.digits × 10^n: the fewest digits that read back as it
/// (k); of the k-digit decimals that do, the one closest to its exact value;
/// of two as close, the one whose last digit is even (ECMAScript
/// Number::toString, step 5). Rust's shortest form gives k, not always that
/// choice: of 1000000000000000.2 and .3, both a quarter away from
/// 1000000000000000.25, it writes .3, JavaScript .2.
fn shortest(x: f64) -> (String, i32) {
    let (rust, rn) = sci_digits(&format!("{x:e}"));
    let k = rust.len();
    // A double's decimal expansion is exact within 767 significant digits:
    // 800 digits of the exact value, trailing zeros past its end.
    // Its k-digit neighbours are taken at the exact value's own exponent
    // (en), which is one less than n when the shortest form carried over a
    // power of ten (1e-7 is 9.99…e-8).
    let (exact, n) = sci_digits(&format!("{x:.800e}"));
    let down = exact[..k].to_string();
    let rest = exact[k..].trim_end_matches('0');
    if rest.is_empty() {
        return (trim(down), n);
    }
    let (up, un) = increment(&down, n);
    let reads_back = |d: &str, n: i32| format!("0.{d}e{n}").parse::<f64>() == Ok(x);
    let pick_down = match (reads_back(&down, n), reads_back(&up, un)) {
        (true, false) => true,
        (false, true) => false,
        (true, true) => {
            // rest is the part of the exact value past k digits: under, over
            // or at half a unit of the last digit.
            let half = rest.as_bytes()[0];
            if half != b'5' {
                half < b'5'
            } else if rest.len() > 1 {
                false
            } else {
                (down.as_bytes()[k - 1] - b'0').is_multiple_of(2)
            }
        }
        // Neither: not possible for a double; keep Rust's.
        (false, false) => return (trim(rust), rn),
    };
    if pick_down {
        (trim(down), n)
    } else {
        (trim(up), un)
    }
}

/// The significant digits of Rust's `{:e}` form and n (0.digits × 10^n).
fn sci_digits(sci: &str) -> (String, i32) {
    let (mantissa, exp) = sci.split_once('e').expect("{:e} has an exponent");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    (digits, exp.parse::<i32>().expect("{:e} exponent") + 1)
}

/// digits + 1 in its last place, and n (one more if it carried out).
fn increment(digits: &str, n: i32) -> (String, i32) {
    let mut b = digits.as_bytes().to_vec();
    let mut i = b.len();
    loop {
        if i == 0 {
            b.insert(0, b'1');
            b.pop();
            return (String::from_utf8(b).expect("ascii digits"), n + 1);
        }
        i -= 1;
        if b[i] == b'9' {
            b[i] = b'0';
        } else {
            b[i] += 1;
            return (String::from_utf8(b).expect("ascii digits"), n);
        }
    }
}

fn trim(mut d: String) -> String {
    while d.len() > 1 && d.ends_with('0') {
        d.pop();
    }
    d
}

/// `s` as JSON.stringify writes it: only `"`, `\` and control characters are
/// escaped (not <, >, & or U+2028/U+2029).
pub(crate) fn write_string(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                write!(out, "\\u{:04x}", c as u32).expect("writing to a String");
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    // The literals are the doubles meant, exactly (…0.25 is one).
    #[allow(clippy::excessive_precision)]
    #[test]
    fn numbers_as_javascript_writes_them() {
        for (f, want) in [
            (0.0, "0"),
            (-0.0, "0"),
            (1.0, "1"),
            (-1.5, "-1.5"),
            (1e21, "1e+21"),
            (1e20, "100000000000000000000"),
            (1e-7, "1e-7"),
            (1e-6, "0.000001"),
            (123456789012345680000.0, "123456789012345680000"),
            (1.2345e-10, "1.2345e-10"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e+308"),
            (0.1, "0.1"),
            (100.0, "100"),
            // Two shortest decimals as close: the one with the even digit.
            (1000000000000000.25, "1000000000000000.2"),
            (1000000000000000.75, "1000000000000000.8"),
            (9.5, "9.5"),
            (999999999999999.9, "999999999999999.9"),
        ] {
            let mut s = String::new();
            write_number(&mut s, f);
            assert_eq!(s, want, "{f}");
        }
    }
}
