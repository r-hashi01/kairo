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
fn write_number(out: &mut String, f: f64) {
    if f == 0.0 || !f.is_finite() {
        // -0 is 0. JSON has no NaN or infinity: serde_json never holds them.
        out.push('0');
        return;
    }
    if f < 0.0 {
        out.push('-');
    }
    // Rust's `{:e}` is the shortest round-trip form: d[.ddd]e[-]x.
    let sci = format!("{:e}", f.abs());
    let (mantissa, exp) = sci.split_once('e').expect("{:e} has an exponent");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let k = digits.len() as i32;
    let n = exp.parse::<i32>().expect("{:e} exponent") + 1;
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

/// `s` as JSON.stringify writes it: only `"`, `\` and control characters are
/// escaped (not <, >, & or U+2028/U+2029).
fn write_string(out: &mut String, s: &str) {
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
        ] {
            let mut s = String::new();
            write_number(&mut s, f);
            assert_eq!(s, want, "{f}");
        }
    }
}
