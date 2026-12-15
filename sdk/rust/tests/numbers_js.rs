//! Numbers in canonical JSON are JavaScript's (ADR 0098, decision 1: call
//! ids equal in every SDK): doubles at the edges of the decimal forms
//! (positional and scientific, ties between two shortest decimals, powers of
//! ten and two and their neighbours, subnormals) and random ones, each
//! written by this SDK and by node's JSON.stringify, must be the same text.
//! node is required: KAIRO_SKIP_JS=1 skips the test explicitly.

use kairo_sdk::canonical::canonical_value;
use std::io::Write;
use std::process::{Command, Stdio};

/// A fixed-seed generator (xorshift64*): the cases are the same every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
}

fn neighbours(out: &mut Vec<f64>, x: f64, n: u64) {
    if !x.is_finite() || x <= 0.0 {
        return;
    }
    let b = x.to_bits();
    for d in 0..=n {
        for v in [b.wrapping_add(d), b.wrapping_sub(d)] {
            let f = f64::from_bits(v);
            if f.is_finite() && f > 0.0 {
                out.push(f);
            }
        }
    }
}

// The literals are the doubles meant, exactly (…0.25 is one).
#[allow(clippy::excessive_precision)]
fn cases() -> Vec<f64> {
    let mut out = vec![
        5e-324,
        f64::MIN_POSITIVE,
        f64::MAX,
        1e21,
        1e-7,
        1e-6,
        1000000000000000.25,
        1000000000000000.75,
        0.1,
        0.3,
        123456789012345680000.0,
    ];
    for e in -324..=308 {
        if let Ok(x) = format!("1e{e}").parse::<f64>() {
            neighbours(&mut out, x, 3);
        }
    }
    for e in -1074..=1023 {
        neighbours(&mut out, 2f64.powi(e), 2);
    }
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    // Halves and quarters of integers where they are the last bits: ties
    // between two shortest decimals.
    for _ in 0..4000 {
        let int = (rng.next() % (1 << 53)) as f64;
        for frac in [0.25, 0.5, 0.75, 0.125, 0.375] {
            out.push(int + frac);
        }
    }
    // Decimals of few digits, scaled across the exponents.
    for _ in 0..4000 {
        let digits = rng.next() % 100_000_000;
        let e = (rng.next() % 60) as i32 - 30;
        if let Ok(x) = format!("{digits}e{e}").parse::<f64>() {
            out.push(x);
        }
    }
    // Any finite double.
    while out.len() < 60_000 {
        // Positive: each is also written negated below.
        let f = f64::from_bits(rng.next()).abs();
        if f.is_finite() && f > 0.0 {
            out.push(f);
        }
    }
    out
}

#[test]
fn numbers_are_written_as_javascript_writes_them() {
    if std::env::var("KAIRO_SKIP_JS").as_deref() == Ok("1") {
        eprintln!("KAIRO_SKIP_JS=1: not compared with JavaScript");
        return;
    }
    let cases = cases();
    // node reads the doubles' bits and writes JSON.stringify of each.
    let script = r#"
        const lines = require('fs').readFileSync(0, 'utf8').trim().split('\n');
        const b = new DataView(new ArrayBuffer(8));
        const out = lines.map((h) => { b.setBigUint64(0, BigInt('0x' + h)); return JSON.stringify(b.getFloat64(0)); });
        process.stdout.write(out.join('\n'));
    "#;
    let mut child = Command::new("node")
        .args(["-e", script])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("node, to compare with JavaScript (KAIRO_SKIP_JS=1 skips)");
    {
        let mut stdin = child.stdin.take().expect("stdin");
        let input: String = cases
            .iter()
            .map(|f| format!("{:016x}\n", f.to_bits()))
            .collect();
        stdin.write_all(input.as_bytes()).expect("writing to node");
    }
    let output = child.wait_with_output().expect("node");
    assert!(output.status.success(), "node failed");
    let js = String::from_utf8(output.stdout).expect("utf-8");
    let js: Vec<&str> = js.split('\n').collect();
    assert_eq!(js.len(), cases.len());
    let mut diff = Vec::new();
    for (f, want) in cases.iter().zip(js) {
        for x in [*f, -*f] {
            let got = canonical_value(&serde_json::Value::from(x));
            let want = if x < 0.0 {
                format!("-{want}")
            } else {
                want.to_string()
            };
            if got != want {
                diff.push(format!(
                    "{x:e} (bits {:016x}): {got}, JavaScript {want}",
                    x.to_bits()
                ));
            }
        }
    }
    assert!(
        diff.is_empty(),
        "{} of {} differ, e.g.:\n{}",
        diff.len(),
        cases.len() * 2,
        diff[..diff.len().min(10)].join("\n")
    );
    eprintln!(
        "{} doubles written as JavaScript writes them",
        cases.len() * 2
    );
}
