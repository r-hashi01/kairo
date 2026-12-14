//! Call ids are the TypeScript SDK's: sdk/testdata/callids.jsonl (shared
//! with the Go and Python SDKs' tests) holds inputs at the edges (key order
//! with astral characters, <>&, U+2028, -0, 1e21, nesting), their canonical
//! JSON and their ids (ADR 0098, decision 7).

mod common;

use kairo_sdk::canonical::{call_id, canonical_value};
use serde::Deserialize;

#[derive(Deserialize)]
struct Case {
    input: serde_json::Value,
    canonical: String,
    id: String,
}

#[test]
fn call_ids_match_typescript() {
    let path = common::repo().join("sdk/testdata/callids.jsonl");
    let text = std::fs::read_to_string(&path).expect("sdk/testdata/callids.jsonl");
    let mut n = 0;
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let c: Case = serde_json::from_str(line).expect("a case");
        let canon = canonical_value(&c.input);
        assert_eq!(canon, c.canonical, "canonical({})", c.input);
        assert_eq!(
            call_id("wf-1", "kairo.call/llm", &canon, 2),
            c.id,
            "call_id({})",
            c.input
        );
        n += 1;
    }
    assert!(n >= 19, "{n} cases");
}
