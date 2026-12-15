//! The core: kairo.wasm loaded and checked, and a call's run applied
//! through it (ADR 0098, decision 2).

mod common;

use kairo_sdk::core::{Core, Event};
use serde_json::json;
use serde_json::value::RawValue;

fn raw(v: serde_json::Value) -> Option<Box<RawValue>> {
    Some(RawValue::from_string(v.to_string()).unwrap())
}

#[test]
fn a_call_runs_through_the_core() {
    let mut core = Core::load(common::wasm()).expect("kairo.wasm");
    core.register(&json!([{"action": "llm", "effect": "unprotected", "destination_from": "$kairo_destination"}]))
        .expect("register");
    let plan = core
        .compile(&json!({"name": "kairo.call/llm", "root": {"kind": "step", "id": "call", "action": "llm",
            "input": {"in": "$input.in", "$kairo_destination": "$input.destination"}}}))
        .expect("compile");
    assert_eq!(plan.name, "kairo.call/llm");
    assert!(!plan.has_real);
    assert_eq!(
        plan.effects.get("llm").map(String::as_str),
        Some("unprotected")
    );

    let start = Event {
        kind: "start".into(),
        at: 1,
        data: raw(json!({"in": "hello"})),
        ..Default::default()
    };
    let (state, r) = core
        .apply(plan.plan, "wf-1/call.0", &[], &start, false)
        .expect("start");
    assert_eq!(r.status, "running");
    let d = r
        .commands
        .iter()
        .find(|c| c.kind == "dispatch")
        .expect("a dispatch");
    assert_eq!(d.action, "llm");
    assert_eq!(d.attempt, 1);
    let input: serde_json::Value = serde_json::from_str(d.input.as_ref().unwrap().get()).unwrap();
    assert_eq!(input["in"], "hello");

    let inspected = core.inspect(&state).expect("inspect");
    assert_eq!(inspected.dispatched, vec![d.act]);

    let ok = Event {
        kind: "step_ok".into(),
        at: 2,
        act: d.act,
        attempt: d.attempt,
        data: raw(json!("world")),
        ..Default::default()
    };
    let (state2, r2) = core
        .apply(plan.plan, "wf-1/call.0", &state, &ok, false)
        .expect("step_ok");
    assert_eq!(r2.status, "completed");
    assert_eq!(r2.output.as_ref().map(|o| o.get()), Some("\"world\""));

    // The same outcome again is stale: ignored, the state unchanged.
    let (state3, r3) = core
        .apply(plan.plan, "wf-1/call.0", &state2, &ok, false)
        .expect("stale");
    assert!(r3.ignored);
    assert_eq!(state3, state2);
}

#[test]
fn an_error_of_the_core_is_returned() {
    let mut core = Core::load(common::wasm()).expect("kairo.wasm");
    let err = core
        .compile(&json!({"name": "x", "root": {"kind": "no-such-kind"}}))
        .unwrap_err();
    assert!(!err.to_string().is_empty());
    let err = core
        .apply(
            42,
            "r",
            &[],
            &Event {
                kind: "start".into(),
                ..Default::default()
            },
            false,
        )
        .unwrap_err();
    assert!(err.to_string().contains("plan"), "{err}");
}

/// A module of another ABI, or one without an export this SDK calls, is
/// refused when it is loaded.
#[test]
fn a_module_of_another_abi_or_without_an_export_is_refused() {
    let other_abi = r#"(module
        (memory (export "memory") 1)
        (func (export "kairo_abi_version") (result i32) i32.const 2))"#;
    let err = Core::from_bytes(other_abi.as_bytes())
        .err()
        .expect("refused");
    assert!(err.to_string().contains("ABI 2"), "{err}");

    let older = r#"(module
        (memory (export "memory") 1)
        (func (export "kairo_abi_version") (result i32) i32.const 1))"#;
    let err = Core::from_bytes(older.as_bytes()).err().expect("refused");
    assert!(
        err.to_string().contains("kairo_inspect_run") && err.to_string().contains("0.6.1"),
        "{err}"
    );

    let err = Core::from_bytes(b"not wasm").err().expect("refused");
    assert!(err.to_string().starts_with("kairo.wasm"), "{err}");
}
