//! A run keeps the request it was started with (ADR 0099, sdk/go/identity.go):
//! a run of an id that exists already is driven with its own definition and
//! input, and a request that reaches it (a submission with the same id, a
//! replay reaching a call or a child workflow it made) is checked with the
//! run's start information first: its kind and name, and the digest of its
//! input (`crate::digest`), kept with the run's row from when it is made.

use crate::digest::{canonical_input, digest_of};
use crate::error::{Error, RequestMismatchError, RequestUnverifiableError};
use crate::kairo::{workflow_of, PLAN_CALL, PLAN_WAIT, PLAN_WORKFLOW};
use crate::store::RunRow;
use serde::Deserialize;
use serde_json::value::RawValue;

/// Kinds of request (ADR 0099): not the call ids' kinds.
pub(crate) const REQUEST_WORKFLOW: &str = "workflow";
pub(crate) const REQUEST_ACTION: &str = "action";
pub(crate) const REQUEST_WAIT: &str = "wait";

/// The form of the digest a new row keeps (RunRow::input_digest_version):
/// 0 is a row of the form before it.
pub(crate) const INPUT_DIGEST_VERSION: i64 = 1;

/// What a run is made for: its kind and name, an action call's destination
/// (None: none), and its input, canonical and digested.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Request {
    pub(crate) kind: String,
    pub(crate) name: String,
    pub(crate) destination: Option<String>,
    pub(crate) canon: String,
    pub(crate) digest: String,
}

/// The request of kind and name with the JSON text input. An input with no
/// canonical form is an error (Error::Input): it is not submitted or called
/// (ADR 0099, decision 3). A `&str` is always Unicode text: no request is
/// refused as not being so here.
pub(crate) fn new_request(
    kind: &str,
    name: &str,
    destination: Option<&str>,
    input: &str,
) -> Result<Request, Error> {
    let canon = canonical_input(input).map_err(Error::Input)?;
    let digest = digest_of(kind, name, destination, &canon);
    Ok(Request {
        kind: kind.to_string(),
        name: name.to_string(),
        destination: destination.map(str::to_string),
        canon,
        digest,
    })
}

/// The request of a call of plan (an action's or a wait's) with input text
/// (the JSON text its row keeps as {"in"}, and its handler gets).
pub(crate) fn call_request(
    plan: &str,
    text: &str,
    destination: Option<&str>,
) -> Result<Request, Error> {
    let (kind, name) = plan_request(plan)
        .ok_or_else(|| Error::Other(format!("kairo: plan {plan} makes no call")))?;
    new_request(kind, &name, destination.filter(|d| !d.is_empty()), text)
}

/// The kind and name of a call of plan: an action's, or a wait's (its
/// signal's name; its timeout is the plan's, not the call's).
pub(crate) fn plan_request(plan: &str) -> Option<(&'static str, String)> {
    if let Some(action) = plan.strip_prefix(PLAN_CALL) {
        return Some((REQUEST_ACTION, action.to_string()));
    }
    if let Some(wait) = plan.strip_prefix(PLAN_WAIT) {
        let name = wait.split('@').next().unwrap_or(wait);
        return Some((REQUEST_WAIT, name.to_string()));
    }
    None
}

/// The request a row was made for, read from its plan and its input.
pub(crate) struct RowRequest {
    pub(crate) kind: String,
    pub(crate) name: String,
    pub(crate) destination: Option<String>,
    /// The input's JSON text; None: it cannot be read.
    pub(crate) input: Option<String>,
}

/// The request `row` was made for. A call's input missing is null:
/// TypeScript's JSON.stringify drops an undefined one.
pub(crate) fn row_request(row: &RunRow) -> RowRequest {
    if row.plan == PLAN_WORKFLOW {
        return match workflow_of(row.input.as_deref()) {
            Some((name, _, input)) => RowRequest {
                kind: REQUEST_WORKFLOW.into(),
                name,
                destination: None,
                input: workflow_input_kept(row.input.as_deref()).then_some(input),
            },
            None => RowRequest {
                kind: REQUEST_WORKFLOW.into(),
                name: row.workflow.clone(),
                destination: None,
                input: None,
            },
        };
    }
    let Some((kind, name)) = plan_request(&row.plan) else {
        return RowRequest {
            kind: String::new(),
            name: row.plan.clone(),
            destination: None,
            input: None,
        };
    };
    #[derive(Deserialize)]
    struct Call {
        #[serde(default)]
        r#in: Option<Box<RawValue>>,
        #[serde(default)]
        destination: Option<String>,
    }
    match row
        .input
        .as_deref()
        .and_then(|i| serde_json::from_str::<Call>(i).ok())
    {
        Some(c) => RowRequest {
            kind: kind.into(),
            name,
            destination: c.destination,
            input: Some(
                c.r#in
                    .map_or_else(|| "null".into(), |r| r.get().to_string()),
            ),
        },
        None => RowRequest {
            kind: kind.into(),
            name,
            destination: None,
            input: None,
        },
    }
}

/// Whether a workflow row's input keeps the workflow's input ({"input"}
/// present, null included): one without it cannot be read.
fn workflow_input_kept(input: Option<&str>) -> bool {
    #[derive(Deserialize)]
    struct W {
        #[serde(default, deserialize_with = "present")]
        input: Option<()>,
    }
    fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<()>, D::Error> {
        serde::de::IgnoredAny::deserialize(d).map(|_| Some(()))
    }
    input
        .and_then(|i| serde_json::from_str::<W>(i).ok())
        .is_some_and(|w| w.input.is_some())
}

/// 64 lowercase hex digits, as digest_of writes it.
pub(crate) fn well_formed_digest(d: &str) -> bool {
    d.len() == 64
        && d.bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn unverifiable(run_id: &str, reason: impl Into<String>) -> Error {
    Error::RequestUnverifiable(RequestUnverifiableError {
        run_id: run_id.to_string(),
        reason: reason.into(),
    })
}

/// Checks request q against run row (run_id), in the transaction that found
/// it: Ok if it was made for q (its version is not compared: it goes on with
/// its own, ADR 0060). It writes nothing: a row is not given a digest, its
/// form or a generation for being checked. By the row's form
/// (input_digest_version) and digest:
///
///  - 0, none: a row of the form before the digest, checked by the input it
///    keeps, digested now (an embedded run keeps it until its tree is
///    removed, so no row is taken unchecked); unverifiable if it cannot be
///    read or has no canonical form
///  - 0, a digest: unverifiable (the form before has none)
///  - 1, well formed: checked by the digest
///  - 1, none or not well formed: unverifiable
///  - another form: unverifiable
///
/// Another request is Error::RequestMismatch; unverifiable,
/// Error::RequestUnverifiable.
pub(crate) fn verify_request(run_id: &str, row: &RunRow, q: &Request) -> Result<(), Error> {
    let r = row_request(row);
    let mut canon = String::new();
    match (row.input_digest_version, row.input_digest.as_deref()) {
        (0, None) => {
            let Some(input) = &r.input else {
                return Err(unverifiable(
                    run_id,
                    "it keeps no input digest, and its input cannot be read",
                ));
            };
            canon = canonical_input(input).map_err(|e| {
                unverifiable(
                    run_id,
                    format!("it keeps no input digest, and its input has no canonical form: {e}"),
                )
            })?;
        }
        (0, Some(_)) => {
            return Err(unverifiable(
                run_id,
                "its row of the form before input digests has one",
            ))
        }
        (v, _) if v != INPUT_DIGEST_VERSION => {
            return Err(unverifiable(
                run_id,
                format!("its input digest is of form {v}, unknown here"),
            ))
        }
        (_, None) => return Err(unverifiable(run_id, "its input digest is missing")),
        (_, Some(d)) if !well_formed_digest(d) => {
            return Err(unverifiable(run_id, "its input digest is malformed"))
        }
        (_, Some(d)) if d == q.digest => return Ok(()), // of the kind, name and destination too
        _ => {}
    }
    let mut differs = Vec::new();
    if r.kind != q.kind {
        differs.push("kind".to_string());
    }
    if r.name != q.name {
        differs.push("name".to_string());
    }
    if r.destination != q.destination {
        differs.push("destination".to_string());
    }
    if row.input_digest_version == 0 {
        if canon != q.canon {
            differs.push("input".to_string());
        }
    } else if digest_of(&r.kind, &r.name, r.destination.as_deref(), &q.canon)
        != row.input_digest.as_deref().unwrap_or_default()
    {
        // q's input under the row's own request: another digest, another
        // input.
        differs.push("input".to_string());
    }
    if differs.is_empty() && row.input_digest_version != 0 {
        // The digests differ, though nothing read from the row does: its
        // digest is not of the request its row reads as. Not joined.
        differs.push("input".to_string());
    }
    if differs.is_empty() {
        return Ok(());
    }
    Err(Error::RequestMismatch(RequestMismatchError {
        run_id: run_id.to_string(),
        differs,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wf(name: &str, input: &str, digest: Option<&str>) -> RunRow {
        RunRow {
            plan: PLAN_WORKFLOW.into(),
            workflow: name.into(),
            input: Some(format!(
                "{{\"input\":{input},\"version\":\"v1\",\"workflow\":\"{name}\"}}"
            )),
            input_digest_version: if digest.is_some() { 1 } else { 0 },
            input_digest: digest.map(str::to_string),
            ..Default::default()
        }
    }

    fn call(action: &str, input: &str, digest: Option<&str>) -> RunRow {
        RunRow {
            plan: format!("{PLAN_CALL}{action}"),
            input: Some(input.into()),
            input_digest_version: if digest.is_some() { 1 } else { 0 },
            input_digest: digest.map(str::to_string),
            ..Default::default()
        }
    }

    fn q(kind: &str, name: &str, dest: Option<&str>, input: &str) -> Request {
        new_request(kind, name, dest, input).expect("a request")
    }

    fn differs(r: Result<(), Error>) -> Option<Vec<String>> {
        match r {
            Ok(()) => None,
            Err(Error::RequestMismatch(m)) => Some(m.differs),
            Err(e) => Some(vec![format!("{e}")]),
        }
    }

    // The table of sdk/go/identity_internal_test.go's TestVerifyRequest.
    #[test]
    fn verify_request_by_form_and_digest() {
        let order = q(REQUEST_WORKFLOW, "order", None, "9007199254740992");
        let order2 = q(REQUEST_WORKFLOW, "order", None, "9007199254740993");
        let refund = q(REQUEST_WORKFLOW, "refund", None, "9007199254740992");
        let pay = q(REQUEST_ACTION, "pay", None, "{\"a\":1}");
        let pay_eu = q(REQUEST_ACTION, "pay", Some("eu"), "{\"a\":1}");
        let wait = q(REQUEST_WAIT, "go", None, "null");
        let d = |r: &Request| Some(r.digest.clone());
        let mut versioned = wf("order", "9007199254740992", d(&order).as_deref());
        versioned.input =
            Some("{\"input\":9007199254740992,\"version\":\"v9\",\"workflow\":\"order\"}".into());
        let mut timed = call("x", "{\"in\":null}", d(&wait).as_deref());
        timed.plan = format!("{PLAN_WAIT}go@5000");
        let pay_wf = q(REQUEST_WORKFLOW, "pay", None, "{\"a\":1}");
        let go_null = q(REQUEST_ACTION, "go", None, "null");
        let cases: Vec<(&str, RunRow, &Request, Option<Vec<&str>>)> = vec![
            (
                "digest same",
                wf("order", "9007199254740992", d(&order).as_deref()),
                &order,
                None,
            ),
            ("digest, the version not compared", versioned, &order, None),
            (
                "digest, another input",
                wf("order", "9007199254740992", d(&order).as_deref()),
                &order2,
                Some(vec!["input"]),
            ),
            (
                "digest, another workflow",
                wf("order", "9007199254740992", d(&order).as_deref()),
                &refund,
                Some(vec!["name"]),
            ),
            (
                "digest, another kind",
                wf("pay", "{\"a\":1}", d(&pay_wf).as_deref()),
                &pay,
                Some(vec!["kind"]),
            ),
            (
                "digest, another destination",
                call("pay", "{\"in\":{\"a\":1}}", d(&pay).as_deref()),
                &pay_eu,
                Some(vec!["destination"]),
            ),
            (
                "digest, of the destination",
                call(
                    "pay",
                    "{\"destination\":\"eu\",\"in\":{\"a\":1}}",
                    d(&pay_eu).as_deref(),
                ),
                &pay_eu,
                None,
            ),
            ("digest of a wait with a timeout", timed, &wait, None),
            (
                "legacy, the input written otherwise",
                wf("order", "9.007199254740992e15", None),
                &order,
                None,
            ),
            (
                "legacy, another input",
                wf("order", "9007199254740992", None),
                &order2,
                Some(vec!["input"]),
            ),
            (
                "legacy call, input missing is null",
                call("go", "{}", None),
                &go_null,
                None,
            ),
        ];
        for (name, row, req, want) in cases {
            let got = differs(verify_request("r", &row, req));
            let want = want.map(|w| w.iter().map(|s| s.to_string()).collect::<Vec<_>>());
            assert_eq!(got, want, "{name}");
        }
        // Unverifiable.
        let mut unreadable = wf("order", "1", None);
        unreadable.input = Some("{\"workflow\":\"order\"}".into());
        let mut no_canon = wf("order", "1", None);
        no_canon.input = Some("{\"input\":{\"a\":1,\"a\":2},\"workflow\":\"order\"}".into());
        let bad: Vec<(&str, RunRow)> = vec![
            ("legacy, no input", unreadable),
            ("legacy, no canonical form", no_canon),
            ("form 0 with a digest", {
                let mut r = wf("order", "9007199254740992", None);
                r.input_digest = Some("a".repeat(64));
                r
            }),
            ("form 1 without a digest", {
                let mut r = wf("order", "9007199254740992", None);
                r.input_digest_version = 1;
                r
            }),
            (
                "form 1 malformed",
                wf("order", "9007199254740992", Some(&"Z".repeat(64))),
            ),
            ("unknown form", {
                let mut r = wf("order", "9007199254740992", d(&order).as_deref());
                r.input_digest_version = 2;
                r
            }),
        ];
        for (name, row) in bad {
            match verify_request("r", &row, &order) {
                Err(Error::RequestUnverifiable(u)) if u.run_id == "r" => {}
                other => panic!("{name}: {other:?}"),
            }
        }
    }
}
