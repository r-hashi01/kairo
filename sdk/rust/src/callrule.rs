//! The call-id rule a workflow run started with (ADR 0101): kept in its
//! start record (the workflow run row's input) as `"call_id_rule"`, and
//! read back as a JSON value only, never from how the record is written.
//!
//! Version 1 is the rule of every SDK: a call's id is of its input's JSON
//! text, made once (ADR 0099). A run without the key started before the
//! version was kept, and goes on with the rule this SDK had then: the Rust
//! SDK's was already the JSON rule, so both are driven alike here. Any other
//! value (2 or later, 0, a string, null) is a rule this SDK does not know:
//! such a run is not driven here (`Error::CallIdRuleUnknown`).

use crate::digest::canonical_input;
use crate::error::{CallIdRuleError, Error};
use serde_json::value::RawValue;
use std::collections::HashMap;

/// The start record's key of the call-id rule.
pub(crate) const KEY: &str = "call_id_rule";

/// The version every run made here keeps.
pub(crate) const VERSION: &str = "1";

/// Ok if run `id`, whose start record is `input`, may be driven (or
/// replayed) here: it keeps version 1, or no version. A record that is not
/// a JSON object keeps no version: it is judged as before (a workflow run
/// row without its input is no workflow to drive).
pub(crate) fn check(id: &str, input: Option<&str>) -> Result<(), Error> {
    // The record's members as they are: a null kept is a version too, not
    // its absence.
    let Some(rule) = input
        .and_then(|i| serde_json::from_str::<HashMap<String, Box<RawValue>>>(i).ok())
        .and_then(|mut m| m.remove(KEY))
    else {
        return Ok(());
    };
    // The number 1, however it is written (1, 1.0, 1e0), as JSON values
    // are compared (ADR 0099): not 1.0000000000000000001.
    if canonical_input(rule.get()).is_ok_and(|c| c == VERSION) {
        return Ok(());
    }
    Err(Error::CallIdRuleUnknown(CallIdRuleError {
        run_id: id.to_string(),
        rule: rule.get().to_string(),
    }))
}

#[cfg(test)]
mod tests {
    use super::check;

    #[test]
    fn versions() {
        for (input, ok) in [
            (r#"{"workflow":"w","input":1}"#, true),
            (r#"{"call_id_rule":1,"input":1,"workflow":"w"}"#, true),
            (r#"{"call_id_rule":1.0,"workflow":"w"}"#, true),
            (r#"{"call_id_rule":10e-1,"workflow":"w"}"#, true),
            (r#"{"call_id_rule":2,"workflow":"w"}"#, false),
            (r#"{"call_id_rule":0,"workflow":"w"}"#, false),
            (r#"{"call_id_rule":"1","workflow":"w"}"#, false),
            (r#"{"call_id_rule":null,"workflow":"w"}"#, false),
            (
                r#"{"call_id_rule":1.0000000000000000001,"workflow":"w"}"#,
                false,
            ),
            (r#"{"call_id_rule":[1],"workflow":"w"}"#, false),
        ] {
            let r = check("r", Some(input));
            assert_eq!(r.is_ok(), ok, "{input}: {r:?}");
            if let Err(e) = r {
                assert!(e.is_call_id_rule_unknown(), "{input}: {e}");
            }
        }
    }
}
