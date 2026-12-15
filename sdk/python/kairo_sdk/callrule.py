"""A run keeps the call-id rule it started with (ADR 0100).

A workflow run's start record (its row's input: the workflow, its version,
its input) keeps the version of the call-id rule the run uses, as the key
"call_id_rule". Every run started now writes CALL_ID_RULE (1): the call's
input made JSON once gives its id (ADR 0099). The Python SDK's rule has
always been that one.

A start record without the key is of a run started before ADR 0100. Its rule
is the one of the SDK family that wrote the record, read from the record's
original text (ADR 0100, decision 3 and 5), not from a JSON value read back
from it:

    {"workflow":"         TypeScript (JSON.stringify): the old TypeScript
                          rule, which this SDK does not have
    {"workflow": "        Python (json.dumps): the JSON rule
    {"external_parent":   Go (json.Marshal sorts the keys, and writes no
    {"input":             space after a colon), not followed by a space:
                          the JSON rule
    anything else         the family cannot be told: no rule

A record read back and written again (moved to a JSONB column, say: keys
sorted, a space after each colon) is of no family: {"input": ... is not
Go's (ADR 0100: a record whose form changed is not guaranteed).

A run with no rule here (a TypeScript family run, one whose family cannot be
told, a version this SDK does not know) is not driven, and not replayed: the
same error kinds as every SDK's."""

from __future__ import annotations

from typing import Any

from .identity import _members

#: The key of the start record that keeps the run's call-id rule.
CALL_ID_RULE_KEY = "call_id_rule"

#: The rule version every run starts with now: the JSON rule (ADR 0100,
#: decision 1).
CALL_ID_RULE = 1

#: The kinds of CallIdRuleError: the same names in every SDK.
CALL_ID_RULE_UNSUPPORTED = "call_id_rule_unsupported"
CALL_ID_RULE_UNKNOWN = "call_id_rule_unknown"

#: The SDK families of a start record without a version.
FAMILY_TS = "ts"
FAMILY_JSON = "json"

_TS_PREFIX = '{"workflow":"'
_PYTHON_PREFIX = '{"workflow": "'
_GO_PREFIXES = ('{"external_parent":', '{"input":')


class CallIdRuleError(Exception):
    """A workflow run this SDK cannot drive or replay: its call-id rule is not
    one it has (ADR 0100). kind is CALL_ID_RULE_UNSUPPORTED (a run started
    before ADR 0100 by the TypeScript SDK, whose old rule only the
    TypeScript SDK has) or CALL_ID_RULE_UNKNOWN (a run whose start record's
    family cannot be told, or of a rule version unknown here). Nothing of
    the run changed, and it is not failed."""

    def __init__(self, run_id: str, kind: str, reason: str) -> None:
        super().__init__(f"kairo: workflow {run_id} cannot be driven here: {reason} ({kind}, ADR 0100)")
        self.run_id = run_id
        self.kind = kind
        self.reason = reason


def family_of(raw: str) -> str | None:
    """The SDK family that wrote raw, a start record without a rule version,
    from its original text: FAMILY_TS, FAMILY_JSON (Go or Python), or None
    when it cannot be told."""
    if raw.startswith(_TS_PREFIX):
        return FAMILY_TS
    if raw.startswith(_PYTHON_PREFIX):
        return FAMILY_JSON
    for key in _GO_PREFIXES:
        # Go writes no space after a colon: one there was written again.
        if raw.startswith(key) and len(raw) > len(key) and raw[len(key)] not in " \t\r\n":
            return FAMILY_JSON
    return None


def check_start_record(run_id: str, raw: str | None) -> None:
    """Returns if workflow run run_id, whose start record's original text (as
    its store keeps it) is raw, uses the JSON rule; raises CallIdRuleError
    otherwise."""
    members = _members(raw)
    if raw is None or members is None:
        raise CallIdRuleError(run_id, CALL_ID_RULE_UNKNOWN, "its start record is not a JSON object")
    version = members.get(CALL_ID_RULE_KEY)
    if version is not None:
        # The JSON integer 1, as every SDK writes it: 1.0, "1", true are not.
        if version == str(CALL_ID_RULE):
            return
        raise CallIdRuleError(run_id, CALL_ID_RULE_UNKNOWN, f"its call-id rule {version} is unknown here")
    family = family_of(raw)
    if family == FAMILY_JSON:
        return
    if family == FAMILY_TS:
        raise CallIdRuleError(
            run_id,
            CALL_ID_RULE_UNSUPPORTED,
            "it started before call-id rule versions, by the TypeScript SDK: only the TypeScript SDK has its call-id rule",
        )
    raise CallIdRuleError(run_id, CALL_ID_RULE_UNKNOWN, "it started before call-id rule versions, and the SDK that wrote its start record cannot be told")


def check_start_value(run_id: str, value: Any) -> None:
    """check_start_record for a start record only read back as a JSON value
    (kairod: its API does not give the record's original text). A run
    without a rule version cannot be told the family of from that: it is
    not driven."""
    if not isinstance(value, dict):
        raise CallIdRuleError(run_id, CALL_ID_RULE_UNKNOWN, "its start record is not a JSON object")
    if CALL_ID_RULE_KEY in value:
        v = value[CALL_ID_RULE_KEY]
        if type(v) is int and v == CALL_ID_RULE:
            return
        raise CallIdRuleError(run_id, CALL_ID_RULE_UNKNOWN, f"its call-id rule {v!r} is unknown here")
    raise CallIdRuleError(
        run_id,
        CALL_ID_RULE_UNKNOWN,
        "it started before call-id rule versions, and kairod does not give its start record's original text to tell the SDK that wrote it",
    )
