"""A run keeps the call-id rule it started with (ADR 0101).

A workflow run's start record (its row's input: the workflow, its version,
its input) keeps the version of the call-id rule the run uses, as the key
"call_id_rule". Every run started now writes CALL_ID_RULE (1): the call's
input made JSON once gives its id (ADR 0099).

The version is read from the start record as a JSON value, never from how
the record is written:

    no key           a run started before versions: driven with this SDK's
                     rule before ADR 0101, the JSON rule, which is version 1
    the number 1     version 1, the JSON rule
    anything else    a version unknown here: not driven (call_id_rule_unknown)
"""

from __future__ import annotations

import json
from typing import Any

#: The key of the start record that keeps the run's call-id rule.
CALL_ID_RULE_KEY = "call_id_rule"

#: The rule version every run starts with now: the JSON rule (ADR 0101,
#: decision 1).
CALL_ID_RULE = 1

#: The kind of CallIdRuleError: the same name in every SDK.
CALL_ID_RULE_UNKNOWN = "call_id_rule_unknown"


class CallIdRuleError(Exception):
    """A workflow run this SDK does not drive or replay: its start record
    keeps a call-id rule version this SDK does not know (ADR 0101). kind is
    CALL_ID_RULE_UNKNOWN. Nothing of the run is made, and it is not failed:
    its result can still be read."""

    def __init__(self, run_id: str, kind: str, reason: str) -> None:
        super().__init__(f"kairo: workflow {run_id} cannot be driven here: {reason} ({kind}, ADR 0101)")
        self.run_id = run_id
        self.kind = kind
        self.reason = reason


def check_call_id_rule(run_id: str, start: Any) -> None:
    """Returns if workflow run run_id, whose start record read as JSON is
    start, has a call-id rule this SDK has (version 1, or none: the same
    rule here); raises CallIdRuleError otherwise."""
    if not isinstance(start, dict) or CALL_ID_RULE_KEY not in start:
        return
    v = start[CALL_ID_RULE_KEY]
    # The number 1, however it is written (1, 1.0, 1e0): not true, nor "1".
    if type(v) in (int, float) and v == CALL_ID_RULE:
        return
    raise CallIdRuleError(run_id, CALL_ID_RULE_UNKNOWN, f"its call-id rule version {json.dumps(v)} is unknown here")
