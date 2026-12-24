#!/usr/bin/env bash
# What an SDK on kairod gives back (SdkResult.tla, docs/verification-model.ja.md
# stage 2): the traces the shared runner plays on each SDK's driver
# (internal/conformance). Every rule the SDKs follow now holds the safety
# (and, with a child, the progress); each fault of the ADR 0103 reviews the
# model has (one rule turned back) breaks the property that detects it; the
# witnesses give traces of behaviours an SDK must go through. The traces
# keep the model's initial state (the first entry: the scenario).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$root/sdk/testdata/models/sdkresult}
t="$root/scripts/qualification/tlc-trace.sh"
m=SdkResult
"$t" holds $m SdkResultRun
"$t" holds $m SdkResultChild
while read -r cfg invariant name; do
  "$t" breaks $m "$cfg" "$invariant" "$out/sdkresult-$name.json"
done <<'TRACES'
SdkResultWitnessRerun NotReturnedAfterARerun rerun
SdkResultWitnessReplay NotReplayedTheChild replay
SdkResultWitnessRunUnkept NotLostTheRunUnkept run-not-kept
SdkResultWitnessChildLost NotLostTheChild child-lost
SdkResultWitnessChildUnkept NotLostTheChildUnkept child-not-kept
SdkResultWitnessFirstCallRefused NotRefusedTheFirstCall first-call-refused
SdkResultWitnessOldResume NotRefusedAnOldResume old-resume-refused
SdkResultWitnessReplayCrosses NotRefusedAfterTheClaim replay-crosses-retention
SdkResultNoSubmitGenKept ResultIdentity fault-06-submit-gen
SdkResultNoChildGenKept ResultIdentity fault-12-child-gen
SdkResultNoFinishedChildTaken ResultReused fault-14-finished-child
SdkResultNoSubmitChecksAge CallOnce fault-0105-age-at-claim-only
SdkResultNoClaimChecksAge AnswersJustified fault-0105-claim-unchecked
TRACES
