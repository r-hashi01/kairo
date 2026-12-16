#!/usr/bin/env bash
# The run identity model (ADR 0097, ADR 0099): the decided rules must hold
# the four invariants at once, from a fresh start and from a legacy record;
# each old or rejected rule, on its own, must break its invariant; and the
# decided rules must let a replay after a restart reuse a finished payment
# and complete. The traces are written for the SDK replays.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$root/sdk/testdata/models/identity}
t="$root/scripts/qualification/tlc-trace.sh"
m=SdkRunIdentity
"$t" holds $m SdkRunIdentity
"$t" holds $m SdkRunIdentityLegacy
while read -r rule invariant; do
  name=$(echo "$rule" | sed -E 's/([a-z])([A-Z])/\1-\2/g' | tr '[:upper:]' '[:lower:]')
  "$t" breaks $m SdkRunIdentityNo$rule "$invariant" "$out/sdk-identity-no-$name.json" drop-init
done <<'RULES'
KeepStart StartInfoKept
CheckResubmit ResubmissionConsistent
Lossless ResubmissionConsistent
VersionOnlyJoins ResubmissionConsistent
RefuseLeavesRun ResubmissionConsistent
CheckCall ResubmissionConsistent
KeepDigest ConfirmedResultReused
SameGen GenerationsApart
SameGenAlways GenerationsApart
LostIsUnverifiable ResubmissionConsistent
LegacyByFormat ResubmissionConsistent
LegacyException ConfirmedResultReused
StopUnverifiable ConfirmedResultReused
CheckGen GenerationsApart
CheckReturnGen GenerationsApart
RULES
# With the start input only, both generations have it: the join decided by
# the other generation must be found by itself.
"$t" breaks $m SdkRunIdentityNoSameGenAlwaysSameInput GenerationsApart "$out/sdk-identity-no-same-gen-always-same-input.json" drop-init
"$t" breaks $m SdkRunIdentityNoCheckReturnGenSameInput GenerationsApart "$out/sdk-identity-no-check-return-gen-same-input.json" drop-init
# Made again over a call it did not take: the foreign run's call, changed.
"$t" breaks $m SdkRunIdentityNoStopUnverifiableForeign ResubmissionConsistent "$out/sdk-identity-no-stop-unverifiable-foreign.json" drop-init
# Without the foreign run, the input of every record is W's own: the lost
# digest must be found by itself.
"$t" breaks $m SdkRunIdentityNoLostIsUnverifiableOwn ResubmissionConsistent "$out/sdk-identity-no-lost-is-unverifiable-own.json" drop-init
"$t" breaks $m SdkRunIdentityCompletes NotReusedAndCompleted "$out/sdk-identity-completes.json" drop-init
"$t" breaks $m SdkRunIdentityCompletesLegacy NotReusedAndCompleted "$out/sdk-identity-completes-legacy.json" drop-init
