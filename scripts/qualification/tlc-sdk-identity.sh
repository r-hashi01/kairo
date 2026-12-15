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
CheckCall ResubmissionConsistent
KeepDigest ConfirmedResultReused
SameGen ResubmissionConsistent
LegacyByFormat ResubmissionConsistent
LegacyException ConfirmedResultReused
StopUnverifiable ConfirmedResultReused
CheckGen GenerationsApart
RULES
"$t" breaks $m SdkRunIdentityCompletes NotReusedAndCompleted "$out/sdk-identity-completes.json" drop-init
"$t" breaks $m SdkRunIdentityCompletesLegacy NotReusedAndCompleted "$out/sdk-identity-completes-legacy.json" drop-init
