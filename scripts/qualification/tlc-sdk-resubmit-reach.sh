#!/usr/bin/env bash
# Which submissions of a child's id reach it (SdkResubmitReach.tla, ADR
# 0103): the traces kairod's engine replays (engine/resubmit_model_test.go).
# The rule ADR 0103 adopts (Draft65) and its upgrade (Draft65Old: SDKs that
# send no parent generation; Draft65Legacy: a child made before the update)
# give the witnesses, which the engine must replay to their end; the rules
# turned down give their counterexamples, whose violating step the engine
# must refuse or not reach. The traces keep the model's initial state (the
# first entry, "init"): it is chosen, and the replay sets it up.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$root/sdk/testdata/models/resubmit}
t="$root/scripts/qualification/tlc-trace.sh"
m=SdkResubmitReach
# The adopted rule holds every safety invariant, as do its upgrades within
# their scope.
"$t" holds $m SdkResubmitReachDraft65
"$t" holds $m SdkResubmitReachDraft65Old
"$t" holds $m SdkResubmitReachDraft65Legacy
# The witnesses (config, invariant violated once it happened, trace).
while read -r cfg invariant name; do
  "$t" breaks $m "$cfg" "$invariant" "$out/sdk-resubmit-$name.json"
done <<'WITNESSES'
SdkResubmitReachDraft65Wakes NotWokenAndCompleted draft65-wakes
SdkResubmitReachDraft65Reaches NotReachedAndCompleted draft65-reaches
SdkResubmitReachDraft65External NotExternalReachedAndCompleted draft65-external
SdkResubmitReachDraft65Omitted NotOmittedReachedExternal draft65-omitted
SdkResubmitReachDraft65OldReaches NotOldReachedAndCompleted draft65-old-reaches
SdkResubmitReachDraft65LegacyReaches NotReachedAndCompleted draft65-legacy-reaches
WITNESSES
# The rules turned down: their counterexamples.
while read -r cfg invariant name; do
  "$t" breaks $m "$cfg" "$invariant" "$out/sdk-resubmit-no-$name.json"
done <<'RULES'
SdkResubmitReachTodayReach65 ChildGoesOnOnlyWhenReached65 today-reach
SdkResubmitReachTodayMade ChildMadeUnderItsParent today-made
SdkResubmitReachIdReach65 ChildGoesOnOnlyWhenReached65 id-reach
SdkResubmitReachIdMade ChildMadeUnderItsParent id-made
SdkResubmitReachNoOriginReach65 ChildGoesOnOnlyWhenReached65 no-origin-reach
SdkResubmitReachDraft65LegacyGap ChildGoesOnOnlyWhenReached65 legacy-id-reach
RULES
# The origin not told apart still makes a child only under its parent run
# (it checks the generation when it makes one): no counterexample there.
"$t" holds $m SdkResubmitReachNoOrigin
