#!/usr/bin/env bash
# What a resubmission may change through kairod, and when (ADR 0099
# decision 2, ADR 0062, ADR 0059): the candidate rules of
# SdkResubmitWake.tla, each checked against the safety invariants and the
# two witnesses (a matching resubmission wakes a parked run that then
# completes; a replay reaching an unreached call makes it go on). The
# counterexamples are written to a directory of their own (not the SDK
# replays' sdk/testdata/models).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$(mktemp -d)}
t="$root/scripts/qualification/tlc-trace.sh"
m=SdkResubmitWake
# B and C hold every safety invariant; N too, by waking nothing.
"$t" holds $m SdkResubmitWakeB
"$t" holds $m SdkResubmitWakeC
"$t" holds $m SdkResubmitWakeN
# A (today): the submit wakes before the check.
"$t" holds $m SdkResubmitWakeA
"$t" breaks $m SdkResubmitWakeARefusal RefusalLeavesRun "$out/a-refusal.json" drop-init
"$t" breaks $m SdkResubmitWakeAChange ChangedOnlyByItsRequest "$out/a-change.json" drop-init
"$t" breaks $m SdkResubmitWakeACall CallGoesOnOnlyWhenReached "$out/a-call.json" drop-init
# Bp: the wake after the check, of whatever generation is there.
"$t" holds $m SdkResubmitWakeBp
"$t" breaks $m SdkResubmitWakeBpGen GenerationsApart "$out/bp-gen.json" drop-init
"$t" breaks $m SdkResubmitWakeBpChange ChangedOnlyByItsRequest "$out/bp-change.json" drop-init
# The witnesses: every rule but N wakes a parked run and reaches a call.
for r in A B Bp C; do
  "$t" breaks $m SdkResubmitWake${r}Wakes NotWokenAndCompleted "$out/$r-wakes.json" drop-init
  "$t" breaks $m SdkResubmitWake${r}Reaches NotReachedAndCompleted "$out/$r-reaches.json" drop-init
done
"$t" holds $m SdkResubmitWakeNWakes
"$t" holds $m SdkResubmitWakeNReaches
# The verdict invariants find a check not of the generation found.
"$t" breaks $m SdkResubmitWakeBNoSameGen VerdictsTrue "$out/b-no-same-gen.json" drop-init
"$t" breaks $m SdkResubmitWakeBNoSameGenGen GenerationsApart "$out/b-no-same-gen-gen.json" drop-init
