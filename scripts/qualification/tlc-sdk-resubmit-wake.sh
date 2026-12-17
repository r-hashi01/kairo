#!/usr/bin/env bash
# What a resubmission may change through kairod, and when (ADR 0099
# decision 2, ADR 0062, ADR 0059): the candidate rules of
# SdkResubmitWake.tla, each checked against the safety invariants and the
# two witnesses (a matching resubmission wakes a parked run that then
# completes; a replay reaching an unreached call makes it go on); then the
# conditions under which C's submit reaches a child (SdkResubmitReach.tla).
# The counterexamples are written to a directory of their own (not the SDK
# replays' sdk/testdata/models). Liveness is not checked: the witnesses
# show only that the wanted behaviours exist.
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

# With C (kairod checks the request in the submit): which submissions of a
# child's id reach it (SdkResubmitReach.tla; ADR 0062, 0065, 0067).
m=SdkResubmitReach
# The draft: a named parent compared by id and generation, the child's
# origin by its external mark, an omitted parent reaching nothing.
"$t" holds $m SdkResubmitReachDraft
# Today: an omitted parent passes, a named one by id only.
"$t" holds $m SdkResubmitReachToday
"$t" breaks $m SdkResubmitReachTodayReach ChildGoesOnOnlyWhenReached "$out/reach-today.json" drop-init
"$t" breaks $m SdkResubmitReachTodayMade ChildMadeUnderItsParent "$out/reach-today-made.json" drop-init
# Today's omitted parent, by itself (the origin and generations told apart).
"$t" breaks $m SdkResubmitReachTodayOmittedReach ChildGoesOnOnlyWhenReached "$out/reach-today-omitted.json" drop-init
# The parent by id only: a drive of an earlier run of the parent's id makes
# a child under the later run, or reaches the later run's child.
"$t" holds $m SdkResubmitReachId
"$t" breaks $m SdkResubmitReachIdReach ChildGoesOnOnlyWhenReached "$out/reach-id.json" drop-init
"$t" breaks $m SdkResubmitReachIdMade ChildMadeUnderItsParent "$out/reach-id-made.json" drop-init
"$t" breaks $m SdkResubmitReachIdMakeGenReach ChildGoesOnOnlyWhenReached "$out/reach-id-make-gen.json" drop-init
# The origin not told apart: an outside submission naming the parent.
"$t" holds $m SdkResubmitReachNoOrigin
"$t" breaks $m SdkResubmitReachNoOriginReach ChildGoesOnOnlyWhenReached "$out/reach-no-origin.json" drop-init
# The draft with ADR 0065's omitted parent as the saved one: by design, an
# outside submission without a parent reaches a child attached from outside.
"$t" holds $m SdkResubmitReachDraft65
"$t" breaks $m SdkResubmitReachDraft65Reach ChildGoesOnOnlyWhenReached "$out/reach-draft65.json" drop-init
# The witnesses.
for r in Today Id NoOrigin Draft Draft65; do
  "$t" breaks $m SdkResubmitReach${r}Wakes NotWokenAndCompleted "$out/reach-$r-wakes.json" drop-init
  "$t" breaks $m SdkResubmitReach${r}Reaches NotReachedAndCompleted "$out/reach-$r-reaches.json" drop-init
  "$t" breaks $m SdkResubmitReach${r}External NotExternalReachedAndCompleted "$out/reach-$r-external.json" drop-init
done
for r in Today Draft65; do
  "$t" breaks $m SdkResubmitReach${r}Omitted NotOmittedReachedExternal "$out/reach-$r-omitted.json" drop-init
done
for r in Id NoOrigin Draft; do
  "$t" holds $m SdkResubmitReach${r}Omitted
done
# A result taken or given back of another generation is found.
"$t" breaks $m SdkResubmitReachDraftNoReturnGen GenerationsApart "$out/reach-no-return-gen.json" drop-init
