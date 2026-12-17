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
# The rule ADR 0103 adopts (Draft65): the draft keeping ADR 0065's omitted
# parent as the saved one, for a child attached from outside only. It holds
# every safety invariant with the reach of that contract
# (ChildGoesOnOnlyWhenReached65); the strict one it breaks by design.
"$t" holds $m SdkResubmitReachDraft65
"$t" breaks $m SdkResubmitReachDraft65Reach ChildGoesOnOnlyWhenReached "$out/reach-draft65.json" drop-init
# The rules turned down break that contract too.
"$t" breaks $m SdkResubmitReachTodayReach65 ChildGoesOnOnlyWhenReached65 "$out/reach-today-65.json" drop-init
"$t" breaks $m SdkResubmitReachIdReach65 ChildGoesOnOnlyWhenReached65 "$out/reach-id-65.json" drop-init
"$t" breaks $m SdkResubmitReachNoOriginReach65 ChildGoesOnOnlyWhenReached65 "$out/reach-no-origin-65.json" drop-init
# The upgrade, under the adopted rule. An old SDK sends no parent
# generation: taken by the parent's id, the guarantee holds for what is
# made and reached with the generation (InScope), the full one breaks (an
# old drive of an earlier run makes a child under the later run), and an
# old SDK's workflow still completes; refused, everything holds, and no old
# SDK's workflow completes through a child.
"$t" holds $m SdkResubmitReachDraft65Old
"$t" breaks $m SdkResubmitReachDraft65OldGap ChildGoesOnOnlyWhenReached65 "$out/reach-old-gap.json" drop-init
"$t" breaks $m SdkResubmitReachDraft65OldMade ChildMadeUnderItsParent "$out/reach-old-made.json" drop-init
"$t" breaks $m SdkResubmitReachDraft65OldReaches NotOldReachedAndCompleted "$out/reach-old-reaches.json" drop-init
"$t" holds $m SdkResubmitReachDraft65OldRefuse
"$t" holds $m SdkResubmitReachDraft65OldRefuseReaches
# A child made before the update has no parent generation recorded. The
# adopted rule compares a generation sent with the parent's run there now
# (the submitter drives that run; nothing is guessed or written back): every
# safety invariant holds, unrestricted, and the replay of its parent run
# reaches it and completes. By the parent's id even when a generation is
# sent, a drive of the parent's earlier run reaches it; never reached, it
# holds, and the parent never completes. An old SDK's drive (no generation
# sent) is by the parent's id still: outside the guarantee, as above.
"$t" holds $m SdkResubmitReachDraft65Legacy
"$t" breaks $m SdkResubmitReachDraft65LegacyReaches NotReachedAndCompleted "$out/reach-legacy-reaches.json" drop-init
"$t" breaks $m SdkResubmitReachDraft65LegacyGap ChildGoesOnOnlyWhenReached65 "$out/reach-legacy-gap.json" drop-init
"$t" holds $m SdkResubmitReachDraft65LegacyNoReach
"$t" holds $m SdkResubmitReachDraft65LegacyNoReachReaches
"$t" holds $m SdkResubmitReachDraft65LegacyOld
"$t" breaks $m SdkResubmitReachDraft65LegacyOldGap ChildGoesOnOnlyWhenReached65 "$out/reach-legacy-old-gap.json" drop-init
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
