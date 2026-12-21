#!/usr/bin/env bash
# kairod's run tree (RunTree.tla, docs/verification-model.ja.md stage 1):
# the traces kairod's engine replays (engine/runtree_model_test.go). Every
# rule kairod follows now holds the safety and the progress; each fault the
# ADR 0103 reviews found (one rule turned back) breaks the property that
# detects it, and its counterexample is written; the witnesses give traces
# of behaviours kairod must go through. The traces keep the model's initial
# state (the first entry, "init": the order the shards recover in).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$root/sdk/testdata/models/runtree}
t="$root/scripts/qualification/tlc-trace.sh"
m=RunTree
"$t" holds $m RunTree
# Judgments of the same record for the same request on both sides of a
# restart (a smaller configuration: judge on, what it does not need off).
"$t" holds $m RunTreeJudges
while read -r cfg invariant name; do
  "$t" breaks $m "$cfg" "$invariant" "$out/runtree-$name.json"
done <<'TRACES'
RunTreeWitnessMadeAgain NotMadeAgainUnderTheSameRun made-again
RunTreeWitnessNextRun NotMadeUnderTheNextRun next-run
RunTreeWitnessRestart NotFinishedAfterARestart restart
RunTreeWitnessJudged NotJudgedAcrossARestart judged
RunTreeNoLaneChecks AnswersJustified fault-01-lane
RunTreeNoByRecordedGen AnswersJustified fault-02-recorded-gen
RunTreeNoMarkerKind AnswersJustified fault-03-marker-kind
RunTreeNoRecoverKind VerdictsStable fault-03-recover-kind
RunTreeNoRecoverKeeps ParentChild fault-04-recover
RunTreeNoIndexByGen ParentChild fault-05-index-gen
RunTreeNoDetachByGen CleanupLocal fault-07-detach-gen
RunTreeNoWakeByGen RunIdentity fault-08-wake-gen
RunTreeNoKeepSameRun ParentChild fault-09-same-run
RunTreeNoRetakeFinished ParentChild fault-10-retake
RunTreeNoRestorePlace AnswersJustified fault-11-restore
RunTreeNoPlaceQuiet RefusalNoEffect fault-13-quiet
RunTreeNoMarkerParent ParentChild fault-15-marker-parent
TRACES
