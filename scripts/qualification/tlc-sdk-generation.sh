#!/usr/bin/env bash
# The SDK generation model (ADR 0097, issue #204): the fixed rules must hold;
# each old rule, on its own, must break its invariant (#204, and the two
# defects found in its review); and the fixed rules must let the run of the
# id made again complete. The four traces are written for the Go replay
# (TestSDKGenerationQualificationModel).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$root/sdk/testdata/models/generation}
t="$root/scripts/qualification/tlc-trace.sh"
"$t" holds SdkGeneration SdkGeneration
"$t" breaks SdkGeneration SdkGenerationOld204 LateWorkChangesNoOtherRun "$out/sdk-generation-old204.json" drop-init
"$t" breaks SdkGeneration SdkGenerationOldReach AdvanceOnlyReached "$out/sdk-generation-oldreach.json" drop-init
"$t" breaks SdkGeneration SdkGenerationOldMake NoRunMadeByAnEarlierDrive "$out/sdk-generation-oldmake.json" drop-init
"$t" breaks SdkGeneration SdkGenerationCompletes NotCompleted "$out/sdk-generation-completes.json" drop-init
