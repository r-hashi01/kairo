#!/usr/bin/env bash
# The SDK recovery model (issues #192 and #193): the fixed rules must hold;
# each old rule, on its own, must break its invariant; and the fixed rules
# must let an attempt reach p2's handler and complete. The three traces are
# written for the Go replay (TestSDKRecoveryQualificationModel).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$root/sdk/testdata/models/recovery}
t="$root/scripts/qualification/tlc-trace.sh"
"$t" holds SdkRecovery SdkRecovery
"$t" breaks SdkRecovery SdkRecoveryOld192 LeaseOfAttemptOut "$out/sdk-recovery-old192.json" drop-init
"$t" breaks SdkRecovery SdkRecoveryOld193 ResumeOnlyFromRoot "$out/sdk-recovery-old193.json" drop-init
"$t" breaks SdkRecovery SdkRecoveryCompletes NotCompleted "$out/sdk-recovery-completes.json" drop-init
