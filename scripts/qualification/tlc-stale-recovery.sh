#!/usr/bin/env bash
# The stale-recovery model (issue #192): the model of the fix must hold, and
# its variant that ends a lease on every outcome must not. The variant's
# counterexample is written for the Go replay
# (TestSDKRecoveryQualificationLeaseFollowsCore).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$root/sdk/go/testdata/recovery/stale-recovery-tlc.json}
"$root/scripts/qualification/tlc-trace.sh" holds StaleRecovery StaleRecovery
"$root/scripts/qualification/tlc-trace.sh" breaks StaleRecovery StaleRecoveryAnyOutcome StaleRecoveryKeepsCurrentLease "$out" drop-init
