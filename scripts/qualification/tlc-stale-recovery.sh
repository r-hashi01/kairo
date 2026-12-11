#!/usr/bin/env bash
# Check the stale-recovery model (issue #192) with TLC: the model of the fix
# must hold, and its variant that ends a lease on every outcome must not.
# The variant's counterexample, as operations, is written for the Go replay
# (TestSDKRecoveryQualificationTLCTraces).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
jar=${TLA2TOOLS:-$HOME/.cache/kairo-tla/v1.7.4/tla2tools.jar}
out=${1:-$root/sdk/go/testdata/recovery/stale-recovery-tlc.json}
dir=$root/scripts/qualification/tla
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

tlc() { # config, log
  (cd "$dir" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -deadlock -workers 1 \
    -metadir "$work/$1" -config "$1.cfg" StaleRecovery.tla) >"$2" 2>&1 || true
}

tlc StaleRecovery "$work/fixed.log"
if ! grep -q 'Model checking completed. No error has been found.' "$work/fixed.log"; then
  cat "$work/fixed.log" >&2
  echo "the model of the fix does not hold" >&2
  exit 1
fi
grep 'distinct states found' "$work/fixed.log"

tlc StaleRecoveryAnyOutcome "$work/variant.log"
if ! grep -q 'Invariant StaleRecoveryKeepsCurrentLease is violated' "$work/variant.log"; then
  cat "$work/variant.log" >&2
  echo "the variant has no counterexample" >&2
  exit 1
fi
mkdir -p "$(dirname "$out")"
# Each state's op, after the initial one, as a JSON array.
{
  echo '['
  grep '^/\\ op = <<' "$work/variant.log" | grep -v '"init"' |
    sed -e 's|^/\\ op = <<|  [|' -e 's|>>$|],|' | sed '$ s/,$//'
  echo ']'
} >"$out"
echo "counterexample of the variant, $(grep -c '^  \[' "$out") operations: $out"
cat "$out"
