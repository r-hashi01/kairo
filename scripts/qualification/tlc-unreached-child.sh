#!/usr/bin/env bash
# The unreached-child model (ADR 0062 wait mode, issue #193): the rule of the
# fix must hold for every guard answer; the old rule (drive the action's
# direct parent on its own) must break the contract; and the fix must call
# the action once a replay from the root reaches it. Both traces are written
# for the replay on the Go, TypeScript and Python runtimes.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$root/scripts/qualification/traces}
t="$root/scripts/qualification/tlc-trace.sh"
"$t" holds UnreachedChild UnreachedChild
"$t" breaks UnreachedChild UnreachedChildWakeParent ActionOnlyFromRoot "$out/unreached-child-tlc.json"
"$t" breaks UnreachedChild UnreachedChildReached NoCall "$out/reached-child-tlc.json"
