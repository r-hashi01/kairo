#!/usr/bin/env bash
# The faults the ADR 0103 reviews found, put back one at a time into the
# engine (mutations/runtree/*.patch, applied with go test -overlay: the
# tree is not changed), each run against the replay of RunTree's traces and
# its random sequences (engine/runtree_model_test.go). Each must be found:
# by which traces and which seeds is printed.
#
#   runtree-mutations.sh [name ...]   (default: every patch)
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
dir=$root/scripts/qualification/mutations/runtree
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
names=("$@")
if [ ${#names[@]} -eq 0 ]; then
  for p in "$dir"/*.patch; do names+=("$(basename "$p" .patch)"); done
fi
missed=()
for n in "${names[@]}"; do
  m=$work/$n
  mkdir -p "$m"
  file=$(sed -n 's/^+++ b\///p' "$dir/$n.patch" | head -1)
  mkdir -p "$m/tree/$(dirname "$file")"
  cp "$root/$file" "$m/tree/$file"
  (cd "$m/tree" && patch -s -p1 <"$dir/$n.patch")
  printf '{"Replace":{"%s":"%s"}}' "$root/$file" "$m/tree/$file" >"$m/overlay.json"
  log=$m/log
  (cd "$root" && go test -count=1 -overlay "$m/overlay.json" \
    -run '^TestRunTreeModel$' -v ./engine) >"$log" 2>&1 || true
  # A run that did not end as a test (a panic, a timeout, a build that
  # failed) or that did not run every seed asked for is not a detection.
  if grep -qE '^panic:|^FAIL.*\[build failed\]|test timed out|\[setup failed\]' "$log"; then
    cat "$log" >&2
    echo "$n: the test did not end as a test (a panic, a timeout or a build that failed): not a detection" >&2
    exit 1
  fi
  want=${KAIRO_MODEL_SEEDS:-300}
  if ! grep -qE "runtree_model_test.go:[0-9]+: $want seeds, [0-9]+ steps" "$log"; then
    cat "$log" >&2
    echo "$n: the $want seeds did not all run" >&2
    exit 1
  fi
  found=$({ grep -E '^    --- FAIL: TestRunTreeModel/' "$log" || true; } | sed 's/.*TestRunTreeModel\///; s/ (.*//' | tr '\n' ' ')
  if [ "${KAIRO_MODEL_TRACES:-}" = 0 ]; then
    # The random sequences alone: how many seeds found it.
    found=$(echo "$found" | wc -w | tr -d ' ')
    [ "$found" = 0 ] && found=
    [ -n "$found" ] && found="$found seeds"
  fi
  if [ -z "$found" ]; then
    missed+=("$n")
    echo "$n: NOT FOUND"
  else
    echo "$n: found by $found"
  fi
done
if [ ${#missed[@]} -gt 0 ]; then
  echo "not found: ${missed[*]}" >&2
  exit 1
fi
