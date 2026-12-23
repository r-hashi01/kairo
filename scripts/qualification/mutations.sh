#!/usr/bin/env bash
# Known faults put back one at a time into the code a model-based test
# checks (mutations/<suite>/*.patch, applied with go test -overlay: the
# tree is not changed), each run against the replay of the model's traces
# and its random sequences. Each must be found: by which traces and which
# seeds is printed.
#
#   mutations.sh SUITE [name ...]   (default: every patch of the suite)
#
#   runtree       the engine (RunTree.tla, engine/runtree_model_test.go)
#   sdkresult-go  the Go SDK on kairod (SdkResult.tla, the shared runner
#                 internal/conformance with sdk/go's driver)
#   engine-tests  the engine's own tests of what no model here reaches
#                 (fault 9: a call made again under the same parent run,
#                 outside ADR 0105's guarantee); plain tests, no seeds:
#                 a test that fails is a detection
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
suite=${1:?usage: mutations.sh SUITE [name ...]}
shift
case $suite in
runtree) test=TestRunTreeModel pkg=./engine log_at=runtree_model_test.go seeds=300 plain= ;;
sdkresult-go) test=TestConformanceSdkResult pkg=./sdk/go log_at=sdkresult.go seeds=100 plain= ;;
engine-tests) test='TestCallMadeAgainUnderTheSameParentRunIsItsChild|TestChildMadeAgainAfterARestartIsTheNextRuns' pkg=./engine log_at= seeds=0 plain=1 ;;
*) echo "no suite $suite" >&2; exit 2 ;;
esac
dir=$root/scripts/qualification/mutations/$suite
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
names=("$@")
if [ ${#names[@]} -eq 0 ]; then
  for p in "$dir"/*.patch; do names+=("$(basename "$p" .patch)"); done
fi
# Unmutated, the test must pass: else what fails is not the fault's.
if ! (cd "$root" && go test -count=1 -run "^($test)\$" "$pkg") >"$work/base" 2>&1; then
  cat "$work/base" >&2
  echo "$suite: the test fails without a fault: no detection can be told" >&2
  exit 1
fi
missed=()
for n in "${names[@]}"; do
  m=$work/$n
  mkdir -p "$m"
  file=$(sed -n 's/^+++ b\///p' "$dir/$n.patch" | head -1)
  mkdir -p "$m/tree/$(dirname "$file")"
  cp "$root/$file" "$m/tree/$file"
  # Forward only, never asking: a patch that does not apply as it is
  # (the code moved on) stops the run, not taken reversed.
  if ! (cd "$m/tree" && patch -s -p1 --forward --batch <"$dir/$n.patch"); then
    echo "$n: the patch does not apply to $file" >&2
    exit 1
  fi
  printf '{"Replace":{"%s":"%s"}}' "$root/$file" "$m/tree/$file" >"$m/overlay.json"
  log=$m/log
  (cd "$root" && go test -count=1 -overlay "$m/overlay.json" \
    -run "^($test)\$" -v "$pkg") >"$log" 2>&1 || true
  # A run that did not end as a test (a panic, a timeout, a build that
  # failed) or that did not run every seed asked for is not a detection.
  if grep -qE '^panic:|^FAIL.*\[build failed\]|test timed out|\[setup failed\]' "$log"; then
    cat "$log" >&2
    echo "$n: the test did not end as a test (a panic, a timeout or a build that failed): not a detection" >&2
    exit 1
  fi
  if [ -n "$plain" ]; then
    # Plain tests: a top-level test that failed is a detection (the patch
    # applied and built: checked above).
    found=$({ grep -oE -- "^--- FAIL: [^ ]+" "$log" || true; } | sed 's/^--- FAIL: //' | sort -u | tr '\n' ' ')
  else
    want=${KAIRO_MODEL_SEEDS:-$seeds}
    if ! grep -qE "$log_at:[0-9]+: $want seeds, [0-9]+ steps" "$log"; then
      cat "$log" >&2
      echo "$n: the $want seeds did not all run" >&2
      exit 1
    fi
    # A detection is a subtest that failed on a property broken (its runner
    # says "violated: <subtest>"). One that failed otherwise (its setup, a
    # wait that ran out) makes the run no measurement at all.
    failed=$({ grep -oE -- "--- FAIL: $test/[^ ]+" "$log" || true; } | sed 's/^--- FAIL: //' | sort -u)
    violated=$({ grep -oE "violated: $test/[^ ]+" "$log" || true; } | sed 's/^violated: //' | sort -u)
    other=$(comm -23 <(printf '%s\n' "$failed" | sed '/^$/d') <(printf '%s\n' "$violated" | sed '/^$/d'))
    if [ -n "$other" ]; then
      cat "$log" >&2
      echo "$n: failed with no property broken (not a detection): $(echo $other)" >&2
      exit 1
    fi
    found=$(printf '%s\n' "$failed" | sed '/^$/d' | sed "s/^$test\///" | tr '\n' ' ')
    if [ "${KAIRO_MODEL_TRACES:-}" = 0 ]; then
      # The random sequences alone: how many seeds found it.
      found=$(echo "$found" | wc -w | tr -d ' ')
      [ "$found" = 0 ] && found=
      [ -n "$found" ] && found="$found seeds"
    fi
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
