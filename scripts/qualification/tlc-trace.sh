#!/usr/bin/env bash
# TLC on one model (scripts/qualification/tla): a configuration that must
# hold, or one that must break an invariant, whose counterexample is written
# as JSON: each state's `op` (the model's variable naming its last
# operation), a TLA tuple as a JSON array.
#
#   tlc-trace.sh holds  <model> <config>
#   tlc-trace.sh breaks <model> <config> <invariant> <out.json> [drop-init]
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
jar=${TLA2TOOLS:-$HOME/.cache/kairo-tla/v1.7.4/tla2tools.jar}
dir=$root/scripts/qualification/tla
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mode=$1 model=$2 config=$3
(cd "$dir" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -deadlock -workers 1 \
  -metadir "$work/meta" -config "$config.cfg" "$model.tla") >"$work/log" 2>&1 || true
case $mode in
holds)
  if ! grep -q 'Model checking completed. No error has been found.' "$work/log"; then
    cat "$work/log" >&2
    echo "$model ($config) does not hold" >&2
    exit 1
  fi
  echo "$model ($config): $(grep 'distinct states found' "$work/log")"
  ;;
breaks)
  invariant=$4 out=$5 drop=${6:-}
  if ! grep -q "Invariant $invariant is violated" "$work/log"; then
    cat "$work/log" >&2
    echo "$model ($config) does not break $invariant" >&2
    exit 1
  fi
  mkdir -p "$(dirname "$out")"
  {
    echo '['
    grep '^/\\ op = <<' "$work/log" | { if [ -n "$drop" ]; then grep -v '"init"'; else cat; fi; } |
      sed -e 's|^/\\ op = <<|  [|' -e 's|>>$|],|' -e 's/TRUE/true/g' -e 's/FALSE/false/g' | sed '$ s/,$//'
    echo ']'
  } >"$out"
  echo "$model ($config) breaks $invariant in $(grep -c '^  \[' "$out") steps: $out"
  cat "$out"
  ;;
*)
  echo "usage: $0 holds|breaks <model> <config> [<invariant> <out.json> [drop-init]]" >&2
  exit 2
  ;;
esac
