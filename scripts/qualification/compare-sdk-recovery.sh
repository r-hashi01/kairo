#!/usr/bin/env bash
# Use this checkout's recovery tests at each reference, including versions
# older than the tests. Each reference gets its own disposable source tree.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
if [ "$#" -eq 0 ]; then
  echo "usage: $0 <git-ref> [...]" >&2
  exit 2
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# The tests, and the TLC counterexamples they replay (tlc-stale-recovery.sh):
# each file to its own path, in place of what the reference has.
fixtures=$(cd "$root" && ls sdk/go/recovery_*_test.go sdk/go/testdata/recovery/*.json \
  scripts/qualification/traces/*.json sdk/ts/qualification/*.ts sdk/python/qualification/*.py)
pattern=${KAIRO_RECOVERY_TEST:-'^TestSDKRecoveryQualification'}
# The SDKs whose qualification runs (go, ts, python): Go runs the tests
# pattern names; TS and Python run their qualification directory.
sdks=${KAIRO_RECOVERY_SDKS:-go}
index=0
failed=0
for ref in "$@"; do
  sha=$(git -C "$root" rev-parse --verify --end-of-options "$ref^{commit}")
  index=$((index + 1))
  src="$work/$index"
  mkdir "$src"
  git -C "$root" archive "$sha" | tar -x -C "$src"
  # Only this checkout's counterexamples run, not those the reference has.
  rm -f "$src"/sdk/go/testdata/recovery/*-tlc.json "$src"/scripts/qualification/traces/*-tlc.json
  for f in $fixtures; do
    mkdir -p "$(dirname "$src/$f")"
    cp "$root/$f" "$src/$f"
  done
  printf '\n== %s (%s)\n' "$ref" "$sha"
  for sdk in $sdks; do
    began=$(date +%s)
    case $sdk in
    go)
      if ! (cd "$src" && go test -race -tags qualification ./sdk/go -run "$pattern" -v -count=1 -timeout=300s) | tee "$work/result"; then
        failed=1
      elif ! grep -q '^=== RUN   TestSDKRecoveryQualification' "$work/result"; then
        echo "no SDK recovery qualification test matched: $pattern" >&2
        failed=1
      fi
      ;;
    ts)
      (cd "$src/sdk/ts" && node --test --test-timeout=300000 qualification/*.test.ts) || failed=1
      ;;
    python)
      (cd "$src/sdk/python" && python3 -m unittest discover -s qualification -v) || failed=1
      ;;
    *)
      echo "unknown SDK: $sdk" >&2
      failed=1
      ;;
    esac
    printf -- '-- %s %s: %ss\n' "$ref" "$sdk" "$(($(date +%s) - began))"
  done
done
exit "$failed"
