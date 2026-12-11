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
fixtures=$(cd "$root" && ls sdk/go/recovery_qualification_test.go sdk/go/recovery_property_test.go sdk/go/testdata/recovery/*.json)
pattern=${KAIRO_RECOVERY_TEST:-'^TestSDKRecoveryQualification'}
index=0
failed=0
for ref in "$@"; do
  sha=$(git -C "$root" rev-parse --verify --end-of-options "$ref^{commit}")
  index=$((index + 1))
  src="$work/$index"
  mkdir "$src"
  git -C "$root" archive "$sha" | tar -x -C "$src"
  # Only this checkout's counterexamples run, not those the reference has.
  rm -f "$src"/sdk/go/testdata/recovery/*-tlc.json
  for f in $fixtures; do
    mkdir -p "$(dirname "$src/$f")"
    cp "$root/$f" "$src/$f"
  done
  printf '\n== %s (%s)\n' "$ref" "$sha"
  if ! (cd "$src" && go test -race -tags qualification ./sdk/go -run "$pattern" -v -count=1 -timeout=45s) | tee "$work/result"; then
    failed=1
  elif ! grep -q '^=== RUN   TestSDKRecoveryQualification' "$work/result"; then
    echo "no SDK recovery qualification test matched: $pattern" >&2
    failed=1
  fi
done
exit "$failed"
