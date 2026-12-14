#!/usr/bin/env bash
# The SDK domain models (scripts/qualification/tla/Sdk*.tla) on every SDK:
# TLC checks each model once and writes its traces to sdk/testdata/models/
# (language-common, ADR 0098); the traces kept there must be the ones it
# writes. Then each SDK replays the traces of the models it covers, with
# its fixed seeds, on its own implementation.
#
#   scripts/qualification/sdk-models.sh [sdk...]   (default: every SDK below)
#
# KAIRO_MODEL_SEEDS sets the seeds per model (each SDK's default: 30).
# KAIRO_SDK_PG_DSN (and, for TypeScript, KAIRO_SDK_PG_MODULE: a directory
# with "pg" installed) runs the TypeScript and Python replays on PostgreSQL
# too. KAIRO_PYTHON is a python3 with wasmtime (default: python3).
#
# An SDK is added by one runner function, run_<sdk>, that replays the
# models listed in models_<sdk>, and its name in sdks.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
sdks=(go ts python)

# The models each SDK replays.
models_go="recovery generation"
models_ts="generation"
models_python="generation"

run_go() {
	local tests=()
	for m in $models_go; do
		case $m in
		recovery) tests+=(TestSDKRecoveryQualificationModel) ;;
		generation) tests+=(TestSDKGenerationQualificationModel) ;;
		esac
	done
	local pattern
	pattern=$(IFS='|'; echo "${tests[*]}")
	(cd "$root/sdk/go" && go test -race -tags qualification -count=1 -run "^($pattern)\$" -v . |
		grep -E '^(--- |ok|FAIL|panic)|_test\.go:[0-9]+:')
}

run_ts() {
	for m in $models_ts; do
		(cd "$root/sdk/ts" && KAIRO_QUALIFICATION=1 KAIRO_WASM="$wasm" node --test --test-reporter=spec \
			"src/$m-model.test.ts" | grep -E '✔|✖|﹣|^ℹ (tests|pass|fail|skipped)')
	done
}

run_python() {
	local py=${KAIRO_PYTHON:-python3}
	for m in $models_python; do
		(cd "$root/sdk/python" && KAIRO_QUALIFICATION=1 KAIRO_WASM="$wasm" PYTHONDONTWRITEBYTECODE=1 \
			"$py" -m unittest -v "tests.test_${m}_model" 2>&1 | grep -E ' \.\.\. |^(Ran|OK|FAILED)')
	done
}

if [ $# -gt 0 ]; then
	sdks=("$@")
fi

echo "== TLC"
"$root/scripts/qualification/tlc-sdk-recovery.sh"
"$root/scripts/qualification/tlc-sdk-generation.sh"
if ! git -C "$root" diff --quiet -- sdk/testdata/models || [ -n "$(git -C "$root" ls-files --others --exclude-standard -- sdk/testdata/models)" ]; then
	git -C "$root" status --short -- sdk/testdata/models >&2
	echo "the traces in sdk/testdata/models are not the ones the models give: write them again with the model" >&2
	exit 1
fi

# kairo.wasm once, for the SDKs that load it.
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
wasm=$work/kairo.wasm
(cd "$root" && GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o "$wasm" ./cmd/kairo-wasm)

for sdk in "${sdks[@]}"; do
	echo "== $sdk"
	if ! declare -F "run_$sdk" >/dev/null; then
		echo "no runner for $sdk" >&2
		exit 1
	fi
	"run_$sdk"
done
