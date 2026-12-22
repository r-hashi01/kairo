#!/usr/bin/env bash
# The SDK domain models (scripts/qualification/tla/Sdk*.tla) on every SDK.
#
# Verifying (this script) writes nothing in the repository: TLC checks each
# model once and writes its traces to a temporary directory, which must be
# the same as the traces kept in sdk/testdata/models/ (language-common, ADR
# 0098). Then each SDK replays the kept traces of the models it covers,
# with its fixed seeds, on its own implementation. A model an SDK does not
# replay (recovery, on TypeScript and Python) is still checked by TLC
# against its kept traces. kairod's engine replays the model of which
# submissions of a child's id reach it (resubmit, ADR 0103) as one more
# runner, kairod.
#
# Writing the traces again is another operation, done when a model changes:
#   scripts/qualification/tlc-sdk-recovery.sh     (writes sdk/testdata/models/recovery)
#   scripts/qualification/tlc-sdk-generation.sh   (writes sdk/testdata/models/generation)
#   scripts/qualification/tlc-sdk-identity.sh     (writes sdk/testdata/models/identity)
#   scripts/qualification/tlc-sdk-resubmit-reach.sh (writes sdk/testdata/models/resubmit)
#   scripts/qualification/tlc-sdk-result.sh      (writes sdk/testdata/models/sdkresult;
#                                                 replayed by internal/conformance, in each
#                                                 SDK's ordinary tests)
#
#   scripts/qualification/sdk-models.sh [sdk...]   (default: every SDK below, and kairod)
#
# Each SDK named must run its replays: one that runs none (its tests all
# skipped, or none matched) fails. KAIRO_SDK_PG_DSN (and, for TypeScript,
# KAIRO_SDK_PG_MODULE: a directory with "pg" installed) makes the
# TypeScript and Python replays on PostgreSQL required too (TypeScript: of
# the models in models_ts_pg; its identity replay is on SQLite only). KAIRO_PYTHON is
# a python3 with wasmtime (and psycopg_pool, for PostgreSQL; default:
# python3). KAIRO_MODEL_SEEDS sets the seeds per model (default: 30).
#
# An SDK is added by one runner, run_<sdk>, that replays the models listed
# in models_<sdk> and fails unless they ran, and its name in sdks.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
sdks=(go ts python rust kairod)

# The models each SDK replays (Rust: ADR 0098, decision 7.4).
models_go="recovery generation identity"
models_ts="generation identity"
# The TypeScript models also replayed on PostgreSQL.
models_ts_pg="generation"
models_python="generation identity"
models_rust="recovery generation identity"
# kairod's engine (engine/resubmit_model_test.go).
models_kairod="resubmit runtree"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() {
	echo "$*" >&2
	exit 1
}

run_go() {
	local tests=() log=$work/go.log
	for m in $models_go; do
		case $m in
		recovery) tests+=(TestSDKRecoveryQualificationModel) ;;
		generation) tests+=(TestSDKGenerationQualificationModel) ;;
		identity) tests+=(TestSDKIdentityQualificationModel) ;;
		*) fail "go: no replay of model $m" ;;
		esac
	done
	local pattern
	pattern=$(IFS='|'; echo "${tests[*]}")
	(cd "$root/sdk/go" && go test -race -tags qualification -count=1 -run "^($pattern)\$" -v .) >"$log" 2>&1 ||
		{ cat "$log" >&2; fail "go: the replays failed"; }
	grep -E '^(--- |ok|FAIL|panic)|_test\.go:[0-9]+:' "$log" || true
	for t in "${tests[@]}"; do
		grep -q "^--- PASS: $t " "$log" || fail "go: $t did not run"
	done
}

run_ts() {
	for m in $models_ts; do
		local log=$work/ts-$m.log
		(cd "$root/sdk/ts" && KAIRO_QUALIFICATION=1 KAIRO_WASM="$wasm" node --test --test-reporter=spec \
			"src/$m-model.test.ts") >"$log" 2>&1 || { cat "$log" >&2; fail "ts: the $m replays failed"; }
		grep -E '✔|✖|﹣|^ℹ (tests|pass|fail|skipped)' "$log" || true
		grep -q "✔ the SDK $m model (SQLite)" "$log" || fail "ts: the $m replays on SQLite did not run"
		if [ -n "${KAIRO_SDK_PG_DSN:-}" ] && [[ " $models_ts_pg " == *" $m "* ]]; then
			grep -q "✔ the SDK $m model (PostgreSQL)" "$log" ||
				fail "ts: the $m replays on PostgreSQL did not run (KAIRO_SDK_PG_DSN is set; KAIRO_SDK_PG_MODULE?)"
		fi
	done
}

run_python() {
	local py=${KAIRO_PYTHON:-python3}
	for m in $models_python; do
		local log=$work/python-$m.log
		(cd "$root/sdk/python" && KAIRO_QUALIFICATION=1 KAIRO_WASM="$wasm" PYTHONDONTWRITEBYTECODE=1 \
			"$py" -m unittest -v "tests.test_${m}_model") >"$log" 2>&1 || { cat "$log" >&2; fail "python: the $m replays failed"; }
		grep -E ' \.\.\. |^(Ran|OK|FAILED)' "$log" || true
		grep -qE '^Ran [1-9]' "$log" || fail "python: no $m replay ran"
		# A skipped test of a required class: its replays did not run.
		local skipped
		skipped=$(grep -E "\(tests\.test_${m}_model\.[A-Za-z]+\.[a-z0-9_]+\) \.\.\. skipped" "$log" || true)
		if grep -v Postgres <<<"$skipped" | grep -q .; then
			grep -v Postgres <<<"$skipped" >&2
			fail "python: the $m replays on SQLite did not run (wasmtime? KAIRO_PYTHON?)"
		fi
		if [ -n "${KAIRO_SDK_PG_DSN:-}" ] && grep -q Postgres <<<"$skipped"; then
			grep Postgres <<<"$skipped" >&2
			fail "python: the $m replays on PostgreSQL did not run (KAIRO_SDK_PG_DSN is set; psycopg_pool?)"
		fi
	done
}

run_rust() {
	local tests=() log=$work/rust.log
	for m in $models_rust; do
		case $m in
		recovery | generation | identity) tests+=("${m}_model") ;;
		*) fail "rust: no replay of model $m" ;;
		esac
	done
	# The replays wait on the runtime's task counts: the feature
	# qualification (off by default, ADR 0041).
	(cd "$root/sdk/rust" && KAIRO_QUALIFICATION=1 KAIRO_WASM="$wasm" \
		cargo test --features qualification --test models -- --exact --nocapture --test-threads=1 "${tests[@]}") >"$log" 2>&1 ||
		{ cat "$log" >&2; fail "rust: the replays failed"; }
	grep -E '^the SDK |^test result' "$log" || true
	grep -q '^test result: ok\. [1-9]' "$log" || fail "rust: no replay ran"
	for m in $models_rust; do
		# A test that returns at once without KAIRO_QUALIFICATION passes too:
		# only its last line, printed once every trace and seed passed, says
		# that it replayed.
		grep -q "^the SDK $m model replayed: " "$log" || fail "rust: the $m replays did not run"
	done
	# Without the feature, nothing is replayed: the tests fail, and no line
	# says that they replayed.
	local plain=$work/rust-plain.log
	if (cd "$root/sdk/rust" && KAIRO_QUALIFICATION=1 KAIRO_WASM="$wasm" \
		cargo test --test models -- --exact --nocapture --test-threads=1 "${tests[@]}") >"$plain" 2>&1; then
		cat "$plain" >&2
		fail "rust: without the feature qualification, the replays did not fail"
	fi
	if grep -q "^the SDK .* model replayed: " "$plain"; then
		cat "$plain" >&2
		fail "rust: without the feature qualification, a replay ran"
	fi
	grep -q "needs --features qualification" "$plain" ||
		{ cat "$plain" >&2; fail "rust: without the feature qualification, the replays failed for another reason"; }
	echo "rust: without the feature qualification, no replay ran (as required)"
}

run_kairod() {
	local tests=() log=$work/kairod.log
	for m in $models_kairod; do
		case $m in
		resubmit) tests+=(TestResubmitReachQualificationModel) ;;
		runtree) tests+=(TestRunTreeModel) ;;
		*) fail "kairod: no replay of model $m" ;;
		esac
	done
	local pattern
	pattern=$(IFS='|'; echo "${tests[*]}")
	(cd "$root" && go test -race -tags qualification -count=1 -run "^($pattern)\$" -v ./engine) >"$log" 2>&1 ||
		{ cat "$log" >&2; fail "kairod: the replays failed"; }
	grep -E '^(--- |ok|FAIL|panic)|_test\.go:[0-9]+: [0-9]+ seeds' "$log" || true
	for t in "${tests[@]}"; do
		grep -q "^--- PASS: $t " "$log" || fail "kairod: $t did not run"
	done
}

if [ $# -gt 0 ]; then
	sdks=("$@")
fi
for sdk in "${sdks[@]}"; do
	declare -F "run_$sdk" >/dev/null || fail "no runner for $sdk"
done

echo "== TLC"
# The domain's common definitions, checked on example histories before any
# model relies on them (docs/verification-model.ja.md).
"$root/scripts/qualification/tlc-trace.sh" holds KairoDomainCheck KairoDomainCheck >"$work/tlc-domain.log" 2>&1 ||
	{ cat "$work/tlc-domain.log" >&2; fail "TLC: the domain's common definitions (KairoDomainCheck)"; }
cat "$work/tlc-domain.log"
for m in recovery generation identity resubmit runtree sdkresult; do
	script=tlc-sdk-$m.sh
	[ "$m" = resubmit ] && script=tlc-sdk-resubmit-reach.sh
	[ "$m" = runtree ] && script=tlc-runtree.sh
	[ "$m" = sdkresult ] && script=tlc-sdk-result.sh
	"$root/scripts/qualification/$script" "$work/models/$m" >"$work/tlc-$m.log" 2>&1 ||
		{ cat "$work/tlc-$m.log" >&2; fail "TLC: the $m model"; }
	grep -E 'states found|breaks' "$work/tlc-$m.log"
	if ! diff -r "$root/sdk/testdata/models/$m" "$work/models/$m" >"$work/diff-$m" 2>&1; then
		cat "$work/diff-$m" >&2
		fail "TLC: the traces of the $m model kept in sdk/testdata/models/$m are not the ones it gives (write them with scripts/qualification/$script)"
	fi
done

# kairo.wasm once, for the SDKs that load it.
wasm=$work/kairo.wasm
(cd "$root" && GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o "$wasm" ./cmd/kairo-wasm)

for sdk in "${sdks[@]}"; do
	echo "== $sdk"
	"run_$sdk"
done
echo "== every SDK named ran its replays"
