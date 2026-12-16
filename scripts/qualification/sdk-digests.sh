#!/usr/bin/env bash
# The input digests (ADR 0099, decisions 3 and 6) of every SDK, compared on
# JSON texts made from a fixed seed (scripts/qualification/sdk-digests-cases.py):
# each SDK's canonical form and digest of each text, or the kind of error
# that rejects it, must be the same in every SDK, and the one the value
# itself gives where that is known (all but the texts edited at random).
#
#   scripts/qualification/sdk-digests.sh [sdk...]   (default: go ts python rust)
#
# KAIRO_DIGEST_SEED (default: 1) and KAIRO_DIGEST_COUNT (default: 5000) set
# the seed and how many texts. KAIRO_PYTHON is the python3 the Python SDK
# runs on (default: python3). Each SDK named must compute every text: one
# whose driver did not run fails.
#
# An SDK is added by one runner, run_<sdk>, that writes its answers to
# $work/<sdk>.out (KAIRO_DIGEST_OUT), and its name in sdks.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
sdks=(go ts python rust)
seed=${KAIRO_DIGEST_SEED:-1}
count=${KAIRO_DIGEST_COUNT:-5000}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() {
	echo "$*" >&2
	exit 1
}

run_go() {
	local log=$work/go.log
	(cd "$root/sdk/go" && KAIRO_DIGEST_CASES="$work/cases.jsonl" KAIRO_DIGEST_OUT="$work/go.out" \
		go test -count=1 -run '^TestInputDigestDriver$' -v .) >"$log" 2>&1 || { cat "$log" >&2; fail "go: the driver failed"; }
	grep -q '^--- PASS: TestInputDigestDriver ' "$log" || { cat "$log" >&2; fail "go: the driver did not run"; }
}

run_ts() {
	local log=$work/ts.log
	(cd "$root/sdk/ts" && KAIRO_DIGEST_CASES="$work/cases.jsonl" KAIRO_DIGEST_OUT="$work/ts.out" \
		node --test --test-reporter=spec --test-name-pattern='^the driver' src/digest.test.ts) >"$log" 2>&1 ||
		{ cat "$log" >&2; fail "ts: the driver failed"; }
	grep -q '✔ the driver of scripts/qualification/sdk-digests.sh' "$log" || { cat "$log" >&2; fail "ts: the driver did not run"; }
}

run_python() {
	local log=$work/python.log py=${KAIRO_PYTHON:-python3}
	(cd "$root/sdk/python" && KAIRO_DIGEST_CASES="$work/cases.jsonl" KAIRO_DIGEST_OUT="$work/python.out" PYTHONDONTWRITEBYTECODE=1 \
		"$py" -m unittest -v tests.test_digest.DigestTest.test_driver) >"$log" 2>&1 ||
		{ cat "$log" >&2; fail "python: the driver failed"; }
	# A skipped driver is "OK (skipped=1)".
	grep -q '^OK$' "$log" || { cat "$log" >&2; fail "python: the driver did not run"; }
}

run_rust() {
	local log=$work/rust.log
	# Without the variables the driver is a test that does nothing: the
	# answers' file shows it ran.
	(cd "$root/sdk/rust" && KAIRO_DIGEST_CASES="$work/cases.jsonl" KAIRO_DIGEST_OUT="$work/rust.out" \
		cargo test --quiet --test digests -- --exact driver) >"$log" 2>&1 || { cat "$log" >&2; fail "rust: the driver failed"; }
	grep -q 'test result: ok. 1 passed' "$log" || { cat "$log" >&2; fail "rust: the driver did not run"; }
}

if [ $# -gt 0 ]; then
	sdks=("$@")
fi
for sdk in "${sdks[@]}"; do
	declare -F "run_$sdk" >/dev/null || fail "no runner for $sdk"
done

echo "== cases: seed $seed, $count texts"
python3 "$root/scripts/qualification/sdk-digests-cases.py" "$seed" "$count" "$work/cases.jsonl" "$work/expect.txt"
known=$(grep -vc '^?$' "$work/expect.txt" || true)
echo "$known with an answer known from the value ($(grep -c '^error ' "$work/expect.txt" || true) of them errors)"

first=
for sdk in "${sdks[@]}"; do
	echo "== $sdk"
	rm -f "$work/$sdk.out"
	start=$SECONDS
	"run_$sdk"
	[ -f "$work/$sdk.out" ] || fail "$sdk: no answers"
	lines=$(wc -l <"$work/$sdk.out" | tr -d ' ')
	[ "$lines" = "$count" ] || fail "$sdk: $lines answers for $count texts"
	echo "$lines answers ($(grep -c '^ok ' "$work/$sdk.out" || true) canonical, $(grep -c '^error ' "$work/$sdk.out" || true) errors) in $((SECONDS - start))s"
	# Where the value gives the answer, the SDK gives it.
	if ! paste -d '\n' "$work/expect.txt" "$work/$sdk.out" | awk '
		NR % 2 == 1 { want = $0; next }
		want != "?" && want != $0 { printf "text %d: want %s\n          got  %s\n", NR / 2, want, $0; bad++ }
		END { exit bad > 0 }' >"$work/$sdk.wrong"; then
		head -20 "$work/$sdk.wrong" >&2
		fail "$sdk: $(grep -c '^text' "$work/$sdk.wrong") answers are not the value's"
	fi
	# And every SDK gives the same answers.
	if [ -z "$first" ]; then
		first=$sdk
	elif ! cmp -s "$work/$first.out" "$work/$sdk.out"; then
		diff "$work/$first.out" "$work/$sdk.out" | head -20 >&2
		fail "$sdk and $first answer differently"
	fi
done
echo "== every SDK named gave the same answers"
