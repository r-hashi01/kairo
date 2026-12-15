#!/usr/bin/env bash
# The start records each released SDK wrote (ADR 0100, decision 5), made
# again from the released code: sdk/testdata/start-records.jsonl.
#
#   scripts/qualification/start-records.sh [-o FILE] [TAG...]
#
# For each tag (default: every v* tag), one at a time: the tag is checked
# out with git worktree, its kairo.wasm is built from it, and each SDK the
# tag has (TypeScript, Python, Go) starts workflow runs with its own code
# on its own embedded runtime (TypeScript and Python on SQLite, Go in
# memory). Each record is the run row's input as the store holds it,
# taken from the store: the drivers in start-records/ only call the SDK's
# API, and nothing of this repository's SDKs writes or rewrites a record.
# start-records/check.py then checks the file against ADR 0100's rule.
#
# Needs go, node (22.6 or later: it runs the SDK's .ts as it is) and a
# python3 with wasmtime for the Python SDK (KAIRO_PYTHON, default python3).
# KAIRO_START_RECORDS_WORK: where the tags are checked out (default: a new
# temporary directory). The tags' worktrees are removed when it ends.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
here=$root/scripts/qualification/start-records
out=$root/sdk/testdata/start-records.jsonl
py=${KAIRO_PYTHON:-python3}

fail() {
	echo "$*" >&2
	exit 1
}

if [ "${1:-}" = -o ]; then
	[ $# -ge 2 ] || fail "usage: start-records.sh [-o FILE] [TAG...]"
	out=$2
	shift 2
fi
if [ $# -gt 0 ]; then
	tags=("$@")
else
	# Oldest first.
	read -r -a tags <<<"$(git -C "$root" tag -l 'v*' --sort=version:refname | tr '\n' ' ')"
fi
[ ${#tags[@]} -gt 0 ] || fail "no tags"

if [ -n "${KAIRO_START_RECORDS_WORK:-}" ]; then
	mkdir -p "$KAIRO_START_RECORDS_WORK"
	work=$(mktemp -d "$KAIRO_START_RECORDS_WORK/start-records.XXXXXX")
else
	work=$(mktemp -d)
fi
tree=
cleanup() {
	if [ -n "$tree" ] && [ -d "$tree" ]; then
		git -C "$root" worktree remove --force "$tree" || true
	fi
	rm -rf "$work"
}
trap cleanup EXIT

# Whether file in the tag's tree has a line matching the extended regex.
has() { grep -qE "$2" "$tree/$1" 2>/dev/null; }

run_ts() {
	local tag=$1 wasm=$2 db=$3 features=()
	has sdk/ts/src/workflow.ts '^export interface WorkflowOptions' && features+=(version)
	has sdk/ts/src/workflow.ts '^	async run<O = any>\(.*parent\?: string' && features+=(parent)
	echo "   ts: features ${features[*]:--}"
	node "$here/driver.ts" "$tree/sdk/ts/src" "$wasm" "$db" "$(IFS=,; echo "${features[*]:-}")" >"$work/driver.out"
}

run_python() {
	local tag=$1 wasm=$2 db=$3
	# The tag's SDK, not one installed: PYTHONPATH comes before site-packages
	# (the driver prints where kairo_sdk came from).
	PYTHONPATH="$tree/sdk/python" PYTHONDONTWRITEBYTECODE=1 "$py" "$here/driver.py" "$wasm" "$db" >"$work/driver.out" 2>"$work/driver.err" ||
		{ cat "$work/driver.err" >&2; return 1; }
	grep -q "^kairo_sdk from $tree/sdk/python/kairo_sdk$" "$work/driver.err" || { cat "$work/driver.err" >&2; fail "python: not the tag's kairo_sdk"; }
	sed -n 's/^features: /   python: features /p' "$work/driver.err"
}

run_go() {
	local tag=$1 tags=()
	has sdk/go/kairo.go '^func WorkflowVersion\(' && tags+=(kairo_version)
	has sdk/go/kairo.go '^func Parent\(' && tags+=(kairo_parent)
	echo "   go: tags ${tags[*]:--}"
	mkdir "$tree/cmd/kairo-start-records"
	cp "$here"/_go/*.go "$tree/cmd/kairo-start-records/"
	(cd "$tree" && GOWORK=off go run -tags "$(IFS=,; echo "${tags[*]:-}")" ./cmd/kairo-start-records) >"$work/driver.out"
}

mkdir "$work/out"
for i in "${!tags[@]}"; do
	tag=${tags[$i]}
	echo "== $tag"
	tree=$work/tree
	git -C "$root" worktree add --quiet --detach "$tree" "$tag"
	sdks=()
	[ -f "$tree/sdk/ts/src/workflow.ts" ] && sdks+=(ts)
	[ -f "$tree/sdk/python/kairo_sdk/workflow.py" ] && sdks+=(python)
	[ -f "$tree/sdk/go/kairo.go" ] && sdks+=(go)
	[ ${#sdks[@]} -gt 0 ] || fail "$tag: no SDK"
	wasm=$work/kairo.wasm
	if [[ " ${sdks[*]} " == *" ts "* || " ${sdks[*]} " == *" python "* ]]; then
		[ -d "$tree/cmd/kairo-wasm" ] || fail "$tag: no cmd/kairo-wasm"
		(cd "$tree" && GOWORK=off GOOS=wasip1 GOARCH=wasm go build -trimpath -buildmode=c-shared -o "$wasm" ./cmd/kairo-wasm)
	fi
	for sdk in "${sdks[@]}"; do
		db=$work/db
		rm -rf "$db" && mkdir "$db"
		"run_$sdk" "$tag" "$wasm" "$db" || fail "$tag: the $sdk driver failed"
		python3 "$here/assemble.py" "$sdk" "$tag" <"$work/driver.out" >"$work/out/$sdk-$(printf %03d "$i").jsonl"
		echo "   $sdk: $(wc -l <"$work/out/$sdk-$(printf %03d "$i").jsonl" | tr -d ' ') records"
	done
	git -C "$root" worktree remove --force "$tree"
	tree=
	rm -f "$wasm"
done

# By SDK, then by version.
for sdk in ts go python; do
	cat "$work/out/$sdk"-*.jsonl 2>/dev/null || true
done >"$work/start-records.jsonl"
python3 "$here/check.py" "$work/start-records.jsonl"
mv "$work/start-records.jsonl" "$out"
echo "== wrote $out"
