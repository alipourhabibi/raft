#!/usr/bin/env bash
# wasmcheck: run cmd/simulation -hash for seeds 1..40 natively and under
# GOOS=js GOARCH=wasm (with Go's go_js_wasm_exec and Node), with the default
# flags and with every buggify point at 50 percent, and fail if any hash
# differs.
#
#   scripts/wasmcheck.sh            seeds 1..40
#   SEEDS=100 scripts/wasmcheck.sh  seeds 1..100
set -euo pipefail

cd "$(dirname "$0")/.."
seeds=${SEEDS:-40}

wasmexec="$(go env GOROOT)/lib/wasm/go_js_wasm_exec"
[ -x "$wasmexec" ] || wasmexec="$(go env GOROOT)/misc/wasm/go_js_wasm_exec"
[ -x "$wasmexec" ] || { echo "wasmcheck: go_js_wasm_exec not found" >&2; exit 2; }
command -v node >/dev/null || { echo "wasmcheck: node not found" >&2; exit 2; }

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

go build -o "$tmp/simulation" ./cmd/simulation
GOOS=js GOARCH=wasm go build -o "$tmp/simulation.wasm" ./cmd/simulation

buggify="-buggify=50 -points=raft/skip-sync,raft/crash-in-write,raft/crash-mid-append"

fail=0
for flags in "" "$buggify"; do
	for seed in $(seq 1 "$seeds"); do
		# shellcheck disable=SC2086 # flags is a list of words
		native=$("$tmp/simulation" -hash -seed="$seed" $flags)
		# shellcheck disable=SC2086
		wasm=$("$wasmexec" "$tmp/simulation.wasm" -hash -seed="$seed" $flags)
		if [ "$native" != "$wasm" ]; then
			echo "flags '$flags' seed $seed: native $native, wasm $wasm"
			fail=1
		fi
	done
done

if [ "$fail" -ne 0 ]; then
	echo "wasmcheck: FAIL"
	exit 1
fi
echo "wasmcheck: ok, seeds 1..$seeds give the same hash natively and under wasm, with the default flags and with buggify"
