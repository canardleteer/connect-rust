#!/usr/bin/env bash
# Usage: run-conformance.sh {server|client} RUNNER [runner options...]
set -euo pipefail

mode=${1:?expected server or client}
runner=${2:?expected path to connectconformance}
shift 2
bin="conformance-$mode"

# Cargo reports the executable even for a fresh (cached) artifact.
executable=$(
    cargo build --release ${CI:+--locked} -p connectrpc-conformance --bin "$bin" \
        --message-format=json-render-diagnostics |
        jq -ers --arg bin "$bin" '
            map(select(.reason == "compiler-artifact" and .target.name == $bin and .executable != null))
            | if length == 1 then .[0].executable else error("expected one executable for \($bin)") end
        '
)
echo "Running $mode conformance with $executable" >&2
exec "$runner" --mode "$mode" "$@" -- "$executable"
