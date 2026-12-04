#!/usr/bin/env bash
set -euo pipefail

launcher="$(dirname "$0")/run-conformance.sh"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
export PATH="$scratch:$PATH"
export MOCK_RUNNER_ARGS="$scratch/args"

# Feed Cargo's JSON lines to the launcher and record the runner's exact argv.
cat > "$scratch/cargo" <<'SH'
#!/usr/bin/env bash
cat
exit "${MOCK_CARGO_EXIT:-0}"
SH
cat > "$scratch/runner" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "$@" > "$MOCK_RUNNER_ARGS"
SH
chmod +x "$scratch/cargo" "$scratch/runner"

client='{"reason":"compiler-artifact","target":{"name":"conformance-client"},"executable":"/custom build/peer","fresh":true}'
server='{"reason":"compiler-artifact","target":{"name":"conformance-server"},"executable":"/other/peer"}'
printf '%s\n' "$server" "$client" '{"reason":"build-finished","success":true}' |
    "$launcher" client "$scratch/runner" --conf 'config with spaces'
diff -u <(printf '%s\n' --mode client --conf 'config with spaces' -- '/custom build/peer') "$MOCK_RUNNER_ARGS"

expect_rejected() {
    : > "$MOCK_RUNNER_ARGS"
    if "$launcher" client "$scratch/runner" 2>"$scratch/stderr"; then
        cat "$scratch/stderr" >&2
        echo "Unexpected launch for $1" >&2
        exit 1
    fi
    test ! -s "$MOCK_RUNNER_ARGS"
}

printf '%s\n' "$server" | expect_rejected 'missing executable'
printf '%s\n' "$client" "$client" | expect_rejected 'ambiguous executables'
printf '%s\n' "$client" | MOCK_CARGO_EXIT=1 expect_rejected 'failed build'
