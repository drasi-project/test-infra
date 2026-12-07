#!/usr/bin/env bash
# Regression test for the settings labels start_server_metrics records (#108).
# The server log level must be the one the server actually gets: DRASI_RUST_LOG
# when set, else an inherited RUST_LOG, else the server default (info). The
# persistConfig label comes from the patched config, and a missing or unreadable
# config must never end the run. Runs the function under `set -euo pipefail`
# with sm_start stubbed to print its arguments.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
directory="$(mktemp -d "${TMPDIR:-/tmp}/server-labels-test.XXXXXX")"
function_text="$(sed -n '/^start_server_metrics() {/,/^}/p' "$here/run_dynamic.sh")"

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

[[ -n "$function_text" ]] || fail "start_server_metrics not found in run_dynamic.sh"
printf 'host: "0.0.0.0"\npersistConfig: false\ninstances: []\n' > "$directory/server.yaml"

# labels NAME CONFIG ENV...: prints the config labels sm_start receives, run with
# the given extra environment (an empty RUST_LOG unless one is given).
labels() {
    local name="$1" cfg="$2" output rc=0
    shift 2
    output="$(env -u RUST_LOG DRASI_CFG_CI="$cfg" DRASI_RUST_LOG= "$@" bash -c '
        set -euo pipefail
        sm_start() { printf "%s\n" "$@"; }
        # The other driver settings the sm_start call passes along.
        for v in DRASI_SERVER_BIN DRASI_BUILD_SOURCE DRASI_SERVER_REF DRASI_CORE_REF REPO_ROOT DRASI_CFG_SRC \
            SERVER_SOURCE_FILE SERVER_REACTIONS_FILE TEST_CFG_SRC SERVER_PROFILE_PERSIST_INDEX \
            SERVER_PROFILE_STATE_STORE CRASH_INJECT BATCHING_SPEED QUERY_TUNING BOOTSTRAP_SIZE \
            SELECTED_QUERIES DRASI_PLUGIN_TAG; do printf -v "$v" "%s" ""; done
        eval "$1"
        start_server_metrics
        echo CONTINUED
    ' _ "$function_text" 2>&1)" || rc=$?
    [[ "$rc" == 0 && "$output" == *CONTINUED* ]] || fail "$name: the run stopped (exit $rc): $output"
    printf '%s\n' "$output"
}

out="$(labels default "$directory/server.yaml")"
[[ "$out" == *"server_rust_log=info"* ]] || fail "default: expected server_rust_log=info: $out"
[[ "$out" == *"persist_config=false"* ]] || fail "default: expected persist_config=false: $out"

out="$(labels inherited "$directory/server.yaml" RUST_LOG=debug)"
[[ "$out" == *"server_rust_log=debug"* ]] || fail "inherited RUST_LOG=debug was labelled otherwise: $out"

out="$(labels driver "$directory/server.yaml" RUST_LOG=debug DRASI_RUST_LOG=warn)"
[[ "$out" == *"server_rust_log=warn"* ]] || fail "DRASI_RUST_LOG=warn should win over RUST_LOG: $out"

out="$(labels missing "$directory/missing.yaml")"
[[ "$out" == *"persist_config="$'\n'* ]] || fail "missing config: expected an empty persist_config label: $out"

printf 'PASS: server log level and persistConfig labelled as the server gets them; a missing config continues. Artifacts: %s\n' "$directory"
