#!/usr/bin/env bash
# Regression test for prepare_rocksdb_index_dirs (#110). With a persistent index,
# the driver must find the instance id in the config's `instances:` list and
# pre-create that instance's RocksDB index dir, and a lookup that finds nothing
# must never end the run. The function is run the way start_drasi_server runs it:
# as a plain command in a shell with `set -euo pipefail`.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
directory="$(mktemp -d "${TMPDIR:-/tmp}/index-dirs-test.XXXXXX")"
function_text="$(sed -n '/^prepare_rocksdb_index_dirs() {/,/^}/p' "$here/run_dynamic.sh")"
# The server's RocksDB path for instance "building-comfort-dynamic".
DEFAULT_INDEX_DIR="data/id-6275696c64696e672d636f6d666f72742d64796e616d6963/index"

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

[[ -n "$function_text" ]] || fail "prepare_rocksdb_index_dirs not found in run_dynamic.sh"

# run_case NAME CONFIG: runs the function against CONFIG in a fresh WORK_DIR and
# fails the test if it stopped the shell. Sets $work and $output.
run_case() {
    local name="$1" cfg="$2" rc=0
    work="$directory/$name"
    mkdir -p "$work/data"
    output="$(WORK_DIR="$work" DRASI_CFG_CI="$cfg" SERVER_PERSIST_INDEX=true bash -c '
        set -euo pipefail
        log() { printf "%s\n" "$*"; }
        eval "$1"
        prepare_rocksdb_index_dirs
        echo CONTINUED
    ' _ "$function_text" 2>&1)" || rc=$?
    [[ "$rc" == 0 && "$output" == *CONTINUED* ]] || fail "$name: the run stopped (exit $rc): $output"
}

for base in drasi_server.persist_index.yaml drasi_server.persist_index_state_store.yaml; do
    run_case "$base" "$here/base/$base"
    [[ -d "$work/$DEFAULT_INDEX_DIR" ]] || fail "$base: $DEFAULT_INDEX_DIR was not created"
done

printf 'instances:\n  - id: "other-instance"  # quoted, with a comment\n    persistIndex: true\n' \
    > "$directory/quoted.yaml"
run_case quoted "$directory/quoted.yaml"
# Hex of "other-instance".
[[ -d "$work/data/id-6f746865722d696e7374616e6365/index" ]] || fail "quoted: no index dir for other-instance"

# With persistConfig on, the server rewrites the config with list items at
# column 0, and a crash restart reads that rewritten file.
printf 'persistConfig: true\ninstances:\n- id: building-comfort-dynamic\n  persistIndex: true\n  sources:\n  - kind: http\n    id: 88150538-3ccd-5df7-8f60-d172aba47194\n' \
    > "$directory/server-written.yaml"
run_case server-written "$directory/server-written.yaml"
[[ -d "$work/$DEFAULT_INDEX_DIR" ]] || fail "server-written: $DEFAULT_INDEX_DIR was not created: $output"

printf 'apiVersion: drasi.io/v1\ninstances: []\nidentityProviders:\n  - id: not-an-instance\n' > "$directory/no-id.yaml"
for cfg in "$directory/no-id.yaml" "$directory/missing.yaml"; do
    name="$(basename "$cfg" .yaml)"
    run_case "$name" "$cfg"
    [[ "$output" == *WARNING* ]] || fail "$name: no warning that the index dir was not pre-created: $output"
    ! compgen -G "$work/data/id-*" > /dev/null || fail "$name: created an index dir without an instance id"
done

printf 'PASS: instance id read from instances:, index dir pre-created, a failed lookup warns and the run continues. Artifacts: %s\n' "$directory"
