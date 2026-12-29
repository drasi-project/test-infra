#!/usr/bin/env bash
# Runs one building_comfort variant for the main-cg nightly (cg-nightly.yml).
#
# The scenario's own configs and scripts are not changed. They are copied into
# $WORK_DIR, the copied configs are patched, and the copied run_variant.sh runs.
#
# MODE=perf    (default) Measures throughput. No row logging; each reaction's
#              rows are hashed and compared with the hashes in expected.json.
# MODE=verify  Logs every source change and result, then verify_results.py
#              checks the results against answers computed without Drasi. Run it
#              after changing the workload or when a perf run's hash differs. Its
#              throughput includes the logging, so ignore it.
#
# Required: VARIANT, TEST_SERVICE_BIN, ARTIFACTS_DIR, WORK_DIR, and
# DRASI_SERVER_BIN for every variant except drasi_lib.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${VARIANT:?}" "${TEST_SERVICE_BIN:?}" "${ARTIFACTS_DIR:?}" "${WORK_DIR:?}"
MODE="${MODE:-perf}"
EXPECTED="$HERE/expected.json"

# drasi_lib names its columns differently and stops at a lower record count, so
# its hashes are its own. The server variants all return the same rows.
key=server
[[ "$VARIANT" == "drasi_lib" ]] && key=drasi_lib

case "$MODE" in
    perf)
        export LOG_JSONL=0
        hashes="$(jq -ec --arg key "$key" '.[$key]' "$EXPECTED")"
        ;;
    verify)
        export LOG_JSONL=1
        hashes='{}'
        ;;
    *)
        echo "Unsupported MODE: $MODE" >&2
        exit 1
        ;;
esac

# The scripts find the framework folder by going up from their own location, so
# the copy keeps the same path below $copy.
copy="$WORK_DIR/scenario"
examples="$copy/e2e-test-framework/examples"
rm -rf "$copy"
mkdir -p "$examples"
cp -R "$HERE/../building_comfort" "$examples/"

for config in "$examples/building_comfort/ci/drasi_lib/config.json" \
              "$examples"/building_comfort/dynamic/config*.json; do
    jq --argjson hashes "$hashes" --arg mode "$MODE" '
        def jsonl: {kind: "JsonlFile", max_lines_per_file: 15000};
        def set_jsonl: map(select(.kind != "JsonlFile")) + (if $mode == "verify" then [jsonl] else [] end);
        (.data_store.test_repos[].local_tests[].completion_handlers[]
            | select(.kind == "Sha256Determinism"))
            |= (.expected = $hashes | .missing_baseline = (if $mode == "verify" then "Warn" else "Fail" end))
        | .test_run_host.test_runs[].reactions[].output_loggers
            |= (set_jsonl | map(if .kind == "DeterminismHash" then .rows_only = true else . end))
        | .data_store.test_repos[].local_tests[].sources[].source_change_dispatchers |= set_jsonl
    ' "$config" > "$config.tmp"
    mv "$config.tmp" "$config"
done

# The adaptive HTTP dispatcher sends batches of up to 10000 changes, but the HTTP
# source accepts 1024 changes and 2 MiB per request by default. A refused batch
# ends the source, and the run then waits for results until it times out.
if [[ "$VARIANT" == "http_adaptive" ]]; then
    source_config="$examples/building_comfort/dynamic/components/server/source_http.json"
    jq '.config += {maxBatchSize: 10000, maxMessageBytes: 16777216}' "$source_config" > "$source_config.tmp"
    mv "$source_config.tmp" "$source_config"
fi

if [[ "$MODE" == "perf" ]]; then
    exec bash "$examples/building_comfort/run_variant.sh"
fi

# Keep the scenario's own summary, with its throughput, off the job page.
env -u GITHUB_STEP_SUMMARY bash "$examples/building_comfort/run_variant.sh"

rc=0
python3 "$HERE/verify_results.py" "$ARTIFACTS_DIR" --expected "$EXPECTED" --key "$key" \
    | tee "$ARTIFACTS_DIR/verification.txt" || rc=$?
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    printf '## Results check: `%s`\n\n```text\n%s\n```\n' \
        "$VARIANT" "$(cat "$ARTIFACTS_DIR/verification.txt")" >> "$GITHUB_STEP_SUMMARY"
fi
exit "$rc"
