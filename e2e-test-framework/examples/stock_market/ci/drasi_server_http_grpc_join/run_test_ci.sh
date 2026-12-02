#!/usr/bin/env bash
# Copyright 2025 The Drasi Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Scheduled / CI runner for the stock_market / drasi_server_http_grpc_join
# E2E test. Two sources (HTTP + gRPC) feed a single Cypher query — a
# synthetic multi-source join — and emit results via an HTTP reaction.
#
# Responsibilities:
#   1. Obtain the drasi-server binary: download a release, build from a
#      branch/tag/SHA ($DRASI_SERVER_REF) of $DRASI_REPO, or use a pre-set
#      DRASI_SERVER_BIN.
#   2. Patch the example configs so the run is CI-safe (port collision, keep
#      artifacts on shutdown).
#   3. Start drasi-server and the test-service as background processes.
#   4. Poll the test-service REST API until the reaction reaches Stopped.
#   5. Tear down both processes and copy artifacts to $ARTIFACTS_DIR.
#
# Required tools: bash, jq, curl, cargo. Either `gh` (preferred) or `curl`
# is used to fetch the release.
#
# Environment variables (with defaults):
#   DRASI_REPO            GitHub repo (owner/name) for the release download or
#                         the source build. Default: drasi-project/drasi-server.
#                         Point at a fork (e.g. myuser/drasi-server) to build a
#                         fork branch.
#   DRASI_SERVER_VERSION  Release tag to download. Default: latest (release mode).
#   DRASI_SERVER_REF      Branch/tag/SHA to BUILD drasi-server from source with
#                         cargo. When set, overrides the release download.
#                         Empty = download the release binary (default).
#   DRASI_SERVER_BIN      Pre-built binary; skips both download and source build.
#   DRASI_ADMIN_PORT      Admin port to patch into drasi_server_config.yaml. Default: 8090
#   DRASI_HTTP_PORT       HTTP source port. Default: 9000
#   DRASI_GRPC_PORT       gRPC source port. Default: 50051
#   TEST_SERVICE_PORT     test-service REST API port. Default: 63123
#   TEST_RUN_ID           Full run id used by the API: test_repo_id.test_id.test_run_id
#                         Default: drasi_server_dev_repo.stock_market.test_run_001
#   TEST_REACTION_IDS     Space-separated list of test_reaction_id values to
#                         snapshot at completion.
#                         Default: "stock-market-join"
#   TIMEOUT_SECS          Max seconds to wait for the completion signal.
#                         Default: 1800
#   POLL_INTERVAL_SECS    Seconds between status polls. Default: 10
#   DRASI_AUTOINSTALL_PLUGINS  true|false. Default: false when built plugins sit
#                         next to DRASI_SERVER_BIN (plugins/*.dylib or *.so), so
#                         a local server loads them directly instead of pulling
#                         them from the registry; otherwise true.
#   TEST_SERVICE_BIN      Pre-built test-service binary. Default: cargo run.
#   SERVER_TELEMETRY      on|off. Default: on, which keeps the config's telemetry
#                         block and scrapes Drasi Server's Prometheus /metrics
#                         for the whole run into $ARTIFACTS_DIR/server_metrics/
#                         (see examples/server_metrics/README.md); off removes
#                         the block and scrapes nothing.
#   METRICS_ENDPOINT      Scrape URL. Default: http://127.0.0.1:$DRASI_ADMIN_PORT/metrics
#   METRICS_SCRAPE_INTERVAL_SECS  Seconds between scrapes. Default: 2
#   DRASI_SERVER_DIR / DRASI_CORE_DIR  drasi-server / drasi-core checkouts whose
#                         commits label the metrics. Default: the checkout that
#                         holds DRASI_SERVER_BIN, and ../drasi-core next to it.
#   ARTIFACTS_DIR         Where to copy outputs. Default: ./ci_artifacts
#   WORK_DIR              Scratch dir. Default: ./.ci_work

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Script lives at examples/stock_market/ci/drasi_server_http_grpc_join/ —
# five levels below the repo root.
REPO_ROOT="$(cd "$SCRIPT_DIR/../../../../.." && pwd)"

DRASI_REPO="${DRASI_REPO:-drasi-project/drasi-server}"
DRASI_SERVER_VERSION="${DRASI_SERVER_VERSION:-}"
DRASI_SERVER_REF="${DRASI_SERVER_REF:-}"
DRASI_ADMIN_PORT="${DRASI_ADMIN_PORT:-8090}"
DRASI_HTTP_PORT="${DRASI_HTTP_PORT:-9000}"
DRASI_GRPC_PORT="${DRASI_GRPC_PORT:-50051}"
TEST_SERVICE_PORT="${TEST_SERVICE_PORT:-63123}"
TEST_RUN_ID="${TEST_RUN_ID:-drasi_server_dev_repo.stock_market.test_run_001}"
TEST_REACTION_IDS="${TEST_REACTION_IDS:-watchlist-prices}"
TIMEOUT_SECS="${TIMEOUT_SECS:-1800}"
POLL_INTERVAL_SECS="${POLL_INTERVAL_SECS:-10}"
ARTIFACTS_DIR="${ARTIFACTS_DIR:-$SCRIPT_DIR/ci_artifacts}"
WORK_DIR="${WORK_DIR:-$SCRIPT_DIR/.ci_work}"

LOG_DIR="$WORK_DIR/logs"
DOWNLOAD_DIR="$WORK_DIR/drasi-server-download"
SRC_BUILD_DIR="$WORK_DIR/drasi-server-src"
DATA_CACHE="$WORK_DIR/test_data_cache"
DRASI_CFG_SRC="$SCRIPT_DIR/drasi_server_config.yaml"
TEST_CFG_SRC="$SCRIPT_DIR/config.json"
DRASI_CFG_CI="$WORK_DIR/drasi_server_config.ci.yaml"
TEST_CFG_CI="$WORK_DIR/config.ci.json"

mkdir -p "$WORK_DIR" "$LOG_DIR" "$ARTIFACTS_DIR"

DRASI_PID=""
SERVICE_PID=""
# How the completion wait failed, for the server-metrics load window.
LOAD_END_HOW="error"
# Human-readable description of where DRASI_SERVER_BIN came from (release tag,
# source build, or preset). Surfaced in the step summary for result labeling.
DRASI_BUILD_SOURCE=""

log() { echo "[ci] $*"; }

# Server metrics collection (sm_* helpers).
# shellcheck source=../../../server_metrics/server_metrics.sh
source "$REPO_ROOT/e2e-test-framework/examples/server_metrics/server_metrics.sh"

cleanup() {
    local exit_code=$?
    set +e
    for pid_name in SERVICE_PID DRASI_PID; do
        pid="${!pid_name}"
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
            log "Stopping $pid_name (pid=$pid)"
            kill -TERM "$pid" 2>/dev/null
            for _ in $(seq 1 30); do
                kill -0 "$pid" 2>/dev/null || break
                sleep 1
            done
            kill -KILL "$pid" 2>/dev/null
        fi
    done
    # The scraper outlives the server so shutdown is covered. Summarize before
    # the logs are copied so a summary error still lands in logs/scraper.log.
    sm_event server_stopped
    sm_stop
    sm_summarize "$DATA_CACHE"

    # Best-effort artifact collection.
    [[ -d "$DATA_CACHE" ]] && { rm -rf "$ARTIFACTS_DIR/test_data_cache"; cp -R "$DATA_CACHE" "$ARTIFACTS_DIR/test_data_cache" 2>/dev/null; }
    [[ -d "$LOG_DIR"   ]] && { rm -rf "$ARTIFACTS_DIR/logs";            cp -R "$LOG_DIR"   "$ARTIFACTS_DIR/logs" 2>/dev/null; }
    exit "$exit_code"
}
trap cleanup EXIT INT TERM

wait_for_port() {
    local host="$1" port="$2" name="$3" timeout="${4:-120}"
    local deadline=$(( $(date +%s) + timeout ))
    while (( $(date +%s) < deadline )); do
        if (echo > "/dev/tcp/$host/$port") >/dev/null 2>&1; then
            log "$name is listening on $host:$port"
            return 0
        fi
        sleep 1
    done
    log "ERROR: $name did not start listening on $host:$port within ${timeout}s"
    return 1
}

download_drasi_server() {
    if [[ -n "${DRASI_SERVER_BIN:-}" ]]; then
        log "Using pre-set DRASI_SERVER_BIN=$DRASI_SERVER_BIN"
        DRASI_BUILD_SOURCE="preset ${DRASI_SERVER_BIN}"
        return 0
    fi

    if [[ -n "$DRASI_SERVER_REF" ]]; then
        build_drasi_server_from_source
        return 0
    fi

    download_drasi_server_release
}

# Build drasi-server from a branch/tag/SHA of $DRASI_REPO using cargo, then set
# DRASI_SERVER_BIN to the freshly built binary. Point DRASI_REPO at a fork to
# build fork branches; $DRASI_SERVER_REF may be a branch, tag, or commit SHA.
build_drasi_server_from_source() {
    local ref="$DRASI_SERVER_REF"
    local repo_url="https://github.com/${DRASI_REPO}.git"
    log "Building drasi-server from source: repo=$DRASI_REPO ref=$ref"

    rm -rf "$SRC_BUILD_DIR"
    # Shallow branch/tag clone is fastest; fall back to a full clone + checkout
    # when $ref is a commit SHA (which --branch does not accept).
    if ! git clone --depth 1 --branch "$ref" "$repo_url" "$SRC_BUILD_DIR" 2>/dev/null; then
        log "Shallow clone of ref '$ref' failed; retrying with full clone + checkout"
        rm -rf "$SRC_BUILD_DIR"
        git clone "$repo_url" "$SRC_BUILD_DIR"
        git -C "$SRC_BUILD_DIR" checkout "$ref"
    fi

    local built_sha
    built_sha="$(git -C "$SRC_BUILD_DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)"
    log "Checked out $DRASI_REPO @ $ref ($built_sha); running cargo build --release"

    if ! ( cd "$SRC_BUILD_DIR" && cargo build --release --bin drasi-server ); then
        log "cargo build --bin drasi-server failed; retrying default release build"
        ( cd "$SRC_BUILD_DIR" && cargo build --release )
    fi

    local built_bin="$SRC_BUILD_DIR/target/release/drasi-server"
    if [[ ! -x "$built_bin" ]]; then
        # Bin name may differ from the crate default; locate it under target/release.
        built_bin="$(find "$SRC_BUILD_DIR/target/release" -maxdepth 1 -type f -name 'drasi-server*' -perm -u+x 2>/dev/null | head -n1)"
    fi
    [[ -n "$built_bin" && -x "$built_bin" ]] || { log "ERROR: cargo build did not produce a drasi-server binary"; return 1; }

    DRASI_SERVER_BIN="$built_bin"
    export DRASI_SERVER_BIN
    DRASI_BUILD_SOURCE="source ${DRASI_REPO}@${ref} (${built_sha})"
    log "DRASI_SERVER_BIN=$DRASI_SERVER_BIN"
    "$DRASI_SERVER_BIN" --version || true
}

download_drasi_server_release() {
    mkdir -p "$DOWNLOAD_DIR"
    cd "$DOWNLOAD_DIR"

    local tag="$DRASI_SERVER_VERSION"
    if [[ -z "$tag" ]]; then
        if command -v gh >/dev/null 2>&1; then
            tag="$(gh release view --repo "$DRASI_REPO" --json tagName -q .tagName)"
        else
            tag="$(curl -fsSL "https://api.github.com/repos/${DRASI_REPO}/releases/latest" | jq -r '.tag_name')"
        fi
    fi
    log "drasi-server release tag: $tag"

    # drasi-server publishes raw, unarchived per-target binaries named
    # `drasi-server-<arch>-<os>-<libc>`. Pick by $DRASI_TARGET (default
    # x86_64-linux-gnu) so this script also works on ARM runners.
    local target="${DRASI_TARGET:-x86_64-linux-gnu}"
    local asset_name="drasi-server-${target}"
    log "Selected asset: $asset_name"

    if command -v gh >/dev/null 2>&1; then
        gh release download "$tag" --repo "$DRASI_REPO" --pattern "$asset_name"
    else
        curl -fsSL -O "https://github.com/${DRASI_REPO}/releases/download/${tag}/${asset_name}"
    fi

    [[ -f "$asset_name" ]] || { log "ERROR: download did not produce $asset_name"; ls -la; return 1; }
    chmod +x "$asset_name"
    mv "$asset_name" drasi-server

    DRASI_SERVER_BIN="$DOWNLOAD_DIR/drasi-server"
    export DRASI_SERVER_BIN
    DRASI_BUILD_SOURCE="release ${tag} (${DRASI_REPO})"
    log "DRASI_SERVER_BIN=$DRASI_SERVER_BIN"
    "$DRASI_SERVER_BIN" --version || true
    cd - >/dev/null
}

patch_configs() {
    log "Patching drasi_server_config.yaml admin port -> $DRASI_ADMIN_PORT"
    sed -E "s/^port:[[:space:]]*8080\$/port: ${DRASI_ADMIN_PORT}/" "$DRASI_CFG_SRC" > "$DRASI_CFG_CI"
    grep -E '^(host|port):' "$DRASI_CFG_CI"
    # Built plugins next to the server binary (a local build) are loaded
    # directly; resolving them from the registry needs network and adds startup
    # time. A downloaded release has none, so autoInstallPlugins stays on.
    local autoinstall="${DRASI_AUTOINSTALL_PLUGINS:-}"
    if [[ -z "$autoinstall" && -n "${DRASI_SERVER_BIN:-}" ]]; then
        local plugins_dir; plugins_dir="$(dirname "$DRASI_SERVER_BIN")/plugins"
        if compgen -G "$plugins_dir/*.dylib" >/dev/null 2>&1 || compgen -G "$plugins_dir/*.so" >/dev/null 2>&1; then
            autoinstall=false
            log "Local plugins found in $plugins_dir; disabling autoInstallPlugins"
        fi
    fi
    if [[ "$autoinstall" == "false" ]]; then
        sed -E 's/^autoInstallPlugins:[[:space:]]*true[[:space:]]*$/autoInstallPlugins: false/' \
            "$DRASI_CFG_CI" > "$DRASI_CFG_CI.tmp" && mv "$DRASI_CFG_CI.tmp" "$DRASI_CFG_CI"
    fi
    sm_apply_telemetry_switch "$DRASI_CFG_CI"

    log "Patching config.json: delete_on_start/stop=false, data_store_path=$DATA_CACHE, source_path=$SCRIPT_DIR/dev_repo"
    jq --arg cache "$DATA_CACHE" --arg srcroot "$SCRIPT_DIR/dev_repo" \
        '.data_store.data_store_path = $cache
         | .data_store.delete_on_start = false
         | .data_store.delete_on_stop = false
         | (.data_store.test_repos[]? | select(.kind == "LocalStorage") | .source_path) |= $srcroot' \
        "$TEST_CFG_SRC" > "$TEST_CFG_CI"

    # Enforce deterministic inputs by requiring explicit seed(s) for model sources.
    local seed_count
    seed_count="$(jq '[.data_store.test_repos[]?.local_tests[]?.sources[]? | select(.kind == "Model") | .model_data_generator.seed? | select(. != null)] | length' "$TEST_CFG_CI")"
    if [[ "$seed_count" -eq 0 ]]; then
        log "ERROR: No model_data_generator.seed configured in $TEST_CFG_CI"
        return 1
    fi
}

start_drasi_server() {
    log "Starting drasi-server"
    (
        cd "$SCRIPT_DIR"
        # exec so DRASI_PID is the server itself: cleanup's kill then stops it
        # rather than only this wrapper subshell (bash 3.2 does not exec the
        # last command of a subshell on its own).
        exec "$DRASI_SERVER_BIN" --config "$DRASI_CFG_CI" \
            > "$LOG_DIR/drasi-server.log" 2>&1
    ) &
    DRASI_PID=$!
    log "drasi-server pid=$DRASI_PID"
    sm_start --scenario stock_market --variant drasi_server_http_grpc_join \
        --server-bin "$DRASI_SERVER_BIN" --server-source "$DRASI_BUILD_SOURCE" \
        --server-ref "$DRASI_SERVER_REF" --repo-root "$REPO_ROOT" \
        --config "base_config=$(basename "$DRASI_CFG_SRC")" \
        --config "test_config=$(basename "$TEST_CFG_SRC")"
    sm_event server_started pid="$DRASI_PID"
    if ! wait_for_port 127.0.0.1 "$DRASI_HTTP_PORT" "drasi-server HTTP source"; then
        log "--- drasi-server.log (last 200 lines) ---"
        tail -n 200 "$LOG_DIR/drasi-server.log" || true
        log "--- end drasi-server.log ---"
        return 1
    fi
    if ! wait_for_port 127.0.0.1 "$DRASI_GRPC_PORT" "drasi-server gRPC source"; then
        log "--- drasi-server.log (last 200 lines) ---"
        tail -n 200 "$LOG_DIR/drasi-server.log" || true
        log "--- end drasi-server.log ---"
        return 1
    fi
    sm_event server_healthy
}

start_test_service() {
    local rust_log='info,drasi_core::query::continuous_query=error,drasi_core::path_solver=error'
    sm_event load_started
    if [[ -n "${TEST_SERVICE_BIN:-}" ]]; then
        log "Starting pre-built test-service: $TEST_SERVICE_BIN"
        (
            cd "$REPO_ROOT/e2e-test-framework"
            export RUST_LOG="$rust_log"
            exec "$TEST_SERVICE_BIN" --config "$TEST_CFG_CI" \
                > "$LOG_DIR/test-service.log" 2>&1
        ) &
    else
        log "Building & starting test-service"
        (
            cd "$REPO_ROOT/e2e-test-framework"
            RUST_LOG="$rust_log" \
            cargo run --release --manifest-path "test-service/Cargo.toml" -- --config "$TEST_CFG_CI" \
                > "$LOG_DIR/test-service.log" 2>&1
        ) &
    fi
    SERVICE_PID=$!
    log "test-service pid=$SERVICE_PID"
    if ! wait_for_port 127.0.0.1 "$TEST_SERVICE_PORT" "test-service API" 600; then
        log "--- test-service.log (last 200 lines) ---"
        tail -n 200 "$LOG_DIR/test-service.log" || true
        log "--- end test-service.log ---"
        return 1
    fi
}

fetch_final_reaction_state() {
    # fetch_final_reaction_state <test_reaction_id>
    # Snapshots the reaction's current state to $ARTIFACTS_DIR/final_reaction_state__<id>.json.
    # Returns 0 if the reaction is Stopped, 1 on Error/anything else (the completion
    # tracker only fires when every reaction is Stopped/Error, so Running here means
    # the run aborted before the tracker could fire).
    local reaction_id="$1"
    local state_file="$ARTIFACTS_DIR/final_reaction_state__${reaction_id}.json"
    local url="http://127.0.0.1:${TEST_SERVICE_PORT}/api/test_runs/${TEST_RUN_ID}/reactions/${reaction_id}"
    local body status
    body="$(curl -sS "$url" 2>/dev/null || true)"
    if [[ -z "$body" ]]; then
        log "WARNING: [$reaction_id] empty response from $url"
        return 1
    fi
    echo "$body" > "$state_file"
    status="$(echo "$body" | jq -r '.reaction_observer.status // "Unknown"')"
    case "$status" in
        Stopped) log "[$reaction_id] final state: Stopped"; return 0 ;;
        Error)   log "ERROR: [$reaction_id] final state: Error"; return 1 ;;
        *)       log "ERROR: [$reaction_id] final state: $status (expected Stopped)"; return 1 ;;
    esac
}

wait_for_completion_signal() {
    # Waits for the test-run's completion tracker to fire, signaled by the
    # test-service log line emitted from test_run_completion::completion_handlers
    # ("TestRun '<id>' completed:") which appears once every component reaches a
    # terminal state. Uses TEST_RUN_ID as the discriminator so multiple runs sharing
    # the same log don't false-positive.
    local log_file="$LOG_DIR/test-service.log"
    local marker="TestRun '${TEST_RUN_ID}' completed:"
    log "Waiting for completion-tracker signal in $log_file"
    log "  marker: $marker  (timeout=${TIMEOUT_SECS}s interval=${POLL_INTERVAL_SECS}s)"

    local deadline=$(( $(date +%s) + TIMEOUT_SECS ))
    local start_ts=$(( $(date +%s) ))
    local last_log_ts=0

    while (( $(date +%s) < deadline )); do
        if ! kill -0 "$SERVICE_PID" 2>/dev/null; then
            log "ERROR: test-service exited unexpectedly"
            return 1
        fi
        if ! kill -0 "$DRASI_PID" 2>/dev/null; then
            log "ERROR: drasi-server exited unexpectedly"
            return 1
        fi

        if [[ -s "$log_file" ]] && grep -qF "$marker" "$log_file"; then
            log "Completion signal observed for $TEST_RUN_ID"
            grep -F "$marker" "$log_file" | tail -n1 | sed 's/^/[completion] /'
            return 0
        fi

        local now elapsed
        now=$(date +%s)
        elapsed=$(( now - start_ts ))
        if (( now - last_log_ts >= 30 )); then
            log "waiting for completion t=${elapsed}s (no marker yet)"
            last_log_ts=$now
        fi

        sleep "$POLL_INTERVAL_SECS"
    done

    LOAD_END_HOW=timeout
    log "ERROR: completion signal not observed within ${TIMEOUT_SECS}s"
    log "--- test-service.log (last 100 lines) ---"
    tail -n 100 "$log_file" || true
    log "--- end test-service.log ---"
    log "--- drasi-server.log (last 100 lines) ---"
    tail -n 100 "$LOG_DIR/drasi-server.log" || true
    log "--- end drasi-server.log ---"
    # Best-effort snapshot of each reaction for debugging.
    local id
    for id in $TEST_REACTION_IDS; do
        fetch_final_reaction_state "$id" || true
    done
    return 1
}

print_summary() {
    local id state_file
    for id in $TEST_REACTION_IDS; do
        state_file="$ARTIFACTS_DIR/final_reaction_state__${id}.json"

        echo "::group::Final reaction state [$id]"
        if [[ -s "$state_file" ]]; then
            jq '{
                id: .id,
                status: .reaction_observer.status,
                handler_status: .reaction_observer.handler_status,
                error_message: .reaction_observer.error_message,
                result_summary: .reaction_observer.result_summary,
                logger_results: .reaction_observer.logger_results
            }' "$state_file" 2>/dev/null || cat "$state_file"

            local runtime invocations
            runtime="$(jq -r '.reaction_observer.result_summary.observer_runtime_s // "unknown"' "$state_file" 2>/dev/null || echo unknown)"
            invocations="$(jq -r '.reaction_observer.result_summary.reaction_invocation_count // "unknown"' "$state_file" 2>/dev/null || echo unknown)"
            log "[$id] Observer runtime: $runtime  Reaction invocations: $invocations"
        else
            log "[$id] No final_reaction_state file available"
        fi
        echo "::endgroup::"
    done

    echo "::group::Performance metrics output"
    local found=0
    while IFS= read -r -d '' metrics_file; do
        found=1
        log "--- $metrics_file ---"
        jq '.' "$metrics_file" 2>/dev/null || cat "$metrics_file"
    done < <(find "$DATA_CACHE" -path '*output_log/performance_metrics/*.json' -type f -print0 2>/dev/null || true)

    if (( found == 0 )); then
        log "No performance_metrics JSON files found under $DATA_CACHE"
    fi
    echo "::endgroup::"
}

verify_test_run_status() {
    # Best-effort snapshot of the overall test-run state.
    local url="http://127.0.0.1:${TEST_SERVICE_PORT}/api/test_runs/${TEST_RUN_ID}"
    local body
    body="$(curl -sS --max-time 5 "$url" 2>/dev/null || true)"
    [[ -n "$body" ]] && echo "$body" > "$ARTIFACTS_DIR/final_test_run_status.json"
    return 0
}

# Render a markdown summary into $GITHUB_STEP_SUMMARY so it shows up on the
# workflow run page. Local runs (no GITHUB_STEP_SUMMARY env var) skip this.
write_step_summary() {
    if [[ -z "${GITHUB_STEP_SUMMARY:-}" ]]; then
        return 0
    fi

    local out="$GITHUB_STEP_SUMMARY"
    local drasi_source="${DRASI_BUILD_SOURCE:-unknown}"
    local server_version
    server_version="$("$DRASI_SERVER_BIN" --version 2>/dev/null | head -n1 || echo unknown)"

    {
        echo "## E2E test summary — \`$TEST_RUN_ID\`"
        echo
        echo "- drasi-server source: \`$drasi_source\`"
        echo "- drasi-server binary: \`$server_version\`"
        echo

        echo "### Reactions"
        echo
        echo "| Reaction | Status | Records | Runtime |"
        echo "| --- | --- | ---: | --- |"

        local id state_file status invocations runtime
        for id in $TEST_REACTION_IDS; do
            state_file="$ARTIFACTS_DIR/final_reaction_state__${id}.json"
            status="n/a"; invocations="n/a"; runtime="n/a"
            if [[ -s "$state_file" ]]; then
                status="$(jq -r '.reaction_observer.status // "n/a"' "$state_file" 2>/dev/null)"
                invocations="$(jq -r '.reaction_observer.result_summary.reaction_invocation_count // "n/a"' "$state_file" 2>/dev/null)"
                runtime="$(jq -r '.reaction_observer.result_summary.observer_runtime_s // "n/a"' "$state_file" 2>/dev/null)"
            fi

            echo "| \`$id\` | $status | $invocations | $runtime |"
        done
        echo

        echo "### Throughput"
        echo
        echo "| Reaction | Records | Duration (s) | Records/sec |"
        echo "| --- | ---: | ---: | ---: |"
        local metrics_file rid records duration rps
        while IFS= read -r -d '' metrics_file; do
            rid="$(jq -r '.test_run_reaction_id // "unknown"' "$metrics_file" 2>/dev/null | awk -F'.' '{print $NF}')"
            records="$(jq -r '.record_count // "n/a"' "$metrics_file" 2>/dev/null)"
            duration="$(jq -r '(.duration_ns // 0) / 1e9 | . * 1000 | round / 1000' "$metrics_file" 2>/dev/null)"
            rps="$(jq -r '.records_per_second // "n/a" | if type == "number" then . * 100 | round / 100 else . end' "$metrics_file" 2>/dev/null)"
            echo "| \`$rid\` | $records | $duration | $rps |"
        done < <(find "$DATA_CACHE" -path '*output_log/performance_metrics/*.json' -type f -print0 2>/dev/null || true)
        echo
    } >> "$out"
}

download_drasi_server
sm_init "$ARTIFACTS_DIR" "$LOG_DIR" "$DRASI_ADMIN_PORT" || exit 1
patch_configs
start_drasi_server
start_test_service

poll_rc=0
if wait_for_completion_signal; then
    sm_event load_ended how=marker
    for id in $TEST_REACTION_IDS; do
        fetch_final_reaction_state "$id" || poll_rc=1
    done
else
    sm_event load_ended how="$LOAD_END_HOW"
    poll_rc=1
fi
print_summary

verify_test_run_status || true
write_step_summary

exit "$poll_rc"
