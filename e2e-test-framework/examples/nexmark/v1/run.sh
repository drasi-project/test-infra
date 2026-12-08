#!/usr/bin/env bash
# Copyright 2026 The Drasi Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# One Nexmark V1-derived query (q0, q1, q2, q3 or q8) against a fresh local
# Drasi Server. q4 is blocked by a Drasi bug, and q5–q7 can't be expressed in
# Drasi yet (see README.md).
#
#   DRASI_SERVER_BIN=/path/to/drasi-server NEXMARK_QUERY=q1 ./run.sh
#
# Steps:
#   1. Build nexmark-loader, start it (it pre-generates every event and
#      listens for the query's results), and wait for READY.
#   2. Start a fresh Drasi Server from an empty data folder, and scrape its
#      metrics.
#   3. Apply the gRPC source, the query and the gRPC reaction, and wait until
#      all three are Running. Then tell the loader to start: it sends one
#      warm-up probe, starts the clock, streams every event and then an end
#      marker, and stops the clock when the end marker's result and every
#      expected result have arrived.
#   4. Stop the server, summarize Drasi's CPU and memory over exactly the timed
#      window, and write summary.md.
#
# Settings (environment):
#   DRASI_SERVER_BIN      required; the plugins must be in $(dirname)/plugins
#   NEXMARK_QUERY         q0 | q1 | q2 | q3 | q8 (q0); q4 only with
#                         NEXMARK_ALLOW_BLOCKED=1
#   NEXMARK_ALLOW_BLOCKED 1 runs a query that is blocked by a known Drasi bug,
#                         for example to check a Drasi build with the fix
#   NEXMARK_EVENTS        events to send (100000)
#   NEXMARK_STATE         persistent | memory (persistent). persistent keeps
#                         Drasi's indexes in RocksDB, the closest equivalent of
#                         upstream's RocksDB state backend; it is the headline.
#   NEXMARK_SEED          generator seed (0)
#   NEXMARK_GENERATORS    Nexmark generators (1; Flink V1 uses 8)
#   NEXMARK_TIMEOUT_SECS  limit for each loader phase (600)
#   NEXMARK_SETTLE_SECS   time results still in flight get after the end
#                         marker's result, and the wait after completion for
#                         unexpected results (2)
#   NEXMARK_LOADER_BIN    pre-built nexmark-loader (default: cargo build --release)
#   DRASI_ADMIN_PORT      server admin/metrics port (8080)
#   DRASI_SOURCE_PORT     gRPC source port (50051)
#   LOADER_PORT           port the loader receives query results on (50052)
#   METRICS_SCRAPE_INTERVAL_SECS  metrics scrape interval (0.25)
#   WORK_DIR              fresh scratch folder (.work/<timestamp>)
#   ARTIFACTS_DIR         results folder (artifacts/<timestamp>)
#
# Exit status: 0 when the run passed, non-zero otherwise.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../../.." && pwd)"
LOADER_DIR="$REPO_ROOT/data-tools/nexmark/nexmark-loader"
STAMP="$(date +%Y%m%d-%H%M%S)"

NEXMARK_QUERY="${NEXMARK_QUERY:-q0}"
NEXMARK_EVENTS="${NEXMARK_EVENTS:-100000}"
NEXMARK_STATE="${NEXMARK_STATE:-persistent}"
NEXMARK_SEED="${NEXMARK_SEED:-0}"
NEXMARK_GENERATORS="${NEXMARK_GENERATORS:-1}"
NEXMARK_TIMEOUT_SECS="${NEXMARK_TIMEOUT_SECS:-600}"
NEXMARK_SETTLE_SECS="${NEXMARK_SETTLE_SECS:-2}"
DRASI_ADMIN_PORT="${DRASI_ADMIN_PORT:-8080}"
DRASI_SOURCE_PORT="${DRASI_SOURCE_PORT:-50051}"
LOADER_PORT="${LOADER_PORT:-50052}"
export METRICS_SCRAPE_INTERVAL_SECS="${METRICS_SCRAPE_INTERVAL_SECS:-0.25}"
WORK_DIR="${WORK_DIR:-$SCRIPT_DIR/.work/$STAMP}"
ARTIFACTS_DIR="${ARTIFACTS_DIR:-$SCRIPT_DIR/artifacts/$STAMP}"
LOG_DIR="$ARTIFACTS_DIR/logs"
CONFIG_AUDIT_DIR="$ARTIFACTS_DIR/drasi_config"

INSTANCE_ID="nexmark"
DRASI_API="http://127.0.0.1:${DRASI_ADMIN_PORT}/api/v1"
INSTANCE_API="$DRASI_API/instances/$INSTANCE_ID"
START_FILE="$WORK_DIR/start"

LOADER_PID=""
SERVER_PID=""

# shellcheck source=../../server_metrics/server_metrics.sh
source "$REPO_ROOT/e2e-test-framework/examples/server_metrics/server_metrics.sh"

log() { echo "[$(date +%H:%M:%S)] [nexmark-$NEXMARK_QUERY] $*"; }
die() { log "ERROR: $*"; exit 1; }

is_uint() { [[ "$1" =~ ^[0-9]+$ ]]; }

port_in_use() { (echo > "/dev/tcp/127.0.0.1/$1") >/dev/null 2>&1; }

# Fixed UUIDs, derived like run_dynamic.sh's component_uuid, so every run uses
# the same component identities.
component_uuid() {
    python3 -c 'import sys, uuid; print(uuid.uuid5(uuid.NAMESPACE_URL, "drasi-test-infra/nexmark/" + sys.argv[1] + "/" + sys.argv[2]))' "$1" "$2"
}

wait_for_http() {
    local url="$1" name="$2" timeout="$3" now deadline
    now=$(date +%s)
    deadline=$(( now + timeout ))
    while (( now < deadline )); do
        if curl -fsS "$url" >/dev/null 2>&1; then
            log "$name is responding"
            return 0
        fi
        sleep 0.5
        now=$(date +%s)
    done
    log "ERROR: $name did not respond at $url within ${timeout}s"
    return 1
}

drasi_post() {
    local path="$1" body_file="$2" resp code
    resp="$(curl -sS -w $'\n%{http_code}' -X POST "$INSTANCE_API$path" \
        -H 'Content-Type: application/json' --data-binary "@$body_file")" \
        || die "POST $path failed: $resp"
    code="${resp##*$'\n'}"
    if [[ "$code" != 2* ]]; then
        log "POST $path returned HTTP $code: ${resp%$'\n'*}"
        tail -n 40 "$LOG_DIR/drasi-server.log" 2>/dev/null | sed 's/^/[drasi-server] /' || true
        die "could not apply $(basename "$body_file")"
    fi
}

# Status of the component with this UUID: Running, Starting, Error, ...
component_status() {
    curl -fsS "$INSTANCE_API/$1" 2>/dev/null \
        | jq -r --arg id "$2" '(.data // .) | .[]? | select(.id == $id) | .status' 2>/dev/null \
        || true
}

component_error() {
    curl -fsS "$INSTANCE_API/$1" 2>/dev/null \
        | jq -r --arg id "$2" '(.data // .) | .[]? | select(.id == $id) | .error_message // ""' 2>/dev/null \
        || true
}

# A POST returns once a component is created, not started. Without this wait
# the clock could start before the query and the reaction exist.
wait_running() {
    local kind="$1" uuid="$2" name="$3" status now deadline
    now=$(date +%s)
    deadline=$(( now + 120 ))
    while (( now < deadline )); do
        status="$(component_status "$kind" "$uuid")"
        case "$status" in
            Running) log "$name is Running"; return 0 ;;
            Error|Failed) die "$name is in state $status: $(component_error "$kind" "$uuid")" ;;
        esac
        sleep 0.2
        now=$(date +%s)
    done
    die "$name did not reach Running within 120s (last status '${status:-none}')"
}

stop_loader() {
    if [[ -n "$LOADER_PID" ]] && kill -0 "$LOADER_PID" 2>/dev/null; then
        kill -TERM "$LOADER_PID" 2>/dev/null || true
        wait "$LOADER_PID" 2>/dev/null || true
    fi
    LOADER_PID=""
}

stop_server() {
    local pid="$SERVER_PID" ticks=60
    SERVER_PID=""
    [[ -n "$pid" ]] || return 0
    kill -TERM "$pid" 2>/dev/null || true
    while (( ticks > 0 )) && kill -0 "$pid" 2>/dev/null; do
        sleep 0.5
        ticks=$(( ticks - 1 ))
    done
    if kill -0 "$pid" 2>/dev/null; then
        log "drasi-server did not stop within 30s; killing it"
        kill -KILL "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
    sm_event server_stopped
}

cleanup() {
    stop_loader
    stop_server
    sm_stop
}
trap cleanup EXIT

# --- Validate settings --------------------------------------------------------

[[ -n "${DRASI_SERVER_BIN:-}" ]] || die "DRASI_SERVER_BIN is required"
[[ -x "$DRASI_SERVER_BIN" ]] || die "DRASI_SERVER_BIN is not executable: $DRASI_SERVER_BIN"
case "$NEXMARK_QUERY" in
    q0|q1|q2|q3|q8) ;;
    q4)
        # Drasi's outer aggregate never retracts a changed inner max(): q4's
        # averages come out wrong, and avg eventually errors and halts the query
        # (drasi-project/drasi-core#1045).
        [[ "${NEXMARK_ALLOW_BLOCKED:-}" == 1 ]] \
            || die "q4 is blocked by a Drasi bug (nested aggregation over max); see README.md. Set NEXMARK_ALLOW_BLOCKED=1 to run it anyway." ;;
    q5|q6|q7) die "$NEXMARK_QUERY can't be expressed in Drasi yet; see README.md" ;;
    *) die "NEXMARK_QUERY must be q0, q1, q2, q3 or q8 (got '$NEXMARK_QUERY')" ;;
esac
case "$NEXMARK_STATE" in
    persistent|memory) ;;
    *) die "NEXMARK_STATE must be persistent or memory (got '$NEXMARK_STATE')" ;;
esac
for v in NEXMARK_EVENTS NEXMARK_SEED NEXMARK_GENERATORS NEXMARK_TIMEOUT_SECS \
         DRASI_ADMIN_PORT DRASI_SOURCE_PORT LOADER_PORT; do
    is_uint "${!v}" || die "$v must be a non-negative integer (got '${!v}')"
done
for tool in curl jq python3; do
    command -v "$tool" >/dev/null || die "$tool is required"
done
PLUGINS_DIR="$(dirname "$DRASI_SERVER_BIN")/plugins"
for plugin in source_grpc reaction_grpc; do
    ls "$PLUGINS_DIR"/libdrasi_${plugin}.* >/dev/null 2>&1 \
        || die "plugin drasi_${plugin} not found in $PLUGINS_DIR"
done
for port in "$DRASI_ADMIN_PORT" "$DRASI_SOURCE_PORT" "$LOADER_PORT"; do
    port_in_use "$port" && die "port $port is already in use (a leftover server or loader?)"
done
for dir in "$WORK_DIR" "$ARTIFACTS_DIR"; do
    if [[ -e "$dir" ]] && [[ -n "$(ls -A "$dir" 2>/dev/null)" ]]; then
        die "$dir is not empty; every run needs a fresh folder"
    fi
done
mkdir -p "$WORK_DIR" "$LOG_DIR" "$CONFIG_AUDIT_DIR"

log "$NEXMARK_QUERY: $NEXMARK_EVENTS events, state=$NEXMARK_STATE, seed=$NEXMARK_SEED, generators=$NEXMARK_GENERATORS"
log "server: $DRASI_SERVER_BIN ($("$DRASI_SERVER_BIN" --version 2>/dev/null | head -1))"
log "artifacts: $ARTIFACTS_DIR"

# --- Loader -------------------------------------------------------------------

if [[ -n "${NEXMARK_LOADER_BIN:-}" ]]; then
    LOADER_BIN="$NEXMARK_LOADER_BIN"
else
    log "Building nexmark-loader (release)"
    ( cd "$LOADER_DIR" && cargo build --release --quiet ) || die "building nexmark-loader failed"
    LOADER_BIN="$LOADER_DIR/target/release/nexmark-loader"
fi

SOURCE_UUID="$(component_uuid source nexmark)"
REACTION_NAME="$NEXMARK_QUERY-out"
QUERY_UUID="$(component_uuid query "$NEXMARK_QUERY")"
REACTION_UUID="$(component_uuid reaction "$REACTION_NAME")"

log "Starting nexmark-loader (pre-generating $NEXMARK_EVENTS events)"
"$LOADER_BIN" run \
    --query "$NEXMARK_QUERY" --events "$NEXMARK_EVENTS" --seed "$NEXMARK_SEED" --generators "$NEXMARK_GENERATORS" \
    --query-id "$QUERY_UUID" \
    --source-addr "127.0.0.1:$DRASI_SOURCE_PORT" --listen "127.0.0.1:$LOADER_PORT" \
    --start-file "$START_FILE" --out "$ARTIFACTS_DIR" --state "$NEXMARK_STATE" \
    --timeout-secs "$NEXMARK_TIMEOUT_SECS" --settle-secs "$NEXMARK_SETTLE_SECS" \
    > "$LOG_DIR/loader.log" 2>&1 &
LOADER_PID=$!
until grep -q '^READY ' "$LOG_DIR/loader.log" 2>/dev/null; do
    if ! kill -0 "$LOADER_PID" 2>/dev/null; then
        cat "$LOG_DIR/loader.log" >&2 || true
        die "nexmark-loader exited before it was ready"
    fi
    sleep 0.2
done
log "Loader ready: $(grep '^READY ' "$LOG_DIR/loader.log")"

# --- Drasi Server -------------------------------------------------------------

SERVER_CFG="$WORK_DIR/drasi_server.yaml"
sed -E "s/^port:.*/port: $DRASI_ADMIN_PORT/" \
    "$SCRIPT_DIR/base/drasi_server.$NEXMARK_STATE.yaml" > "$SERVER_CFG"
sm_init "$ARTIFACTS_DIR" "$LOG_DIR" "$DRASI_ADMIN_PORT" || exit 1
sm_apply_telemetry_switch "$SERVER_CFG"
cp "$SERVER_CFG" "$CONFIG_AUDIT_DIR/drasi_server.yaml"

# Every run is a cold start: Drasi writes ./data relative to its working folder.
rm -rf "$WORK_DIR/data"
mkdir -p "$WORK_DIR/data"
log "Starting drasi-server (state=$NEXMARK_STATE)"
(
    cd "$WORK_DIR"
    exec "$DRASI_SERVER_BIN" --config "$SERVER_CFG" > "$LOG_DIR/drasi-server.log" 2>&1
) &
SERVER_PID=$!
sm_start --scenario nexmark_v1 --variant "grpc_${NEXMARK_QUERY}_$NEXMARK_STATE" \
    --server-bin "$DRASI_SERVER_BIN" --server-source "preset $DRASI_SERVER_BIN" --repo-root "$REPO_ROOT" \
    --config "query=$NEXMARK_QUERY" --config "state=$NEXMARK_STATE" --config "events=$NEXMARK_EVENTS" \
    --config "seed=$NEXMARK_SEED" --config "generators=$NEXMARK_GENERATORS"
sm_event server_started pid="$SERVER_PID"
if ! wait_for_http "http://127.0.0.1:$DRASI_ADMIN_PORT/health" "drasi-server" 120; then
    tail -n 100 "$LOG_DIR/drasi-server.log" >&2 || true
    die "drasi-server did not become healthy"
fi
sm_event server_healthy

# --- Components ---------------------------------------------------------------

if [[ "$NEXMARK_STATE" == "persistent" ]]; then
    # The server creates neither ./data/<instance>/index nor its parent before
    # opening a persistent query's RocksDB index; without it the POST fails.
    instance_hex="$(printf '%s' "$INSTANCE_ID" | od -An -v -tx1 | tr -d ' \n')"
    mkdir -p "$WORK_DIR/data/id-$instance_hex/index"
    # A persistent query needs a replayable source: the source's write-ahead
    # log must hold every event sent, plus the probe and end-marker events.
    WAL_MAX_EVENTS=$(( NEXMARK_EVENTS + 1000 ))
fi

jq --arg uuid "$SOURCE_UUID" --argjson port "$DRASI_SOURCE_PORT" --arg state "$NEXMARK_STATE" \
   --argjson wal "${WAL_MAX_EVENTS:-0}" '
    .name = .id | .id = $uuid | .port = $port
    | if $state == "persistent" then .durability = {enabled: true, max_events: $wal} else . end' \
    "$SCRIPT_DIR/components/source.json" > "$CONFIG_AUDIT_DIR/source.json"
jq --arg uuid "$QUERY_UUID" '.name = .id | .id = $uuid' \
    "$SCRIPT_DIR/components/$NEXMARK_QUERY.json" > "$CONFIG_AUDIT_DIR/$NEXMARK_QUERY.json"
# One reaction template for every query: it delivers this query's results to
# the loader.
jq --arg uuid "$REACTION_UUID" --arg name "$REACTION_NAME" --arg query "$NEXMARK_QUERY" \
   --arg endpoint "grpc://127.0.0.1:$LOADER_PORT" \
    '.id = $uuid | .name = $name | .queries = [$query] | .endpoint = $endpoint' \
    "$SCRIPT_DIR/components/reaction.json" > "$CONFIG_AUDIT_DIR/reaction.json"

log "Applying source, $NEXMARK_QUERY and reaction"
drasi_post /sources "$CONFIG_AUDIT_DIR/source.json"
wait_running sources "$SOURCE_UUID" "source nexmark"
drasi_post /queries "$CONFIG_AUDIT_DIR/$NEXMARK_QUERY.json"
wait_running queries "$QUERY_UUID" "query $NEXMARK_QUERY"
drasi_post /reactions "$CONFIG_AUDIT_DIR/reaction.json"
wait_running reactions "$REACTION_UUID" "reaction $REACTION_NAME"

# --- Run ----------------------------------------------------------------------

sm_event load_started
touch "$START_FILE"
log "Started; waiting for the loader"
LOADER_RC=0
wait "$LOADER_PID" || LOADER_RC=$?
LOADER_PID=""
sm_event load_ended
tail -n 1 "$LOG_DIR/loader.log" | sed 's/^/[loader] /'

stop_server
sm_stop
sm_summarize "$ARTIFACTS_DIR"

python3 "$SCRIPT_DIR/write_summary.py" \
    --artifacts "$ARTIFACTS_DIR" --interval "$METRICS_SCRAPE_INTERVAL_SECS" \
    --server "$("$DRASI_SERVER_BIN" --version 2>/dev/null | head -1)" \
    || log "WARNING: could not write summary.md"
log "summary: $ARTIFACTS_DIR/summary.md"
exit "$LOADER_RC"
