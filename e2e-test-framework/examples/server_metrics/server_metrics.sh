# shellcheck shell=bash
# Copyright 2025 The Drasi Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Drasi Server metrics collection for E2E drivers (#107). Source it from a
# driver, then:
#
#   sm_init ARTIFACTS_DIR LOG_DIR ADMIN_PORT || exit 1   # validate, clear old output
#   sm_apply_telemetry_switch PATCHED_SERVER_YAML      # SERVER_TELEMETRY=off strips the block
#   sm_start --scenario S --variant V [run_meta.py meta options]   # right after launching the server
#   sm_event NAME [key=value ...]                      # server_started, load_started, ...
#   sm_stop                                            # in cleanup, after the server stops
#   sm_summarize [PERF_ROOT]                           # writes summary.json, prints the headline
#
# Optional trace capture (SERVER_TRACING=on), next to the calls above:
#
#   st_init ARTIFACTS_DIR LOG_DIR || exit 1            # after sm_init
#   st_apply_tracing PATCHED_SERVER_YAML               # after sm_apply_telemetry_switch
#   st_start                                           # before launching the server
#   st_stop                                            # in cleanup, after sm_stop
#
# Output goes to ARTIFACTS_DIR/server_metrics/ and the scraper's own log to
# LOG_DIR/scraper.log; traces go to ARTIFACTS_DIR/server_traces/ and the
# receiver's log to LOG_DIR/trace_receiver.log. Only sm_init and st_init can
# fail (on invalid settings); every other function returns 0, so metrics and
# trace collection never stop a `set -e` driver.
#
# Settings (environment):
#   SERVER_TELEMETRY              on|off (on). off removes the telemetry block
#                                 from the server config and scrapes nothing.
#   METRICS_ENDPOINT              scrape URL (http://127.0.0.1:ADMIN_PORT/metrics)
#   METRICS_SCRAPE_INTERVAL_SECS  seconds between scrapes (2)
#   DRASI_SERVER_DIR / DRASI_CORE_DIR  checkouts to label the run with (default:
#                                 the checkout holding the server binary and
#                                 ../drasi-core next to it)
#   SERVER_TRACING                on|off (off). on adds an OTLP/HTTP tracing
#                                 block to the telemetry block and saves the
#                                 server's raw trace exports. Needs
#                                 SERVER_TELEMETRY=on and a telemetry block.
#   TRACE_SAMPLE_RATIO            fraction of traces sampled, in (0, 1] (0.01)
#   TRACE_RECEIVER_PORT           receiver port on 127.0.0.1 (4318); 0 picks a
#                                 free port but the server config still says 0,
#                                 so it is for tests only

SM_TOOL_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SM_DIR=""
SM_LOG_FILE="/dev/null"
SM_ACTIVE=0
SM_PROFILE=""
SM_SCRAPER_PID=""
ST_DIR=""
ST_LOG_FILE="/dev/null"
ST_ACTIVE=0
ST_TRACING=false
ST_RATIO=""
ST_RECEIVER_PID=""

sm_log() { echo "[metrics] $*"; }
st_log() { echo "[traces] $*"; }

sm_init() {
    local artifacts_dir="$1" log_dir="$2" admin_port="$3"
    SERVER_TELEMETRY="${SERVER_TELEMETRY:-on}"
    METRICS_SCRAPE_INTERVAL_SECS="${METRICS_SCRAPE_INTERVAL_SECS:-2}"
    METRICS_ENDPOINT="${METRICS_ENDPOINT:-http://127.0.0.1:${admin_port}/metrics}"
    case "$SERVER_TELEMETRY" in
        on|off) ;;
        *) sm_log "ERROR: SERVER_TELEMETRY must be on or off (got '$SERVER_TELEMETRY')"; return 1 ;;
    esac
    if ! [[ "$METRICS_SCRAPE_INTERVAL_SECS" =~ ^[0-9]*\.?[0-9]+$ ]] \
        || ! awk -v v="$METRICS_SCRAPE_INTERVAL_SECS" 'BEGIN { exit !(v > 0) }'; then
        sm_log "ERROR: METRICS_SCRAPE_INTERVAL_SECS must be a positive number (got '$METRICS_SCRAPE_INTERVAL_SECS')"
        return 1
    fi
    SM_DIR="$artifacts_dir/server_metrics"
    SM_LOG_FILE="$log_dir/scraper.log"
    SM_ACTIVE=0
    SM_SCRAPER_PID=""
    rm -rf "$SM_DIR"
    return 0
}

# Print the telemetry profile from a server config, or nothing.
sm_telemetry_profile() {
    awk '
        /^telemetry:/ { inside = 1; next }
        inside && /^[^[:space:]]/ { inside = 0 }
        inside && /^[[:space:]]+profile:/ {
            sub(/^[[:space:]]+profile:[[:space:]]*/, "")
            sub(/[[:space:]]*#.*$/, "")
            gsub(/["\047]/, "")
            print
            exit
        }
    ' "$1" 2>/dev/null || true
}

sm_apply_telemetry_switch() {
    local cfg="$1"
    if [[ "$SERVER_TELEMETRY" == "off" ]]; then
        # Drop the top-level `telemetry:` key and everything indented under it.
        { awk '
            /^telemetry:/ { skip = 1; next }
            skip && /^[^[:space:]]/ { skip = 0 }
            !skip
        ' "$cfg" > "$cfg.tmp" && mv "$cfg.tmp" "$cfg"; } \
            || sm_log "WARNING: could not remove the telemetry block from $cfg"
        sm_log "SERVER_TELEMETRY=off: telemetry removed from $(basename "$cfg"); not scraping"
        return 0
    fi
    if grep -qE '^telemetry:' "$cfg" 2>/dev/null; then
        SM_ACTIVE=1
        SM_PROFILE="$(sm_telemetry_profile "$cfg")"
        sm_log "telemetry on (profile ${SM_PROFILE:-default}); scraping $METRICS_ENDPOINT every ${METRICS_SCRAPE_INTERVAL_SECS}s into $SM_DIR"
    else
        sm_log "WARNING: $(basename "$cfg") has no telemetry block; not scraping server metrics"
    fi
    return 0
}

sm_start() {
    [[ "$SM_ACTIVE" == 1 ]] || return 0
    if ! mkdir -p "$SM_DIR"; then
        sm_log "WARNING: cannot create $SM_DIR; not scraping"
        SM_ACTIVE=0
        return 0
    fi
    python3 "$SM_TOOL_DIR/scrape.py" --endpoint "$METRICS_ENDPOINT" \
        --interval "$METRICS_SCRAPE_INTERVAL_SECS" --output "$SM_DIR/samples.jsonl" \
        >> "$SM_LOG_FILE" 2>&1 &
    SM_SCRAPER_PID=$!
    python3 "$SM_TOOL_DIR/run_meta.py" meta --out "$SM_DIR/meta.json" \
        --endpoint "$METRICS_ENDPOINT" --interval "$METRICS_SCRAPE_INTERVAL_SECS" \
        --telemetry-profile "$SM_PROFILE" \
        --server-dir "${DRASI_SERVER_DIR:-}" --core-dir "${DRASI_CORE_DIR:-}" "$@" \
        >> "$SM_LOG_FILE" 2>&1 \
        || sm_log "WARNING: could not write meta.json (see $SM_LOG_FILE)"
    return 0
}

sm_event() {
    [[ "$SM_ACTIVE" == 1 && -d "$SM_DIR" ]] || return 0
    python3 "$SM_TOOL_DIR/run_meta.py" event --file "$SM_DIR/events.jsonl" "$@" >> "$SM_LOG_FILE" 2>&1 \
        || sm_log "WARNING: could not record event $1"
    return 0
}

sm_stop() {
    [[ "$SM_ACTIVE" == 1 ]] || return 0
    local pid="$SM_SCRAPER_PID" ticks
    if [[ -n "$pid" ]]; then
        # SIGTERM lets the scraper finish its current request (timeout below the
        # interval); allow interval + 2 s in half-second ticks before KILL.
        ticks="$(awk -v i="$METRICS_SCRAPE_INTERVAL_SECS" 'BEGIN { printf "%d", (i + 2) * 2 }')"
        kill -TERM "$pid" 2>/dev/null || true
        while (( ticks > 0 )) && kill -0 "$pid" 2>/dev/null; do
            sleep 0.5
            ticks=$(( ticks - 1 ))
        done
        if kill -0 "$pid" 2>/dev/null; then
            kill -KILL "$pid" 2>/dev/null || true
        fi
        wait "$pid" 2>/dev/null || true
    fi
    SM_SCRAPER_PID=""
    sm_event scraper_stopped
    if [[ -s "$SM_DIR/samples.jsonl" ]]; then
        gzip -f "$SM_DIR/samples.jsonl" || sm_log "WARNING: could not gzip $SM_DIR/samples.jsonl"
    fi
    return 0
}

sm_summarize() {
    [[ "$SM_ACTIVE" == 1 && -d "$SM_DIR" ]] || return 0
    local headline
    if headline="$(python3 "$SM_TOOL_DIR/summarize.py" "$SM_DIR" ${1:+--perf-root "$1"} 2>> "$SM_LOG_FILE")"; then
        sm_log "$headline"
        sm_log "summary: $SM_DIR/summary.json"
    else
        sm_log "WARNING: summarize.py failed (see $SM_LOG_FILE)"
    fi
    return 0
}

st_init() {
    local artifacts_dir="$1" log_dir="$2"
    SERVER_TRACING="${SERVER_TRACING:-off}"
    TRACE_SAMPLE_RATIO="${TRACE_SAMPLE_RATIO:-0.01}"
    TRACE_RECEIVER_PORT="${TRACE_RECEIVER_PORT:-4318}"
    case "$SERVER_TRACING" in
        on|off) ;;
        *) st_log "ERROR: SERVER_TRACING must be on or off (got '$SERVER_TRACING')"; return 1 ;;
    esac
    if ! [[ "$TRACE_SAMPLE_RATIO" =~ ^[0-9]*\.?[0-9]+$ ]] \
        || ! awk -v v="$TRACE_SAMPLE_RATIO" 'BEGIN { exit !(v > 0 && v <= 1) }'; then
        st_log "ERROR: TRACE_SAMPLE_RATIO must be a number in (0, 1] (got '$TRACE_SAMPLE_RATIO')"
        return 1
    fi
    if ! [[ "$TRACE_RECEIVER_PORT" =~ ^[0-9]{1,5}$ ]] || (( 10#$TRACE_RECEIVER_PORT > 65535 )); then
        st_log "ERROR: TRACE_RECEIVER_PORT must be a port number, 0-65535 (got '$TRACE_RECEIVER_PORT')"
        return 1
    fi
    ST_DIR="$artifacts_dir/server_traces"
    ST_LOG_FILE="$log_dir/trace_receiver.log"
    ST_ACTIVE=0
    ST_TRACING=false
    ST_RATIO=""
    ST_RECEIVER_PID=""
    rm -rf "$ST_DIR"
    return 0
}

st_apply_tracing() {
    local cfg="$1"
    [[ "$SERVER_TRACING" == "on" ]] || return 0
    # Only a block-style `telemetry:` line (no inline value) can take nested keys.
    if [[ "$SM_ACTIVE" != 1 ]] || ! grep -qE '^telemetry:[[:space:]]*(#.*)?$' "$cfg" 2>/dev/null; then
        st_log "WARNING: SERVER_TRACING=on needs SERVER_TELEMETRY=on and a telemetry block; tracing off"
        return 0
    fi
    if ! { awk -v port="$TRACE_RECEIVER_PORT" -v ratio="$TRACE_SAMPLE_RATIO" '
        { print }
        /^telemetry:[[:space:]]*(#.*)?$/ {
            print "  tracing:"
            print "    endpoint: http://127.0.0.1:" port "/v1/traces"
            print "    protocol: http/protobuf"
            print "    sampleRatio: " ratio
        }
    ' "$cfg" > "$cfg.tmp" && mv "$cfg.tmp" "$cfg"; }; then
        st_log "WARNING: could not add tracing to $cfg; tracing off"
        return 0
    fi
    ST_ACTIVE=1
    # shellcheck disable=SC2034  # read by drivers for the meta.json labels
    ST_TRACING=true
    ST_RATIO="$TRACE_SAMPLE_RATIO"
    st_log "tracing on (sample ratio $ST_RATIO); exporting to 127.0.0.1:$TRACE_RECEIVER_PORT, saving into $ST_DIR"
    return 0
}

# Start the receiver unless it is already running; it must listen before the
# server's first export and stays up across server restarts.
st_start() {
    [[ "$ST_ACTIVE" == 1 ]] || return 0
    if [[ -n "$ST_RECEIVER_PID" ]] && kill -0 "$ST_RECEIVER_PID" 2>/dev/null; then
        return 0
    fi
    if ! mkdir -p "$ST_DIR"; then
        st_log "WARNING: cannot create $ST_DIR; traces will not be saved"
        return 0
    fi
    rm -f "$ST_DIR/receiver.port" 2>/dev/null || true
    python3 "$SM_TOOL_DIR/trace_receiver.py" --port "$TRACE_RECEIVER_PORT" \
        --output "$ST_DIR/requests.jsonl" --ready-file "$ST_DIR/receiver.port" \
        >> "$ST_LOG_FILE" 2>&1 &
    ST_RECEIVER_PID=$!
    local ticks=50
    while (( ticks > 0 )) && [[ ! -s "$ST_DIR/receiver.port" ]] && kill -0 "$ST_RECEIVER_PID" 2>/dev/null; do
        sleep 0.1
        ticks=$(( ticks - 1 ))
    done
    if [[ -s "$ST_DIR/receiver.port" ]]; then
        st_log "receiver listening on 127.0.0.1:$(cat "$ST_DIR/receiver.port") (pid $ST_RECEIVER_PID)"
    elif ! kill -0 "$ST_RECEIVER_PID" 2>/dev/null; then
        st_log "WARNING: trace receiver exited at startup; traces will be lost (see $ST_LOG_FILE)"
    else
        st_log "WARNING: trace receiver not ready after 5s; early traces may be lost (see $ST_LOG_FILE)"
    fi
    return 0
}

st_stop() {
    [[ "$ST_ACTIVE" == 1 ]] || return 0
    local pid="$ST_RECEIVER_PID" ticks=50
    if [[ -n "$pid" ]]; then
        kill -TERM "$pid" 2>/dev/null || true
        while (( ticks > 0 )) && kill -0 "$pid" 2>/dev/null; do
            sleep 0.1
            ticks=$(( ticks - 1 ))
        done
        if kill -0 "$pid" 2>/dev/null; then
            st_log "WARNING: trace receiver still running after SIGTERM; killing it"
            kill -KILL "$pid" 2>/dev/null || true
        fi
        wait "$pid" 2>/dev/null || true
    fi
    ST_RECEIVER_PID=""
    if [[ -s "$ST_DIR/requests.jsonl" ]]; then
        st_log "saved $(wc -l < "$ST_DIR/requests.jsonl" | tr -d ' ') trace export request(s)"
        gzip -f "$ST_DIR/requests.jsonl" || st_log "WARNING: could not gzip $ST_DIR/requests.jsonl"
    else
        st_log "no trace exports received"
    fi
    return 0
}
