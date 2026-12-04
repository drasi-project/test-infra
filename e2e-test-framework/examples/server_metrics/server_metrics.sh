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
#   sm_recovery_markdown SUMMARY_MD                    # crash runs: Recovery section into the driver's summary.md
#
# Output goes to ARTIFACTS_DIR/server_metrics/ and the scraper's own log to
# LOG_DIR/scraper.log. Only sm_init can fail (on invalid settings); every other
# function returns 0, so metrics collection never stops a `set -e` driver.
#
# Settings (environment):
#   SERVER_TELEMETRY              on|off (on). off removes the telemetry block
#                                 from the server config and scrapes nothing.
#   METRICS_ENDPOINT              scrape URL (http://127.0.0.1:ADMIN_PORT/metrics)
#   METRICS_SCRAPE_INTERVAL_SECS  seconds between scrapes (2)
#   DRASI_SERVER_DIR / DRASI_CORE_DIR  checkouts to label the run with (default:
#                                 the checkout holding the server binary and
#                                 ../drasi-core next to it)
#   RECOVERY_BASELINE             a no-crash run's artifacts folder (or its
#                                 server_metrics/ folder or summary.json); a crash
#                                 run's summary then includes the recovery overhead

SM_TOOL_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SM_DIR=""
SM_LOG_FILE="/dev/null"
SM_ACTIVE=0
SM_PROFILE=""
SM_SCRAPER_PID=""

sm_log() { echo "[metrics] $*"; }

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
    local baseline="${RECOVERY_BASELINE:-}"
    if [[ -n "$baseline" && ! -f "$baseline" && ! -f "$baseline/summary.json" \
        && ! -f "$baseline/server_metrics/summary.json" ]]; then
        sm_log "WARNING: RECOVERY_BASELINE=$baseline has no summary.json; the recovery overhead will be missing"
    fi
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
    if headline="$(python3 "$SM_TOOL_DIR/summarize.py" "$SM_DIR" ${1:+--perf-root "$1"} \
        ${RECOVERY_BASELINE:+--baseline "$RECOVERY_BASELINE"} 2>> "$SM_LOG_FILE")"; then
        sm_log "$headline"
        sm_log "summary: $SM_DIR/summary.json"
    else
        sm_log "WARNING: summarize.py failed (see $SM_LOG_FILE)"
    fi
    return 0
}

# For a crash run, put the Recovery section from summary.json into the driver's
# summary.md (replacing an earlier copy) and append it to GITHUB_STEP_SUMMARY.
# Does nothing when either file is missing, or when summary.md predates this
# run's meta.json (an interrupted run leaves the previous run's summary.md).
sm_recovery_markdown() {
    local summary_md="$1"
    [[ "$SM_ACTIVE" == 1 && -s "$SM_DIR/summary.json" && -s "$summary_md" \
        && ! "$SM_DIR/meta.json" -nt "$summary_md" ]] || return 0
    python3 "$SM_TOOL_DIR/recovery.py" markdown "$SM_DIR/summary.json" --into "$summary_md" \
        ${GITHUB_STEP_SUMMARY:+--also-append "$GITHUB_STEP_SUMMARY"} >> "$SM_LOG_FILE" 2>&1 \
        || sm_log "WARNING: could not add the recovery section to $summary_md (see $SM_LOG_FILE)"
    return 0
}
