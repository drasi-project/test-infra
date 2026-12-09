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
# Runs several queries, state modes and repeats with run.sh, then writes one
# combined table (suite.md) with suite_report.py.
#
#   DRASI_SERVER_BIN=/path/to/drasi-server NEXMARK_STATES=memory ./run_suite.sh
#
# Settings (environment), besides everything run.sh accepts (NEXMARK_EVENTS,
# NEXMARK_TIMEOUT_SECS, ports, ...), which apply to every run:
#   NEXMARK_QUERIES   queries to run ("q0 q1 q2 q3 q8")
#   NEXMARK_STATES    state modes to run ("$NEXMARK_STATE", else "persistent")
#   NEXMARK_REPEATS   runs of each query and state (3)
#   SUITE_DIR         results folder (artifacts/suite-<timestamp>); one
#                     subfolder per run, named <query>-<state>-<repeat>
#
# Each repeat runs every query and state once before the next repeat starts, so
# a slow drift in the machine affects every query alike. A failed run doesn't
# stop the suite; the script exits non-zero if any run failed.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../../.." && pwd)"
STAMP="$(date +%Y%m%d-%H%M%S)"

NEXMARK_QUERIES="${NEXMARK_QUERIES:-q0 q1 q2 q3 q8}"
NEXMARK_STATES="${NEXMARK_STATES:-${NEXMARK_STATE:-persistent}}"
NEXMARK_REPEATS="${NEXMARK_REPEATS:-3}"
SUITE_DIR="${SUITE_DIR:-$SCRIPT_DIR/artifacts/suite-$STAMP}"
SUITE_WORK="$SCRIPT_DIR/.work/suite-$STAMP"

log() { echo "[$(date +%H:%M:%S)] [nexmark-suite] $*"; }
die() { log "ERROR: $*"; exit 1; }

read -r -a QUERIES <<< "$NEXMARK_QUERIES"
read -r -a STATES <<< "$NEXMARK_STATES"
[[ "$NEXMARK_REPEATS" =~ ^[1-9][0-9]*$ ]] || die "NEXMARK_REPEATS must be a positive integer"
[[ ${#QUERIES[@]} -gt 0 ]] || die "NEXMARK_QUERIES is empty"
for q in "${QUERIES[@]}"; do
    case "$q" in
        q0|q1|q2|q3|q8) ;;
        q4) [[ "${NEXMARK_ALLOW_BLOCKED:-}" == 1 ]] \
                || die "q4 is blocked by a Drasi bug; see README.md (NEXMARK_ALLOW_BLOCKED=1 runs it)" ;;
        *) die "unsupported query '$q' (expected q0, q1, q2, q3 or q8)" ;;
    esac
done
for s in "${STATES[@]}"; do
    case "$s" in persistent|memory) ;; *) die "unsupported state '$s'" ;; esac
done
if [[ -e "$SUITE_DIR" ]] && [[ -n "$(ls -A "$SUITE_DIR" 2>/dev/null)" ]]; then
    die "$SUITE_DIR is not empty; every suite needs a fresh folder"
fi
mkdir -p "$SUITE_DIR"

# Build the loader once rather than in every run.
if [[ -z "${NEXMARK_LOADER_BIN:-}" ]]; then
    log "Building nexmark-loader (release)"
    ( cd "$REPO_ROOT/data-tools/nexmark/nexmark-loader" && cargo build --release --quiet )
    export NEXMARK_LOADER_BIN="$REPO_ROOT/data-tools/nexmark/nexmark-loader/target/release/nexmark-loader"
fi

total=$(( NEXMARK_REPEATS * ${#QUERIES[@]} * ${#STATES[@]} ))
log "$total runs: queries ${QUERIES[*]}; states ${STATES[*]}; $NEXMARK_REPEATS repeats"
log "results: $SUITE_DIR"

n=0
FAILED=()
for (( repeat = 1; repeat <= NEXMARK_REPEATS; repeat++ )); do
    for state in "${STATES[@]}"; do
        for query in "${QUERIES[@]}"; do
            n=$(( n + 1 ))
            name="$query-$state-$repeat"
            log "Run $n of $total: $name"
            if ! NEXMARK_QUERY="$query" NEXMARK_STATE="$state" \
                 ARTIFACTS_DIR="$SUITE_DIR/$name" WORK_DIR="$SUITE_WORK/$name" \
                 "$SCRIPT_DIR/run.sh"; then
                FAILED+=("$name")
                log "$name failed; continuing"
            fi
        done
    done
done

python3 "$SCRIPT_DIR/suite_report.py" "$SUITE_DIR" || log "WARNING: could not write suite.md"
log "suite report: $SUITE_DIR/suite.md"
if [[ ${#FAILED[@]} -gt 0 ]]; then
    log "${#FAILED[@]} run(s) failed: ${FAILED[*]}"
    exit 1
fi
