#!/usr/bin/env python3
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
"""Write summary.md for one query's run (q0–q4, q8).

    write_summary.py --artifacts DIR --interval SECS [--server VERSION]

Reads DIR/nexmark_v1_result.json (the loader) and, when present,
DIR/server_metrics/summary.json (Drasi's CPU and memory over the timed window).
"""

import argparse
import json
from pathlib import Path

# Every deviation from upstream Nexmark V1, disclosed with every result
# (hard requirement in docs/superpowers/specs/2026-12-07-nexmark-loader-design.md).
DEVIATIONS = [
    "Events are generated before the clock by nexmark-loader (upstream generates inside the engine, "
    "and its CPU counts in Cores).",
    "Events enter Drasi through its gRPC source (upstream reads them in-process).",
    "The query is the Cypher equivalent of upstream's SQL.",
    "An end marker (one event; two for q3, q4 and q8) follows the last event. The clock stops when its result "
    "and every expected result have arrived, so the time covers every event (upstream: until the job "
    "has processed every event). The marker isn't counted in Events.",
    "q0 results return over Drasi's gRPC reaction (adaptive batches up to 1,000, 10 ms flush, no "
    "duplicate payload); upstream discards them with the `blackhole` connector.",
    "State: `persistent` = Drasi's RocksDB indexes plus the source write-ahead log (upstream: RocksDB "
    "state backend with 3-minute checkpoints); `memory` = lighter than upstream.",
    "One Drasi Server process with its own threading (upstream: parallelism 8 on 8-core workers).",
    "Flink mini-batch has no Drasi equivalent; Drasi runs with its defaults.",
]

# Deviations that apply to one query only.
QUERY_DEVIATIONS = {
    "q1": ["q1's `price` (`0.908 * price`) is a 64-bit float; upstream's is an exact "
           "DECIMAL(23, 3)."],
    "q3": ["q3 joins auctions and persons with Drasi's synthetic join `SELLER` "
           "(Auction.seller = Person.id), its equivalent of SQL `JOIN … ON`."],
    "q4": ["q4 joins bids and auctions with Drasi's synthetic join `AUCTION` "
           "(Bid.auction = Auction.id). Drasi delivers every change to a category's average as an "
           "update; Flink also emits updates, but its mini-batch combines them."],
    "q8": ["q8's 10-second tumbling windows are computed from `dateTime` "
           "(`dateTime - dateTime % 10000`, the start Flink's TUMBLE assigns), and `stime` is epoch "
           "milliseconds rather than TIMESTAMP(3). Drasi returns a row as soon as a person's window "
           "has an auction; Flink returns it when the window closes."],
}


def read(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def fmt(value, digits=3):
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:,.{digits}f}"
    return f"{value:,}"


def correctness(result):
    received = result["received_digest"]
    # A live result set's count is wrapping; show a negative one as negative.
    got, want = received["count"], result["results"]
    if got >= 2**63:
        got -= 2**64
    if got < want:
        # The digest only means something once every result has arrived; the
        # Failure line says why the run stopped early.
        return f"incomplete: {fmt(got)} of {fmt(want)} results arrived, so the digest was not compared."
    verdict = "matches" if received == result["expected_digest"] else "DOES NOT match"
    return f"{fmt(got)} of {fmt(want)} results; digest {verdict}."


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--artifacts", required=True)
    parser.add_argument("--interval", type=float, required=True)
    parser.add_argument("--server", default="")
    args = parser.parse_args()
    root = Path(args.artifacts)

    result = read(root / "nexmark_v1_result.json")
    if result is None:
        (root / "summary.md").write_text("# Nexmark q0\n\nNo result: the loader did not write one.\n")
        return
    metrics = read(root / "server_metrics" / "summary.json") or {}
    process = metrics.get("process") or {}
    window = metrics.get("window") or {}

    t = result["timings"]
    elapsed = t.get("elapsed_s")
    throughput = result.get("throughput_eps")
    cores = process.get("cpu_avg_cores")
    core_time = cores * elapsed if cores is not None and elapsed else None
    per_core = throughput / cores if throughput and cores else None
    verdict = "PASS" if result["passed"] else "FAIL"
    state = result["state"]
    query = result["query"]

    lines = [
        f"# Nexmark V1-derived {query}: {verdict} (state: {state})",
        "",
        "| Events | Results | Time (s) | Throughput (events/s) | Drasi cores (avg) | Cores × time | "
        "Throughput / core | Drasi peak RSS (MiB) |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
        f"| {fmt(result['events'])} | {fmt(result['results'])} | {fmt(elapsed)} | {fmt(throughput, 0)} | "
        f"{fmt(cores)} | {fmt(core_time)} | {fmt(per_core, 0)} | {fmt(process.get('rss_peak_mib'), 1)} |",
        "",
    ]
    if not result["passed"]:
        lines += [f"**Failure:** {result.get('failure')}", ""]

    d = result["delivery"]
    loader = result["loader"]
    lines += [
        "## Details",
        "",
        f"- **Timing:** ingest {fmt(t.get('ingest_s'))} s, then drain {fmt(t.get('drain_s'))} s. Ingest "
        "ends when Drasi's source has accepted every event into its queues, not when they are processed; "
        "the run ends when the end marker's result and every expected result have arrived.",
        f"- **Delivery:** {fmt(d['calls'])} reaction calls; items per call min {fmt(d['items_min'])}, "
        f"avg {fmt(d['items_avg'], 1)}, max {fmt(d['items_max'])}.",
        f"- **Correctness:** {correctness(result)}",
        f"- **Loader:** pre-generation {fmt(loader['prepare_s'])} s "
        f"({fmt(loader['encoded_bytes'] / 1048576, 1)} MiB encoded); CPU in the window "
        f"{fmt(loader.get('cpu_s_in_window'))} s; peak RSS {fmt(loader['max_rss_bytes'] / 1048576, 1)} MiB.",
    ]
    if loader.get("may_be_bottleneck"):
        lines.append("- **WARNING:** the loader used most of a core during the window and may have "
                     "limited the measured throughput.")
    if window:
        lines.append(f"- **Metrics window:** {fmt(window.get('seconds'))} s "
                     f"({window.get('start_source')} → {window.get('end_source')}), scraped every "
                     f"{args.interval} s.")
        if window.get("seconds") and window["seconds"] < 5 * args.interval:
            lines.append("- **WARNING:** the window is shorter than 5 scrape intervals; Drasi's CPU and "
                         "memory figures are rough.")
    else:
        lines.append("- **Metrics:** no Drasi CPU/memory window (see server_metrics/).")
    lines += [
        f"- **Run:** seed {result['seed']}, generators {result['generators']}, nexmark-generator "
        f"{result['generator_version']}, nexmark-loader {result['loader_version']}"
        + (f", {args.server}" if args.server else "") + ".",
        "- **Drasi configuration:** `drasi_config/` holds the exact server config and components.",
        "",
        "## Methodology",
        "",
        "Nexmark V1-derived; not an official Nexmark result. Deviations from upstream V1:",
        "",
    ]
    lines += [f"- {d}" for d in DEVIATIONS + QUERY_DEVIATIONS.get(query, [])]
    (root / "summary.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
