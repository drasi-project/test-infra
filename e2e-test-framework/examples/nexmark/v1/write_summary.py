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
    "A warm-up probe (one event; two for q3, q4 and q8) is sent and answered before the clock "
    "starts, so connection setup and Drasi's first-event costs are outside the timed window "
    "(upstream times from the start of the job). The probe isn't counted.",
    "The query is the Cypher equivalent of upstream's SQL.",
    "An end marker (one event; two for q3, q4 and q8) follows the last event. The clock stops when its result "
    "and every expected result have arrived, so the time covers every event (upstream: until the job "
    "has processed every event). The marker isn't counted in Events.",
    "Results return over Drasi's gRPC reaction (adaptive batches up to 1,000, 10 ms flush, no "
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


# A full input queue means events were waiting on Drasi; a loader using most of
# a core may have limited them (the loader's own bottleneck rule).
QUEUE_FULL_SHARE = 0.8
LOADER_BUSY_SHARE = 0.8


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


def query_mean(metrics, histogram, query, operation=None):
    """Mean seconds of one of the query's own operations over the window."""
    for entry in (metrics.get("histograms") or {}).get(histogram, []):
        labels, names = entry.get("labels") or {}, entry.get("names") or {}
        if labels.get("component_kind") != "query" or names.get("component_name") != query:
            continue
        if operation and (labels.get("operation") != operation
                          or labels.get("outcome", "success") != "success"):
            continue
        if entry.get("mean"):
            return entry["mean"]
    return None


def input_queue(metrics, query):
    """The query's input queue: the one whose edges end at the query."""
    for entry in (metrics.get("gauges") or {}).get("drasi_queue_depth", []):
        edges = (entry.get("names") or {}).get("queue_edges") or []
        if any(edge.endswith(f"-> {query}") for edge in edges):
            return entry
    return None


def diagnosis(result, metrics):
    """Where a completed run's time went, per event, and what limited it."""
    throughput = result.get("throughput_eps")
    if not result["passed"] or not throughput or not metrics.get("histograms"):
        return []
    query = result["query"]
    us = lambda seconds: f"{seconds * 1e6:,.1f}"  # noqa: E731
    stages = [
        ("Query processing (`transform`)", query_mean(metrics, "drasi_component_operation_duration",
                                                      query, "transform")),
        ("… of which the query engine", query_mean(metrics, "drasi_query_engine_duration", query)),
        ("Confirming delivery (`confirm_outputs`)",
         query_mean(metrics, "drasi_component_operation_duration", query, "confirm_outputs")),
    ]
    lines = [
        "## Where the time went",
        "",
        "Per event, from Drasi's metrics over the timed window. The query handles one event at a "
        "time, so its stages add up to roughly the time per event.",
        "",
        "| Stage | µs per event |",
        "|---|---:|",
        f"| Time per event (1 / throughput) | {us(1 / throughput)} |",
    ]
    lines += [f"| {name} | {us(mean)} |" for name, mean in stages if mean]
    lines.append("")

    queue = input_queue(metrics, query)
    cpu, elapsed = result["loader"].get("cpu_s_in_window"), result["timings"].get("elapsed_s")
    loader_share = cpu / elapsed if cpu is not None and elapsed else None
    queue_full = bool(queue and queue.get("peak") and queue["avg"] >= QUEUE_FULL_SHARE * queue["peak"])
    loader_idle = loader_share is not None and loader_share < LOADER_BUSY_SHARE
    queue_text = (f"the query's input queue averaged {queue['avg']:,.0f} of its peak "
                  f"{queue['peak']:,.0f}" if queue else "there are no input-queue metrics")
    loader_text = (f"the loader used {loader_share:.0%} of a core" if loader_share is not None
                   else "the loader's CPU wasn't measured")
    if queue_full and loader_idle:
        lines.append(f"**Bottleneck:** Drasi. {queue_text[0].upper()}{queue_text[1:]}, so events were "
                     f"waiting on Drasi, and {loader_text}.")
    else:
        lines.append(f"**Bottleneck:** not established: {queue_text}, and {loader_text}. The result "
                     "may not measure Drasi's limit.")
    lines.append("")
    return lines


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--artifacts", required=True)
    parser.add_argument("--interval", type=float, required=True)
    parser.add_argument("--server", default="")
    args = parser.parse_args()
    root = Path(args.artifacts)

    result = read(root / "nexmark_v1_result.json")
    if result is None:
        (root / "summary.md").write_text("# Nexmark run\n\nNo result: the loader did not write one.\n")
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
    ]
    lines += diagnosis(result, metrics)
    lines += [
        "## Methodology",
        "",
        "Nexmark V1-derived; not an official Nexmark result. Deviations from upstream V1:",
        "",
    ]
    lines += [f"- {d}" for d in DEVIATIONS + QUERY_DEVIATIONS.get(query, [])]
    (root / "summary.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
