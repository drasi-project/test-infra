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
"""Combine a suite's runs into one table: suite_report.py SUITE_DIR

Reads every run folder in SUITE_DIR (each holds a run.sh artifacts folder), and
writes SUITE_DIR/suite.md with, per query and state mode:
- the median, minimum and maximum throughput over the passed runs, and the
  spread ((max - min) / median);
- the median Drasi cores, median throughput per core and the highest peak RSS;
- upstream Flink V1's published throughput per core, and how many times higher
  it is than Drasi's.
Failed runs are listed with their reason and left out of the statistics. A
run folder without a result file (run.sh stopped before the loader finished)
counts as failed.
"""

import json
import statistics
import sys
from pathlib import Path

QUERY_ORDER = ["q0", "q1", "q2", "q3", "q4", "q5", "q6", "q7", "q8"]

# Upstream's published Flink results (GUIDE_V1.md at nexmark/nexmark@6b3646c):
# 100,000,000 events, parallelism 8 on 8-core workers. Throughput per core.
FLINK_V1_PER_CORE = {
    "q0": 155_020, "q1": 157_940, "q2": 175_210, "q3": 152_120,
    "q4": 34_330, "q5": 22_140, "q7": 12_330, "q8": 146_140,
}


def read(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def stopped_run(folder):
    """A run folder (`<query>-<state>-<repeat>`) whose run.sh stopped before the
    loader wrote a result: a failed run."""
    query, _, rest = folder.name.partition("-")
    state = rest.rsplit("-", 1)[0] if "-" in rest else rest
    return {
        "query": query, "state": state, "events": None, "passed": False,
        "failure": "no result: run.sh stopped before the loader finished (see its logs/)",
        "throughput_eps": None,
    }


def load_runs(suite):
    runs = []
    for folder in sorted(p for p in Path(suite).iterdir() if p.is_dir()):
        result = read(folder / "nexmark_v1_result.json") or stopped_run(folder)
        metrics = read(folder / "server_metrics" / "summary.json") or {}
        process = metrics.get("process") or {}
        runs.append({
            "name": folder.name,
            "query": result["query"],
            "state": result["state"],
            "events": result["events"],
            "passed": result["passed"],
            "failure": result.get("failure"),
            "eps": result.get("throughput_eps"),
            "cores": process.get("cpu_avg_cores"),
            "rss": process.get("rss_peak_mib"),
            "labels": metrics.get("labels") or {},
        })
    return runs


def group_key(run):
    query = run["query"]
    order = QUERY_ORDER.index(query) if query in QUERY_ORDER else len(QUERY_ORDER)
    return (order, query, run["state"])


def fmt(value, digits=0):
    return "n/a" if value is None else f"{value:,.{digits}f}"


def group_row(runs):
    first = runs[0]
    ok = [r for r in runs if r["passed"] and r["eps"]]
    events = sorted({r["events"] for r in runs if r["events"] is not None})
    events_text = " / ".join(f"{e:,}" for e in events) or "n/a"
    head = f"| {first['query']} | {first['state']} | {events_text} | {len(ok)} of {len(runs)} |"
    if not ok:
        return head + " n/a | n/a | n/a | n/a | n/a | n/a | n/a |"
    eps = [r["eps"] for r in ok]
    median = statistics.median(eps)
    cores = [r["cores"] for r in ok if r["cores"]]
    per_core = [r["eps"] / r["cores"] for r in ok if r["cores"]]
    rss = [r["rss"] for r in ok if r["rss"] is not None]
    median_per_core = statistics.median(per_core) if per_core else None
    flink = FLINK_V1_PER_CORE.get(first["query"])
    ratio = f"{flink / median_per_core:,.1f}×" if flink and median_per_core else "n/a"
    return (head
            + f" {fmt(median)} ({fmt(min(eps))}–{fmt(max(eps))}) |"
            + f" {(max(eps) - min(eps)) / median:.1%} |"
            + f" {fmt(statistics.median(cores) if cores else None, 2)} |"
            + f" {fmt(median_per_core)} |"
            + f" {fmt(max(rss) if rss else None, 1)} |"
            + f" {fmt(flink)} | {ratio} |")


def render(runs):
    groups = {}
    for run in sorted(runs, key=group_key):
        groups.setdefault(group_key(run), []).append(run)
    labels = next((r["labels"] for r in runs if r["labels"]), {})
    server = labels.get("drasi_server") or {}
    lines = [
        "# Nexmark V1-derived suite",
        "",
        f"- **Drasi Server:** {server.get('version', 'unknown')}"
        + (f" ({server['sha'][:8]})" if server.get("sha") else ""),
        f"- **Machine:** {labels.get('runner', 'unknown')}",
        f"- **Runs:** {len(runs)}; each folder holds its own `summary.md` with the deviations from "
        "upstream and where the time went.",
        "",
        "| Query | State | Events | Runs passed | Throughput (events/s), median (min–max) | Spread | "
        "Drasi cores | Throughput / core | Peak RSS (MiB) | Flink V1 throughput / core | "
        "Flink ÷ Drasi, per core |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    lines += [group_row(group) for group in groups.values()]
    lines += [
        "",
        "Nexmark V1-derived; not an official Nexmark result. Flink V1 figures are upstream's "
        "published results (GUIDE_V1.md at nexmark/nexmark@6b3646c: 100,000,000 events, Flink with "
        "parallelism 8 on 8-core workers, results discarded by a blackhole sink). Drasi runs as one "
        "server process and keeps and delivers every result, so the ratio is a reference point, "
        "not a like-for-like comparison.",
    ]
    failed = [r for r in runs if not r["passed"]]
    if failed:
        lines += ["", "## Failed runs", ""]
        lines += [f"- `{r['name']}`: {r['failure'] or 'unknown failure'}" for r in failed]
    return "\n".join(lines) + "\n"


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    suite = Path(sys.argv[1])
    runs = load_runs(suite)
    if not runs:
        sys.exit(f"no runs with results in {suite}")
    text = render(runs)
    (suite / "suite.md").write_text(text)
    print(text, end="")


if __name__ == "__main__":
    main()
