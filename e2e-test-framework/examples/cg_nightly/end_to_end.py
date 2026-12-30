#!/usr/bin/env python3
"""Print a Markdown throughput table for the variants of an Azure suite run.

    python3 end_to_end.py ARTIFACTS_DIR

ARTIFACTS_DIR holds one folder per variant. End to end is source changes /
(first source change -> last reaction result). The query columns are result
changes per second and must not be added up. A variant that failed, or that left
no complete measurements, is shown without numbers.
"""

import json
import sys
from pathlib import Path


def load(paths):
    return [json.loads(path.read_text()) for path in paths]


def measure(folder):
    cache = folder / "test_data_cache"
    sources = load(cache.rglob("sources/*/test_run_summary.json"))
    reactions = load(cache.rglob("performance_metrics/*.json"))
    if len(sources) != 1 or not reactions:
        return None
    changes = sources[0]["num_source_change_events"]
    seconds = (max(r["end_time_ns"] for r in reactions) - sources[0]["actual_start_time_ns"]) / 1e9
    queries = {r["test_run_reaction_id"].rpartition(".")[2]: r["records_per_second"] for r in reactions}
    return {"changes": changes, "seconds": seconds, "queries": queries}


def report(artifacts):
    results = artifacts / "suite-results.jsonl"
    runs = [json.loads(line) for line in results.read_text().splitlines() if line] if results.exists() else []
    lines = [
        "| Variant | Test | End to end | Duration | Per query (results/s) |",
        "| --- | --- | ---: | ---: | --- |",
    ]
    for run in runs:
        passed = run["exit_code"] == 0
        measured = measure(artifacts / run["variant"]) if passed else None
        cells = ["n/a", "n/a", "n/a"]
        if measured:
            queries = ", ".join(f"{name}: {rate:,.0f}" for name, rate in sorted(measured["queries"].items()))
            cells = [f"{measured['changes'] / measured['seconds']:,.0f} changes/s", f"{measured['seconds']:,.0f} s", queries]
        lines.append(f"| {run['variant']} | {'passed' if passed else 'failed'} | " + " | ".join(cells) + " |")
    return "\n".join(lines)


if __name__ == "__main__":
    print(report(Path(sys.argv[1])))
