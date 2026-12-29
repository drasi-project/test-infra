#!/usr/bin/env python3
"""Check a building_comfort run's results against answers computed without Drasi.

Replays the run's own source-change log, works out every row the two queries
should return and in which order, and compares that with the logged results.
Needs a run with row logging on (`MODE=verify` in run_variant.sh).

    python3 verify_results.py ARTIFACTS_DIR [--expected expected.json --key server]

With --expected, also says whether the run's row hashes match the saved ones.
Exits 1 if any result is wrong or the evidence is incomplete.
"""

import argparse
import json
import math
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOMS = "building-comfort"
FLOORS = "building-comfort-floor-agg"

# Drasi updates averages incrementally, so they can differ from a fresh
# calculation in the last digits.
TOLERANCE = 1e-7


@dataclass
class Report:
    errors: list = field(default_factory=list)
    warnings: list = field(default_factory=list)
    summary: list = field(default_factory=list)
    hashes: dict = field(default_factory=dict)


def read_jsonl(folder):
    for path in sorted(folder.glob("*.jsonl")):
        with path.open() as lines:
            for line in lines:
                yield json.loads(line)


def lower_keys(row):
    """drasi_lib names a column `temperature` where the server uses `Temperature`."""
    return None if row is None else {key.lower(): value for key, value in row.items()}


def expected_results(changes):
    """The (before, after) rows of every result change, per query."""
    rooms, members, floor_of, floor_rows = {}, {}, {}, {}
    results = {ROOMS: [], FLOORS: []}

    def refresh(floor):
        inside = [rooms[room] for room in members[floor]]
        row = {
            "floorid": floor,
            "avgtemperature": math.fsum(room["temperature"] for room in inside) / len(inside),
            "maxco2": max(room["co2"] for room in inside),
            "minhumidity": min(room["humidity"] for room in inside),
            "roomcount": len(inside),
        }
        if row != floor_rows.get(floor):
            results[FLOORS].append((floor_rows.get(floor), row))
            floor_rows[floor] = row

    for change in changes:
        # The workload only inserts and updates. Refuse anything else rather
        # than compute a wrong answer for it.
        if change["op"] not in ("i", "u"):
            raise ValueError(f"unsupported source operation {change['op']!r}")
        element = change["payload"]["after"]
        if "Room" in element["labels"]:
            key = str(element["id"])
            row = {"roomid": key, **{name: element["properties"][name] for name in ("temperature", "humidity", "co2")}}
            if row == rooms.get(key):
                continue
            results[ROOMS].append((rooms.get(key), row))
            rooms[key] = row
            if key in floor_of:
                refresh(floor_of[key])
        elif "FLOOR_ROOM" in element["labels"]:
            floor, room = str(element["start_id"]), str(element["end_id"])
            members.setdefault(floor, []).append(room)
            floor_of[room] = floor
            refresh(floor)
    return results


def logged_results(folder):
    """The (before, after) rows of every logged change, for any transport."""
    for record in read_jsonl(folder):
        body = record["payload"]["request_body"]
        if body.get("results") == []:
            continue
        change = next((body[key] for key in ("request_body", "change", "result") if key in body), body)
        yield lower_keys(change.get("before")), lower_keys(change.get("after") or change.get("data"))


def same_row(left, right):
    if left is None or right is None:
        return left is right
    if left.keys() != right.keys():
        return False
    return all(
        value == right[key] if isinstance(value, str) or isinstance(right[key], str)
        else math.isclose(value, right[key], rel_tol=0, abs_tol=TOLERANCE)
        for key, value in left.items()
    )


def verify_query(report, query, expected, actual, state):
    observer = state.get("reaction_observer") or {}
    if observer.get("status") != "Stopped":
        report.errors.append(f"{query}: reaction is {observer.get('status')}, so its results are not complete")
        return
    if not actual:
        report.errors.append(f"{query}: no logged results")
        return
    hashed = next((logger.get("summary") or {} for logger in observer.get("logger_results") or []
                   if logger.get("logger_name") == "DeterminismHash"), {})
    if hashed.get("record_count") != len(actual):
        report.errors.append(
            f"{query}: the hash covers {hashed.get('record_count')} results but {len(actual)} were logged")
        return

    for index, (_, after) in enumerate(actual):
        if index >= len(expected):
            report.errors.append(f"{query}: result {index + 1} is extra, only {len(expected)} are expected: {after}")
            return
        if not same_row(expected[index][1], after):
            report.errors.append(
                f"{query}: result {index + 1} is wrong\n    expected {expected[index][1]}\n    returned {after}")
            return

    # zip stops at the last result a run returned: drasi_lib ends on a record
    # count that is below the full number of changes.
    wrong_before = sum(not same_row(want[0], got[0]) for want, got in zip(expected, actual))
    if wrong_before:
        report.warnings.append(
            f"{query}: {wrong_before} of {len(actual)} results have the right row but the wrong previous row "
            "(for example an update reported as an add)")
    report.summary.append(f"{query}: {len(actual)} results correct and in order ({len(expected)} expected in full)")
    report.hashes[query] = hashed["sha256"]


def verify(artifacts):
    report = Report()
    runs = sorted((Path(artifacts) / "test_data_cache/test_runs").glob("*"))
    if len(runs) != 1:
        report.errors.append(f"expected one test run in the artifacts, found {len(runs)}")
        return report
    changes = [change for folder in runs[0].glob("sources/*/source_change_log") for change in read_jsonl(folder)]
    if not changes:
        report.errors.append("no source-change log, so there is nothing to check the results against")
        return report

    expected = expected_results(changes)
    report.summary.append(f"{len(changes)} source changes replayed")
    for query in (ROOMS, FLOORS):
        state_file = Path(artifacts) / f"final_reaction_state__{query}.json"
        state = json.loads(state_file.read_text()) if state_file.exists() else {}
        actual = list(logged_results(runs[0] / f"reactions/{query}/output_log/jsonl_file"))
        verify_query(report, query, expected[query], actual, state)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("artifacts")
    parser.add_argument("--expected", type=Path, help="file of saved row hashes")
    parser.add_argument("--key", help="which hashes to compare in that file")
    args = parser.parse_args()

    report = verify(args.artifacts)
    for line in report.summary:
        print(line)
    for line in report.warnings:
        print(f"WARNING {line}")
    for line in report.errors:
        print(f"ERROR {line}")
    if report.errors:
        return 1

    if args.expected:
        saved = json.loads(args.expected.read_text()).get(args.key)
        if saved == report.hashes:
            print(f"Row hashes match the saved '{args.key}' hashes.")
            return 0
        print(f"Row hashes differ from the saved '{args.key}' hashes. These results are verified, so save:")
    print(json.dumps(report.hashes, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
