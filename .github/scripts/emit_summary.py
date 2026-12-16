#!/usr/bin/env python3
"""Emit a run summary for drasi-project/test-results.

Reads the artifacts that run_test_ci.sh has already written to $ARTIFACTS_DIR
and produces a single summary record describing this job. The record is
published to drasi-project/test-results, which keeps a small, permanent
history of every scheduled run (GitHub artifacts expire after 90 days).

The schema and the validator that enforces it live in that repo:
    https://github.com/drasi-project/test-results

Usage:
    python3 .github/scripts/emit_summary.py \
        --artifacts "$ARTIFACTS_DIR" \
        --scenario building_comfort \
        --variant drasi_server_http \
        --job-status success \
        --output summary.json

Run metadata is taken from the standard GitHub Actions environment variables.
"""

import argparse
import json
import math
import os
import re
import sys
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "e2e-test-framework/examples/server_metrics"))
from summarize import iter_jsonl, read_json

# Target and transport are derived from the variant, which is the CI directory
# name and the only place these are spelled out. Keep in step with the example
# folders under e2e-test-framework/examples/<scenario>/ci/.
VARIANT_FACETS = {
    "drasi_server_http": ("drasi_server", "http"),
    "drasi_server_grpc": ("drasi_server", "grpc"),
    "drasi_server_http_grpc_join": ("drasi_server", "http_grpc"),
    "drasi_lib": ("drasi_lib", "in_process"),
}

# drasi-server prints a startup banner containing its version. Recorded because
# the requested tag is normally the moving pointer "latest", which never
# changes and so cannot identify which build a number came from.
VERSION_RE = re.compile(r"^\s*Version:\s*(\S+)\s*$")


def artifact_records(folder, name):
    path = folder / name
    if not path.exists():
        path = folder / (name + ".gz")
    try:
        yield from iter_jsonl(path)
    except (ValueError, RecursionError, zlib.error):
        print(f"::warning::Ignoring damaged remainder of {path.name}", file=sys.stderr)


def suite_result(artifacts, variant):
    result = {}
    if artifacts.name == variant:  # Standalone jobs do not have a parent suite.
        for row in artifact_records(artifacts.parent, "suite-results.jsonl"):
            if row.get("variant") == variant:
                result = row
    return result


def parse_utc(value):
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value)
            if dt.tzinfo is not None:
                return dt.astimezone(timezone.utc)
        except (ValueError, OverflowError):
            pass
    return None


def _unix_time(value):
    if type(value) in (int, float):
        try:
            return datetime.fromtimestamp(value, timezone.utc)
        except (ValueError, OverflowError, OSError):
            pass
    return None


def _nanos(dt):
    return (dt - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1) * 1000


def _suite_bounds(suite):
    start, end = parse_utc(suite.get("started_at")), parse_utc(suite.get("completed_at"))
    lower = _nanos(start) if start else None
    upper = _nanos(end) if end else None
    if end and end.microsecond == 0:  # Suite completion is truncated by `date -u +%FT%TZ`.
        upper += 999_999_999
    return lower, upper


def _run_bounds(artifacts, variant, suite):
    lower, upper = _suite_bounds(suite)
    if variant != "drasi_lib":
        sm = artifacts / "server_metrics"
        try:
            meta = read_json(sm / "meta.json")
        except (ValueError, RecursionError):
            meta = None
        meta_start = None
        if isinstance(meta, dict):
            meta_start = parse_utc(meta.get("started_at")) or _unix_time(meta.get("started_at_unix"))
        driver_start = driver_stop = None
        for event in artifact_records(sm, "events.jsonl"):
            if event.get("event") in ("server_started", "load_started") and driver_start is None:
                driver_start = _unix_time(event.get("t"))
            elif event.get("event") in ("server_stopped", "scraper_stopped"):
                driver_stop = _unix_time(event.get("t"))
        for dt in (meta_start, driver_start):
            if dt:
                lower = _nanos(dt) if lower is None else max(lower, _nanos(dt))
        if driver_stop:
            upper = _nanos(driver_stop) if upper is None else min(upper, _nanos(driver_stop))
    return lower, upper


def _in_run(payload, bounds, *, snapshot=False):
    # Root snapshots need no corroboration unless their dates contradict the
    # suite. A shared cache entry needs positive evidence from a bounded run.
    lower, upper = bounds
    if lower is None and not snapshot:
        return False
    times = [n for k in ("start_time_ns", "end_time_ns") if type(n := payload.get(k)) is int]
    if (snapshot or not times) and (dt := parse_utc(payload.get("timestamp"))):
        times.append(_nanos(dt))
    return (snapshot or bool(times)) and all((lower is None or lower <= t) and
                                             (upper is None or t <= upper) for t in times)


def _states(artifacts, *, require_observer=False):
    states = {}
    for path in sorted(artifacts.glob("final_reaction_state__*.json")):
        try:
            state = read_json(path) or {}
        except (ValueError, RecursionError):
            if require_observer:
                continue
            raise
        if require_observer:
            observer = state.get("reaction_observer") if isinstance(state, dict) else None
            if not isinstance(observer, dict) or not observer:
                continue  # An error page is not a snapshot, even if a cached metric exists.
        states[path.name[len("final_reaction_state__"):-len(".json")]] = state
    return states


def _logger_summary(observer, name):
    return next((logger["summary"] for logger in observer.get("logger_results") or []
                 if logger.get("logger_name") == name and isinstance(logger.get("summary"), dict)), {})


def _state_perf(state):
    return _logger_summary(state.get("reaction_observer") or {}, "PerformanceMetrics")


def _run_id(state):
    identity = state.get("id")
    if isinstance(identity, dict) and isinstance(run := identity.get("test_run_id"), dict):
        parts = [run.get(k) for k in ("test_repo_id", "test_id", "test_run_id")]
        if all(isinstance(p, str) and p for p in parts):
            return ".".join(parts)
    perf = _state_perf(state)
    return (perf.get("test_run_reaction_id") or "").rpartition(".")[0] or None


def _same_measurement(current, cached):
    # Logical run ids can repeat. The logger writes the same measurement identity
    # into the observer snapshot and its phase file, including the sample times.
    times = ("start_time_ns", "end_time_ns")
    timestamp = current.get("timestamp")
    same_time = (timestamp and timestamp == cached.get("timestamp")) or all(
        type(current.get(k)) is int and current[k] == cached.get(k) for k in times)
    fields = ("timestamp", *times, "record_count", "duration_ns", "records_per_second")
    return (current.get("test_run_reaction_id") == cached["test_run_reaction_id"] and same_time and
            all(current[k] == cached[k] for k in fields if k in current and k in cached))


def find_perf_metrics(artifacts, *, states=None, variant=None, suite=None):
    """Prefer the run-local observer; a cache entry needs identity or independent bounds."""
    if states is None:
        states = _states(artifacts)
    run_ids = {rid: _run_id(state) for rid, state in states.items()}
    bounds = None
    metrics = {}
    for rid, state in states.items():
        current = _state_perf(state)
        dotted = current.get("test_run_reaction_id")
        if current and (dotted is None or dotted == f"{run_ids[rid]}.{rid}"):
            metrics[rid] = current.copy()

    candidates = {}
    for path in artifacts.rglob("performance_metrics/*.json"):
        payload = read_json(path)
        if not isinstance(payload, dict):
            continue
        dotted = payload.get("test_run_reaction_id")
        if not isinstance(dotted, str):
            continue
        run_id, _, rid = dotted.rpartition(".")
        if rid not in states or (run_ids[rid] and run_id != run_ids[rid]):
            continue
        if rid in metrics:
            if not _same_measurement(metrics[rid], payload):
                continue
            parts = [(phase, payload[phase]) for phase in ("bootstrap", "steady_state")
                     if metrics[rid].get(phase) is None and isinstance(payload.get(phase), dict)]
        else:
            if bounds is None:
                variant = variant or artifacts.name
                if suite is None:
                    suite = suite_result(artifacts, variant)
                bounds = _run_bounds(artifacts, variant, suite)
            if not _in_run(payload, bounds):
                continue
            parts = [("total", payload)]
        for phase, part in parts:
            key = (rid, phase)
            if candidates.setdefault(key, part) != part:
                candidates[key] = None  # Never break a tie by cache order.
    for (rid, phase), candidate in candidates.items():
        if candidate is not None:
            if phase == "total":
                metrics[rid] = candidate
            else:
                metrics[rid][phase] = candidate
    return metrics


def find_source_summary(artifacts, run_ids, *, variant, suite):
    """The test service's own source summary for this run, or None when unknown.

    Used only for Kusto's per-query rate. Like a cached performance file, a summary needs
    positive evidence that it belongs to this run: a matching test run id and timestamps
    inside the run bounds. Exactly one distinct summary must remain; several mean the
    source-to-query mapping would be a guess.
    """
    bounds = None
    accepted = set()
    for pattern in ("test_data_cache/sources/*/test_run_summary.json",
                    "test_data_cache/test_runs/*/sources/*/test_run_summary.json"):
        for path in artifacts.glob(pattern):
            try:
                payload = read_json(path)
            except (ValueError, RecursionError):
                continue
            if not isinstance(payload, dict):
                continue
            start, end = payload.get("actual_start_time_ns"), payload.get("actual_end_time_ns")
            events, skipped = payload.get("num_source_change_events"), payload.get("num_skipped_source_events")
            source_id = payload.get("test_run_source_id")
            if not (all(type(v) is int for v in (start, end, events, skipped)) and isinstance(source_id, str)
                    and 0 < start <= end and 0 <= skipped <= events):
                continue
            if run_ids and source_id.rpartition(".")[0] not in run_ids:
                continue
            if bounds is None:
                bounds = _run_bounds(artifacts, variant, suite)
            if _in_run({"start_time_ns": start, "end_time_ns": end}, bounds):
                accepted.add((source_id, events - skipped, start, end))
    if len(accepted) != 1:
        return None
    (_, changes, start, _), = accepted
    return {"changes": changes, "start_time_ns": start}


def find_determinism(artifacts, *, states=None):
    """Return root verdicts, or None if no attributable verdict was written."""
    # Cached verdicts have no observation time; ids and even hashes repeat across runs.
    payload = read_json(artifacts / "determinism_verdict.json")
    if not isinstance(payload, dict) or not isinstance(payload.get("results"), dict):
        return None
    if states is None:
        states = _states(artifacts)
    return {rid: result for rid, result in payload["results"].items() if rid in states and
            (not payload.get("test_run_id") or _run_id(states[rid]) in (None, payload["test_run_id"]))}


def find_server_version(artifacts):
    log = artifacts / "logs" / "drasi-server.log"
    try:
        with log.open(encoding="utf-8", errors="replace") as lines:
            for line in lines:
                if match := VERSION_RE.match(line):
                    return match.group(1)
    except OSError:
        pass
    return None


def build_reactions(artifacts, perf, verdicts, *, states=None):
    scenario_has_determinism = verdicts is not None
    reactions = []
    intervals = []

    if states is None:
        states = _states(artifacts)
    for reaction_id, state in states.items():
        observer = state.get("reaction_observer") or {}
        summary = observer.get("result_summary") or {}

        entry = {"reaction_id": reaction_id, "status": observer.get("status") or "Error"}

        records = summary.get("reaction_invocation_count")
        if type(records) is int:
            entry["records"] = records

        metrics = perf.get(reaction_id)
        if metrics:
            duration_ns = metrics.get("duration_ns")
            if type(duration_ns) is int and duration_ns >= 0:
                # Never parse result_summary.observer_runtime_s: it is a human
                # string such as "33.0 seconds".
                entry["duration_s"] = round(duration_ns / 1e9, 2)
            rate = metrics.get("records_per_second")
            if isinstance(rate, (int, float)):
                entry["records_per_sec"] = round(float(rate), 1)
            if type(metrics.get("record_count")) is int:
                entry["records"] = metrics["record_count"]
            start_ns, end_ns = metrics.get("start_time_ns"), metrics.get("end_time_ns")
            if type(start_ns) is int and type(end_ns) is int and 0 <= start_ns <= end_ns:
                intervals.append((start_ns, end_ns))

        sha = _logger_summary(observer, "DeterminismHash").get("sha256")
        if sha:
            entry["sha256"] = sha

        if not scenario_has_determinism:
            entry["determinism"] = "not_applicable"
        else:
            verdict = verdicts.get(reaction_id)
            if verdict and verdict.get("actual") not in (None, entry.get("sha256")):
                verdict = None
            entry["determinism"] = "not_applicable" if verdict is None else (
                "pass" if verdict.get("passed") else "fail"
            )

        if observer.get("error_message"):
            entry["error_message"] = observer["error_message"]

        reactions.append(entry)

    totals = {}
    if reactions and all("records" in r for r in reactions):
        totals["records"] = sum(r["records"] for r in reactions)
    if intervals and len(intervals) == len(reactions):
        # Wall clock across all reactions, never a sum of per-reaction
        # durations, so the aggregate rate stays meaningful.
        starts, ends = zip(*intervals)
        wall = (max(ends) - min(starts)) / 1e9
        totals["duration_s"] = round(wall, 2)
        if "records" in totals and wall > 0:
            totals["records_per_sec"] = round(totals["records"] / wall, 1)

    return reactions, totals


def effective_config(artifacts):
    try:
        config = read_json(artifacts / "effective-config.json")
    except (ValueError, RecursionError):
        config = None
    ids = config.get("expected_reaction_ids") if isinstance(config, dict) else None
    if (not isinstance(ids, list) or not ids or not all(isinstance(i, str) and i for i in ids)
            or len(set(ids)) != len(ids)):
        return {}
    return config


def reaction_data(artifacts, variant, suite=None, *, expected=None):
    if suite is None:
        suite = suite_result(artifacts, variant)
    states = _states(artifacts, require_observer=expected is not None)
    bounds = _suite_bounds(suite)
    current = {rid: state for rid, state in states.items() if _in_run(_state_perf(state), bounds, snapshot=True)}
    perf = find_perf_metrics(artifacts, states=current, variant=variant, suite=suite)
    verdicts = find_determinism(artifacts, states=current)
    reactions, totals = build_reactions(artifacts, perf, verdicts, states=current)
    if len(current) != len(states) or (expected is not None and set(current) != set(expected)):
        totals = {}  # Remaining observers give a subtotal, not a run total.
    return perf, verdicts, reactions, totals


def overall_determinism(verdicts: dict | None, reactions: list[dict]) -> str:
    if verdicts is not None:
        if any(r.get("determinism") == "fail" for r in reactions):
            return "fail"
        if any(r.get("determinism") == "pass" for r in reactions):
            return "pass"
    return "not_applicable"


def run_status(*, succeeded, cancelled=False):
    if succeeded:
        return "success"
    return "timeout" if cancelled else "failure"


def shareable_azure(record):
    """Project onto the public history schema; never pass through remote strings or objects."""
    def fields(obj, keys):
        return {k: obj[k] for k in keys.split() if k in obj}

    def metrics(obj):
        return {k: n for k, n in fields(obj, "records duration_s records_per_sec").items()
                if type(n) in (float, int) and 0 <= n < 2**63 and math.isfinite(n)}

    public = fields(record, "schema_version status determinism")
    public["run"] = fields(record["run"], "run_id run_attempt workflow trigger runner started_at finished_at url")
    public["dimensions"] = fields(record["dimensions"], "scenario variant target transport")
    public["versions"] = fields(record["versions"], "test_infra_sha")
    for k in ("drasi_server_version", "drasi_server_tag"):
        v = record["versions"].get(k, "")
        if re.fullmatch(r"v?\d{1,5}\.\d{1,5}\.\d{1,5}(?:-(?:alpha|beta|rc)[.-]?\d{1,5})?", v, re.ASCII) or (
                k == "drasi_server_tag" and v == "latest"):
            public["versions"][k] = v
    public["reactions"] = []
    for r in record["reactions"]:
        if r["reaction_id"] not in ("building-comfort", "building-comfort-floor-agg"):
            raise ValueError("Unexpected building comfort reaction")
        status = r["status"] if r["status"] in ("Running", "Paused", "Stopped", "Error") else "Error"
        row = dict(fields(r, "reaction_id determinism"), status=status, **metrics(r))
        if isinstance(digest := r.get("sha256"), str) and re.fullmatch(r"[a-fA-F0-9]{64}", digest):
            row["sha256"] = digest
        public["reactions"].append(row)
    if totals := metrics(record.get("totals", {})):
        public["totals"] = totals
    return public


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--artifacts", required=True, help="$ARTIFACTS_DIR for this job")
    parser.add_argument("--scenario", required=True)
    parser.add_argument("--variant", required=True)
    parser.add_argument("--job-status", default="success",
                        help="outcome of the test step: success, failure or cancelled")
    parser.add_argument("--output", required=True)
    parser.add_argument("--shareable-azure", action="store_true", help="Write only allowlisted public history fields")
    args = parser.parse_args()

    artifacts = Path(args.artifacts)
    if not artifacts.is_dir():
        print(f"error: artifacts directory not found: {artifacts}", file=sys.stderr)
        return 1

    # Other scenarios do not supply a building-comfort driver manifest.
    expected = (effective_config(artifacts).get("expected_reaction_ids", [])
                if args.scenario == "building_comfort" else None)
    _, verdicts, reactions, totals = reaction_data(artifacts, args.variant, expected=expected)

    run_id = os.environ.get("GITHUB_RUN_ID", "")
    server = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    repo = os.environ.get("GITHUB_REPOSITORY", "drasi-project/test-infra")

    record = {
        "schema_version": 1,
        "run": {
            "run_id": run_id,
            "run_attempt": int(os.environ.get("GITHUB_RUN_ATTEMPT", "1")),
            "workflow": os.environ.get("WORKFLOW_FILE", ""),
            "trigger": os.environ.get("GITHUB_EVENT_NAME", "schedule"),
            "runner": os.environ.get("RUNNER_LABEL", "ubuntu-latest"),
            "started_at": os.environ.get("RUN_STARTED_AT", ""),
            # This step runs immediately after the test step, so "now" is the
            # end of the test for practical purposes.
            "finished_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "url": f"{server}/{repo}/actions/runs/{run_id}",
        },
        "versions": {"test_infra_sha": os.environ.get("GITHUB_SHA", "")},
        "dimensions": {"scenario": args.scenario, "variant": args.variant},
        "status": run_status(succeeded=args.job_status == "success", cancelled=args.job_status == "cancelled"),
        "determinism": overall_determinism(verdicts, reactions),
        "reactions": reactions,
    }

    target, transport = VARIANT_FACETS.get(args.variant, (None, None))
    if target:
        record["dimensions"]["target"] = target
        record["dimensions"]["transport"] = transport

    version = find_server_version(artifacts)
    if version:
        record["versions"]["drasi_server_version"] = version
        record["versions"]["drasi_server_tag"] = os.environ.get("DRASI_SERVER_VERSION") or "latest"

    if totals:
        record["totals"] = totals

    if args.shareable_azure:
        record = shareable_azure(record)
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(record, indent=2) + "\n")
    if not args.shareable_azure:
        print(f"wrote {out}")
        print(json.dumps(record, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
