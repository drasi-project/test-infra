"""Convert one private VM artifact into Kusto rows. No network or SDK required."""

import argparse
import json
import math
import re
import stat
import sys
from collections.abc import Iterator
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path

import samples
from tables import RUN_KEY_RE, ROW_SCHEMA_VERSION, SCHEMA_VERSION, TABLES, iso_nanos, iso_seconds, jsonl_path, run_key

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[3] / ".github/scripts"))
sys.path.insert(0, str(HERE.parents[1] / "server_metrics"))
import emit_summary
import summarize


VARIANT_FACETS = {
    "drasi_lib": ("drasi_lib", "in_process"),
    "http_standard": ("drasi_server", "http"), "http_adaptive": ("drasi_server", "http"),
    "grpc_standard": ("drasi_server", "grpc"), "grpc_adaptive": ("drasi_server", "grpc"),
}
_SUPPORTED = emit_summary.VARIANT_FACETS | VARIANT_FACETS
LABEL_COLUMNS = {
    "RunId": "run_id", "RunAttempt": "run_attempt", "Workflow": "workflow", "Trigger": "event_name",
    "Branch": "ref_name", "TestInfraSha": "sha", "RunUrl": "run_url", "Scenario": "scenario",
    "VmSize": "vm_size", "PerfProfile": "perf_profile", "Region": "region", "OsDiskType": "os_disk_type",
    "OsDiskSizeGb": "os_disk_size_gb",
}


class MissingLabels(ValueError):
    """Labels are absent in the artifact directory. Unreadable modern bundles are errors."""


def _object(value):
    return value if isinstance(value, dict) else {}


def _list(value):
    return value if isinstance(value, list) else []


def _text(value):
    return value if isinstance(value, str) and value else None


def _number(value):
    try:
        return value if summarize.is_number(value) else None
    except OverflowError:
        return None


def _int(value, bits=64):
    return value if type(value) is int and -(2**(bits - 1)) <= value < 2**(bits - 1) else None


def _clean(value):
    """Dynamic columns can contain arbitrary upstream JSON, including nonstandard NaN."""
    if isinstance(value, dict):
        return {k: _clean(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_clean(v) for v in value]
    return None if isinstance(value, float) and not math.isfinite(value) else value


def _iso(dt):
    return dt.isoformat(timespec="microseconds").replace("+00:00", "Z") if dt else None


def _time(value, formatter):
    if value is not None:
        try:
            return formatter(value)
        except (ValueError, OverflowError, OSError):
            pass
    return None


def _labels(root):
    path = root / "workflow-labels.json"
    try:
        if not stat.S_ISDIR(root.lstat().st_mode):
            raise ValueError("Expected an artifact directory, not a link or file")
    except OSError:
        raise ValueError("Unreadable artifact directory") from None
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        raise MissingLabels("Missing workflow-labels.json") from None
    except OSError:
        raise ValueError("Unreadable workflow-labels.json") from None
    if not stat.S_ISREG(mode):
        raise ValueError("Expected workflow-labels.json to be a regular file")
    try:
        labels = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        raise ValueError("Unreadable workflow-labels.json") from None

    if not isinstance(labels, dict) or _int(labels.get("schema_version")) != SCHEMA_VERSION:
        raise ValueError("Unsupported workflow label schema_version")
    run_id, attempt, vm = labels.get("run_id"), labels.get("run_attempt"), labels.get("vm_size")
    if not isinstance(run_id, str) or not re.fullmatch(r"[1-9][0-9]*", run_id):
        raise ValueError("Invalid run_id")
    if _int(attempt, 32) is None or attempt < 1:
        raise ValueError("Invalid run_attempt")
    if not isinstance(vm, str) or not RUN_KEY_RE.fullmatch(vm):
        raise ValueError("Invalid vm_size")
    variants = labels.get("variants")
    if (not isinstance(variants, list) or not variants
            or any(not isinstance(v, str) or v not in _SUPPORTED for v in variants)
            or len(set(variants)) != len(variants)):
        raise ValueError("Invalid or duplicate workflow variants")
    if "queries" in labels and (not isinstance(labels["queries"], list)
                                or any(not isinstance(q, str) or not q for q in labels["queries"])):
        raise ValueError("Invalid workflow queries")
    if not isinstance(labels.get("inputs", {}), dict):
        raise ValueError("Invalid workflow inputs")
    return labels


def _check_tree(root):
    # The bundle is immutable while converting. Check links before handing paths
    # to recursive readers (including final-state and performance-metric files).
    for folder, dirs, files in root.walk():
        if any((folder / name).is_symlink() for name in dirs + files):
            raise ValueError("Artifact links are not supported")
        if any(not (folder / name).is_file() for name in files):
            raise ValueError("Artifact contains a non-regular file")


def _read(path):
    try:
        value = summarize.read_json(path)
    except (ValueError, RecursionError):
        value = None
    if value is None and path.exists():
        print(f"::warning::Ignoring unreadable {path.name}", file=sys.stderr)
    return value


def _metric_rows(key, summary):
    def row(section, metric, stat, value, labels=None, names=None, capped=None):
        if _number(value) is not None:
            yield "RunMetrics", {
                "RunKey": key, "Section": section, "Metric": metric, "Stat": stat, "Value": value,
                "Labels": _clean(_object(labels)), "Names": _clean(_object(names)), "Capped": capped,
            }

    for section in ("process", "coverage", "crash"):
        block = _object(summary.get(section))
        for stat, value in block.items():
            yield from row(section, section, stat, value)
        if section == "coverage":
            for name in ("gaps", "lifetimes"):
                if isinstance(block.get(name), list):
                    yield from row(section, section, name, len(block[name]))
            gaps = (_number(_object(g).get("seconds")) for g in _list(block.get("gaps")))
            yield from row(section, section, "max_gap_s", max((g for g in gaps if g is not None), default=None))

    for section, stats in (("histogram", ("count", "sum", "mean", "p50", "p90", "p99")),
                           ("counter", ("increase",)), ("gauge", ("peak", "avg"))):
        for metric, series in _object(summary.get(section + "s")).items():
            for item in _list(series):
                if not isinstance(item, dict):
                    continue
                for stat in stats:
                    capped = stat in _list(item.get("quantiles_capped")) if section == "histogram" else None
                    yield from row(section, metric, stat, item.get(stat), item.get("labels"), item.get("names"), capped)


def _event_rows(sm, key):
    for record in emit_summary.artifact_records(sm, "events.jsonl"):
        event = record.get("event")
        if isinstance(event, str) and event:
            yield {"RunKey": key, "Timestamp": _time(_number(record.get("t")), iso_seconds), "Event": event,
                   "Details": _clean({k: v for k, v in record.items() if k not in ("t", "ts", "event")})}


def _trace_ratio(value):
    if isinstance(value, (str, float, int)) and not isinstance(value, bool):
        try:
            ratio = float(value)
            if 0 < ratio <= 1:
                return ratio
        except (ValueError, OverflowError):
            pass
    return None


def _telemetry_rows(folder, run, meta):
    """Emit raw rows and update Runs accounting."""
    key = run["RunKey"]
    sm = folder / "server_metrics"
    summary = _object(_read(sm / "summary.json"))
    window = _object(summary.get("window"))
    config = _object(meta.get("config"))
    tracing = config.get("tracing")
    run.update(WindowStart=_iso(emit_summary.parse_utc(window.get("start_iso"))),
               WindowEnd=_iso(emit_summary.parse_utc(window.get("end_iso"))),
               WindowSeconds=_number(window.get("seconds")),
               WindowApproximate=window.get("approximate") if isinstance(window.get("approximate"), bool) else None,
               TelemetryProfile=_text(meta.get("telemetry_profile")),
               Tracing=tracing if isinstance(tracing, bool) else None)
    yield from _metric_rows(key, summary)
    crashed = False
    for row in _event_rows(sm, key):
        if row["Event"] == "crash_sigkill":
            crashed = True
        yield "RunEvents", row
    sample_path = jsonl_path(sm, "samples.jsonl")
    if sample_path.is_file():
        yield from samples.iter_sample_rows(sample_path, key)
    if tracing is True:
        import spans

        run["TraceSampleRatio"] = _trace_ratio(config.get("trace_sample_ratio"))
        capture = jsonl_path(folder / "server_traces", "requests.jsonl")
        if capture.is_file():
            names = samples.component_names(sample_path) if sample_path.is_file() else {}
            received = 0
            for row in spans.iter_span_rows(capture, key, names):
                received += 1
                yield "Spans", row
            run["SpansReceived"] = received
        run["SpansDropped"] = spans.dropped_spans(folder / "logs/drasi-server.log", crashed)


def _source_columns(source, end_ns):
    """Per-query input rate: source changes ÷ (first source change → this query's last result)."""
    if not source or type(end_ns) is not int or end_ns <= source["start_time_ns"] or source["changes"] <= 0:
        return None, None, None
    start, changes = source["start_time_ns"], source["changes"]
    return changes, iso_nanos(start), round(changes / ((end_ns - start) / 1e9), 1)


def _reaction_rows(key, perf, reactions, source):
    for r in reactions:
        rid = r["reaction_id"]
        metrics = perf.get(rid, {})
        for phase in ("total", "bootstrap", "steady_state"):
            part = metrics if phase == "total" else metrics.get(phase)
            if not isinstance(part, dict):
                continue
            row = {
                "RunKey": key, "ReactionId": rid, "Phase": phase,
                "StartTime": _time(_int(part.get("start_time_ns")), iso_nanos),
                "EndTime": _time(_int(part.get("end_time_ns")), iso_nanos),
                "SourceChanges": None, "SourceStartTime": None, "ChangesPerSec": None,
            }
            if phase == "total":
                row.update(Status=_text(r["status"]), Records=_int(r.get("records")),
                           DurationS=_number(r.get("duration_s")),
                           RecordsPerSec=_number(r.get("records_per_sec")), Determinism=r["determinism"],
                           Sha256=_text(r.get("sha256")), ErrorMessage=_text(r.get("error_message")))
                row["SourceChanges"], row["SourceStartTime"], row["ChangesPerSec"] = _source_columns(
                    source, _int(part.get("end_time_ns")))
            else:
                duration, rate = _int(part.get("duration_ns")), _number(part.get("records_per_second"))
                row.update(Records=_int(part.get("record_count")), Status=None, Determinism=None,
                           Sha256=None, ErrorMessage=None,
                           DurationS=round(duration / 1e9, 2) if duration is not None else None,
                           RecordsPerSec=round(rate, 1) if rate is not None else None)
            yield "ReactionResults", row


def _variant_rows(folder, labels, hardware, suite_version, manifest, published_at):
    variant = folder.name
    target, transport = _SUPPORTED[variant]
    present = folder.is_dir()
    if not present and folder.exists():
        raise ValueError("Expected a variant directory")
    server = present and target == "drasi_server"
    suite = emit_summary.suite_result(folder, variant) if present else {}
    code = _int(suite.get("exit_code"), 32)
    started = emit_summary.parse_utc(suite.get("started_at"))
    finished = emit_summary.parse_utc(suite.get("completed_at"))
    key = run_key(labels["run_id"], labels["run_attempt"], labels["vm_size"], variant)
    inputs = labels.get("inputs", {})
    meta = _object(_read(folder / "server_metrics/meta.json")) if server else {}
    config = {**inputs, **_object(meta.get("config"))}
    expected = None
    if labels.get("scenario", "building_comfort") == "building_comfort":
        effective = emit_summary.effective_config(folder) if present else {}
        expected = effective.get("expected_reaction_ids", [])
        if server:
            # Older telemetry can name the selection *before* rooms-only bootstrap.
            config.update(queries=effective.get("queries"), expected_reaction_ids=expected or None)
        else:
            config = effective
    elif "queries" in labels:
        config["queries"] = labels["queries"]
    run = dict.fromkeys(name for name, _ in TABLES["Runs"])
    for name, field in LABEL_COLUMNS.items():
        value = labels.get(field)
        run[name] = _int(value, 32) if name in ("RunAttempt", "OsDiskSizeGb") else _text(value)
    run.update(RunKey=key, Variant=variant, Target=target, Transport=transport,
               Status=emit_summary.run_status(succeeded=code == 0) if present else "not_run",
               ExitCode=code, StartedAt=_iso(started), FinishedAt=_iso(finished),
               CpuModel=_text(hardware.get("cpu_model")), CpuCount=_int(hardware.get("cpu_count"), 32),
               MemTotalKb=_int(hardware.get("mem_total_kb")), Config=_clean(config),
               SchemaVersion=ROW_SCHEMA_VERSION, PublishedAt=published_at)
    if server:
        info = _object(meta.get("drasi_server"))
        version = _text(info.get("version")) or _text(suite_version) or emit_summary.find_server_version(folder)
        run.update(ServerVersion=version,
                   ServerSha=_text(info.get("sha")), CoreSha=_text(_object(meta.get("drasi_core")).get("sha")),
                   ServerRef=_text(inputs.get("drasi_server_ref")) or _text(inputs.get("drasi_server_version")),
                   PluginManifest=manifest)
        yield from _telemetry_rows(folder, run, meta)
    verdicts, reactions = None, []
    if present:
        try:
            perf, verdicts, reactions, totals = emit_summary.reaction_data(
                folder, variant, suite, expected=expected)
        except (AttributeError, TypeError, ValueError, OverflowError, RecursionError):
            raise ValueError("Invalid reaction or performance data") from None
        # The summed TotalRecordsPerSec mixed different queries' outputs; it stays null from
        # ROW_SCHEMA_VERSION 2. ReactionResults carries each query's own ChangesPerSec instead.
        run.update(TotalRecords=_int(totals.get("records")))
        run_ids = {p["test_run_reaction_id"].rpartition(".")[0] for p in perf.values()
                   if isinstance(p, dict) and isinstance(p.get("test_run_reaction_id"), str)}
        source = emit_summary.find_source_summary(folder, run_ids, variant=variant, suite=suite)
        yield from _reaction_rows(key, perf, reactions, source)
    run["Determinism"] = emit_summary.overall_determinism(verdicts, reactions)
    yield "Runs", run


def iter_artifact_rows(artifact_dir: Path, published_at: str) -> Iterator[tuple[str, dict]]:
    """Stream (table, row) pairs per variant, ending with Runs and its observed counts.

    Only absent labels raise MissingLabels (a skippable legacy bundle). Failure
    to inspect, read, decode or validate existing labels is a conversion error.
    """
    root = Path(artifact_dir)
    labels = _labels(root)
    _check_tree(root)
    hardware = _object(_object(_read(root / "environment-metadata.json")).get("hardware"))
    suite_version = _object(_object(_read(root / "suite-results.json")).get("drasi_server")).get("version")
    manifest = _clean(_read(root / "plugin-manifest.json"))
    for variant in labels["variants"]:
        yield from _variant_rows(root / variant, labels, hardware,
                                 None if suite_version == "not used" else suite_version, manifest, published_at)


def convert_artifact(artifact_dir: Path, published_at: str) -> dict[str, list[dict]]:
    """Collect every table, including empty ones; intended for small fixtures."""
    rows = {name: [] for name in TABLES}
    for name, row in iter_artifact_rows(artifact_dir, published_at):
        rows[name].append(row)
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact_dir", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        args.out.mkdir(parents=True, exist_ok=True)
        with ExitStack() as stack:
            files = {t: stack.enter_context((args.out / f"{t}.jsonl").open("w", encoding="utf-8")) for t in TABLES}
            for table, row in iter_artifact_rows(args.artifact_dir, _iso(datetime.now(UTC))):
                files[table].write(json.dumps(row, allow_nan=False) + "\n")
    except (OSError, ValueError) as exc:
        print(f"::warning::Conversion failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
