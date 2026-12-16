"""Kusto table contract and row serialization helpers for performance results."""

import json
import re
from datetime import UTC, datetime
from pathlib import Path


SCHEMA_VERSION = 1  # workflow-labels.json format; bundles stay replayable across row changes
ROW_SCHEMA_VERSION = 2  # Runs.SchemaVersion: 2 = per-query ChangesPerSec, no summed TotalRecordsPerSec
TABLES: dict[str, tuple[tuple[str, str], ...]] = {
    "Runs": (
        ("RunKey", "string"),
        ("RunId", "string"),
        ("RunAttempt", "int"),
        ("Workflow", "string"),
        ("Trigger", "string"),
        ("Branch", "string"),
        ("TestInfraSha", "string"),
        ("RunUrl", "string"),
        ("Scenario", "string"),
        ("Variant", "string"),
        ("Target", "string"),
        ("Transport", "string"),
        ("Status", "string"),
        ("ExitCode", "int"),
        ("Determinism", "string"),
        ("StartedAt", "datetime"),
        ("FinishedAt", "datetime"),
        ("VmSize", "string"),
        ("PerfProfile", "string"),
        ("Region", "string"),
        ("OsDiskType", "string"),
        ("OsDiskSizeGb", "int"),
        ("CpuModel", "string"),
        ("CpuCount", "int"),
        ("MemTotalKb", "long"),
        ("ServerVersion", "string"),
        ("ServerSha", "string"),
        ("ServerRef", "string"),
        ("CoreSha", "string"),
        ("PluginManifest", "dynamic"),
        ("Config", "dynamic"),
        ("TelemetryProfile", "string"),
        ("Tracing", "bool"),
        ("TraceSampleRatio", "real"),
        ("SpansReceived", "long"),
        ("SpansDropped", "long"),
        ("WindowStart", "datetime"),
        ("WindowEnd", "datetime"),
        ("WindowSeconds", "real"),
        ("WindowApproximate", "bool"),
        ("TotalRecords", "long"),
        ("TotalRecordsPerSec", "real"),
        ("SchemaVersion", "int"),
        ("PublishedAt", "datetime"),
    ),
    "ReactionResults": (
        ("RunKey", "string"),
        ("ReactionId", "string"),
        ("Phase", "string"),
        ("Status", "string"),
        ("Records", "long"),
        ("DurationS", "real"),
        ("RecordsPerSec", "real"),
        ("StartTime", "datetime"),
        ("EndTime", "datetime"),
        ("Determinism", "string"),
        ("Sha256", "string"),
        ("ErrorMessage", "string"),
        ("SourceChanges", "long"),
        ("SourceStartTime", "datetime"),
        ("ChangesPerSec", "real"),
    ),
    "RunMetrics": (
        ("RunKey", "string"),
        ("Section", "string"),
        ("Metric", "string"),
        ("Labels", "dynamic"),
        ("Names", "dynamic"),
        ("Stat", "string"),
        ("Value", "real"),
        ("Capped", "bool"),
    ),
    "MetricSamples": (
        ("RunKey", "string"),
        ("Timestamp", "datetime"),
        ("ProcessStart", "datetime"),
        ("Metric", "string"),
        ("Type", "string"),
        ("Labels", "dynamic"),
        ("Value", "real"),
    ),
    "HistogramSamples": (
        ("RunKey", "string"),
        ("Timestamp", "datetime"),
        ("ProcessStart", "datetime"),
        ("Metric", "string"),
        ("Labels", "dynamic"),
        ("Count", "real"),
        ("Sum", "real"),
        ("Buckets", "dynamic"),
    ),
    "Scrapes": (
        ("RunKey", "string"),
        ("Timestamp", "datetime"),
        ("Ok", "bool"),
        ("Status", "int"),
        ("Error", "string"),
        ("DurationMs", "real"),
    ),
    "RunEvents": (
        ("RunKey", "string"),
        ("Timestamp", "datetime"),
        ("Event", "string"),
        ("Details", "dynamic"),
    ),
    "Spans": (
        ("RunKey", "string"),
        ("TraceId", "string"),
        ("SpanId", "string"),
        ("ParentSpanId", "string"),
        ("Name", "string"),
        ("Kind", "string"),
        ("StartTime", "datetime"),
        ("EndTime", "datetime"),
        ("DurationMs", "real"),
        ("StatusCode", "string"),
        ("StatusMessage", "string"),
        ("ComponentId", "string"),
        ("ComponentKind", "string"),
        ("ComponentName", "string"),
        ("ScopeName", "string"),
        ("Attributes", "dynamic"),
        ("Resource", "dynamic"),
    ),
}
RAW_TABLES = ("MetricSamples", "HistogramSamples", "Scrapes", "RunEvents", "Spans")
RUN_KEY_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def run_key(run_id: str, run_attempt: int, vm_size: str, variant: str) -> str:
    key = f"{run_id}.{run_attempt}.{vm_size}.{variant}"
    if not RUN_KEY_RE.fullmatch(key):
        raise ValueError(f"Invalid RunKey: {key!r}")
    return key


def _format_utc(dt: datetime) -> str:
    return dt.isoformat(timespec="microseconds").replace("+00:00", "Z")


def iso_seconds(t: float | None) -> str | None:
    if t is None:
        return None
    return _format_utc(datetime.fromtimestamp(t, UTC))


def iso_nanos(ns: int | None) -> str | None:
    if ns is None:
        return None
    seconds, nanos = divmod(ns, 1_000_000_000)
    return _format_utc(datetime.fromtimestamp(seconds, UTC).replace(microsecond=nanos // 1_000))


def jsonl_path(folder: Path, name: str) -> Path:
    plain = folder / name
    return plain if plain.exists() else folder / (name + ".gz")


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as out:
        for row in rows:
            out.write(json.dumps(row, allow_nan=False) + "\n")
