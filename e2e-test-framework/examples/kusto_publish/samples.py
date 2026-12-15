"""Convert server_metrics scrape records to Kusto rows without buffering a run.

JSONL records are limited to 64 MiB of uncompressed bytes, excluding the newline.
Oversized records are discarded through the next newline or EOF.
"""

import gzip
import json
import math
import sys
import zlib
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from tables import iso_seconds

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "server_metrics"))
import exposition
import summarize

_MAX_RECORD_BYTES = 64 * 1024 * 1024


@contextmanager
def _diagnostics(path):
    counts = Counter()
    try:
        yield counts
    finally:
        if counts:
            details = "; ".join(f"{key}={count}" for key, count in counts.items())
            print(f"::warning::{path}: {details}", file=sys.stderr)


def _lines(path, counts):
    # Unlike a text reader, read1 exposes decompressed bytes before checking the
    # gzip trailer. Even an unterminated final line may contain a complete record.
    pending = bytearray()
    opener = gzip.open if path.suffix == ".gz" else open
    try:
        with opener(path, "rb") as stream:
            while chunk := stream.read1(64 * 1024):
                for i, piece in enumerate(chunk.split(b"\n")):
                    if i:  # A newline preceded this piece.
                        if pending is not None:
                            yield pending
                        pending = bytearray()
                    if pending is None:
                        continue
                    if len(pending) + len(piece) > _MAX_RECORD_BYTES:
                        counts["oversized records"] += 1
                        pending = None
                    else:
                        pending.extend(piece)
    except (OSError, EOFError, zlib.error) as exc:
        counts[f"read error ({exc})"] += 1
    if pending:
        yield pending


def _finite(value):
    try:
        return summarize.is_number(value)
    except OverflowError:  # JSON integers need not fit in a double.
        return False


def _iso(value):
    if _finite(value):
        try:
            return iso_seconds(value)
        except (ValueError, OSError, OverflowError):
            pass
    return None


def _scrapes(path, counts, *, info_only=False):
    # summarize.iter_jsonl skips bad JSON and cut streams without diagnostics.
    for line in _lines(path, counts):
        try:
            record = json.loads(line)
        except (ValueError, RecursionError):
            counts["malformed records"] += 1
            continue
        if not isinstance(record, dict):
            counts["malformed records"] += 1
            continue
        timestamp = _iso(record.get("t"))
        if timestamp is None:
            counts["invalid timestamps"] += 1
            continue
        parsed = None
        if not isinstance(record.get("ok"), bool):
            counts["invalid ok"] += 1
            record["ok"] = None
        elif record["ok"]:
            body = record.get("body")
            if isinstance(body, str):
                if info_only:
                    body = "\n".join(s for s in body.splitlines() if s.lstrip().startswith(
                        (summarize.PROCESS_START[0], "drasi_component_info")))
                parsed = exposition.parse(body)
                if parsed.malformed:
                    counts["malformed exposition lines"] += parsed.malformed
            else:
                counts["invalid bodies"] += 1
        yield timestamp, record, parsed


def _process_start(parsed):
    return next((v for name, labels, v in reversed(parsed.samples)
                 if (name, labels) == summarize.PROCESS_START and math.isfinite(v)), None)


def _field(record, key, valid, counts):
    value = record.get(key)
    if value is not None and not valid(value):
        counts[f"invalid {key}"] += 1
        return None
    return value


def _bucket_bound(labels):
    try:
        bound = dict(labels)["le"]
        upper = float(bound)
    except (KeyError, ValueError):
        return None
    if math.isfinite(upper) or bound.strip().lower() in ("+inf", "inf", "+infinity", "infinity"):
        return upper
    return None


def _valid_histogram_counts(buckets, count):
    if count is not None and count < 0:
        return False
    previous_le, previous_count = None, 0.0
    for le, cumulative in buckets:
        if cumulative < previous_count or (le == previous_le and cumulative != previous_count):
            return False
        if count is not None and (cumulative > count or (le == math.inf and cumulative != count)):
            return False
        previous_le, previous_count = le, cumulative
    return True


def _metrics(parsed, base, counts):
    histograms = {}
    for name, labels, value in parsed.samples:
        if not math.isfinite(value):
            counts["non-finite sample values"] += 1
            continue
        family, part = exposition.family_of(name, parsed.types)
        if part is None:
            yield "MetricSamples", {
                **base, "Metric": name, "Type": parsed.types.get(name, "untyped"),
                "Labels": dict(labels), "Value": value,
            }
            continue
        if part == "bucket":
            upper = _bucket_bound(labels)
            if upper is None:
                counts["invalid bucket bounds"] += 1
                continue
        group = tuple((k, v) for k, v in labels if k != "le")
        key = family, group
        if key not in histograms:
            histograms[key] = {
                **base, "Metric": family, "Labels": dict(group), "Count": None, "Sum": None, "Buckets": [],
            }
        row = histograms[key]
        if part == "bucket":
            row["Buckets"].append((upper, value))
        else:
            row[part.capitalize()] = value

    for row in histograms.values():
        buckets = row["Buckets"]
        buckets.sort()
        if not _valid_histogram_counts(buckets, row["Count"]):
            counts["invalid histograms"] += 1
            continue
        row["Buckets"] = [["+Inf" if le == math.inf else le, v] for le, v in buckets]
        yield "HistogramSamples", row


def iter_sample_rows(samples_path: Path, run_key: str) -> Iterator[tuple[str, dict]]:
    """Yield (table name, row) for one scrape at a time; warn on damaged inputs."""
    with _diagnostics(samples_path) as counts:
        for timestamp, record, parsed in _scrapes(samples_path, counts):
            base = {"RunKey": run_key, "Timestamp": timestamp}
            yield "Scrapes", {
                **base, "Ok": record["ok"],
                "Status": _field(record, "status", lambda v: type(v) is int and -2**31 <= v < 2**31, counts),
                "Error": _field(record, "error", lambda v: isinstance(v, str), counts),
                "DurationMs": _field(record, "duration_ms", _finite, counts),
            }
            if parsed is not None:
                start = _process_start(parsed)
                base["ProcessStart"] = _iso(start)
                if start is not None and base["ProcessStart"] is None:
                    counts["invalid process starts"] += 1
                yield from _metrics(parsed, base, counts)


def sample_rows(samples_path: Path, run_key: str) -> tuple[list[dict], list[dict], list[dict]]:
    """Collect (MetricSamples, HistogramSamples, Scrapes); use iter_sample_rows for large runs."""
    rows = {name: [] for name in ("MetricSamples", "HistogramSamples", "Scrapes")}
    for name, row in iter_sample_rows(samples_path, run_key):
        rows[name].append(row)
    return rows["MetricSamples"], rows["HistogramSamples"], rows["Scrapes"]


def component_names(samples_path: Path) -> dict[str, str]:
    """Resolve the last finite info values per lifetime in chronological scrape order."""
    names = {}
    life = summarize.Lifetime(None, None)
    with _diagnostics(samples_path) as counts:
        for _, record, parsed in _scrapes(samples_path, counts, info_only=True):
            if parsed is None:
                continue
            start = _process_start(parsed)
            if start is not None and start != life.start:
                names.update(summarize.component_names([life])[0])
                life = summarize.Lifetime(start, start)
            for name, labels, value in parsed.samples:
                if name == "drasi_component_info" and math.isfinite(value):
                    life.series[name, labels] = ([record["t"]], [value])
    names.update(summarize.component_names([life])[0])
    return names
