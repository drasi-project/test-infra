"""Convert receiver captures to Kusto Spans rows and read server loss accounting."""

import base64
import gzip
import io
import json
import math
import re
import sys
import zlib
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

from google.protobuf.message import DecodeError
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.trace.v1.trace_pb2 import Span, Status

from samples import _lines
from tables import iso_nanos

_MAX_BODY_BYTES = 64 * 1024 * 1024
_LOSS_FIELDS = {"full", "oversized", "closed", "export_failed", "collector_rejected", "shutdown_discarded"}


def _request(line):
    record = json.loads(line)
    if not isinstance(record, dict) or not isinstance(record.get("body_b64"), str):
        raise ValueError("invalid receiver record")
    body = base64.b64decode(record["body_b64"], validate=True)
    encoding = record.get("encoding")
    if isinstance(encoding, str):
        encoding = encoding.strip().lower()
    if encoding == "gzip":
        if not body:  # gzip.GzipFile treats a missing header as an empty file.
            raise ValueError("missing gzip body")
        with gzip.GzipFile(fileobj=io.BytesIO(body), mode="rb") as inner:
            body = inner.read(_MAX_BODY_BYTES + 1)
        if len(body) > _MAX_BODY_BYTES:
            raise ValueError("oversized OTLP request")
    elif encoding not in (None, "", "identity"):
        raise ValueError("unsupported content encoding")
    return ExportTraceServiceRequest.FromString(body)


def _value(value):
    field = value.WhichOneof("value")
    if field == "array_value":
        return [_value(item) for item in value.array_value.values]
    if field == "kvlist_value":
        return _attributes(value.kvlist_value.values)
    if field == "bytes_value":
        return base64.b64encode(value.bytes_value).decode("ascii")
    if field == "double_value" and not math.isfinite(value.double_value):
        # Use the protobuf JSON representation; bare NaN/Infinity aren't JSON.
        if math.isnan(value.double_value):
            return "NaN"
        return "Infinity" if value.double_value > 0 else "-Infinity"
    if field in ("string_value", "bool_value", "int_value", "double_value"):
        return getattr(value, field)
    return None


def _attributes(attributes):
    return {entry.key: _value(entry.value) for entry in attributes}


def _enum_name(enum, number, prefix):
    try:
        return enum.Name(number).removeprefix(prefix)
    except ValueError:  # The producer may use a newer enum.
        return None


def _valid_id(value, size):
    return len(value) == size and any(value)


def _rows(request, run_key, names, issues):
    for rs in request.resource_spans:
        resource = _attributes(rs.resource.attributes)
        for ss in rs.scope_spans:
            for span in ss.spans:
                start = span.start_time_unix_nano or None
                end = span.end_time_unix_nano or None
                if (not _valid_id(span.trace_id, 16) or not _valid_id(span.span_id, 8)
                        or (span.parent_span_id and not _valid_id(span.parent_span_id, 8))
                        or (start is not None and end is not None and end < start)):
                    issues["malformed spans"] += 1
                    continue
                attrs = _attributes(span.attributes)
                component = attrs.get("component_id")
                kind = attrs.get("component_kind")
                yield {
                    "RunKey": run_key, "TraceId": span.trace_id.hex(),
                    "SpanId": span.span_id.hex(), "ParentSpanId": span.parent_span_id.hex() or None,
                    "Name": span.name or None, "Kind": _enum_name(Span.SpanKind, span.kind, "SPAN_KIND_"),
                    "StartTime": iso_nanos(start), "EndTime": iso_nanos(end),
                    "DurationMs": (end - start) / 1e6 if start is not None and end is not None else None,
                    "StatusCode": _enum_name(Status.StatusCode, span.status.code, "STATUS_CODE_"),
                    "StatusMessage": span.status.message or None,
                    "ComponentId": component if isinstance(component, str) else None,
                    "ComponentKind": kind if isinstance(kind, str) else None,
                    "ComponentName": names.get(component) if isinstance(component, str) else None,
                    "ScopeName": ss.scope.name or None, "Attributes": attrs, "Resource": resource,
                }


def iter_span_rows(requests_path: Path, run_key: str, names: dict[str, str]) -> Iterator[dict]:
    """Yield valid spans in capture order; report skipped lines and spans separately."""
    issues = Counter()
    try:
        # iter_jsonl silently skips malformed JSON. Share the scrape reader's bounded,
        # truncation-tolerant framing so those losses can be counted here instead.
        for line in _lines(requests_path, issues):
            try:
                request = _request(line)
            except (ValueError, DecodeError, OSError, EOFError, zlib.error, RecursionError):
                issues["malformed request lines"] += 1
                continue
            yield from _rows(request, run_key, names, issues)
    finally:
        if issues:
            malformed_lines = issues.pop("malformed request lines", 0) + issues.pop("oversized records", 0)
            malformed_spans = issues.pop("malformed spans", 0)
            print(f"::warning::Trace capture: malformed request lines={malformed_lines}; "
                  f"malformed spans={malformed_spans}; read errors={sum(issues.values())}", file=sys.stderr)


def span_rows(requests_path: Path, run_key: str, names: dict[str, str]) -> list[dict]:
    """Collect all rows; use iter_span_rows for publishing large captures."""
    return list(iter_span_rows(requests_path, run_key, names))


def _loss_total(summary):
    match = re.fullmatch(r":\s*\w+\s*\{([^{}]*)\}\s*", summary)
    if not match:
        return None
    counters = {}
    for field in match[1].split(","):
        pair = re.fullmatch(r"\s*(\w+):\s*([0-9]+)\s*", field)
        if not pair or pair[1] in counters:
            return None
        counters[pair[1]] = int(pair[2])
    if not _LOSS_FIELDS <= counters.keys():
        return None
    # export_failed is incremented by batch.len(); exported and any batch
    # counts (or rate-limited warnings) are not dropped spans.
    return sum(counters[name] for name in _LOSS_FIELDS)


def dropped_spans(log_path: Path, crashed: bool) -> int | None:
    """Sum complete delivery summaries. Silence is unknown, even on a clean exit."""
    total = None
    try:
        with log_path.open(encoding="utf-8", errors="replace") as log:
            for line in log:
                _, marker, summary = line.partition("Trace delivery summary")
                if marker:
                    loss = _loss_total(summary)
                    if loss is None:
                        return None
                    total = loss if total is None else total + loss
    except (OSError, ValueError):
        return None
    return total
