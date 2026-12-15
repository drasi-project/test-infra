import base64
import gzip
import io
import json
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.trace.v1.trace_pb2 import Span, Status

import spans


def export():
    request = ExportTraceServiceRequest()
    resource = request.resource_spans.add()
    resource.resource.attributes.add(key="service.name").value.string_value = "drasi"
    scope = resource.scope_spans.add()
    scope.scope.name = "pipeline"
    trace = bytes.fromhex("0123456789abcdef0123456789abcdef")
    root = scope.spans.add(
        name="source.publish", trace_id=trace, span_id=bytes.fromhex("0102030405060708"),
        start_time_unix_nano=1_700_000_000_120_000_000,
        end_time_unix_nano=1_700_000_000_130_000_000,
    )
    child = scope.spans.add(
        name="query.process", trace_id=trace, span_id=bytes.fromhex("abcdef0123456789"),
        parent_span_id=root.span_id, kind=Span.SPAN_KIND_INTERNAL,
        start_time_unix_nano=1_700_000_000_123_456_999,
        end_time_unix_nano=1_700_000_000_125_957_001,
    )
    child.attributes.add(key="component_id").value.string_value = "c1"
    child.attributes.add(key="component_kind").value.string_value = "query"
    child.status.code = Status.STATUS_CODE_ERROR
    child.status.message = "retry"
    return request


def line(body, encoding=None):
    return json.dumps({
        "t": 1, "encoding": encoding, "body_b64": base64.b64encode(body).decode("ascii"),
    }).encode() + b"\n"


class SpansTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory(dir=".")))
        self.path = self.tmp / "requests.jsonl.gz"
        self.body = export().SerializeToString()
        self.plain = line(self.body)
        self.compressed = line(gzip.compress(self.body), "gzip")
        self.path.write_bytes(gzip.compress(self.plain + self.compressed))

    def test_decodes_plain_and_gzip_requests(self):
        rows = spans.span_rows(self.path, "k", {"c1": "building-comfort"})
        self.assertIsInstance(rows, list)
        self.assertEqual([r["Name"] for r in rows], ["source.publish", "query.process"] * 2)
        self.assertEqual(rows[:2], rows[2:])
        root, child = rows[:2]
        self.assertIsNone(root["ParentSpanId"])
        self.assertIsNone(root["ComponentName"])
        self.assertEqual(root["StatusCode"], "UNSET")
        self.assertEqual(root["SpanId"], child["ParentSpanId"])
        self.assertEqual(root["TraceId"], child["TraceId"])
        self.assertEqual(child, {
            "RunKey": "k", "TraceId": "0123456789abcdef0123456789abcdef",
            "SpanId": "abcdef0123456789", "ParentSpanId": "0102030405060708",
            "Name": "query.process", "Kind": "INTERNAL", "ScopeName": "pipeline",
            "StartTime": "2023-11-14T22:13:20.123456Z", "EndTime": "2023-11-14T22:13:20.125957Z",
            "DurationMs": 2.500002, "StatusCode": "ERROR", "StatusMessage": "retry",
            "ComponentId": "c1", "ComponentKind": "query", "ComponentName": "building-comfort",
            "Attributes": {"component_id": "c1", "component_kind": "query"},
            "Resource": {"service.name": "drasi"},
        })

    def test_nested_anyvalues_and_resource_scope_boundaries(self):
        request = export()
        array = request.resource_spans[0].resource.attributes.add(key="nested").value.array_value
        kvs = array.values.add().kvlist_value.values
        kvs.add(key="blob").value.bytes_value = b"\xff\x01"
        kvs.add(key="flag").value.bool_value = False
        kvs.add(key="long").value.int_value = 9_007_199_254_740_993
        array.values.add().double_value = 1.25
        array.values.add()
        request.resource_spans[0].scope_spans.add().spans.add(
            name="second-scope", trace_id=b"t" * 16, span_id=b"s" * 8)
        other = request.resource_spans.add().scope_spans.add()
        other.scope.name = "other"
        span = other.spans.add(name="other-resource", trace_id=b"t" * 16, span_id=b"r" * 8)
        span.attributes.add(key="list").value.array_value.values.add().double_value = float("inf")
        self.path.write_bytes(gzip.compress(line(request.SerializeToString())))
        rows = spans.span_rows(self.path, "k", {})
        self.assertEqual(len(rows), 4)
        self.assertIsNone(rows[1]["ComponentName"])
        self.assertEqual(rows[2]["Resource"]["nested"], [
            {"blob": "/wE=", "flag": False, "long": 9_007_199_254_740_993}, 1.25, None,
        ])
        self.assertIsNone(rows[2]["ScopeName"])
        self.assertEqual((rows[3]["ScopeName"], rows[3]["Resource"]), ("other", {}))
        self.assertEqual(rows[3]["Attributes"], {"list": ["Infinity"]})
        self.assertIsNone(rows[3]["StartTime"])
        self.assertIsNone(rows[3]["DurationMs"])
        json.dumps(rows, allow_nan=False)

    def test_plain_capture_yields_before_reading_remaining_requests(self):
        path = self.tmp / "requests.jsonl"
        path.write_bytes(self.plain)
        rows = spans.iter_span_rows(path, "k", {})
        self.assertEqual(next(rows)["Name"], "source.publish")
        with path.open("ab") as out:
            out.write(self.compressed)
        self.assertEqual([r["Name"] for r in rows], ["query.process", "source.publish", "query.process"])

    def test_bad_lines_are_skipped_with_one_count_and_no_payload(self):
        bad = b"".join([
            b'{"PRIVATE-invalid-json"\n', b'[]\n', b'{"body_b64":null}\n',
            b'{"body_b64":"PRIVATE-bad-base64!"}\n', line(b"PRIVATE-not-gzip", "gzip"),
            line(b"\xffPRIVATE-invalid-protobuf"), line(self.body, "unsupported-PRIVATE"), line(b"", "gzip"),
        ])
        self.path.write_bytes(gzip.compress(self.plain + bad + self.compressed))
        with redirect_stderr(io.StringIO()) as stderr:
            rows = spans.span_rows(self.path, "k", {})
        self.assertEqual([r["Name"] for r in rows], ["source.publish", "query.process"] * 2)
        warning = stderr.getvalue()
        self.assertEqual(warning.count("::warning::"), 1)
        self.assertIn("malformed request lines=8", warning)
        self.assertNotIn("PRIVATE", warning)
        self.assertNotIn("body_b64", warning)
        self.assertNotIn(base64.b64encode(b"PRIVATE").decode(), warning)

    def test_log_export_and_malformed_span_siblings_are_counted_not_emitted(self):
        logs = ExportLogsServiceRequest()
        logs.resource_logs.add().scope_logs.add().log_records.add(time_unix_nano=1)
        traces = ExportTraceServiceRequest()
        siblings = traces.resource_spans.add().scope_spans.add().spans
        ids = {"trace_id": bytes(15) + b"\x01", "span_id": bytes(7) + b"\x01"}
        siblings.add(**ids, name="root", start_time_unix_nano=1, end_time_unix_nano=1)
        for field, invalid_values in (
            ("trace_id", (b"", b"t" * 15, b"t" * 17, bytes(16))),
            ("span_id", (b"", b"s" * 7, b"s" * 9, bytes(8))),
            ("parent_span_id", (b"p" * 7, b"p" * 9, bytes(8))),
        ):
            for value in invalid_values:
                siblings.add(**(ids | {field: value}), name="PRIVATE-invalid")
        siblings.add(**ids, name="PRIVATE-inverted", start_time_unix_nano=3, end_time_unix_nano=2)
        siblings.add(trace_id=ids["trace_id"], span_id=b"c" * 8, parent_span_id=ids["span_id"],
                     name="open-child", start_time_unix_nano=3)
        self.path.write_bytes(gzip.compress(line(logs.SerializeToString()) + line(traces.SerializeToString())))

        with redirect_stderr(io.StringIO()) as stderr:
            rows = spans.span_rows(self.path, "k", {})
        self.assertEqual([(r["Name"], r["DurationMs"]) for r in rows], [("root", 0), ("open-child", None)])
        warning = stderr.getvalue()
        self.assertEqual(warning.count("::warning::"), 1)
        self.assertIn("malformed spans=13", warning)
        self.assertIn("malformed request lines=0", warning)
        self.assertNotIn("PRIVATE", warning)

    def test_cut_outer_gzip_keeps_complete_lines(self):
        self.path.write_bytes(gzip.compress(self.plain + self.compressed)[:-6])
        with redirect_stderr(io.StringIO()) as stderr:
            self.assertEqual(len(spans.span_rows(self.path, "k", {})), 4)
        self.assertIn("::warning::", stderr.getvalue())


class DroppedSpansTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory(dir=".")))
        self.log = self.tmp / "drasi-server.log"
        self.summary = ("WARN Trace delivery summary: TraceLossSnapshot { exported: 900, full: 3, "
                        "oversized: 4, closed: 1, export_failed: 10, collector_rejected: 5, "
                        "shutdown_discarded: 2 }")

    def test_counts_only_spans_in_complete_summaries(self):
        self.log.write_text(
            self.summary + "\nOTLP trace export failed; 19 repeated failures suppressed\n"
            "Trace delivery summary: TraceLosses { full: 0, oversized: 0, closed: 0, export_failed: 7, "
            "collector_rejected: 0, shutdown_discarded: 0, failed_batches: 2 }\n"
        )
        self.assertEqual(spans.dropped_spans(self.log, crashed=False), 32)

    def test_zero_requires_explicit_counters(self):
        self.log.write_text("Trace delivery summary: TraceLossSnapshot { full: 0, oversized: 0, closed: 0, "
                            "export_failed: 0, collector_rejected: 0, shutdown_discarded: 0 }\n")
        self.assertEqual(spans.dropped_spans(self.log, crashed=False), 0)
        self.log.write_text("clean shutdown\n")
        for crashed in (True, False):
            self.assertIsNone(spans.dropped_spans(self.log, crashed))
        self.assertIsNone(spans.dropped_spans(self.tmp / "missing", crashed=False))

    def test_partial_or_malformed_accounting_is_unknown_even_after_valid_summary(self):
        for bad in (self.summary.replace("1, export_failed", "bad, export_failed"),
                    self.summary.replace("closed: 1, ", ""), self.summary[:-1], "WARN Trace delivery summary",
                    self.summary.replace("closed: 1", "closed: 1, closed: 2")):
            with self.subTest(bad=bad):
                self.log.write_text(self.summary + "\n" + bad)
                self.assertIsNone(spans.dropped_spans(self.log, crashed=False))
