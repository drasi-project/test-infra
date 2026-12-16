import json
import re
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import tables


SCHEMA = Path(__file__).resolve().parents[3] / "infra/azure/kusto/schema.kql"


def parse_create_merge(text):
    return {
        name: tuple(
            tuple(part.strip() for part in column.split(":"))
            for column in columns.split(",")
        )
        for name, columns in re.findall(r"\.create-merge table (\w+) \(([^)]*)\)", text)
    }


class TablesTest(unittest.TestCase):
    def test_schema_kql_matches_tables(self):
        self.assertEqual(parse_create_merge(SCHEMA.read_text()), tables.TABLES)

    def test_raw_tables_get_90_day_hot_cache(self):
        cached = re.findall(r"^\.alter table (\w+) policy caching hot = 90d$", SCHEMA.read_text(), re.M)
        self.assertCountEqual(cached, tables.RAW_TABLES)

    def test_every_table_batches_within_30_seconds(self):
        policies = re.findall(
            r"^\.alter table (\w+) policy ingestionbatching @'([^'\n]+)'$", SCHEMA.read_text(), re.M
        )
        self.assertCountEqual([name for name, _ in policies], list(tables.TABLES))
        for name, policy in policies:
            with self.subTest(table=name):
                self.assertEqual(json.loads(policy), {
                    "MaximumBatchingTimeSpan": "00:00:30",
                    "MaximumNumberOfItems": 500,
                    "MaximumRawDataSizeMB": 1024,
                })

    def test_schema_commands_are_separated_and_in_dependency_order(self):
        commands = re.split(r"\n[ \t]*\n", SCHEMA.read_text().strip())
        functions = ("LatestRuns", "TrendRuns", "ThroughputTrend", "ResourceTrend",
                     "LatencyTrend", "RunTimeline", "SpanBreakdown")
        prefixes = (
            [f".create-merge table {t} (" for t in tables.TABLES]
            + [f".alter table {t} policy ingestionbatching " for t in tables.TABLES]
            + [f".alter table {t} policy caching " for t in tables.RAW_TABLES]
            + [f'.create-or-alter function with (folder="perf") {f}(' for f in functions]
        )
        self.assertEqual(len(commands), len(prefixes))
        for command, prefix in zip(commands, prefixes):
            with self.subTest(command=prefix):
                self.assertTrue(command.startswith(prefix))
                self.assertNotRegex(command, r"\n\s*\.")

    def test_schema_does_not_use_unsupported_string_null(self):
        self.assertNotRegex(SCHEMA.read_text(), r"\bstring\s*\(\s*null\s*\)")

    def test_trend_api_requires_observed_expected_ids(self):
        schema = SCHEMA.read_text()
        trend = schema.split("TrendRuns() {", 1)[1].split("\n}", 1)[0]
        self.assertIn("Config.expected_reaction_ids", trend)
        self.assertIn("make_set(ReactionId)", trend)
        self.assertIn("set_difference(", trend)

    def test_latency_trend_keeps_histogram_dimensions(self):
        schema = SCHEMA.read_text()
        latency = schema.split("LatencyTrend() {", 1)[1].split("\n}", 1)[0].split("| project", 1)[1]
        columns = {s.split("=")[0].strip() for s in latency.split(",")}
        self.assertLessEqual({"RunKey", "Config", "ServerVersion", "ServerSha", "CoreSha",
                              "Metric", "Names", "Labels", "Operation", "Phase", "Stat"}, columns)
        self.assertIn("tostring(Labels.operation)", latency)
        self.assertIn("tostring(Labels.phase)", latency)

    def test_trends_gate_on_the_per_query_rate(self):
        schema = SCHEMA.read_text()
        trend = schema.split("TrendRuns() {", 1)[1].split("\n}", 1)[0]
        self.assertIn("isnull(ChangesPerSec)", trend)
        self.assertNotIn("TotalRecordsPerSec", trend)  # null from SchemaVersion 2: would empty every trend
        throughput = schema.split("ThroughputTrend() {", 1)[1].split("\n}", 1)[0]
        self.assertIn("ChangesPerSec", throughput)
        self.assertIn("SourceChanges", throughput)

    def test_run_key(self):
        self.assertEqual(tables.run_key("123", 2, "Standard_D4s_v6", "http_standard"),
                         "123.2.Standard_D4s_v6.http_standard")
        for run_id, variant in (("12 3", "y"), ("123", "y\n"), ("123", "a/b")):
            with self.subTest(run_id=run_id, variant=variant), self.assertRaises(ValueError):
                tables.run_key(run_id, 1, "x", variant)

    def test_iso_helpers(self):
        self.assertEqual(tables.iso_seconds(1796233705.434), "2026-12-02T17:48:25.434000Z")
        self.assertEqual(tables.iso_nanos(1796233709174113000), "2026-12-02T17:48:29.174113Z")
        self.assertEqual(tables.iso_nanos(1796233709999999999), "2026-12-02T17:48:29.999999Z")
        self.assertIsNone(tables.iso_seconds(None))
        self.assertIsNone(tables.iso_nanos(None))

    def test_write_jsonl_rejects_nan(self):
        with TemporaryDirectory(dir=".") as folder:
            for value in (float("nan"), float("inf"), -float("inf")):
                with self.subTest(value=value), self.assertRaises(ValueError):
                    tables.write_jsonl(Path(folder) / "x.jsonl", [{"Value": value}])

    def test_write_jsonl_writes_one_object_per_line_in_new_directory(self):
        with TemporaryDirectory(dir=".") as folder:
            path = Path(folder) / "new" / "rows.jsonl"
            rows = [{"Value": None}, {"Event": "two\nlines"}]
            tables.write_jsonl(path, rows)
            lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
            self.assertEqual([json.loads(line) for line in lines], rows)
            self.assertTrue(all(line.endswith("\n") for line in lines))

    def test_jsonl_path_prefers_plain_file(self):
        with TemporaryDirectory(dir=".") as folder:
            root = Path(folder)
            plain = root / "samples.jsonl"
            gz = root / "samples.jsonl.gz"
            self.assertEqual(tables.jsonl_path(root, plain.name), gz)
            gz.touch()
            self.assertEqual(tables.jsonl_path(root, plain.name), gz)
            plain.touch()
            self.assertEqual(tables.jsonl_path(root, plain.name), plain)


if __name__ == "__main__":
    unittest.main()
