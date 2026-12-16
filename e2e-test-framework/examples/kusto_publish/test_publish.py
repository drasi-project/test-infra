import gzip
import io
import json
import sys
import tempfile
import unittest
from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import publish
import tables
from fixtures import write_artifact, write_json


KEY = "123.1.Standard_D4s_v6.http_standard"
STAMP = "2026-12-11T00:00:00.000000Z"
CLUSTER = "https://x.westus3.kusto.windows.net"


class FakeSink:
    def __init__(self):
        self.visible = Counter()
        self.ingested = {}
        self.schema = {t: dict(cols) for t, cols in tables.TABLES.items()}

    def columns(self, table):
        return dict(self.schema[table])

    def tables_with_rows(self, run_key):
        return {t for (t, k), n in self.visible.items() if k == run_key and n}

    def counts(self, table, run_keys):
        return {k: self.visible[table, k] for k in run_keys if self.visible[table, k]}

    def ingest(self, table, path):
        with path.open() as stream:
            for line in stream:
                row = json.loads(line)
                self.visible[table, row["RunKey"]] += 1
        self.ingested[table, path.parent.name] = path


class PublisherTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=".")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.artifacts = self.root / "artifacts"
        self.artifacts.mkdir()
        self.out = self.root / "private-out"
        self.sink = FakeSink()

    def artifact(self, name="bundle", **options):
        return write_artifact(self.artifacts / name, **options)

    def cli(self, *args, factory=None):
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            rc = publish.main(["--artifacts", str(self.artifacts), *args],
                              sink_factory=factory or (lambda *a: self.sink))
        return rc, output.getvalue()

    def live(self, **kwargs):
        return self.cli("--cluster", CLUSTER, "--database", "drasi_perf", **kwargs)

    def dry(self):
        return self.cli("--dry-run", "--out", str(self.out),
                        factory=lambda *a: self.fail("dry run constructed a sink"))

    def test_ingests_one_file_per_table_and_run_key(self):
        artifact = self.artifact(exit_codes={"http_standard": 1})
        counts = publish.publish_artifact(artifact, self.sink, self.out, STAMP)
        self.assertEqual(counts, self.sink.visible)
        self.assertEqual(counts["Runs", KEY], 1)
        self.assertEqual(counts["Runs", KEY.replace("http_standard", "drasi_lib")], 1)
        for (table, key), path in self.sink.ingested.items():
            self.assertEqual(path, self.out / key / f"{table}.jsonl")
            self.assertEqual(path.stat().st_mode & 0o077, 0)
        run = json.loads(self.sink.ingested["Runs", KEY].read_text())
        self.assertEqual((run["Status"], run["ExitCode"]), ("failure", 1))

    def test_skips_tables_already_published(self):
        bundle = self.artifact(variants=("http_standard",))
        self.sink.visible.update({("Runs", KEY): 1, ("MetricSamples", KEY): 1})
        queued = publish.publish_artifact(bundle, self.sink, self.out, STAMP)
        self.assertNotIn(("Runs", KEY), queued)
        self.assertNotIn(("MetricSamples", KEY), queued)
        self.assertIn(("ReactionResults", KEY), queued)
        self.assertEqual(publish.publish_artifact(bundle, self.sink, self.out, STAMP), {})
        self.assertEqual(self.sink.visible["ReactionResults", KEY], 2)

    def test_two_attempts_publish_two_run_keys(self):
        self.artifact("original", variants=("http_standard",))
        labels = self.artifact("retry", variants=("http_standard",)) / "workflow-labels.json"
        write_json(labels, dict(json.loads(labels.read_text()), run_attempt=2))
        self.assertEqual(self.live()[0], 0)
        self.assertEqual(self.sink.visible["Runs", KEY], 1)
        self.assertEqual(self.sink.visible["Runs", KEY.replace("123.1", "123.2")], 1)

    def test_duplicate_run_key_rejects_whole_second_bundle_live_and_dry(self):
        first = self.artifact("a", variants=("http_standard",), exit_codes={"http_standard": 1})
        events = first / "http_standard/server_metrics/events.jsonl"
        events.write_bytes(events.read_bytes() * 2)
        self.artifact("b")  # drasi_lib is new; http_standard collides and has different data.

        for dry_run in (False, True):
            with self.subTest(dry_run=dry_run):
                out = self.out / ("dry" if dry_run else "live")
                mode = ["--dry-run"] if dry_run else ["--cluster", CLUSTER]
                factory = Mock(return_value=self.sink)
                # First bundle's queue requests need not be visible to discovery yet.
                with patch.object(self.sink, "tables_with_rows", return_value=set()), \
                        patch.object(self.sink, "counts", wraps=self.sink.counts) as check:
                    code, log = self.cli(*mode, "--out", str(out), factory=factory)
                self.assertEqual(code, 1)
                self.assertIn("duplicate runkey", log.lower())
                self.assertEqual({p.name for p in out.iterdir()}, {KEY})
                self.assertEqual(json.loads((out / KEY / "Runs.jsonl").read_text())["ExitCode"], 1)
                self.assertEqual(len((out / KEY / "RunEvents.jsonl").read_text().splitlines()), 2)
                if dry_run:
                    factory.assert_not_called()
                    self.assertEqual(log.count(f"Runs {KEY} 1"), 1)
                else:
                    self.assertEqual(self.sink.visible["Runs", KEY], 1)
                    self.assertEqual({k for _, k in self.sink.ingested}, {KEY})
                    check.assert_any_call("RunEvents", [KEY])
                    self.assertNotIn("expected", log)  # still verified against the first count

    def test_mismatch_requires_inspection_and_does_not_queue_bundle(self):
        self.artifact(variants=("http_standard",))
        for table, wanted, found in (("ReactionResults", 2, 1), ("Runs", 1, 2), ("Spans", 0, 1)):
            with self.subTest(table=table):
                self.sink.visible = Counter({(table, KEY): found})
                code, log = self.live()
                self.assertEqual(code, 1)
                self.assertIn(f"{table} {KEY}: expected {wanted} rows, found {found}", log)
                self.assertIn("inspect", log.lower())
                self.assertFalse(self.sink.ingested)

    def test_discovered_pair_with_missing_or_zero_fresh_count_never_queues(self):
        self.artifact(variants=("http_standard",))
        for table in ("Runs", "Spans"):  # expected nonempty and expected empty
            for fresh in ({}, {KEY: 0}):
                with self.subTest(table=table, fresh=fresh):
                    self.sink = FakeSink()
                    visible_counts = self.sink.counts
                    def count(t, keys):
                        return visible_counts(t, keys) if self.sink.ingested else fresh

                    with patch.object(self.sink, "tables_with_rows", return_value={table}), \
                            patch.object(self.sink, "counts", count):
                        code, log = self.live()
                    self.assertFalse(self.sink.ingested)
                    self.assertEqual(code, 1)
                    self.assertIn(f"{table} {KEY}", log)
                    self.assertIn("inspect", log.lower())

    def test_streams_to_disk_and_validates_late_rows_before_ingest(self):
        self.artifact()
        def late_bad_row(*_):
            for _ in range(32):
                yield "RunEvents", {"RunKey": KEY, "Event": "x" * 100_000}
            file, = self.out.rglob("RunEvents.jsonl")
            self.assertGreater(file.stat().st_size, 0)
            yield "RunMetrics", {"RunKey": KEY, "Value": float("nan")}

        with patch.object(publish.convert, "iter_artifact_rows", late_bad_row):
            with self.assertRaises(ValueError):
                publish.publish_artifact(self.artifacts / "bundle", self.sink, self.out, STAMP)
        self.assertFalse(self.sink.ingested)

    def test_spooling_never_changes_input_or_writes_through_output_links(self):
        bundle = self.artifact()
        with self.assertRaises(ValueError):
            publish.publish_artifact(bundle, self.sink, bundle / "nested", STAMP)
        self.assertFalse((bundle / "nested").exists())
        self.out.mkdir()
        (self.out / KEY).symlink_to(bundle)
        with self.assertRaises(ValueError):
            publish.publish_artifact(bundle, self.sink, self.out, STAMP)
        self.assertFalse((bundle / "Runs.jsonl").exists())
        self.assertFalse(self.sink.ingested)

    def test_invalid_last_row_fails_without_exposing_values_or_partial_output(self):
        self.artifact()
        for bad in ({"RunKey": ".."}, {"RunKey": KEY, "RowsSecret": 7},
                    {"RunKey": KEY, "Timestamp": "PRIVATE"}, {"RunKey": KEY, "Status": 2**40}):
            with self.subTest(field=tuple(bad)):
                rows = [("Runs", {"RunKey": KEY}), ("Scrapes", bad)]
                with patch.object(publish.convert, "iter_artifact_rows", return_value=iter(rows)):
                    code, log = self.dry()
                self.assertEqual(code, 1)
                self.assertNotIn("PRIVATE", log)
                self.assertNotIn("RowsSecret", log)
                self.assertFalse(list(self.out.rglob("*.jsonl")))

    def test_artifact_without_labels_is_skipped_with_warning(self):
        self.artifact(variants=("http_standard",))
        (self.artifacts / "old").mkdir()
        code, log = self.dry()
        self.assertEqual(code, 0)
        self.assertIn("::warning::", log)
        self.assertIn("workflow-labels.json", log)
        self.assertIn(f"Runs {KEY} 1", log)
        self.assertTrue((self.out / KEY / "Runs.jsonl").is_file())

    def test_empty_legacy_only_and_missing_input_are_distinct(self):
        factory = Mock(side_effect=AssertionError("no eligible input should need Azure"))
        code, empty = self.live(factory=factory)
        self.assertEqual(code, 0)
        self.assertIn("no bundle", empty.lower())
        legacy = self.artifacts / "old"
        legacy.mkdir()
        code, skipped = self.live(factory=factory)
        self.assertEqual(code, 0)
        self.assertIn("::warning::", skipped)
        self.assertIn("no eligible", skipped.lower())
        legacy.rmdir()
        self.artifacts.rmdir()
        code, missing = self.live(factory=factory)
        self.assertEqual(code, 1)
        self.assertIn("::warning::", missing)
        factory.assert_not_called()

    def test_malformed_labels_fail_without_logging_values_or_bundle_names(self):
        private = "private-name\n::warning::fake"
        labels = self.artifact(private) / "workflow-labels.json"
        for contents in ("{", '{"schema_version": 47}',
                         json.dumps(dict(json.loads(labels.read_text()), vm_size=private))):
            with self.subTest(contents=contents[:1]):
                labels.write_text(contents)
                code, log = self.live()
                self.assertEqual(code, 1)
                self.assertIn("::warning::", log)
                self.assertNotIn("private-name", log)
                self.assertNotIn("::warning::fake", log)
                self.assertFalse(self.sink.ingested)

    def test_damaged_sample_warning_does_not_disclose_path_or_payload(self):
        bundle = self.artifact("private-name\n::warning::fake", variants=("http_standard",))
        (bundle / "http_standard/server_metrics/samples.jsonl.gz").write_bytes(b"SECRET")
        code, log = self.dry()
        self.assertEqual(code, 0)
        self.assertIn("::warning::", log)
        for value in ("private-name", "::warning::fake", "SE", "https://"):
            self.assertNotIn(value, log)

    def test_ingest_and_query_errors_are_nonzero_and_redacted(self):
        self.artifact(variants=("http_standard",))
        for method in ("ingest", "tables_with_rows", "counts"):
            with self.subTest(method=method):
                self.sink = FakeSink()
                with patch.object(self.sink, method, side_effect=RuntimeError("https://private/?sig=token")):
                    code, log = self.live()
                self.assertEqual(code, 1)
                self.assertIn("::warning::", log)
                self.assertNotIn("private", log)
                self.assertNotIn("token", log)

    def test_verify_polls_immediately_then_only_until_deadline(self):
        elapsed = 0
        checks = []
        def wait(seconds):
            nonlocal elapsed
            elapsed += seconds
        def count(table, keys):
            checks.append((table, elapsed))
            return {KEY: int(table == "Runs" and elapsed >= 4)}

        self.sink.counts = count
        messages = publish.verify(self.sink, {("Runs", KEY): 1, ("RunEvents", KEY): 2},
                                  timeout_s=5, poll_s=4, clock=lambda: elapsed, sleep=wait)
        self.assertIn(("Runs", 0), checks)
        self.assertIn(("Runs", 4), checks)
        self.assertTrue(all(start < 5 for _, start in checks), checks)
        self.assertEqual(elapsed, 5)
        self.assertEqual(messages, [f"RunEvents {KEY}: expected 2 rows, found 0"])
        self.assertFalse(publish.verify(self.sink, {("Runs", KEY): 1}, sleep=self.fail))

    def test_verify_rejects_late_match_and_does_not_start_another_query(self):
        for tables in (("Runs", "RunEvents"), ("Runs", "RunEvents", "MetricSamples")):
            with self.subTest(tables=tables):
                elapsed = 0
                queries = []
                def count(table, keys):
                    nonlocal elapsed
                    queries.append(table)
                    elapsed += 2 if table == "Runs" else 4
                    return {KEY: 1}

                self.sink.counts = count
                messages = publish.verify(self.sink, {(table, KEY): 1 for table in tables},
                                          timeout_s=5, clock=lambda: elapsed, sleep=self.fail)
                self.assertEqual(queries, ["Runs", "RunEvents"])
                self.assertEqual(len(messages), len(tables) - 1)
                for table in tables[1:]:
                    self.assertTrue(any(f"{table} {KEY}: expected 1" in msg for msg in messages))

    def test_verify_passes_each_remaining_budget_to_kusto(self):
        class RequestProperties(dict):
            request_timeout_option_name = "servertimeout"
            set_option = dict.__setitem__

        elapsed = 0
        budgets = []
        def execute(database, query, properties=None):
            nonlocal elapsed
            budgets.append((properties or {}).get("servertimeout"))
            elapsed += 1.25
            return SimpleNamespace(errors_count=0, primary_results=[[{"RunKey": KEY, "Rows": 1}]])

        data = Mock(ClientRequestProperties=RequestProperties)
        data.KustoClient.return_value.execute_query.side_effect = execute
        with patch.dict(sys.modules, {"azure.kusto.data": data, "azure.kusto.ingest": Mock()}):
            sink = publish.KustoSink(CLUSTER, "db")
            messages = publish.verify(sink, {("Runs", KEY): 1, ("RunEvents", KEY): 1},
                                      timeout_s=5, clock=lambda: elapsed, sleep=self.fail)
        self.assertEqual(messages, [])
        self.assertEqual(budgets, [timedelta(seconds=5), timedelta(seconds=3.75)])

    def test_verify_error_makes_main_nonzero(self):
        self.artifact()
        with patch.object(publish, "verify", return_value=["Runs k: expected 1 rows, found 0"]):
            code, log = self.live()
        self.assertEqual(code, 1)
        self.assertIn("::warning::", log)

    def test_invalid_count_is_neither_a_success_nor_logged_verbatim(self):
        self.artifact()
        self.sink.visible["Runs", KEY] = 1
        self.sink.counts = lambda *_: {KEY: "https://private/?sig=secret"}
        code, log = self.live()
        self.assertEqual(code, 1)
        self.assertIn("Runs", log)
        self.assertNotIn("secret", log)
        self.assertFalse(self.sink.ingested)

    def test_queue_failure_still_verifies_prior_requests_and_allows_replay(self):
        self.artifact(variants=("http_standard",))
        ingest = self.sink.ingest
        checked = []
        def fail_second(table, path):
            if self.sink.ingested:
                raise OSError("private")
            ingest(table, path)
        def check(table, keys):
            checked.append(table)
            return {k: self.sink.visible[table, k] for k in keys}
        with patch.object(self.sink, "ingest", fail_second), patch.object(self.sink, "counts", check):
            self.assertEqual(self.live()[0], 1)
        self.assertEqual(checked, [next(iter(self.sink.ingested))[0]])
        first, = self.sink.ingested
        before = self.sink.visible[first]
        self.assertEqual(self.live()[0], 0)
        self.assertEqual(self.sink.visible[first], before)
        self.assertEqual(self.sink.visible["Runs", KEY], 1)

    def test_argument_error_does_not_log_untrusted_value(self):
        with self.assertRaises(SystemExit), redirect_stderr(out := io.StringIO()):
            publish.main(["--artifacts", ".", "https://private/?sig=secret"])
        self.assertNotIn("secret", out.getvalue())

    def test_ingest_uri_for(self):
        self.assertEqual(publish.ingest_uri_for(CLUSTER), "https://ingest-x.westus3.kusto.windows.net")
        for uri in (CLUSTER + "/?sig=private", "http://x.kusto.windows.net", CLUSTER + ";User ID=private"):
            with self.assertRaises(ValueError):
                publish.ingest_uri_for(uri)

    def test_previously_queued_without_visible_rows_uses_the_same_azure_guard(self):
        bundle = self.artifact()
        requests = []
        query = Mock()
        query.execute_query.return_value.primary_results = [[]]  # neither publisher sees queued data
        query.execute_query.return_value.errors_count = 0
        def enqueue(path, ingestion_properties):
            opener = gzip.open if str(path).endswith(".gz") else open
            with opener(path, "rt") as rows:
                first = json.loads(next(rows))
                requests.append((ingestion_properties, first["RunKey"], 1 + sum(1 for _ in rows)))

        fmt = object()
        data = SimpleNamespace(KustoClient=Mock(return_value=query), ClientRequestProperties=Mock(),
                               DataFormat=SimpleNamespace(MULTIJSON=fmt),
                               KustoConnectionStringBuilder=SimpleNamespace(with_az_cli_authentication=str))
        ingest = SimpleNamespace(QueuedIngestClient=Mock(return_value=SimpleNamespace(ingest_from_file=enqueue)),
                                 IngestionProperties=SimpleNamespace)
        with patch.dict(sys.modules, {"azure.kusto.data": data, "azure.kusto.ingest": ingest}):
            sink = publish.KustoSink(CLUSTER, "db")
            for n in (1, 2):
                publish.publish_artifact(bundle, sink, self.root / str(n), STAMP)
            with self.assertRaises(ValueError):
                sink.counts("Runs | take 1", [KEY])
            with self.assertRaises(ValueError):
                sink.tables_with_rows("key' | take 1")
            query.execute_query.return_value.errors_count = 1
            with self.assertRaises(ValueError):  # incomplete discovery cannot establish absence
                publish.publish_artifact(bundle, sink, self.root / "partial-query", STAMP)
        first, retry = requests[:len(requests)//2], requests[len(requests)//2:]
        self.assertGreater(len(first), 1)
        stored_tags = set()
        visible = Counter()
        for props, key, size in first + retry:
            self.assertIs(props.data_format, fmt)
            self.assertEqual(props.database, "db")
            self.assertEqual(len(props.ingest_by_tags), 1)
            self.assertEqual(props.ingest_by_tags, props.ingest_if_not_exists)
            guard = props.ingest_if_not_exists[0]
            self.assertFalse(guard.startswith("ingest-by:"))  # SDK adds this only to extent tags
            if guard not in stored_tags:
                stored_tags.add(props.ingest_by_tags[0])
                visible[props.table, key] += size
        self.assertEqual(len(stored_tags), len(first))
        self.assertEqual(visible["Runs", KEY], 1)
        self.assertEqual(visible["ReactionResults", KEY], 2)
        self.assertEqual(visible["Runs", KEY.replace("http_standard", "drasi_lib")], 1)
        data.KustoClient.assert_called_once_with(CLUSTER)
        ingest.QueuedIngestClient.assert_called_once_with(publish.ingest_uri_for(CLUSTER))

    def test_outdated_table_schema_stops_before_any_ingest(self):
        self.artifact(variants=("http_standard",))
        for name, schema in (("missing", {}), ("retyped", {"ChangesPerSec": "string"})):
            with self.subTest(name):
                self.sink.schema["ReactionResults"] = {**dict(tables.TABLES["ReactionResults"]), **schema}
                if name == "missing":
                    del self.sink.schema["ReactionResults"]["ChangesPerSec"]
                rc, log = self.live()
                self.assertEqual(rc, 1)
                self.assertIn("ReactionResults", log)
                self.assertIn("ChangesPerSec", log)
                self.assertIn("redeploy schema.kql", log)
                self.assertEqual(self.sink.ingested, {})

    def test_extra_kusto_columns_do_not_block_publishing(self):
        self.artifact(variants=("http_standard",))
        self.sink.schema["Runs"]["FutureColumn"] = "string"
        rc, _ = self.live()
        self.assertEqual(rc, 0)
        self.assertIn(("Runs", KEY), self.sink.ingested)


if __name__ == "__main__":
    unittest.main()
