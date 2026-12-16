import gzip
import io
import json
import shutil
import subprocess
import sys
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import convert
from fixtures import QUERY, START, write_artifact, write_json, write_source_summary
from tables import TABLES, iso_nanos


SERVER = "123.1.Standard_D4s_v6.http_standard"
LIB = "123.1.Standard_D4s_v6.drasi_lib"


def by_key(rows, key):
    return next(row for row in rows if row["RunKey"] == key)


def public_summary(folder, *, shareable=True):
    output = folder.parent / "public.json"
    subprocess.run([sys.executable, convert.emit_summary.__file__, "--artifacts", str(folder),
                    "--scenario", "building_comfort", "--variant", folder.name, "--output", str(output),
                    *(["--shareable-azure"] if shareable else [])],
                   check=True, stdout=subprocess.DEVNULL)
    return json.loads(output.read_text())


class ConvertTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory(dir="."))) / "artifact"

    def test_server_variant_runs_row(self):
        rows = convert.convert_artifact(write_artifact(self.tmp), "2026-12-11T00:00:00.000000Z")
        run = by_key(rows["Runs"], SERVER)
        self.assertEqual((run["Status"], run["ExitCode"], run["Target"], run["Transport"]),
                         ("success", 0, "drasi_server", "http"))
        self.assertEqual((run["CpuCount"], run["TotalRecords"], run["TotalRecordsPerSec"], run["Determinism"]),
                         (4, 100, None, "pass"))
        self.assertEqual(run["Trigger"], "workflow_dispatch")
        self.assertIs(run["Tracing"], False)
        self.assertIsNone(run["SpansReceived"])
        self.assertIs(run["Config"]["persist_index"], False)
        self.assertEqual(run["ServerVersion"], "drasi-server 0.2.4")
        self.assertEqual(run["PluginManifest"][0]["file"], "libdrasi_source_grpc.so")
        self.assertEqual(run["FinishedAt"], "2026-12-02T17:48:41.000000Z")
        self.assertEqual(run["WindowStart"], "2026-12-02T17:48:29.000000Z")
        self.assertEqual(run["PublishedAt"], "2026-12-11T00:00:00.000000Z")

    def test_drasi_lib_has_no_server_tables(self):
        art = write_artifact(self.tmp)
        shutil.copytree(art / "http_standard/server_metrics", art / "drasi_lib/server_metrics")
        rows = convert.convert_artifact(art, "t")
        run = by_key(rows["Runs"], LIB)
        self.assertEqual((run["Target"], run["Transport"]), ("drasi_lib", "in_process"))
        self.assertEqual(run["Config"]["queries"], ["all-rooms", "floor-agg"])
        for field in ("ServerVersion", "ServerSha", "ServerRef", "PluginManifest", "TelemetryProfile",
                      "Tracing", "TraceSampleRatio", "SpansReceived", "SpansDropped", "WindowStart"):
            self.assertIsNone(run[field], field)
        self.assertEqual({name for name, items in rows.items() if any(r["RunKey"] == LIB for r in items)},
                         {"Runs", "ReactionResults"})

    def test_driver_expected_set_not_requested_queries_controls_both_totals(self):
        art = write_artifact(self.tmp, variants=("http_standard",), exit_codes={"http_standard": 1})
        folder = art / "http_standard"
        path = folder / "effective-config.json"
        for expected, want in (([QUERY, "building-comfort-floor-agg"], None), ([QUERY], 100),
                               (None, None), ([], None), ("bad", None)):
            with self.subTest(expected=expected):
                if expected is None:
                    path.unlink()
                else:
                    write_json(path, {"queries": expected, "expected_reaction_ids": expected})
                rows = convert.convert_artifact(art, "t")
                run, = rows["Runs"]
                public = public_summary(folder)
                self.assertEqual([r["records"] for r in public["reactions"]], [100])
                self.assertEqual([r["Records"] for r in rows["ReactionResults"] if r["Phase"] == "total"], [100])
                self.assertEqual((run["TotalRecords"], public.get("totals", {}).get("records")), (want, want))
                rate = 10 if want else None
                self.assertEqual((run["TotalRecordsPerSec"], public.get("totals", {}).get("records_per_sec")),
                                 (None, rate))
                self.assertEqual(public_summary(folder, shareable=False).get("totals"), public.get("totals"))
                if want:
                    self.assertEqual(run["Config"]["queries"], [QUERY])

    def test_lib_ignores_server_requests_and_requires_both_configured_reactions(self):
        art = write_artifact(self.tmp, variants=("drasi_lib",))
        folder = art / "drasi_lib"
        labels = json.loads((art / "workflow-labels.json").read_text())
        labels.update(queries=[QUERY])
        labels["inputs"].update(bootstrap_size="1m", persist_index=True, state_store=True,
                                plugin_tag="nightly", tracing="1.0")
        write_json(art / "workflow-labels.json", labels)
        config = {"test_config": "ci/drasi_lib/config.json", "queries": ["all-rooms", "floor-agg"],
                  "expected_reaction_ids": [QUERY, "building-comfort-floor-agg"]}
        write_json(folder / "effective-config.json", config)
        rows = convert.convert_artifact(art, "t")
        run, = rows["Runs"]
        self.assertEqual(run["Config"], config)
        self.assertIsNone(run["TotalRecords"])
        self.assertNotIn("totals", public_summary(folder))
        write_json(folder / "final_reaction_state__building-comfort-floor-agg.json", {"reaction_observer": {
            "status": "Stopped", "logger_results": [{"logger_name": "PerformanceMetrics",
            "summary": {"record_count": 40, "start_time_ns": START, "end_time_ns": START + 10_000_000_000}}]}})
        run, = convert.convert_artifact(art, "t")["Runs"]
        self.assertEqual((run["TotalRecords"], run["TotalRecordsPerSec"]), (140, None))
        self.assertEqual(public_summary(folder)["totals"]["records_per_sec"], 14)

    def test_error_response_instead_of_observer_cannot_validate_a_cached_sibling(self):
        art = write_artifact(self.tmp, variants=("drasi_lib",), exit_codes={"drasi_lib": 1})
        folder = art / "drasi_lib"
        rid = "building-comfort-floor-agg"
        path = next(folder.rglob("performance_metrics_1.json"))
        write_json(path.with_name("performance_metrics_2.json"), {
            **json.loads(path.read_text()), "test_run_reaction_id": "repo.test.run." + rid})
        state = folder / f"final_reaction_state__{rid}.json"
        for body in (b'{"error":"unavailable"}', b"\xff"):
            with self.subTest(body=body):
                state.write_bytes(body)
                public = public_summary(folder)
                self.assertEqual([r["reaction_id"] for r in public["reactions"]], [QUERY])
                self.assertNotIn("totals", public)
                rows = convert.convert_artifact(art, "t")
                self.assertEqual({r["ReactionId"] for r in rows["ReactionResults"]}, {QUERY})
                self.assertIsNone(rows["Runs"][0]["TotalRecords"])

    def test_other_scenarios_do_not_require_building_comfort_driver_evidence(self):
        variant = "drasi_server_http_grpc_join"
        art = write_artifact(self.tmp, variants=(variant,))
        path = art / "workflow-labels.json"
        write_json(path, {**json.loads(path.read_text()), "scenario": "stock_market", "queries": ["join"]})
        (art / variant / "effective-config.json").unlink()
        run, = convert.convert_artifact(art, "t")["Runs"]
        self.assertEqual((run["Config"]["queries"], run["TotalRecordsPerSec"]), (["join"], None))

    def test_phase_rows(self):
        art = write_artifact(self.tmp)
        path = next((art / "http_standard").rglob("performance_metrics/*.json"))
        data = json.loads(path.read_text())
        data["steady_state"] = {"record_count": 90, "records_per_second": None}
        write_json(path, data)
        rr = convert.convert_artifact(art, "t")["ReactionResults"]
        phases = {r["Phase"]: r for r in rr if r["RunKey"] == SERVER}
        self.assertEqual(set(phases), {"bootstrap", "steady_state", "total"})
        self.assertEqual(phases["total"]["Status"], "Stopped")
        self.assertEqual(phases["total"]["Sha256"], "ef")
        phase = phases["bootstrap"]
        self.assertEqual((phase["Records"], phase["DurationS"], phase["RecordsPerSec"]), (10, 1.23, 8.1))
        self.assertEqual(phase["EndTime"], "2026-12-02T17:48:30.234000Z")
        self.assertIsNone(phase["Determinism"])
        self.assertEqual(phases["steady_state"]["Records"], 90)
        self.assertIsNone(phases["steady_state"]["RecordsPerSec"])
        self.assertIsNone(phases["steady_state"]["StartTime"])

    def test_missing_variant_folder_is_not_run(self):
        art = write_artifact(self.tmp)
        shutil.rmtree(art / "http_standard")  # Even a successful suite entry doesn't prove it ran.
        rows = convert.convert_artifact(art, "t")
        run = by_key(rows["Runs"], SERVER)
        self.assertEqual(run["Status"], "not_run")
        for field in ("ExitCode", "StartedAt", "FinishedAt", "Tracing", "TotalRecords"):
            self.assertIsNone(run[field], field)

    def test_variant_without_summary_still_yields_runs_row(self):
        art = write_artifact(self.tmp, exit_codes={"http_standard": 1})
        sm = art / "http_standard/server_metrics"
        (sm / "summary.json").unlink()
        plain = gzip.decompress((sm / "samples.jsonl.gz").read_bytes())
        (sm / "samples.jsonl.gz").unlink()
        (sm / "samples.jsonl").write_bytes(plain)
        rows = convert.convert_artifact(art, "t")
        run = by_key(rows["Runs"], SERVER)
        self.assertEqual((run["Status"], run["ExitCode"]), ("failure", 1))
        self.assertIsNone(run["WindowStart"])
        self.assertTrue(rows["Scrapes"])
        (art / "suite-results.jsonl").unlink()
        (sm / "meta.json").unlink()
        run = by_key(convert.convert_artifact(art, "t")["Runs"], SERVER)
        self.assertEqual(run["Status"], "failure")
        self.assertIsNone(run["ExitCode"])
        self.assertIsNone(run["Tracing"])

    def test_run_metrics_flattening(self):
        rr = convert.convert_artifact(write_artifact(self.tmp, crash=True), "t")["RunMetrics"]
        stats = {(r["Section"], r["Metric"], r["Stat"]): r for r in rr}
        p99 = stats["histogram", "elapsed", "p99"]
        self.assertEqual((p99["Value"], p99["Capped"], p99["Labels"], p99["Names"]),
                         (0.5, True, {"component_id": "c1"}, {"component_name": "building-comfort"}))
        self.assertIs(stats["histogram", "elapsed", "p90"]["Capped"], False)
        for key, value in [(("counter", "records", "increase"), 100),
                           (("gauge", "depth", "avg"), 0.5),
                           (("process", "process", "rss_peak_mib"), 12.5),
                           (("coverage", "coverage", "gaps"), 2),
                           (("coverage", "coverage", "max_gap_s"), 3),
                           (("coverage", "coverage", "lifetimes"), 1),
                           (("crash", "crash", "killed_pid"), 42)]:
            row = stats[key]
            self.assertEqual((row["Value"], row["Labels"], row["Names"]), (value, {}, {}))

    def test_events(self):
        rows = convert.convert_artifact(write_artifact(self.tmp), "t")["RunEvents"]
        self.assertEqual(rows, [{"RunKey": SERVER, "Timestamp": "2026-12-02T17:48:39.250000Z",
                                 "Event": "load_ended", "Details": {"how": "marker"}}])

    def test_distinct_latency_observations_keep_original_operation_and_phase(self):
        art = write_artifact(self.tmp, variants=("http_standard",))
        observations = [{"operation": "insert", "phase": "compute"}, {"operation": "update", "phase": "compute"},
                        {"operation": "update", "phase": "commit"}]
        write_json(art / "http_standard/server_metrics/summary.json", {"histograms": {"elapsed": [
            {"p50": 0.1, "names": {"component_name": QUERY}, "labels": labels} for labels in observations]}})
        rows = convert.convert_artifact(art, "t")["RunMetrics"]
        self.assertEqual([r["Labels"] for r in rows], observations)

    def test_traced_run(self):
        rows = convert.convert_artifact(write_artifact(self.tmp, tracing=True), "t")
        run = by_key(rows["Runs"], SERVER)
        self.assertIs(run["Tracing"], True)
        self.assertEqual((run["TraceSampleRatio"], run["SpansReceived"], run["SpansDropped"]), (0.01, 1, 0))
        self.assertEqual([r["ComponentName"] for r in rows["Spans"]], ["building-comfort"])

    def test_crash_run_spans_dropped_unknown(self):
        rows = convert.convert_artifact(write_artifact(self.tmp, tracing=True, crash=True), "t")
        self.assertIsNone(by_key(rows["Runs"], SERVER)["SpansDropped"])

    def test_missing_trace_capture_is_unknown_but_empty_capture_is_zero(self):
        art = write_artifact(self.tmp, tracing=True)
        trace = art / "http_standard/server_traces/requests.jsonl.gz"
        trace.unlink()
        run = by_key(convert.convert_artifact(art, "t")["Runs"], SERVER)
        self.assertIsNone(run["SpansReceived"])
        self.assertIs(run["Tracing"], True)
        trace.with_suffix("").touch()
        run = by_key(convert.convert_artifact(art, "t")["Runs"], SERVER)
        self.assertEqual(run["SpansReceived"], 0)

    def test_streams_scrapes_and_counts_spans_in_the_same_pass(self):
        art = write_artifact(self.tmp, variants=("http_standard",), tracing=True)
        samples = art / "http_standard/server_metrics/samples.jsonl.gz"
        traces = art / "http_standard/server_traces/requests.jsonl.gz"
        plain_samples, plain_traces = samples.with_suffix(""), traces.with_suffix("")
        sample, trace = gzip.decompress(samples.read_bytes()), gzip.decompress(traces.read_bytes())
        plain_samples.write_bytes(sample)
        plain_traces.write_bytes(trace)
        counts = {"Scrapes": 0, "Spans": 0}
        for table, row in convert.iter_artifact_rows(art, "t"):
            if table in counts:
                counts[table] += 1
                if counts[table] == 1:
                    path, data = (plain_samples, sample) if table == "Scrapes" else (plain_traces, trace)
                    with path.open("ab") as out:
                        out.write(data)
                    if table == "Spans":
                        path.unlink()  # A second pass couldn't see the two rows we actually emitted.
            if table == "Runs":
                self.assertEqual(row["SpansReceived"], 2)
        self.assertEqual(counts, {"Scrapes": 2, "Spans": 2})

    def test_stale_metrics_in_shared_cache_do_not_replace_this_run(self):
        art = write_artifact(self.tmp)
        for variant in ("http_standard", "drasi_lib"):
            path = next((art / variant).rglob("performance_metrics/*.json"))
            current = json.loads(path.read_text())
            for delta in (-86400, 86400):
                write_json(path.with_name(f"other_{delta}.json"), {
                    **current, "timestamp": "2026-12-12T00:00:00Z", "record_count": 9999,
                    "start_time_ns": START + delta * 10**9, "end_time_ns": START + (delta + 10) * 10**9,
                })
        rows = convert.convert_artifact(art, "t")
        self.assertEqual([r["TotalRecords"] for r in rows["Runs"]], [None, 100])
        for variant in ("http_standard", "drasi_lib"):
            self.assertEqual(public_summary(art / variant)["reactions"][0]["records"], 100)
        (art / "suite-results.jsonl").unlink()
        path = next((art / "http_standard").rglob("other_86400.json"))
        path.unlink()  # No suite entry, but the per-variant meta still identifies stale data.
        self.assertEqual(by_key(convert.convert_artifact(art, "t")["Runs"], SERVER)["TotalRecords"], 100)

    def test_incomplete_lib_uses_captured_logger_and_only_its_matching_phases(self):
        art = write_artifact(self.tmp, variants=("drasi_lib",))
        folder = art / "drasi_lib"
        (art / "suite-results.jsonl").unlink()
        (folder / "determinism_verdict.json").unlink()
        # Observer summaries from the Task 2 capture, without host-specific paths.
        metrics = {"duration_ns": 51813415000, "end_time_ns": 1797023614462169000,
                   "record_count": 99981, "records_per_second": 1929.6354042674084,
                   "start_time_ns": 1797023562648754000,
                   "test_run_reaction_id": "drasi_server_dev_repo.building_comfort.test_run_001.building-comfort",
                   "timestamp": "2026-12-11T21:13:34.462170Z"}
        digest = "8f91ba68166d4074577debf2da48aa3319dd2b884f7548039cfa98018bd42b9c"
        state = {"status": "Stopped", "result_summary": {"reaction_invocation_count": 99981},
                 "logger_results": [{"logger_name": "PerformanceMetrics", "summary": metrics},
                                    {"logger_name": "DeterminismHash",
                                     "summary": {"sha256": digest, "record_count": 99981}}]}
        write_json(folder / f"final_reaction_state__{QUERY}.json", {"reaction_observer": state})
        path = next(folder.rglob("performance_metrics/*.json"))
        write_json(path, {**metrics, "timestamp": "2026-12-11T22:00:00Z", "record_count": 9999,
                          "bootstrap": {"record_count": 777}})
        write_json(path.with_name("other_run.json"), {**metrics, "test_run_reaction_id": "other.test.run." + QUERY,
                                                      "steady_state": {"record_count": 666}})
        write_json(path.with_name("different_start.json"), {**metrics, "start_time_ns": START,
                                                           "steady_state": {"record_count": 555}})
        write_json(path.with_name("different_count.json"), {**metrics, "record_count": 5,
                                                           "bootstrap": {"record_count": 5}})
        write_json(folder / "cache/determinism_verdict.json", {"results": {QUERY: {"passed": True}}})
        for matching_phases in (False, True):
            with self.subTest(matching_phases=matching_phases):
                if matching_phases:
                    write_json(path.with_name("current.json"), {
                        "test_run_reaction_id": metrics["test_run_reaction_id"], "timestamp": metrics["timestamp"],
                        "bootstrap": {"record_count": 10},
                    })
                rows = convert.convert_artifact(art, "t")
                phases = {row["Phase"]: row for row in rows["ReactionResults"]}
                public = public_summary(folder)
                self.assertNotIn("totals", public)
                self.assertIsNone(rows["Runs"][0]["TotalRecords"])
                self.assertEqual((public["reactions"][0]["records"], phases["total"]["Records"]), (99981, 99981))
                self.assertEqual((public["determinism"], rows["Runs"][0]["Determinism"]),
                                 ("not_applicable", "not_applicable"))
                self.assertEqual((phases["total"]["DurationS"], phases["total"]["RecordsPerSec"],
                                  phases["total"]["StartTime"], phases["total"]["EndTime"], phases["total"]["Sha256"]),
                                 (51.81, 1929.6, "2026-12-11T21:12:42.648754Z",
                                  "2026-12-11T21:13:34.462169Z", digest))
                self.assertEqual(set(phases), {"total", "bootstrap"} if matching_phases else {"total"})
                if matching_phases:
                    self.assertEqual(phases["bootstrap"]["Records"], 10)

    def test_incomplete_lib_does_not_infer_timings_or_verdict_from_cache(self):
        art = write_artifact(self.tmp, variants=("drasi_lib",))
        (art / "suite-results.jsonl").unlink()
        folder = art / "drasi_lib"
        write_json(folder / "aaa/determinism_verdict.json", {"results": {QUERY: {"passed": False}}})
        for expected in ("pass", "not_applicable"):
            with self.subTest(expected=expected):
                if expected == "not_applicable":
                    (folder / "determinism_verdict.json").unlink()
                public = public_summary(folder)
                rows = convert.convert_artifact(art, "t")
                self.assertEqual(public["determinism"], expected)
                self.assertEqual(rows["Runs"][0]["Determinism"], expected)
                self.assertNotIn("totals", public)
                self.assertEqual(public["reactions"][0]["records"], 100)  # Direct invocation count only.
                total, = rows["ReactionResults"]
                self.assertEqual((total["Records"], total["StartTime"], total["EndTime"], total["DurationS"],
                                  total["RecordsPerSec"]), (100, None, None, None, None))

    def test_retry_does_not_publish_a_proven_stale_root_state_or_its_cache(self):
        art = write_artifact(self.tmp, variants=("drasi_lib",))
        folder = art / "drasi_lib"
        path = folder / f"final_reaction_state__{QUERY}.json"
        state = json.loads(path.read_text())
        cache = next(folder.rglob("performance_metrics/*.json"))
        current = json.loads(cache.read_text())
        # Leave one cache entry inside the retry window and another matching the old snapshot.
        stale = {**current, "bootstrap": None, "timestamp": "2026-12-01T17:48:39Z",
                 "start_time_ns": START - 86400 * 10**9, "end_time_ns": START - 86390 * 10**9}
        write_json(cache.with_name("previous_attempt.json"), stale)
        state["reaction_observer"]["logger_results"].append({"logger_name": "PerformanceMetrics", "summary": stale})
        write_json(path, state)
        rid = "building-comfort-floor-agg"
        fresh = {**current, "test_run_reaction_id": "repo.test.run." + rid, "record_count": 7,
                 "records_per_second": 0.7, "bootstrap": None}
        write_json(folder / f"final_reaction_state__{rid}.json", {"reaction_observer": {
            "status": "Stopped", "logger_results": [{"logger_name": "PerformanceMetrics", "summary": fresh}]}})

        public = public_summary(folder)
        self.assertEqual([(r["reaction_id"], r["records"]) for r in public["reactions"]], [(rid, 7)])
        self.assertNotIn("totals", public)
        rows = convert.convert_artifact(art, "t")
        self.assertEqual({r["ReactionId"] for r in rows["ReactionResults"]}, {rid})
        run, = rows["Runs"]
        self.assertEqual((run["Status"], run["TotalRecords"], run["TotalRecordsPerSec"], run["Determinism"]),
                         ("success", None, None, "not_applicable"))

    def test_root_verdict_with_actual_requires_a_matching_current_digest(self):
        art = write_artifact(self.tmp, variants=("drasi_lib",))
        folder = art / "drasi_lib"
        path = folder / f"final_reaction_state__{QUERY}.json"
        observer = json.loads(path.read_text())["reaction_observer"]
        for digest, passed, expected in [("other", True, "not_applicable"), (None, True, "not_applicable"),
                                         (None, False, "not_applicable"), ("ef", False, "fail"), ("ef", True, "pass")]:
            with self.subTest(digest=digest, passed=passed):
                observer["logger_results"] = [{"logger_name": "DeterminismHash",
                                               "summary": {"sha256": digest}}] if digest else []
                write_json(path, {"reaction_observer": observer})
                write_json(folder / "determinism_verdict.json",
                           {"results": {QUERY: {"passed": passed, "actual": "ef"}}})
                public = public_summary(folder)
                self.assertEqual((public["determinism"], public["reactions"][0]["determinism"]), (expected, expected))
                rows = convert.convert_artifact(art, "t")
                self.assertEqual((rows["Runs"][0]["Determinism"], rows["ReactionResults"][0]["Determinism"]),
                                 (expected, expected))

    def test_bounds_and_same_hash_do_not_override_the_states_full_run_id(self):
        art = write_artifact(self.tmp, variants=("drasi_lib",))
        folder = art / "drasi_lib"
        path = folder / f"final_reaction_state__{QUERY}.json"
        state = json.loads(path.read_text())
        state["id"] = {"test_reaction_id": QUERY,
                       "test_run_id": {"test_repo_id": "repo", "test_id": "test", "test_run_id": "now"}}
        write_json(path, state)
        write_json(folder / "determinism_verdict.json",
                   {"test_run_id": "repo.test.run", "results": {QUERY: {"passed": True, "actual": "ef"}}})
        public = public_summary(folder)
        self.assertEqual((public["reactions"][0]["records"], public["determinism"]), (100, "not_applicable"))
        row, = convert.convert_artifact(art, "t")["ReactionResults"]
        self.assertEqual((row["StartTime"], row["Determinism"]), (None, "not_applicable"))

    def test_overlapping_cache_entries_without_logger_identity_are_ambiguous(self):
        art = write_artifact(self.tmp, variants=("http_standard",))
        folder = art / "http_standard"
        (art / "suite-results.jsonl").unlink()
        path = next(folder.rglob("performance_metrics/*.json"))
        write_json(path.with_name("other.json"), {**json.loads(path.read_text()), "record_count": 1234})
        self.assertEqual(public_summary(folder)["totals"], {"records": 100})
        total, = convert.convert_artifact(art, "t")["ReactionResults"]
        self.assertIsNone(total["StartTime"])

    def test_measured_zero_totals_are_not_missing_counts(self):
        art = write_artifact(self.tmp, variants=("http_standard",))
        folder = art / "http_standard"
        write_json(folder / f"final_reaction_state__{QUERY}.json", {"reaction_observer": {"status": "Stopped"}})
        path = next(folder.rglob("performance_metrics/*.json"))
        payload = json.loads(path.read_text())
        for count in (0, None):
            with self.subTest(count=count):
                write_json(path, {**payload, "record_count": count})
                totals = public_summary(folder)["totals"]
                run, = convert.convert_artifact(art, "t")["Runs"]
                self.assertEqual(run["TotalRecords"], count)
                self.assertIsNone(run["TotalRecordsPerSec"])
                self.assertEqual(totals, {"duration_s": 10.0, **({"records": 0, "records_per_sec": 0.0}
                                                                 if count == 0 else {})})

    def test_missing_reaction_count_cannot_make_a_partial_sum_a_measured_zero(self):
        art = write_artifact(self.tmp, variants=("drasi_lib",))
        folder = art / "drasi_lib"
        path = next(folder.rglob("performance_metrics/*.json"))
        write_json(path, {**json.loads(path.read_text()), "record_count": 0})
        write_json(folder / "final_reaction_state__building-comfort-floor-agg.json", {"reaction_observer": {"status": "Error"}})
        self.assertNotIn("records", public_summary(folder).get("totals", {}))
        run, = convert.convert_artifact(art, "t")["Runs"]
        self.assertIsNone(run["TotalRecords"])
        self.assertIsNone(run["TotalRecordsPerSec"])

    def test_total_rate_requires_a_valid_interval_for_every_reaction(self):
        art = write_artifact(self.tmp, variants=("drasi_lib",))
        folder = art / "drasi_lib"
        for start, end, rate in [(None, None, None), (START, None, None), (None, START, None),
                                 (START + 1, START, None), (True, START, None),
                                 (START - 10**9, START + 11 * 10**9, 12.5)]:
            with self.subTest(start=start, end=end):
                write_json(folder / "final_reaction_state__building-comfort-floor-agg.json", {"reaction_observer": {
                    "status": "Stopped", "result_summary": {"reaction_invocation_count": 50},
                    "logger_results": [{"logger_name": "PerformanceMetrics",
                                        "summary": {"start_time_ns": start, "end_time_ns": end}}]}})
                expected = {"records": 150}
                if rate is not None:
                    expected.update(duration_s=12, records_per_sec=rate)
                self.assertEqual(public_summary(folder)["totals"], expected)
                run, = convert.convert_artifact(art, "t")["Runs"]
                self.assertEqual((run["TotalRecords"], run["TotalRecordsPerSec"]), (150, None))

    def test_empty_measured_interval_has_zero_duration_but_no_wall_clock_rate(self):
        art = write_artifact(self.tmp, variants=("http_standard",))
        folder = art / "http_standard"
        path = next(folder.rglob("performance_metrics/*.json"))
        write_json(path, {**json.loads(path.read_text()), "record_count": 0, "end_time_ns": START,
                          "duration_ns": 0, "records_per_second": 0.0, "bootstrap": None})
        public = public_summary(folder)
        self.assertEqual(public["totals"], {"records": 0, "duration_s": 0.0})
        self.assertEqual(public["reactions"][0]["records_per_sec"], 0.0)
        total, = convert.convert_artifact(art, "t")["ReactionResults"]
        self.assertEqual((total["DurationS"], total["RecordsPerSec"]), (0.0, 0.0))

    def test_unreadable_optional_meta_does_not_hide_measured_reactions(self):
        art = write_artifact(self.tmp, variants=("http_standard",))
        folder = art / "http_standard"
        (folder / "server_metrics/meta.json").write_bytes(b"\xff")
        self.assertEqual(public_summary(folder)["totals"]["records_per_sec"], 10.0)
        with redirect_stderr(io.StringIO()) as warnings:
            run, = convert.convert_artifact(art, "t")["Runs"]
        self.assertIn("meta.json", warnings.getvalue())
        self.assertIsNone(run["TotalRecordsPerSec"])

    def test_version_banner_stops_reading_at_the_first_match(self):
        folder = write_artifact(self.tmp) / "http_standard"
        (folder / "logs").mkdir()
        (folder / "logs/drasi-server.log").touch()

        class Banner(io.StringIO):
            def read(self, *args):
                raise AssertionError("read the whole log")

            def __next__(self):
                line = super().__next__()
                if line.startswith("after"):
                    raise AssertionError("read past the banner")
                return line

        with patch.object(Path, "open", return_value=Banner("startup\n  Version: 1.2.3 \nafter\n")):
            self.assertEqual(convert.emit_summary.find_server_version(folder), "1.2.3")

    def test_metrics_keep_the_final_partial_second_but_not_the_next_run(self):
        art = write_artifact(self.tmp, variants=("http_standard",))
        path = next(art.rglob("performance_metrics/*.json"))
        current = json.loads(path.read_text())
        # The suite's completed_at is 17:48:41Z, truncated by the shell.
        end = START + 13_000_000_000  # 17:48:42Z
        write_json(path, {**current, "end_time_ns": end - 1, "record_count": 123})
        write_json(path.with_name("next.json"), {
            **current, "timestamp": "2026-12-02T17:48:43Z", "start_time_ns": end, "end_time_ns": end,
            "record_count": 999,
        })
        self.assertEqual(convert.convert_artifact(art, "t")["Runs"][0]["TotalRecords"], 123)

    def test_driver_bounds_narrow_the_suite_envelope(self):
        art = write_artifact(self.tmp, variants=("http_standard",))
        folder = art / "http_standard"
        (folder / "server_metrics/meta.json").unlink()
        (folder / "server_metrics/events.jsonl").write_text(json.dumps({"t": START / 1e9 - 1, "event": "load_started"}))
        path = next(art.rglob("performance_metrics/*.json"))
        current = json.loads(path.read_text())
        write_json(path.with_name("older.json"), {
            **current, "timestamp": "2026-12-02T18:00:00Z", "record_count": 777,
            "start_time_ns": START - 3_000_000_000, "end_time_ns": START - 2_000_000_000,
        })
        self.assertEqual(convert.convert_artifact(art, "t")["Runs"][0]["TotalRecords"], 100)
        self.assertEqual(public_summary(folder)["totals"], {"records": 100, "records_per_sec": 10.0, "duration_s": 10.0})

    def test_typed_columns_drop_invalid_values_and_keep_effective_query_selection(self):
        art = write_artifact(self.tmp, variants=("http_standard",))
        sm = art / "http_standard/server_metrics"
        meta = json.loads((sm / "meta.json").read_text())
        meta.update(telemetry_profile=float("nan"), drasi_server={"version": "built-version"})
        meta["config"].update(queries="building-comfort building-comfort-floor-agg", tracing="true")
        write_json(sm / "meta.json", meta)
        write_json(art / "environment-metadata.json", {"hardware": {"cpu_model": [], "cpu_count": True}})
        run = convert.convert_artifact(art, "t")["Runs"][0]
        self.assertEqual(run["ServerVersion"], "built-version")
        self.assertEqual(run["Config"]["queries"], ["building-comfort"])
        for field in ("Tracing", "TelemetryProfile", "CpuModel", "CpuCount"):
            self.assertIsNone(run[field], field)
        json.dumps(run, allow_nan=False)

    def test_missing_labels_raises(self):
        art = write_artifact(self.tmp)
        (art / "workflow-labels.json").unlink()
        with self.assertRaises(convert.MissingLabels):
            convert.convert_artifact(art, "t")

    def test_read_failure_on_existing_labels_is_not_legacy(self):
        art = write_artifact(self.tmp)
        for error in (PermissionError, FileNotFoundError):
            with self.subTest(error=error), patch.object(Path, "read_text", side_effect=error("PRIVATE")):
                with self.assertRaises(ValueError) as err:
                    next(convert.iter_artifact_rows(art, "t"))
                self.assertNotIsInstance(err.exception, convert.MissingLabels)
                self.assertNotIn("PRIVATE", str(err.exception))

    def test_malformed_labels_are_errors_without_disclosing_values(self):
        art = write_artifact(self.tmp)
        path = art / "workflow-labels.json"
        good = json.loads(path.read_text())
        for field, invalid in [("schema_version", 2), ("schema_version", True), ("run_id", None),
                               ("run_id", ""), ("run_attempt", False), ("run_attempt", 0), ("vm_size", "a/b"),
                               ("variants", []), ("variants", {}), ("variants", ["http_standard", "../PRIVATE"]),
                               ("variants", ["PRIVATE"]), ("variants", ["drasi_lib", "drasi_lib"]),
                               ("inputs", []), ("queries", "building-comfort")]:
            with self.subTest(field=field, invalid=invalid):
                write_json(path, {**good, field: invalid})
                with self.assertRaises(ValueError) as err:
                    next(convert.iter_artifact_rows(art, "t"))
                self.assertNotIsInstance(err.exception, convert.MissingLabels)
                self.assertNotIn("PRIVATE", str(err.exception))
        path.write_text("{PRIVATE")
        with self.assertRaises(ValueError) as err:
            convert.convert_artifact(art, "t")
        self.assertNotIsInstance(err.exception, convert.MissingLabels)

    def test_supported_variant_cannot_escape_artifact_via_link(self):
        art = write_artifact(self.tmp, present=("drasi_lib",))
        elsewhere = art.parent / "elsewhere"
        elsewhere.mkdir()
        (art / "http_standard").symlink_to(elsewhere, target_is_directory=True)
        with self.assertRaises(ValueError):
            convert.convert_artifact(art, "t")

    def test_invalid_optional_stats_do_not_contaminate_other_rows(self):
        art = write_artifact(self.tmp)
        sm = art / "http_standard/server_metrics"
        write_json(sm / "summary.json", {"process": {"bad": float("nan"), "flag": True, "ok": 0},
                                        "histograms": {"missing": None}, "coverage": {"gaps": None}})
        perf = next((art / "http_standard").rglob("performance_metrics/*.json"))
        payload = json.loads(perf.read_text())
        write_json(perf, {**payload, "records_per_second": float("inf"), "bootstrap": None})
        rows = convert.convert_artifact(art, "t")
        json.dumps(rows, allow_nan=False)
        self.assertEqual([(r["Stat"], r["Value"]) for r in rows["RunMetrics"]], [("ok", 0)])
        total, = [r for r in rows["ReactionResults"] if r["RunKey"] == SERVER]
        self.assertIsNone(total["RecordsPerSec"])

    def test_every_row_has_only_contract_columns(self):
        rows = convert.convert_artifact(write_artifact(self.tmp, tracing=True), "t")
        self.assertEqual(set(rows), set(TABLES))
        for table, items in rows.items():
            allowed = {name for name, _ in TABLES[table]}
            self.assertTrue(items, table)
            for row in items:
                self.assertLessEqual(set(row), allowed, table)

    def test_per_query_rate_uses_the_source_summary(self):
        art = write_artifact(self.tmp)  # drasi_lib + http_standard; reaction EndTime = START + 10 s
        for variant in ("drasi_lib", "http_standard"):
            for cache in ("test_data_cache", "test_data_cache/test_runs/repo.test.run"):  # identical copies
                write_source_summary(art / variant, start_ns=START - 500_000_000,
                                     end_ns=START + 9_500_000_000, cache=cache)
        rows = convert.convert_artifact(art, "t")
        for key in (SERVER, LIB):
            with self.subTest(key=key):
                total = next(r for r in rows["ReactionResults"]
                             if r["RunKey"] == key and r["ReactionId"] == QUERY and r["Phase"] == "total")
                self.assertEqual((total["SourceChanges"], total["SourceStartTime"], total["ChangesPerSec"]),
                                 (1050, iso_nanos(START - 500_000_000), 100.0))
                self.assertEqual(total["RecordsPerSec"], 10.0)
                for phase in (r for r in rows["ReactionResults"] if r["RunKey"] == key and r["Phase"] != "total"):
                    self.assertEqual((phase["SourceChanges"], phase["SourceStartTime"], phase["ChangesPerSec"]),
                                     (None, None, None))
        run = by_key(rows["Runs"], SERVER)
        self.assertEqual((run["TotalRecordsPerSec"], run["SchemaVersion"]), (None, 2))
        self.assertEqual(public_summary(art / "http_standard")["totals"]["records_per_sec"], 10.0)  # public unchanged

    def test_per_query_rate_needs_one_current_source_summary(self):
        ok = dict(start_ns=START - 500_000_000, end_ns=START + 9_500_000_000)
        cases = {
            "none": [],
            "stale": [dict(start_ns=START - 3_600 * 10**9, end_ns=START - 3_590 * 10**9)],
            "other run": [dict(ok, run_id="repo.test.other")],
            "two sources": [ok, dict(ok, source="weather-db")],
            "malformed": [dict(ok, events="1060")],
            "skipped > events": [dict(ok, events=5, skipped=10)],
            "end before source start": [dict(start_ns=START + 11 * 10**9, end_ns=START + 11_500_000_000)],
        }
        for i, (name, summaries) in enumerate(cases.items()):
            with self.subTest(name):
                art = write_artifact(self.tmp.parent / f"case{i}", variants=("http_standard",))
                for kw in summaries:
                    write_source_summary(art / "http_standard", **kw)
                rows = convert.convert_artifact(art, "t")
                total = next(r for r in rows["ReactionResults"] if r["Phase"] == "total")
                self.assertEqual((total["SourceChanges"], total["SourceStartTime"], total["ChangesPerSec"]),
                                 (None, None, None))
                self.assertEqual(len(rows["Runs"]), 1)
