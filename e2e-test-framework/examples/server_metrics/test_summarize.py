import gzip
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import summarize

SUMMARIZE = str(Path(__file__).with_name("summarize.py"))
MIB = 1048576


def process_body(cpu, rss_mib, start, threads=10, fds=20, extra=""):
    body = (
        "# TYPE process_cpu_seconds_total counter\n"
        f"process_cpu_seconds_total {cpu}\n"
        "# TYPE process_resident_memory_bytes gauge\n"
        f"process_resident_memory_bytes {rss_mib * MIB}\n"
        "# TYPE process_threads gauge\n"
        f"process_threads {threads}\n"
        "# TYPE process_open_fds gauge\n"
        f"process_open_fds {fds}\n"
    )
    if start is not None:
        body += f"# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds {start}\n"
    return body + extra


def ok(t, body):
    return {"t": t, "ok": True, "status": 200, "error": None, "duration_ms": 1.0, "body": body}


def failed(t):
    return {"t": t, "ok": False, "status": None, "error": "ConnectionRefusedError: refused", "duration_ms": 0.4}


def steady(times, start=1000):
    """One lifetime using 0.5 cores and 100 MiB throughout."""
    return [ok(t, process_body(cpu=0.5 * (t - start), rss_mib=100, start=start)) for t in times]


class Run:
    """A run's artifact folder: server_metrics/ next to test_data_cache/."""

    def __init__(self, root):
        self.root = Path(root)
        self.dir = self.root / "server_metrics"
        self.dir.mkdir(parents=True)

    def samples(self, records, gz=False, tail=""):
        text = "".join(json.dumps(r) + "\n" for r in records) + tail
        if gz:
            with gzip.open(self.dir / "samples.jsonl.gz", "wt") as out:
                out.write(text)
        else:
            (self.dir / "samples.jsonl").write_text(text)

    def events(self, *events):
        (self.dir / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))

    def perf(self, reaction, start, end, records):
        folder = self.root / "test_data_cache/test_runs/run/reactions" / reaction / "output_log/performance_metrics"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"performance_metrics_{int(start)}.json").write_text(json.dumps({
            "test_run_reaction_id": f"repo.test.run.{reaction}",
            "start_time_ns": int(start * 1e9), "end_time_ns": int(end * 1e9),
            "duration_ns": int((end - start) * 1e9), "record_count": records,
        }))

    def summary(self):
        return summarize.build_summary(self.dir)


def window_of(summary):
    keys = ("start", "end", "seconds", "start_source", "end_source", "approximate")
    return {k: summary["window"][k] for k in keys}


class SummaryTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.run = Run(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_reports_process_numbers_over_the_load_window(self):
        rss = {1002: 100, 1004: 100, 1006: 100, 1008: 100, 1010: 100,
               1012: 200, 1014: 200, 1016: 200, 1018: 200, 1020: 300}
        self.run.samples([
            ok(t, process_body(cpu=0.5 * (t - 1000), rss_mib=rss[t], start=1000, threads=15 if t == 1008 else 10))
            for t in range(1002, 1021, 2)
        ])
        self.run.events({"t": 1000.2, "event": "server_started", "pid": 11},
                        {"t": 1003.0, "event": "load_started"},
                        {"t": 1018.5, "event": "load_ended", "how": "marker"})
        self.run.perf("building-comfort", 1004.0, 1014.0, 100)
        self.run.perf("building-comfort-floor-agg", 1005.0, 1016.0, 50)

        summary = self.run.summary()

        self.assertEqual(window_of(summary), {
            "start": 1004.0, "end": 1016.0, "seconds": 12.0, "start_source": "first_reaction_record",
            "end_source": "last_reaction_stop", "approximate": False,
        })
        # RSS: 6 s at 100, a 2 s ramp to 200, 4 s at 200 -> 1700 MiB*s / 12 s.
        self.assertEqual(summary["process"], {
            "rss_peak_mib": 200.0, "rss_avg_mib": 141.7, "cpu_avg_cores": 0.5, "cpu_seconds": 6.0,
            "threads_peak": 15.0, "open_fds_peak": 20.0, "rss_peak_mib_whole_run": 300.0,
        })
        self.assertEqual(summary["coverage"]["lifetimes"], [
            {"process_start": 1000.0, "pid": 11, "first_ok_at": 1002, "last_ok_at": 1020, "samples": 10},
        ])

    def test_a_crash_restart_starts_a_new_lifetime_instead_of_a_negative_delta(self):
        samples = [ok(t, process_body(cpu=0.5 * (t - 1000), rss_mib=100, start=1000)) for t in range(1002, 1011, 2)]
        samples += [failed(1012), failed(1014)]
        samples += [ok(t, process_body(cpu=1.0 * (t - 1013), rss_mib=50, start=1013)) for t in range(1016, 1025, 2)]
        self.run.samples(samples)
        self.run.events({"t": 1000.1, "event": "server_started", "pid": 11},
                        {"t": 1003.0, "event": "load_started"},
                        {"t": 1011.0, "event": "crash_sigkill", "pid": 11},
                        {"t": 1013.0, "event": "server_restarted", "pid": 22},
                        {"t": 1015.5, "event": "server_healthy"},
                        {"t": 1030.0, "event": "load_ended", "how": "settle", "last_change_at": 1022})
        # Settle stops the run long after the last change, so the stop time is not the end.
        self.run.perf("building-comfort", 1004.0, 1031.0, 80)

        summary = self.run.summary()

        self.assertEqual(window_of(summary), {
            "start": 1004.0, "end": 1022.0, "seconds": 18.0, "start_source": "first_reaction_record",
            "end_source": "settle_last_change", "approximate": True,
        })
        # Old process: 3 CPU-s over [1004, 1010]; new one: 9 CPU-s from its start
        # at 1013 to 1022; the 3 s it was down count for neither.
        self.assertEqual(summary["process"]["cpu_avg_cores"], 0.8)
        self.assertEqual(summary["process"]["cpu_seconds"], 12.0)
        self.assertEqual(summary["process"]["rss_avg_mib"], 75.0)
        coverage = summary["coverage"]
        self.assertEqual((coverage["attempts"], coverage["ok"], coverage["failed"]), (12, 10, 2))
        self.assertEqual(coverage["gaps"], [{"start": 1010, "end": 1016, "seconds": 6.0, "failed_attempts": 2}])
        self.assertEqual([(life["process_start"], life["pid"]) for life in coverage["lifetimes"]],
                         [(1000.0, 11), (1013.0, 22)])
        self.assertEqual(summary["crash"], {
            "sigkill_at": 1011.0, "killed_pid": 11, "last_ok_scrape_before": 1010,
            "first_failed_scrape_after": 1012, "first_ok_scrape_after": 1016,
            "server_restarted_at": 1013.0, "server_healthy_at": 1015.5,
            "new_process_start": 1013.0, "metrics_gap_s": 6.0,
        })

    def test_failed_scrapes_inside_a_lifetime_are_interpolated_across(self):
        records = steady([1002, 1004]) + [failed(1006), failed(1008)] + steady([1010, 1012])
        self.run.samples(records)
        self.run.perf("building-comfort", 1003.0, 1011.0, 10)

        summary = self.run.summary()

        self.assertEqual(summary["process"]["cpu_avg_cores"], 0.5)
        self.assertEqual(summary["coverage"]["gaps"],
                         [{"start": 1004, "end": 1010, "seconds": 6.0, "failed_attempts": 2}])
        self.assertEqual(len(summary["coverage"]["lifetimes"]), 1)

    def test_a_scrape_missing_the_process_start_stays_in_its_lifetime(self):
        records = steady(range(1002, 1013, 2))
        records[2] = ok(1006, process_body(cpu=3.0, rss_mib=100, start=None))
        self.run.samples(records)
        self.run.perf("building-comfort", 1004.0, 1012.0, 10)

        summary = self.run.summary()

        self.assertEqual(len(summary["coverage"]["lifetimes"]), 1)
        self.assertEqual(summary["process"]["cpu_avg_cores"], 0.5)

    def test_window_falls_back_to_driver_events_without_reaction_metrics(self):
        self.run.samples(steady(range(1002, 1021, 2)))
        self.run.events({"t": 1003.0, "event": "load_started"},
                        {"t": 1015.0, "event": "load_ended", "how": "timeout"})

        summary = self.run.summary()

        self.assertEqual(window_of(summary), {
            "start": 1003.0, "end": 1015.0, "seconds": 12.0, "start_source": "load_started",
            "end_source": "load_ended", "approximate": True,
        })
        self.assertEqual(summary["process"]["cpu_avg_cores"], 0.5)

    def test_ignores_reaction_metrics_left_over_from_earlier_runs(self):
        self.run.samples(steady(range(1002, 1021, 2)))
        self.run.perf("building-comfort", 500.0, 600.0, 10)
        self.run.perf("building-comfort", 1004.0, 1016.0, 10)

        self.assertEqual((self.run.summary()["window"]["start"], self.run.summary()["window"]["end"]),
                         (1004.0, 1016.0))

    def test_a_series_that_appears_mid_run_counts_from_zero(self):
        events = {1010: 30, 1012: 40, 1014: 50, 1016: 60}
        self.run.samples([
            ok(t, process_body(cpu=0.5 * (t - 1000), rss_mib=100, start=1000, extra=(
                "# TYPE drasi_query_events_processed counter\n"
                f'drasi_query_events_processed{{query_id="q",phase="steady"}} {events[t]}\n'
            ) if t in events else ""))
            for t in range(1002, 1019, 2)
        ])
        self.run.perf("building-comfort", 1004.0, 1016.0, 10)

        counter = self.run.summary()["counters"]["drasi_query_events_processed"]

        self.assertEqual([series["increase"] for series in counter], [60.0])

    def test_histograms_gauges_and_counters_carry_component_names(self):
        info = (
            "# TYPE drasi_component_info gauge\n"
            'drasi_component_info{component_id="q-id",component_kind="query",component_name="building-comfort"} 1\n'
            'drasi_component_info{component_id="r-id",component_kind="reaction",component_name="building-comfort-out"} 1\n'
            'drasi_component_info{component_id="s-id",component_kind="source",component_name="facilities-db"} 1\n'
            "# TYPE drasi_queue_edge_info gauge\n"
            'drasi_queue_edge_info{queue_id="queue-1",from_component_id="s-id",to_component_id="q-id"} 1\n'
        )

        def drasi(engine, engine_sum, op, results, depth):
            lines = ["# TYPE drasi_query_engine_duration histogram"]
            for le, count in zip(("0.001", "0.005", "0.01", "0.05", "+Inf"), engine):
                lines.append(f'drasi_query_engine_duration_bucket{{query_id="q-id",phase="steady",le="{le}"}} {count}')
            lines.append(f'drasi_query_engine_duration_sum{{query_id="q-id",phase="steady"}} {engine_sum}')
            lines.append(f'drasi_query_engine_duration_count{{query_id="q-id",phase="steady"}} {engine[-1]}')
            lines.append("# TYPE drasi_component_operation_duration histogram")
            for le, count in zip(("0.1", "1", "+Inf"), op):
                lines.append(f'drasi_component_operation_duration_bucket{{component_id="r-id",operation="handle",le="{le}"}} {count}')
            lines.append(f'drasi_component_operation_duration_sum{{component_id="r-id",operation="handle"}} 500')
            lines.append(f'drasi_component_operation_duration_count{{component_id="r-id",operation="handle"}} {op[-1]}')
            lines.append("# TYPE drasi_query_results_emitted counter")
            lines.append(f'drasi_query_results_emitted{{query_id="q-id",change_kind="added"}} {results}')
            lines.append("# TYPE drasi_queue_depth gauge")
            lines.append(f'drasi_queue_depth{{queue_id="queue-1"}} {depth}')
            return info + "\n".join(lines) + "\n"

        before = drasi((5, 5, 5, 5, 5), 0.01, (0, 0, 0), 5, 0)
        self.run.samples([
            ok(1002, process_body(0.0, 100, 1000, extra=before)),
            ok(1011, process_body(0.0, 100, 1000, extra=drasi((5, 5, 5, 5, 5), 0.01, (0, 0, 0), 5, 40))),
            ok(1020, process_body(0.0, 100, 1000, extra=drasi((15, 65, 95, 105, 105), 0.51, (0, 10, 100), 105, 10))),
        ])
        self.run.perf("building-comfort", 1002.0, 1020.0, 100)

        summary = self.run.summary()

        engine, = summary["histograms"]["drasi_query_engine_duration"]
        self.assertEqual(engine["names"], {"query_name": "building-comfort"})
        self.assertEqual((engine["count"], engine["sum"], engine["mean"]), (100.0, 0.5, 0.005))
        # Bucket increases 10/60/90/100/100: interpolate inside the bucket holding each rank.
        self.assertAlmostEqual(engine["p50"], 0.0042, places=9)
        self.assertAlmostEqual(engine["p90"], 0.01, places=9)
        self.assertAlmostEqual(engine["p99"], 0.046, places=9)
        self.assertEqual(engine["quantiles_capped"], [])

        operation, = summary["histograms"]["drasi_component_operation_duration"]
        self.assertEqual(operation["names"], {"component_name": "building-comfort-out"})
        # 90 of 100 observations are above the top finite edge (1 s).
        self.assertEqual((operation["p50"], operation["p99"]), (1.0, 1.0))
        self.assertEqual(operation["quantiles_capped"], ["p50", "p90", "p99"])

        emitted, = summary["counters"]["drasi_query_results_emitted"]
        self.assertEqual((emitted["increase"], emitted["names"]), (100.0, {"query_name": "building-comfort"}))

        depth, = summary["gauges"]["drasi_queue_depth"]
        self.assertEqual(depth["names"], {"queue_edges": ["facilities-db -> building-comfort"]})
        self.assertEqual((depth["peak"], depth["avg"]), (40.0, 22.5))
        self.assertNotIn("drasi_component_info", summary["gauges"])

    def test_reads_gzipped_and_cut_off_samples(self):
        for gz, tail in ((True, ""), (False, '{"t": 1022, "ok": tr')):
            with self.subTest(gz=gz), tempfile.TemporaryDirectory() as tmp:
                run = Run(tmp)
                run.samples(steady(range(1002, 1021, 2)), gz=gz, tail=tail)
                run.perf("building-comfort", 1004.0, 1016.0, 10)

                self.assertEqual(run.summary()["process"]["cpu_avg_cores"], 0.5)

    def test_still_summarizes_when_the_server_never_answered(self):
        self.run.samples([failed(t) for t in (1002, 1004, 1006)])
        self.run.events({"t": 1001.0, "event": "server_started", "pid": 11})

        summary = self.run.summary()

        self.assertIsNone(summary["window"])
        self.assertIsNone(summary["process"]["cpu_avg_cores"])
        self.assertIsNone(summary["process"]["rss_peak_mib_whole_run"])
        self.assertEqual((summary["coverage"]["attempts"], summary["coverage"]["ok"]), (3, 0))


class CliTest(unittest.TestCase):
    def test_writes_summary_json_using_reaction_metrics_next_to_the_folder(self):
        with tempfile.TemporaryDirectory() as tmp:
            run = Run(tmp)
            run.samples(steady(range(1002, 1021, 2)))
            run.perf("building-comfort", 1004.0, 1016.0, 10)
            (run.dir / "meta.json").write_text(json.dumps({"scenario": "building_comfort", "variant": "http_standard"}))

            subprocess.run([sys.executable, SUMMARIZE, str(run.dir)], check=True, capture_output=True)

            written = json.loads((run.dir / "summary.json").read_text())
        self.assertEqual((written["window"]["start"], written["window"]["end"]), (1004.0, 1016.0))
        self.assertEqual(written["labels"], {"scenario": "building_comfort", "variant": "http_standard"})


if __name__ == "__main__":
    unittest.main()
