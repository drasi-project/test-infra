import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

WRITE_SUMMARY = str(Path(__file__).with_name("write_summary.py"))


def result(received_count, received_sum=7, passed=False, query="q0"):
    return {
        "query": query,
        "passed": passed,
        "failure": None if passed else "timed out after 120s sending events",
        "state": "memory",
        "events": 1000,
        "marker_events": 1,
        "results": 920,
        "seed": 0,
        "generators": 1,
        "generator_version": "0.1.0",
        "loader_version": "0.1.0",
        "throughput_eps": None,
        "timings": {"elapsed_s": None, "ingest_s": None, "drain_s": None},
        "delivery": {"calls": 3, "items_min": 1, "items_avg": 2.0, "items_max": 4},
        "loader": {"prepare_s": 0.01, "encoded_bytes": 1048576, "cpu_s_in_window": None,
                   "max_rss_bytes": 1048576},
        "expected_digest": {"count": 920, "sum": 7},
        "received_digest": {"count": received_count, "sum": received_sum},
    }


def passed_run(query="q0", loader_cpu=1.0):
    res = result(920, passed=True, query=query)
    res["throughput_eps"] = 4000.0
    res["timings"] = {"elapsed_s": 25.0, "ingest_s": 22.0, "drain_s": 3.0}
    res["loader"]["cpu_s_in_window"] = loader_cpu
    return res


def server_metrics(query="q0", queue_avg=9400.0, queue_peak=10000.0):
    """A server_metrics/summary.json as summarize.py writes it."""
    def histogram(name_labels, labels, mean):
        return {"labels": labels, "names": name_labels, "count": 100000.0, "mean": mean}

    query_labels = {"component_kind": "query", "component_id": "c1"}
    return {
        "window": {"seconds": 25.0, "start_source": "a", "end_source": "b"},
        "process": {"cpu_avg_cores": 1.7, "rss_peak_mib": 490.0},
        "histograms": {
            "drasi_component_operation_duration": [
                histogram({"component_name": query}, {**query_labels, "operation": "transform"}, 183.5e-6),
                histogram({"component_name": query}, {**query_labels, "operation": "confirm_outputs"}, 55.4e-6),
                histogram({"component_name": "__internal/c1/input/0"},
                          {"component_kind": "source", "operation": "next"}, 32.0e-6),
                histogram({"component_name": "other"}, {**query_labels, "operation": "transform"}, 1.0),
            ],
            "drasi_query_engine_duration": [
                histogram({"component_name": query, "query_name": query}, {"component_kind": "query"}, 31.3e-6),
            ],
        },
        "gauges": {
            "drasi_queue_depth": [
                {"labels": {"queue_id": "edge:out"}, "names": {"queue_edges": [f"{query} -> results"]},
                 "peak": 1.0, "avg": 0.2},
                {"labels": {"queue_id": "resource:query-inputs/x"},
                 "names": {"queue_edges": [f"input/0 -> {query}", f"scheduled -> {query}"]},
                 "peak": queue_peak, "avg": queue_avg},
            ],
        },
    }


def summary(res, metrics=None):
    with tempfile.TemporaryDirectory() as tmp:
        Path(tmp, "nexmark_v1_result.json").write_text(json.dumps(res))
        if metrics is not None:
            Path(tmp, "server_metrics").mkdir()
            Path(tmp, "server_metrics", "summary.json").write_text(json.dumps(metrics))
        subprocess.run([sys.executable, WRITE_SUMMARY, "--artifacts", tmp, "--interval", "0.25"],
                       check=True)
        return Path(tmp, "summary.md").read_text()


def correctness_line(res):
    return next(line for line in summary(res).splitlines() if line.startswith("- **Correctness:**"))


class CorrectnessLine(unittest.TestCase):
    def test_incomplete_run_is_not_called_a_digest_mismatch(self):
        line = correctness_line(result(received_count=150, received_sum=3))
        self.assertIn("incomplete", line)
        self.assertIn("150 of 920", line)
        self.assertNotIn("DOES NOT match", line)

    def test_complete_run_with_matching_digest(self):
        line = correctness_line(result(received_count=920, passed=True))
        self.assertIn("920 of 920", line)
        self.assertIn("digest matches", line)

    def test_complete_run_with_altered_rows_is_a_mismatch(self):
        line = correctness_line(result(received_count=920, received_sum=8))
        self.assertIn("DOES NOT match", line)


class PerQuery(unittest.TestCase):
    def test_title_names_the_query(self):
        self.assertTrue(summary(result(920, passed=True, query="q2")).startswith(
            "# Nexmark V1-derived q2: PASS (state: memory)"))

    def test_q4_and_q8_list_their_deviations(self):
        q4 = summary(result(5, passed=True, query="q4"))
        self.assertIn("`AUCTION`", q4)
        self.assertNotIn("TUMBLE", q4)
        self.assertIn("when the window closes", summary(result(5, passed=True, query="q8")))

    def test_only_that_querys_deviations_are_listed(self):
        q1 = summary(result(920, passed=True, query="q1"))
        self.assertIn("DECIMAL(23, 3)", q1)
        self.assertNotIn("SELLER", q1)
        q3 = summary(result(920, passed=True, query="q3"))
        self.assertIn("SELLER", q3)
        self.assertNotIn("DECIMAL", q3)
        for text in (q1, q3):
            self.assertIn("end marker", text)


class Deviations(unittest.TestCase):
    def test_every_summary_names_its_own_query_and_lists_the_probe(self):
        text = summary(result(920, passed=True, query="q2"))
        methodology = text.split("## Methodology")[1]
        self.assertNotIn("q0", methodology)
        self.assertIn("warm-up probe", methodology)


class WhereTheTimeWent(unittest.TestCase):
    def test_per_event_stage_times_and_drasi_bottleneck(self):
        text = summary(passed_run(), server_metrics())
        self.assertIn("## Where the time went", text)
        self.assertIn("| Time per event (1 / throughput) | 250.0 |", text)
        self.assertIn("| Query processing (`transform`) | 183.5 |", text)
        self.assertIn("| … of which the query engine | 31.3 |", text)
        self.assertIn("| Confirming delivery (`confirm_outputs`) | 55.4 |", text)
        self.assertIn("**Bottleneck:** Drasi.", text)
        self.assertIn("9,400 of its peak 10,000", text)
        self.assertIn("4% of a core", text)

    def test_a_queue_that_isnt_full_is_not_called_a_drasi_bottleneck(self):
        text = summary(passed_run(), server_metrics(queue_avg=300.0))
        self.assertIn("**Bottleneck:** not established", text)
        self.assertNotIn("**Bottleneck:** Drasi.", text)

    def test_a_busy_loader_is_not_called_a_drasi_bottleneck(self):
        text = summary(passed_run(loader_cpu=22.0), server_metrics())
        self.assertIn("**Bottleneck:** not established", text)

    def test_no_diagnosis_without_metrics_or_a_completed_run(self):
        self.assertNotIn("Where the time went", summary(passed_run()))
        self.assertNotIn("Where the time went", summary(result(150), server_metrics()))

    def test_the_querys_own_components_are_used(self):
        text = summary(passed_run(query="q3"), server_metrics(query="q3"))
        self.assertIn("| Query processing (`transform`) | 183.5 |", text)


if __name__ == "__main__":
    unittest.main()
