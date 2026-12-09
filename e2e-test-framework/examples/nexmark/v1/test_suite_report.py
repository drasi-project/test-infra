import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SUITE_REPORT = str(Path(__file__).with_name("suite_report.py"))


def add_run(suite, name, query, state, eps, cores, rss=400.0, passed=True, failure=None):
    run = Path(suite, name)
    (run / "server_metrics").mkdir(parents=True)
    (run / "nexmark_v1_result.json").write_text(json.dumps({
        "query": query, "state": state, "events": 100000, "passed": passed, "failure": failure,
        "throughput_eps": eps if passed else None,
        "timings": {"elapsed_s": 100000 / eps if passed else None},
    }))
    (run / "server_metrics" / "summary.json").write_text(json.dumps({
        "labels": {"drasi_server": {"version": "drasi-server 0.2.4", "sha": "390f4a49a957"},
                   "runner": "local-darwin-arm64"},
        "process": {"cpu_avg_cores": cores, "rss_peak_mib": rss},
    }))


def report(build):
    with tempfile.TemporaryDirectory() as suite:
        build(suite)
        subprocess.run([sys.executable, SUITE_REPORT, suite], check=True, capture_output=True)
        return Path(suite, "suite.md").read_text()


def row(text, query, state):
    return next(line for line in text.splitlines() if line.startswith(f"| {query} | {state} |"))


class SuiteReport(unittest.TestCase):
    def test_repeats_are_summarised_by_median_and_spread(self):
        def build(suite):
            for i, eps in enumerate([4000.0, 4100.0, 3900.0]):
                add_run(suite, f"q0-memory-{i + 1}", "q0", "memory", eps, cores=2.0, rss=490.0 + i)
        line = row(report(build), "q0", "memory")
        self.assertIn("| 3 of 3 |", line)
        self.assertIn("| 4,000 (3,900–4,100) |", line)
        self.assertIn("| 5.0% |", line)
        self.assertIn("| 2.00 |", line)
        self.assertIn("| 2,000 |", line)
        self.assertIn("| 492.0 |", line)
        # Flink V1 q0: 155.02K events/s per core; 155,020 / 2,000 = 77.5.
        self.assertIn("| 155,020 | 77.5× |", line)

    def test_failed_runs_are_listed_and_left_out_of_the_statistics(self):
        def build(suite):
            add_run(suite, "q2-memory-1", "q2", "memory", 9500.0, cores=1.9)
            add_run(suite, "q2-memory-2", "q2", "memory", None, cores=0.1, passed=False,
                    failure="timed out after 600s waiting for the end marker's result")
        text = report(build)
        line = row(text, "q2", "memory")
        self.assertIn("| 1 of 2 |", line)
        self.assertIn("| 9,500 (9,500–9,500) |", line)
        self.assertIn("## Failed runs", text)
        self.assertIn("`q2-memory-2`: timed out after 600s", text)

    def test_a_run_that_stopped_before_writing_a_result_counts_as_failed(self):
        def build(suite):
            add_run(suite, "q3-memory-1", "q3", "memory", 11000.0, cores=2.0)
            Path(suite, "q3-memory-2", "logs").mkdir(parents=True)
        text = report(build)
        self.assertIn("| 1 of 2 |", row(text, "q3", "memory"))
        self.assertIn("`q3-memory-2`: no result", text)

    def test_states_are_reported_separately_and_queries_in_order(self):
        def build(suite):
            add_run(suite, "q8-memory-1", "q8", "memory", 10000.0, cores=2.0)
            add_run(suite, "q0-persistent-1", "q0", "persistent", 150.0, cores=0.6)
            add_run(suite, "q0-memory-1", "q0", "memory", 4000.0, cores=1.7)
        text = report(build)
        rows = [line for line in text.splitlines() if line.startswith("| q")]
        self.assertEqual([r.split(" | ")[0:2] for r in rows],
                         [["| q0", "memory"], ["| q0", "persistent"], ["| q8", "memory"]])
        self.assertIn("drasi-server 0.2.4", text)
        self.assertIn("146,140", row(text, "q8", "memory"))
        self.assertNotIn("## Failed runs", text)


if __name__ == "__main__":
    unittest.main()
