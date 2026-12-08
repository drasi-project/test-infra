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


def summary(res):
    with tempfile.TemporaryDirectory() as tmp:
        Path(tmp, "nexmark_v1_result.json").write_text(json.dumps(res))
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


if __name__ == "__main__":
    unittest.main()
