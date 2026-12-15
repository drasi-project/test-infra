import gzip
import io
import json
import tracemalloc
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import samples
import tables


def ok(t, body):
    return {"t": t, "ok": True, "status": 200, "duration_ms": 1.5, "body": body}


def cpu(value, start):
    return (
        "# TYPE process_cpu_seconds_total counter\n"
        f"process_cpu_seconds_total {value}\n"
        f"process_start_time_seconds {start}\n"
    )


def info(component_id, name, value=1):
    return f'drasi_component_info{{component_id="{component_id}",component_name="{name}"}} {value}\n'


def line(record):
    return json.dumps(record).encode() + b"\n"


class SamplesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(TemporaryDirectory(dir=".")))
        self.path = self.tmp / "samples.jsonl.gz"
        self.records = [
            ok(1001, cpu(1, 1000) + info("c1", "q1")),
            {"t": 1002, "ok": False, "error": "ConnectionRefusedError: refused", "duration_ms": 0.4},
            ok(1004, cpu(2, 1003)),
        ]
        self.store(self.records)

    def store(self, records):
        self.path.write_bytes(gzip.compress(b"".join(map(line, records))))

    def test_rows_per_scrape_across_gap_and_restart(self):
        metrics, _, scrapes = samples.sample_rows(self.path, "k")
        self.assertEqual([s["Ok"] for s in scrapes], [True, False, True])
        self.assertEqual(scrapes[0]["Status"], 200)
        self.assertEqual(scrapes[1], {
            "RunKey": "k", "Timestamp": tables.iso_seconds(1002), "Ok": False,
            "Status": None, "Error": "ConnectionRefusedError: refused", "DurationMs": 0.4,
        })
        counters = [r for r in metrics if r["Metric"] == "process_cpu_seconds_total"]
        self.assertEqual(counters, [
            {"RunKey": "k", "Timestamp": tables.iso_seconds(t), "ProcessStart": tables.iso_seconds(start),
             "Metric": "process_cpu_seconds_total", "Type": "counter", "Labels": {}, "Value": value}
            for t, start, value in [(1001, 1000, 1.0), (1004, 1003, 2.0)]
        ])
        component = next(r for r in metrics if r["Metric"] == "drasi_component_info")
        self.assertEqual(component["Type"], "untyped")
        self.assertEqual(component["Labels"], {"component_id": "c1", "component_name": "q1"})

    def test_missing_process_start_is_not_carried_forward(self):
        self.store([self.records[0], ok(1002, "queue_depth 0")])
        metrics, _, _ = samples.sample_rows(self.path, "k")
        self.assertIsNone(metrics[-1]["ProcessStart"])
        self.assertEqual(metrics[-1]["Value"], 0)

    def test_histograms_are_packed_by_family_and_labels_per_scrape(self):
        name = "drasi_query_engine_duration"
        header = f"# TYPE {name} histogram\n"
        self.store([ok(1001, header + cpu(1, 1000) + "\n".join([
            f'{name}_bucket{{le="+Inf",q="a"}} 4',
            f'{name}_sum{{q="b"}} 0',
            f'{name}_bucket{{le="0.01",q="a"}} 3',
            f'{name}_count{{q="a"}} 4',
            f'{name}_bucket{{q="a",le="0.001"}} 1',
            f'{name}_sum{{q="a"}} 0.02',
            '# TYPE retry_count gauge', 'retry_count 0',
        ])), ok(1004, header + f'{name}_count{{q="a"}} 7')])
        metrics, hist, _ = samples.sample_rows(self.path, "k")
        self.assertFalse(any(r["Metric"].startswith(name) for r in metrics))
        self.assertEqual(next(r["Type"] for r in metrics if r["Metric"] == "retry_count"), "gauge")
        self.assertEqual(hist[0], {
            "RunKey": "k", "Timestamp": tables.iso_seconds(1001), "ProcessStart": tables.iso_seconds(1000),
            "Metric": name, "Labels": {"q": "a"}, "Count": 4.0, "Sum": 0.02,
            "Buckets": [[0.001, 1.0], [0.01, 3.0], ["+Inf", 4.0]],
        })
        self.assertEqual([(h["Labels"], h["Count"], h["Sum"], h["Buckets"]) for h in hist[1:]], [
            ({"q": "b"}, None, 0.0, []), ({"q": "a"}, 7.0, None, []),
        ])

    def test_skips_non_finite_values_and_encodes_inf_bucket(self):
        self.store([ok(2, """# TYPE delay histogram
drasi_queue_depth NaN
process_start_time_seconds +Inf
too_cold -Inf
finite -2.5
delay_sum NaN
delay_count +Inf
delay_bucket{le="1"} -Inf
delay_bucket{le="+Inf"} 5""")])
        with redirect_stderr(io.StringIO()) as warnings:
            metrics, hist, scrapes = samples.sample_rows(self.path, "k")
        self.assertIn("non-finite sample values=6", warnings.getvalue())
        self.assertEqual([(r["Metric"], r["Value"], r["ProcessStart"]) for r in metrics],
                         [("finite", -2.5, None)])
        self.assertEqual((hist[0]["Sum"], hist[0]["Count"], hist[0]["Buckets"]),
                         (None, None, [["+Inf", 5.0]]))
        tables.write_jsonl(self.tmp / "out.jsonl", metrics + hist + scrapes)

    def test_reads_plain_jsonl_when_gzip_is_missing(self):
        plain = self.tmp / "samples.jsonl"
        plain.write_bytes(gzip.decompress(self.path.read_bytes()))
        self.path.unlink()
        self.assertEqual(len(samples.sample_rows(tables.jsonl_path(self.tmp, plain.name), "k")[2]), 3)

    def test_yields_rows_before_reading_the_whole_gzip(self):
        self.store([ok(1, "m 12")])
        rows = samples.iter_sample_rows(self.path, "k")
        first = next(rows)
        with self.path.open("ab") as out:
            out.write(gzip.compress(line(ok(2, "m 13"))))
        rows = [first, *rows]
        self.assertEqual([row["Value"] for table, row in rows if table == "MetricSamples"], [12, 13])
        self.assertEqual(sum(table == "Scrapes" for table, _ in rows), 2)

    def test_warns_about_bad_records_and_cut_gzip_without_losing_complete_records(self):
        valid = line(ok(2, "m 2")).rstrip(b"\n")
        for tail, bad_records in [(valid, 2), (valid + b'\n{"t":', 3)]:
            with self.subTest(tail=tail):
                data = line(ok(1, "m 1")) + b"\xff\n[]\n" + tail
                self.path.write_bytes(gzip.compress(data)[:-8])  # gzip trailer lost
                with redirect_stderr(io.StringIO()) as warnings:
                    metric, _, scrapes = samples.sample_rows(self.path, "k")
                self.assertEqual([r["Value"] for r in metric], [1, 2])
                self.assertEqual(len(scrapes), 2)
                self.assertIn("::warning::", warnings.getvalue())
                self.assertIn(f"malformed records={bad_records}", warnings.getvalue())
                self.assertIn("read error", warnings.getvalue())

    def test_bad_samples_and_scrape_fields_do_not_discard_good_neighbors(self):
        self.store([ok(True, "m 0"), ok(1e200, "m 0"),
                    {"t": 1, "ok": True, "duration_ms": float("inf"), "body": """# TYPE h histogram
garbled
h_bucket 3
h_bucket{le="NaN"} 4
h_bucket{le="-Inf"} 5
h_bucket{le="oops"} 6
h_bucket{le="1e999"} 7
h_bucket{le="-2"} 1
good 9"""},
                    {"t": 2, "ok": True}, {"t": 3}])
        with redirect_stderr(io.StringIO()) as warnings:
            metric, hist, scrapes = samples.sample_rows(self.path, "k")
        self.assertEqual([r["Value"] for r in metric], [9])
        self.assertEqual(hist[0]["Buckets"], [[-2.0, 1.0]])
        self.assertEqual(len(scrapes), 3)
        self.assertIsNone(scrapes[0]["DurationMs"])
        self.assertIsNone(scrapes[2]["Ok"])
        for count in ("invalid timestamps=2", "malformed exposition lines=1", "invalid bucket bounds=5",
                      "invalid duration_ms=1", "invalid bodies=1", "invalid ok=1"):
            self.assertIn(count, warnings.getvalue())

    def test_component_names_matches_last_finite_info_per_series_per_lifetime(self):
        self.assertEqual(samples.component_names(self.path), {"c1": "q1"})
        self.store([
            ok(1, cpu(1, 0) + info("a", "old") + info("b", "keep") + info("d", "gone")),
            ok(2, info("d", "gone", 0) + info("d", "gone", "NaN")),
            self.records[1],
            ok(4, cpu(0, 3) + info("a", "new") + info("b", "keep", 0) + info("c", "never", "NaN")),
        ])
        with redirect_stderr(io.StringIO()):
            self.assertEqual(samples.component_names(self.path), {"a": "new", "b": "keep"})

    def test_invalid_histograms_do_not_discard_neighboring_series(self):
        self.store([ok(1, """# TYPE delay histogram
delay_bucket{q="decreasing",le="2"} 1
delay_bucket{q="decreasing",le="1"} 2
delay_bucket{q="negative-bucket",le="1"} -1
delay_count{q="negative-count"} -1
delay_bucket{q="mismatch",le="+Inf"} 3
delay_count{q="mismatch"} 4
delay_bucket{q="over-count",le="1"} 1
delay_count{q="over-count"} 0
delay_bucket{q="conflicting-bounds",le="1"} 1
delay_bucket{q="conflicting-bounds",le="1.0"} 2
delay_bucket{q="valid",le="+Inf"} 2
delay_bucket{q="valid",le="-1"} 2
delay_bucket{q="valid",le="-1.0"} 2
delay_sum{q="valid"} -3
delay_count{q="valid"} 2""")])
        with redirect_stderr(io.StringIO()) as warnings:
            _, hist, _ = samples.sample_rows(self.path, "k")
        self.assertEqual([(h["Labels"], h["Buckets"]) for h in hist],
                         [({"q": "valid"}, [[-1.0, 2.0], [-1.0, 2.0], ["+Inf", 2.0]])])
        self.assertIn("invalid histograms=6", warnings.getvalue())

    def test_discards_oversized_records_through_newline_and_resumes(self):
        first = line(ok(1, "m 1")).rstrip(b"\n")
        # A valid JSON suffix must not be mistaken for a new record after a chunk boundary.
        multi_chunk = b" " * (3 * 64 * 1024) + line(ok(2, "m 2"))
        self.path.write_bytes(gzip.compress(
            first + b"\n" + first + b" \n" + multi_chunk + line(ok(3, "m 3")) + first + b" "))
        self.enterContext(patch.object(samples, "_MAX_RECORD_BYTES", len(first)))
        with redirect_stderr(io.StringIO()) as warnings:
            metrics, _, scrapes = samples.sample_rows(self.path, "k")
        self.assertEqual([r["Value"] for r in metrics], [1, 3])
        self.assertEqual(len(scrapes), 2)
        self.assertIn("oversized records=3", warnings.getvalue())

    def test_component_names_releases_completed_lifetimes(self):
        def lookup_peak(lifetimes):
            self.store(ok(i + 1, f"process_start_time_seconds {i}\n"
                          + info("c", f"live-{i}") + info("retired", f"off-{i}", 0))
                       for i in range(lifetimes))
            tracemalloc.start()
            try:
                names = samples.component_names(self.path)
                peak = tracemalloc.get_traced_memory()[1]
            finally:
                tracemalloc.stop()
            self.assertEqual(names, {"c": f"live-{lifetimes - 1}"})
            return peak

        # Both inputs span read chunks; restarts grow eightfold but the result is one name.
        small = lookup_peak(384)
        self.assertLess(lookup_peak(3072), 3 * small)


if __name__ == "__main__":
    unittest.main()
