import unittest

from exposition import family_of, parse


class ParseTest(unittest.TestCase):
    def test_reads_types_and_unlabelled_samples(self):
        exp = parse(
            "# HELP process_cpu_seconds_total Total user and system CPU time.\n"
            "# TYPE process_cpu_seconds_total counter\n"
            "process_cpu_seconds_total 0.330201\n"
            "# TYPE process_resident_memory_bytes gauge\n"
            "process_resident_memory_bytes 80510976\n"
        )
        self.assertEqual(
            exp.types,
            {"process_cpu_seconds_total": "counter", "process_resident_memory_bytes": "gauge"},
        )
        self.assertEqual(
            exp.samples,
            [
                ("process_cpu_seconds_total", (), 0.330201),
                ("process_resident_memory_bytes", (), 80510976.0),
            ],
        )

    def test_unescapes_label_values(self):
        exp = parse('m{path="C:\\\\dir",msg="say \\"hi\\"\\nbye",empty=""} 1\n')
        self.assertEqual(
            exp.samples,
            [("m", (("empty", ""), ("msg", 'say "hi"\nbye'), ("path", "C:\\dir")), 1.0)],
        )

    def test_label_values_may_contain_separators(self):
        exp = parse('drasi_component_info{component_name="a,b}=c",component_id="q1",} 1\n')
        self.assertEqual(
            exp.samples,
            [("drasi_component_info", (("component_id", "q1"), ("component_name", "a,b}=c")), 1.0)],
        )

    def test_ignores_trailing_timestamp(self):
        exp = parse('drasi_queue_depth{queue_id="q"} 7 1700000000000\nup +Inf\n')
        self.assertEqual(
            exp.samples,
            [("drasi_queue_depth", (("queue_id", "q"),), 7.0), ("up", (), float("inf"))],
        )

    def test_skips_malformed_lines_and_counts_them(self):
        exp = parse('good 1\nthis is not a sample\nbad{a="1" 2\n\nlast 3\n')
        self.assertEqual(exp.samples, [("good", (), 1.0), ("last", (), 3.0)])
        self.assertEqual(exp.malformed, 2)


class FamilyOfTest(unittest.TestCase):
    TYPES = {"drasi_query_engine_duration": "histogram", "drasi_queue_depth": "gauge"}

    def test_maps_histogram_parts_to_their_family(self):
        self.assertEqual(
            family_of("drasi_query_engine_duration_bucket", self.TYPES),
            ("drasi_query_engine_duration", "bucket"),
        )
        self.assertEqual(
            family_of("drasi_query_engine_duration_sum", self.TYPES),
            ("drasi_query_engine_duration", "sum"),
        )
        self.assertEqual(
            family_of("drasi_query_engine_duration_count", self.TYPES),
            ("drasi_query_engine_duration", "count"),
        )

    def test_leaves_other_series_alone(self):
        self.assertEqual(family_of("drasi_queue_depth", self.TYPES), ("drasi_queue_depth", None))
        # A gauge that merely ends in _count is not a histogram part.
        self.assertEqual(family_of("open_count", {"open_count": "gauge"}), ("open_count", None))


if __name__ == "__main__":
    unittest.main()
