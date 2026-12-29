import json
import tempfile
import unittest
from pathlib import Path

import verify_results

ROOMS = "building-comfort"
FLOORS = "building-comfort-floor-agg"


def node(op, key, label, **properties):
    return {"op": op, "payload": {"source": {"table": "node"},
            "after": {"id": key, "labels": [label], "properties": properties}}}


def relation(key, floor, room):
    return {"op": "i", "payload": {"source": {"table": "relation"},
            "after": {"id": key, "labels": ["FLOOR_ROOM"], "start_id": floor, "end_id": room}}}


SOURCE = [
    node("i", "F1", "Floor"),
    node("i", "R1", "Room", temperature=70.0, humidity=40.0, co2=500.0),
    node("i", "R2", "Room", temperature=80.0, humidity=50.0, co2=600.0),
    relation("L1", "F1", "R1"),
    relation("L2", "F1", "R2"),
    node("u", "R1", "Room", temperature=70.0, humidity=40.0, co2=500.0),  # no change, no result
    node("u", "R1", "Room", temperature=72.0, humidity=40.0, co2=500.0),
]


def room(key, temperature, humidity, co2):
    return {"RoomId": key, "Temperature": temperature, "Humidity": humidity, "Co2": co2}


def floor(average, co2, humidity, count):
    return {"FloorId": "F1", "AvgTemperature": average, "MaxCo2": co2, "MinHumidity": humidity, "RoomCount": count}


def add(row):
    return {"operation": "ADD", "after": row}


def replace(before, after):
    return {"operation": "REPLACE", "before": before, "after": after}


def correct_results():
    r1, r2, r1_new = room("R1", 70.0, 40.0, 500.0), room("R2", 80.0, 50.0, 600.0), room("R1", 72.0, 40.0, 500.0)
    f1, f2, f3 = floor(70.0, 500.0, 40.0, 1), floor(75.0, 600.0, 40.0, 2), floor(76.0, 600.0, 40.0, 2)
    return {ROOMS: [add(r1), add(r2), replace(r1, r1_new)], FLOORS: [add(f1), replace(f1, f2), replace(f2, f3)]}


class VerifyResultsTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.artifacts = Path(self.temp.name)

    def verify(self, results, source=SOURCE, status="Stopped", hashed=None):
        run = self.artifacts / "test_data_cache/test_runs/run"
        log = run / "sources/facilities-db/source_change_log"
        log.mkdir(parents=True)
        # Two chunks, to cover reading them in order.
        for index, chunk in enumerate((source[:3], source[3:])):
            (log / f"log_{index:05}.jsonl").write_text("".join(json.dumps(c) + "\n" for c in chunk))
        for query, changes in results.items():
            out = run / f"reactions/{query}/output_log/jsonl_file"
            out.mkdir(parents=True)
            (out / "outputs_00000.jsonl").write_text("".join(
                json.dumps({"payload": {"request_body": {"change": change}}}) + "\n" for change in changes))
            (self.artifacts / f"final_reaction_state__{query}.json").write_text(json.dumps({"reaction_observer": {
                "status": status, "logger_results": [{"logger_name": "DeterminismHash", "summary": {
                    "sha256": f"hash-of-{query}", "record_count": len(changes) if hashed is None else hashed}}]}}))
        return verify_results.verify(self.artifacts)

    def test_correct_run_yields_the_hashes_it_reported(self):
        report = self.verify(correct_results())
        self.assertEqual(report.errors, [])
        self.assertEqual(report.warnings, [])
        self.assertEqual(report.hashes, {ROOMS: f"hash-of-{ROOMS}", FLOORS: f"hash-of-{FLOORS}"})

    def test_a_run_that_stops_early_is_checked_up_to_its_last_result(self):
        results = correct_results()
        results[ROOMS].pop()
        self.assertEqual(self.verify(results).errors, [])

    def test_wrong_value_names_the_query_result_and_both_rows(self):
        results = correct_results()
        results[FLOORS][2]["after"]["MaxCo2"] = 601.0
        [error] = self.verify(results).errors
        for part in (FLOORS, "result 3", "601.0", "600.0"):
            self.assertIn(part, error)

    def test_reordered_dropped_and_repeated_results_are_errors(self):
        for name, edit in {
            "reordered": lambda rows: rows.insert(0, rows.pop(1)),
            "dropped": lambda rows: rows.pop(0),
            "repeated": lambda rows: rows.append(rows[-1]),
        }.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as folder:
                self.artifacts = Path(folder)
                results = correct_results()
                edit(results[ROOMS])
                self.assertEqual(len(self.verify(results).errors), 1)

    def test_average_allows_rounding_error_only(self):
        results = correct_results()
        results[FLOORS][2]["after"]["AvgTemperature"] = 76.0 + 1e-9
        self.assertEqual(self.verify(results).errors, [])

    def test_update_reported_as_add_is_a_warning(self):
        results = correct_results()
        results[FLOORS][1] = add(results[FLOORS][1]["after"])
        report = self.verify(results)
        self.assertEqual(report.errors, [])
        self.assertEqual(len(report.warnings), 1)
        self.assertIn("1 of 3", report.warnings[0])

    def test_missing_evidence_is_an_error_not_a_pass(self):
        cases = {
            "no source log": dict(results=correct_results(), source=[]),
            "no results": dict(results={ROOMS: [], FLOORS: []}),
            "unfinished reaction": dict(results=correct_results(), status="Running"),
            "hash covers other records": dict(results=correct_results(), hashed=2),
        }
        for name, case in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as folder:
                self.artifacts = Path(folder)
                self.assertTrue(self.verify(**case).errors)


if __name__ == "__main__":
    unittest.main()
