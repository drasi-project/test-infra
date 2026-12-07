"""Tests for recovery.py (#108). Standard library only."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import recovery
import summarize
from test_summarize import Run, failed, ok, process_body

SUMMARIZE = str(Path(__file__).with_name("summarize.py"))
KILL = 1011.5
LABELS = {
    "scenario": "building_comfort", "variant": "http_standard",
    "config": {"crash_inject": "drain", "persist_index": True, "outbox_capacity": 1000,
               "persist_config": True, "server_rust_log": "info"},
    "telemetry_profile": "persistence",
    "drasi_server": {"sha": "s1", "branch": "b", "dirty": False},
    "drasi_core": {"sha": "c1", "branch": "b", "dirty": False},
    "test_infra": {"sha": "t1", "branch": "b", "dirty": False},
    "runner": "local-darwin-arm64",
}
TYPES = {"drasi_query_outbox_entries": "gauge", "drasi_query_events_processed": "counter",
         "drasi_reaction_checkpoint_lag_events": "gauge", "drasi_reaction_gaps_detected": "counter",
         "drasi_reaction_recovery_triggers": "counter", "drasi_reaction_dedup_skips": "counter"}
INFO = "# TYPE drasi_component_info gauge\n" + "".join(
    f'drasi_component_info{{component_id="{i}",component_kind="{k}",component_name="{n}"}} 1\n'
    for i, k, n in (("q1-id", "query", "q1"), ("q2-id", "query", "q2"),
                    ("r1-id", "reaction", "q1-out"), ("r2-id", "reaction", "q2-out")))


def drasi(*series):
    lines, typed = [INFO], set()
    for name, labels, value in series:
        if name not in typed:
            lines.append(f"# TYPE {name} {TYPES[name]}\n")
            typed.add(name)
        lines.append(name + "{" + ",".join(f'{k}="{v}"' for k, v in labels.items()) + "}" + f" {value}\n")
    return "".join(lines)


def reaction(reaction_id, query_id, lag=None, gaps=None, dedup=None, triggers=None):
    labels = {"reaction_id": reaction_id, "query_id": query_id}
    series = [(name, labels, value) for name, value in (
        ("drasi_reaction_checkpoint_lag_events", lag), ("drasi_reaction_gaps_detected", gaps),
        ("drasi_reaction_dedup_skips", dedup)) if value is not None]
    series += [("drasi_reaction_recovery_triggers", {**labels, "policy": policy}, n)
               for policy, n in (triggers or {}).items()]
    return series


def write_crash_run(run, how="marker", processed=(10, 20, 25, 25, 25), restarted=True):
    """Process 11 from 1000, SIGKILLed at 1011.5; process 22 reports a whole-second
    start (1011), earlier than the kill. q1's reaction lag appears one scrape late."""
    records = []
    for i, t in enumerate(range(1002, 1011, 2)):
        series = [("drasi_query_outbox_entries", {"query_id": "q1-id"}, 200 * (i + 1)),
                  ("drasi_query_outbox_entries", {"query_id": "q2-id"}, 50),
                  ("drasi_query_events_processed", {"query_id": "q1-id", "phase": "steady"}, 20 * (i + 1)),
                  ("drasi_query_events_processed", {"query_id": "q2-id", "phase": "steady"}, 30 * (i + 1)),
                  *reaction("r1-id", "q1-id", lag=300 * (i + 1))]
        records.append(ok(t, process_body(0.5 * (t - 1000), 100, 1000, extra=drasi(*series))))
    records += [failed(1012), failed(1014)]
    for i, t in enumerate(range(1016, 1025, 2) if restarted else ()):
        series = [("drasi_query_events_processed", {"query_id": "q1-id", "phase": "steady"}, processed[i]),
                  ("drasi_query_events_processed", {"query_id": "q1-id", "phase": "bootstrap"}, 0),
                  ("drasi_query_events_processed", {"query_id": "q2-id", "phase": "steady"}, 5),
                  *reaction("r1-id", "q1-id", lag=None if i == 0 else 390 + 10 * i, gaps=1,
                            dedup=2 if i == 0 else 7,
                            triggers={"strict": 0, "auto_reset": 0, "auto_skip_gap": 1}),
                  *reaction("r2-id", "q2-id", lag=3, gaps=0, dedup=0,
                            triggers={"strict": 0, "auto_reset": 0, "auto_skip_gap": 0})]
        records.append(ok(t, process_body(1.0 * (t - 1011), 80, 1011, extra=drasi(*series))))
    run.samples(records)
    events = [{"t": 1000.2, "event": "server_started", "pid": 11}, {"t": 1001.0, "event": "server_healthy"},
              {"t": 1003.0, "event": "load_started"}, {"t": KILL, "event": "crash_sigkill", "pid": 11},
              {"t": 1011.55, "event": "server_restarted", "pid": 22}]
    if restarted:
        events.append({"t": 1015.0, "event": "server_healthy"})
    if how is not None:
        end = {"t": 1025.0, "event": "load_ended", "how": how}
        if how == "settle":
            end["last_change_at"] = 1022
        events.append(end)
    run.events(*events)
    (run.dir / "meta.json").write_text(json.dumps(LABELS))
    run.perf("q1", 1004.0, 1023.5 if how in ("marker", None) else 1030.0, 100)
    run.perf("q2", 1004.5, 1009.0, 40)


def server_reaction(name, rid, lag, lag_s, gaps, triggers, dedup):
    return {"reaction_name": name, "reaction_id": rid, "lag_at_restart": lag, "lag_at_restart_s": lag_s,
            "gaps_detected": gaps, "recovery_triggers": triggers, "dedup_skips": dedup}


EXPECTED_BLOCK = {
    "sigkill_at": 1011.5, "sigkill_into_window_s": 7.5, "server_healthy_s": 3.5,
    "recovery_time_s": 12.0, "recovery_time_note": None,
    "reactions": [
        {"reaction": "q1", "records": 100, "status": "caught_up", "caught_up_s": 12.0, "note": None},
        {"reaction": "q2", "records": 40, "status": "finished_before_crash", "caught_up_s": None, "note": None},
    ],
    "queries": [
        {"query_name": "q1", "query_id": "q1-id", "outbox_entries_at_crash": 1000, "outbox_scrape_age_s": 1.5,
         "outbox_capacity": 1000, "processed_at_crash": 100, "processed_scrape_age_s": 1.5,
         "backlog_drained_s": 8.5,
         "reactions": [server_reaction("q1-out", "r1-id", 400, 6.5, 1,
                                       {"strict": 0, "auto_reset": 0, "auto_skip_gap": 1}, 7)]},
        {"query_name": "q2", "query_id": "q2-id", "outbox_entries_at_crash": 50, "outbox_scrape_age_s": 1.5,
         "outbox_capacity": 1000, "processed_at_crash": 150, "processed_scrape_age_s": 1.5,
         "backlog_drained_s": 4.5,
         "reactions": [server_reaction("q2-out", "r2-id", 3, 4.5, 0,
                                       {"strict": 0, "auto_reset": 0, "auto_skip_gap": 0}, 0)]},
    ],
    "overhead": None,
}


class RecoveryBlockTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.run = Run(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_reports_the_recovery_timeline_and_counters_of_a_crash_run(self):
        write_crash_run(self.run)
        self.assertEqual(self.run.summary()["recovery"], EXPECTED_BLOCK)

    def test_summary_records_progress_for_later_comparisons(self):
        write_crash_run(self.run)
        self.assertEqual(self.run.summary()["progress"], {
            "queries": [
                {"query_name": "q1", "query_id": "q1-id", "points": [
                    [1002, 20], [1004, 40], [1006, 60], [1008, 80], [1010, 100],
                    [1016, 110], [1018, 120], [1020, 125], [1022, 125], [1024, 125]]},
                {"query_name": "q2", "query_id": "q2-id", "points": [
                    [1002, 30], [1004, 60], [1006, 90], [1008, 120], [1010, 150],
                    [1016, 155], [1018, 155], [1020, 155], [1022, 155], [1024, 155]]},
            ],
            "reactions": [{"reaction": "q1", "end": 1023.5, "records": 100},
                          {"reaction": "q2", "end": 1009.0, "records": 40}],
        })

    def test_a_run_ended_by_settle_has_no_recovery_time(self):
        write_crash_run(self.run, how="settle")
        block = self.run.summary()["recovery"]
        self.assertEqual((block["recovery_time_s"], block["recovery_time_note"]), (None, "run ended by settle"))
        self.assertEqual(block["reactions"][0], {"reaction": "q1", "records": 100, "status": "not_caught_up",
                                                 "caught_up_s": None, "note": "run ended by settle"})

    def test_a_backlog_still_rising_at_the_last_scrape_is_not_drained(self):
        write_crash_run(self.run, processed=(10, 20, 25, 25, 30))
        self.assertIsNone(self.run.summary()["recovery"]["queries"][0]["backlog_drained_s"])

    def test_an_interrupted_run_has_no_recovery_time(self):
        # Ctrl-C after the kill: no load_ended, and only reactions whose stop
        # trigger fired have PerformanceMetrics.
        write_crash_run(self.run, how=None)
        block = self.run.summary()["recovery"]
        self.assertEqual((block["recovery_time_s"], block["recovery_time_note"]),
                         (None, "no load_ended event (run interrupted?)"))
        self.assertEqual((block["reactions"][0]["status"], block["reactions"][0]["caught_up_s"]),
                         ("not_caught_up", None))

    def test_a_server_that_never_came_back_still_gets_a_block(self):
        write_crash_run(self.run, how="error", restarted=False)
        block = self.run.summary()["recovery"]
        self.assertEqual((block["server_healthy_s"], block["recovery_time_s"], block["recovery_time_note"]),
                         (None, None, "run ended by error"))
        self.assertEqual([(q["outbox_entries_at_crash"], q["backlog_drained_s"]) for q in block["queries"]],
                         [(1000, None), (50, None)])
        self.assertEqual(block["queries"][0]["reactions"],
                         [server_reaction("q1-out", "r1-id", None, None, None, None, None)])
        self.assertEqual(block["queries"][1]["reactions"], [])

    def test_a_run_without_a_crash_has_no_block(self):
        self.run.samples([ok(t, process_body(0.5 * (t - 1000), 100, 1000)) for t in range(1002, 1021, 2)])
        self.run.perf("q1", 1004.0, 1016.0, 10)
        self.assertIsNone(self.run.summary()["recovery"])


def baseline_summary(window=15.0, cpu=12.4):
    labels = json.loads(json.dumps(LABELS))
    labels["config"].update(crash_inject="off", persist_config=False)
    return {"schema_version": 1, "labels": labels, "window": {"seconds": window, "approximate": False},
            "process": {"cpu_seconds": cpu}, "crash": None, "recovery": None,
            "progress": {"queries": [{"query_name": "q1", "query_id": "q1-id",
                                      "points": [[2000, 0], [2010, 80], [2020, 120], [2030, 160]]}],
                         "reactions": [{"reaction": "q1", "end": 2025.0, "records": 100}]}}


# The crash run's count is from the scrape 1.5 s before the kill, so the baseline's
# time is counted from 1.5 s after it reached that count: 2025 - 2015 - 1.5.
AFTER_CRASH_Q1 = {"reaction": "q1", "processed_at_crash": 100, "scrape_age_s": 1.5, "baseline_reached_at": 2015.0,
                  "crash_s": 12.0, "baseline_s": 8.5, "delta": 3.5, "delta_pct": 41.2, "note": None}
AFTER_CRASH = {**AFTER_CRASH_Q1, "by_reaction": [AFTER_CRASH_Q1]}


class OverheadTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.run = Run(self.root / "crash")
        write_crash_run(self.run)
        self.base = self.root / "base"
        (self.base / "server_metrics").mkdir(parents=True)

    def tearDown(self):
        self._tmp.cleanup()

    def overhead(self, baseline, path=None):
        (self.base / "server_metrics" / "summary.json").write_text(json.dumps(baseline))
        return summarize.build_summary(self.run.dir, baseline=str(path or self.base))["recovery"]["overhead"]

    def test_compares_window_and_cpu_with_a_matching_baseline(self):
        self.assertEqual(self.overhead(baseline_summary()), {
            "baseline": str(self.base), "error": None, "label_mismatches": [], "approximate": False,
            "after_crash": AFTER_CRASH,
            "window_s": {"crash": 19.5, "baseline": 15.0, "delta": 4.5, "delta_pct": 30.0},
            "cpu_s": {"crash": 15.5, "baseline": 12.4, "delta": 3.1, "delta_pct": 25.0},
            "note": None,
        })

    def test_lists_label_mismatches_and_still_computes(self):
        base = baseline_summary()
        base["labels"].update(drasi_core=None, runner="ci-x64")
        base["labels"]["config"].update(outbox_capacity=20000, server_rust_log="debug")
        overhead = self.overhead(base)
        self.assertEqual(overhead["label_mismatches"], [
            {"label": "config.outbox_capacity", "crash": 1000, "baseline": 20000},
            {"label": "config.server_rust_log", "crash": "info", "baseline": "debug"},
            {"label": "drasi_core.dirty", "crash": False, "baseline": None},
            {"label": "drasi_core.sha", "crash": "c1", "baseline": None},
            {"label": "runner", "crash": "local-darwin-arm64", "baseline": "ci-x64"},
        ])
        self.assertEqual(overhead["window_s"]["delta"], 4.5)

    def test_reached_at_interpolates_between_scrapes(self):
        points = [[2000, 0], [2010, 80], [2020, 120]]
        for count, expected in ((100, 2015.0), (80, 2010.0), (0, 2000.0), (121, None), (None, None)):
            with self.subTest(count=count):
                self.assertEqual(recovery.reached_at(points, count), expected)

    def test_after_crash_needs_the_baseline_progress(self):
        stale = baseline_summary()
        del stale["progress"]
        self.assertEqual(self.overhead(stale)["after_crash"]["note"],
                         "baseline summary.json has no progress; re-run summarize.py on it")
        short = baseline_summary()
        short["progress"]["queries"][0]["points"] = [[2000, 0], [2010, 80]]
        entry = self.overhead(short)["after_crash"]
        self.assertEqual((entry["delta"], entry["note"]), (None, "the baseline's q1 never processed 100 events"))
        self.run = Run(self.root / "settled")
        write_crash_run(self.run, how="settle")
        settled = self.overhead(baseline_summary())
        self.assertEqual((settled["after_crash"]["note"], settled["window_s"]["delta"]),
                         ("no reaction caught up after the crash", 3.0))

    def test_accepts_the_artifacts_folder_its_server_metrics_folder_or_the_file(self):
        for path in (self.base, self.base / "server_metrics", self.base / "server_metrics" / "summary.json"):
            with self.subTest(path=path):
                self.assertEqual(self.overhead(baseline_summary(), path)["window_s"]["delta"], 4.5)

    def test_a_missing_summary_or_a_crash_run_is_not_a_baseline(self):
        nowhere = str(self.root / "nowhere")
        missing = summarize.build_summary(self.run.dir, baseline=nowhere)["recovery"]["overhead"]
        self.assertEqual((missing["error"], missing["window_s"]), (f"no summary.json at {nowhere}", None))
        crash = baseline_summary()
        crash["labels"]["config"]["crash_inject"] = "drain"
        self.assertEqual(self.overhead(crash)["error"], "the baseline is itself a crash run")

    def test_a_baseline_without_cpu_seconds_leaves_cpu_unknown(self):
        base = baseline_summary()
        del base["process"]["cpu_seconds"]
        overhead = self.overhead(base)
        self.assertEqual((overhead["cpu_s"], overhead["note"]),
                         (None, "baseline summary.json has no process.cpu_seconds; re-run summarize.py on it"))

    def test_the_cli_adds_the_overhead_and_reports_it(self):
        (self.base / "server_metrics" / "summary.json").write_text(json.dumps(baseline_summary()))
        done = subprocess.run([sys.executable, SUMMARIZE, str(self.run.dir), "--baseline", str(self.base)],
                              check=True, capture_output=True, text=True)
        written = json.loads((self.run.dir / "summary.json").read_text())
        self.assertEqual(written["recovery"]["overhead"]["window_s"]["delta"], 4.5)
        self.assertIn("recovery time 12.0 s (+3.5 s vs baseline after the crash)", done.stdout)


RECOVERY = str(Path(__file__).with_name("recovery.py"))
TABLE_HEAD = (
    "| Query | Outbox at crash | Backlog drained | Lag at restart (≤) | Gaps | Recovery triggers | Dedup skips | Caught up | Determinism |\n"
    "| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- |\n")
VERDICT = {"results": {"q1": {"passed": False}, "q2": {"passed": True}}}


def with_overhead():
    block = json.loads(json.dumps(EXPECTED_BLOCK))
    block["overhead"] = {
        "baseline": "/runs/base/artifacts", "error": None, "approximate": False, "note": None,
        "label_mismatches": [{"label": "runner", "crash": "local-darwin-arm64", "baseline": "ci-x64"}],
        "after_crash": AFTER_CRASH,
        "window_s": {"crash": 19.5, "baseline": 15.0, "delta": 4.5, "delta_pct": 30.0},
        "cpu_s": {"crash": 15.5, "baseline": 12.4, "delta": 3.1, "delta_pct": 25.0}}
    return {"recovery": block}


class MarkdownTest(unittest.TestCase):
    def test_renders_the_section_from_the_summary(self):
        self.assertEqual(recovery.markdown(with_overhead(), VERDICT), (
            "<!-- recovery -->\n### Recovery\n\n"
            "SIGKILL at 00:16:51.500Z, 7.5 s into the load window; server healthy after 3.5 s.\n\n"
            "**Recovery time: 12.0 s** (SIGKILL → last reaction caught up)\n\n" + TABLE_HEAD +
            "| `q1` | 1,000 / 1,000 | +8.5 s | 400 | 1 | 1 auto_skip_gap | 7 | +12.0 s | ❌ fail |\n"
            "| `q2` | 50 / 1,000 | +4.5 s | 3 | 0 | 0 | 0 | before crash | ✅ pass |\n\n"
            "Overhead vs baseline `/runs/base/artifacts` (one pair, so it includes run-to-run noise): "
            "after the crash 12.0 s vs 8.5 s for the same remaining work (+3.5 s, +41.2 %); "
            "whole run 19.5 s vs 15.0 s (+4.5 s, +30.0 %); CPU 15.5 vs 12.4 CPU-s (+3.1, +25.0 %).\n"
            "Labels differ: `runner` (local-darwin-arm64 vs ci-x64).\n<!-- /recovery -->\n"))

    def test_renders_missing_numbers_as_na(self):
        block = {"sigkill_at": 1011.5, "sigkill_into_window_s": None, "server_healthy_s": None,
                 "recovery_time_s": None, "recovery_time_note": "run ended by error", "overhead": None,
                 "reactions": [{"reaction": "q1", "records": 10, "status": "not_caught_up", "caught_up_s": None,
                                "note": "run ended by error"}],
                 "queries": [{"query_name": "q1", "query_id": "q1-id", "outbox_entries_at_crash": 1000,
                              "outbox_scrape_age_s": 1.5, "outbox_capacity": None, "backlog_drained_s": None,
                              "reactions": [server_reaction("q1-out", "r1-id", None, None, None, None, None)]}]}
        self.assertEqual(recovery.markdown({"recovery": block}, None), (
            "<!-- recovery -->\n### Recovery\n\n"
            "SIGKILL at 00:16:51.500Z; server not healthy again.\n\n"
            "**Recovery time: n/a** (run ended by error)\n\n" + TABLE_HEAD +
            "| `q1` | 1,000 / default | n/a | n/a | n/a | n/a | n/a | not caught up | - |\n\n"
            "Overhead: no baseline (set `RECOVERY_BASELINE`, or rerun `summarize.py --baseline`).\n"
            "<!-- /recovery -->\n"))
        self.assertEqual(recovery.markdown({"recovery": None}, None), "")

    def test_into_replaces_its_own_section_and_skips_a_missing_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            md = Path(tmp) / "summary.md"
            md.write_text("## E2E test summary\n\nbody\n")
            for text in ("A", "B"):
                self.assertTrue(recovery.write_section(md, f"<!-- recovery -->\n{text}\n<!-- /recovery -->\n"))
            self.assertEqual(md.read_text(),
                             "## E2E test summary\n\nbody\n\n<!-- recovery -->\nB\n<!-- /recovery -->\n")
            self.assertFalse(recovery.write_section(Path(tmp) / "none.md", "x"))
            self.assertFalse((Path(tmp) / "none.md").exists())

    def test_cli_writes_the_section_once_and_appends_to_the_step_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "server_metrics").mkdir()
            summary = root / "server_metrics" / "summary.json"
            summary.write_text(json.dumps(with_overhead()))
            (root / "determinism_verdict.json").write_text(json.dumps(VERDICT))
            md, step = root / "summary.md", root / "step.md"
            md.write_text("## E2E\n")
            for _ in range(2):
                subprocess.run([sys.executable, RECOVERY, "markdown", str(summary), "--into", str(md),
                                "--also-append", str(step)], check=True)
            self.assertEqual(md.read_text(encoding="utf-8").count("<!-- recovery -->"), 1)
            self.assertIn("| +12.0 s | ❌ fail |", md.read_text(encoding="utf-8"))
            self.assertEqual(step.read_text(encoding="utf-8").count("<!-- recovery -->"), 2)
            summary.write_text(json.dumps({"recovery": None}))
            done = subprocess.run([sys.executable, RECOVERY, "markdown", str(summary)], capture_output=True, text=True)
            self.assertEqual((done.returncode, done.stdout), (0, ""))


if __name__ == "__main__":
    unittest.main()
