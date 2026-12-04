import gzip
import json
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HELPERS = str(Path(__file__).with_name("server_metrics.sh"))
TOOL_DIR = str(Path(__file__).parent)

SERVER_YAML = """\
apiVersion: drasi.io/v1
host: "0.0.0.0"
port: 8090
autoInstallPlugins: false

# Server telemetry: Prometheus /metrics on the admin port.
telemetry:
  profile: basic  # storage detail lives in persistence
  metrics:
    backend: prometheus
    processMetrics: true

# No components: applied via REST.
instances:
  - id: building-comfort-dynamic
    sources: []
"""

STRIPPED_YAML = """\
apiVersion: drasi.io/v1
host: "0.0.0.0"
port: 8090
autoInstallPlugins: false

# Server telemetry: Prometheus /metrics on the admin port.
# No components: applied via REST.
instances:
  - id: building-comfort-dynamic
    sources: []
"""

BODY = (
    "# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total 1.5\n"
    "# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds 1000\n"
)


def serve_metrics():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            payload = BODY.encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return httpd


class HelpersTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.artifacts = self.root / "artifacts"
        self.logs = self.root / "logs"
        self.logs.mkdir()
        self.cfg = self.root / "drasi_server.ci.yaml"
        self.cfg.write_text(SERVER_YAML)

    def tearDown(self):
        self._tmp.cleanup()

    def bash(self, script, env=""):
        prelude = (
            "set -euo pipefail\n"
            f"{env}\n"
            f'source "{HELPERS}"\n'
            f'ART="{self.artifacts}"; LOGS="{self.logs}"; CFG="{self.cfg}"\n'
        )
        return subprocess.run(["bash", "-c", prelude + script], capture_output=True, text=True, timeout=60)

    def test_off_removes_the_telemetry_block_and_collects_nothing(self):
        done = self.bash(
            'sm_init "$ART" "$LOGS" 8090\n'
            'sm_apply_telemetry_switch "$CFG"\n'
            "sm_start --scenario s --variant v\n"
            "sm_event server_started pid=1\n"
            "sm_stop\nsm_summarize\necho finished\n",
            env="SERVER_TELEMETRY=off",
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("finished", done.stdout)
        self.assertEqual(self.cfg.read_text(), STRIPPED_YAML)
        self.assertFalse((self.artifacts / "server_metrics").exists())

    def test_a_config_without_the_block_is_not_scraped(self):
        self.cfg.write_text(STRIPPED_YAML)
        done = self.bash('sm_init "$ART" "$LOGS" 8090\nsm_apply_telemetry_switch "$CFG"\n'
                         "sm_start --scenario s --variant v\nsm_stop\necho finished\n")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("finished", done.stdout)
        self.assertFalse((self.artifacts / "server_metrics").exists())

    def test_rejects_bad_settings(self):
        for env in ("SERVER_TELEMETRY=maybe", "METRICS_SCRAPE_INTERVAL_SECS=0",
                    "METRICS_SCRAPE_INTERVAL_SECS=abc"):
            with self.subTest(env=env):
                done = self.bash('if sm_init "$ART" "$LOGS" 8090; then echo accepted; else echo rejected; fi\n',
                                 env=env)
                self.assertEqual(done.stdout.strip().splitlines()[-1], "rejected", done.stdout)

    def test_collects_a_run_from_start_to_summary(self):
        httpd = serve_metrics()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        stale = self.artifacts / "server_metrics"
        stale.mkdir(parents=True)
        (stale / "samples.jsonl").write_text('{"t": 1, "ok": false}\n')

        done = self.bash(
            'sm_init "$ART" "$LOGS" 8090\n'
            'sm_apply_telemetry_switch "$CFG"\n'
            "sm_start --scenario building_comfort --variant http_standard --config persist_index=false\n"
            "sm_event server_started pid=4242\n"
            "sleep 1\nsm_event load_started\nsleep 1\nsm_event load_ended how=marker\n"
            "sm_event server_stopped\n"
            'scraper="$SM_SCRAPER_PID"\n'
            "sm_stop\nsm_summarize\n"
            'if kill -0 "$scraper" 2>/dev/null; then echo scraper-still-running; fi\n'
            "echo finished\n",
            env=f'METRICS_ENDPOINT="http://127.0.0.1:{httpd.server_address[1]}/metrics"; '
                "METRICS_SCRAPE_INTERVAL_SECS=0.2",
        )

        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertNotIn("scraper-still-running", done.stdout)
        self.assertIn("stopped (SIGTERM)", (self.logs / "scraper.log").read_text())
        self.assertIn("finished", done.stdout)
        folder = self.artifacts / "server_metrics"
        self.assertFalse((folder / "samples.jsonl").exists())
        with gzip.open(folder / "samples.jsonl.gz", "rt") as samples:
            records = [json.loads(line) for line in samples]
        self.assertGreaterEqual(sum(r["ok"] for r in records), 5)
        self.assertTrue(all(r["t"] > 1 for r in records), "stale samples from an earlier run survived")

        meta = json.loads((folder / "meta.json").read_text())
        self.assertEqual((meta["scenario"], meta["variant"], meta["telemetry_profile"], meta["interval_s"]),
                         ("building_comfort", "http_standard", "basic", 0.2))
        self.assertEqual(meta["config"], {"persist_index": False})

        events = [json.loads(line)["event"] for line in (folder / "events.jsonl").read_text().splitlines()]
        self.assertEqual(events, ["server_started", "load_started", "load_ended", "server_stopped",
                                  "scraper_stopped"])

        summary = json.loads((folder / "summary.json").read_text())
        self.assertEqual((summary["window"]["start_source"], summary["window"]["end_source"]),
                         ("load_started", "load_ended"))
        self.assertIn("load window", done.stdout)

    def test_stopping_after_the_scraper_died_does_not_stop_the_driver(self):
        done = self.bash(
            'sm_init "$ART" "$LOGS" 8090\nsm_apply_telemetry_switch "$CFG"\n'
            "sm_start --scenario s --variant v\n"
            'kill -9 "$SM_SCRAPER_PID"\nsleep 0.2\n'
            "sm_stop\nsm_summarize\necho finished\n",
            env='METRICS_ENDPOINT="http://127.0.0.1:9/metrics"',
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("finished", done.stdout)

    def test_warns_when_the_recovery_baseline_has_no_summary(self):
        done = self.bash('if sm_init "$ART" "$LOGS" 8090; then echo accepted; fi\n',
                         env=f'RECOVERY_BASELINE="{self.root}/nowhere"')
        self.assertIn(f"WARNING: RECOVERY_BASELINE={self.root}/nowhere has no summary.json", done.stdout)
        self.assertEqual(done.stdout.strip().splitlines()[-1], "accepted")

    def test_summarizes_against_the_baseline_and_adds_the_recovery_section(self):
        from test_recovery import baseline_summary
        base = self.root / "base" / "server_metrics"
        base.mkdir(parents=True)
        (base / "summary.json").write_text(json.dumps(baseline_summary()))
        step = self.root / "step.md"
        done = self.bash(
            'sm_init "$ART" "$LOGS" 8090\n'
            f'PYTHONPATH="{TOOL_DIR}" python3 -c "import sys, test_recovery as r, test_summarize as s; '
            'r.write_crash_run(s.Run(sys.argv[1]))" "$ART"\n'
            'SM_ACTIVE=1\nprintf "## E2E\\n" > "$ART/summary.md"\n'
            'sm_summarize "$ART"\nsm_recovery_markdown "$ART/summary.md"\n'
            'sm_recovery_markdown "$ART/missing.md"\necho finished\n',
            env=f'RECOVERY_BASELINE="{self.root / "base"}"; GITHUB_STEP_SUMMARY="{step}"')
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("finished", done.stdout)
        summary = json.loads((self.artifacts / "server_metrics" / "summary.json").read_text())
        self.assertEqual(summary["recovery"]["overhead"]["window_s"]["delta"], 4.5)
        self.assertIn("**Recovery time: 12.0 s**", (self.artifacts / "summary.md").read_text(encoding="utf-8"))
        self.assertIn("<!-- recovery -->", step.read_text(encoding="utf-8"))
        self.assertFalse((self.artifacts / "missing.md").exists())

    def test_a_broken_summary_does_not_stop_the_driver(self):
        done = self.bash('sm_init "$ART" "$LOGS" 8090\nSM_ACTIVE=1\nmkdir -p "$ART/server_metrics"\n'
                         'echo "{" > "$ART/server_metrics/summary.json"\nprintf "x\\n" > "$ART/summary.md"\n'
                         'sm_recovery_markdown "$ART/summary.md"\necho finished\n')
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("finished", done.stdout)
        self.assertIn("WARNING: could not add the recovery section", done.stdout)

    def test_a_summary_md_left_by_an_earlier_run_is_not_touched(self):
        from test_recovery import with_overhead
        (self.root / "summary.json").write_text(json.dumps(with_overhead()))
        done = self.bash(
            'sm_init "$ART" "$LOGS" 8090\nSM_ACTIVE=1\nmkdir -p "$ART/server_metrics"\n'
            'printf "## earlier run\\n" > "$ART/summary.md"\ntouch -t 202001010000 "$ART/summary.md"\n'
            f'cp "{self.root}/summary.json" "$ART/server_metrics/summary.json"\n'
            'echo "{}" > "$ART/server_metrics/meta.json"\n'
            'sm_recovery_markdown "$ART/summary.md"\necho finished\n')
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual((self.artifacts / "summary.md").read_text(), "## earlier run\n")


if __name__ == "__main__":
    unittest.main()
