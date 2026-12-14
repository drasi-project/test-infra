import gzip
import json
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HELPERS = str(Path(__file__).with_name("server_metrics.sh"))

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

    def test_tracing_on_inserts_block_and_receives(self):
        done = self.bash(
            'sm_init "$ART" "$LOGS" 8090\nst_init "$ART" "$LOGS"\n'
            'sm_apply_telemetry_switch "$CFG"\nst_apply_tracing "$CFG"\n'
            'st_start\nport="$(cat "$ART/server_traces/receiver.port")"\n'
            'curl -sf -X POST --data-binary @/dev/null "http://127.0.0.1:$port/v1/traces"\n'
            'st_stop\necho "tracing=$ST_TRACING ratio=$ST_RATIO"\n',
            env="SERVER_TRACING=on; TRACE_SAMPLE_RATIO=0.1; TRACE_RECEIVER_PORT=0")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("tracing=true ratio=0.1", done.stdout)
        text = self.cfg.read_text()
        self.assertIn("telemetry:\n  tracing:\n    endpoint: http://127.0.0.1:0/v1/traces\n"
                      "    protocol: http/protobuf\n    sampleRatio: 0.1\n  profile: basic", text)
        self.assertTrue((self.artifacts / "server_traces" / "requests.jsonl.gz").exists())

    def test_tracing_needs_telemetry(self):
        for env in ("SERVER_TRACING=on; SERVER_TELEMETRY=off", "SERVER_TRACING=on"):
            with self.subTest(env=env):
                if "off" not in env:
                    self.cfg.write_text(STRIPPED_YAML)
                done = self.bash('sm_init "$ART" "$LOGS" 8090\nst_init "$ART" "$LOGS"\n'
                                 'sm_apply_telemetry_switch "$CFG"\nst_apply_tracing "$CFG"\nst_start\nst_stop\n'
                                 'echo "tracing=$ST_TRACING"\n', env=env)
                self.assertEqual(done.returncode, 0, done.stderr)
                self.assertIn("tracing=false", done.stdout)
                self.assertNotIn("tracing:", self.cfg.read_text())
                self.assertFalse((self.artifacts / "server_traces").exists())

    def test_tracing_off_by_default_leaves_config_alone(self):
        done = self.bash('sm_init "$ART" "$LOGS" 8090\nst_init "$ART" "$LOGS"\n'
                         'sm_apply_telemetry_switch "$CFG"\nst_apply_tracing "$CFG"\necho "tracing=$ST_TRACING"\n')
        self.assertIn("tracing=false", done.stdout)
        self.assertEqual(self.cfg.read_text(), SERVER_YAML)

    def test_rejects_bad_tracing_settings(self):
        for env in ("SERVER_TRACING=maybe", "TRACE_SAMPLE_RATIO=0", "TRACE_SAMPLE_RATIO=1.5",
                    "TRACE_SAMPLE_RATIO=abc", "TRACE_RECEIVER_PORT=70000"):
            with self.subTest(env=env):
                done = self.bash('sm_init "$ART" "$LOGS" 8090\n'
                                 'if st_init "$ART" "$LOGS"; then echo accepted; else echo rejected; fi\n', env=env)
                self.assertEqual(done.stdout.strip().splitlines()[-1], "rejected", done.stdout)
        # The boundaries are valid, so a missing st_init cannot pass as "rejected".
        for env in ("", "SERVER_TRACING=on; TRACE_SAMPLE_RATIO=1; TRACE_RECEIVER_PORT=65535"):
            with self.subTest(env=env):
                done = self.bash('sm_init "$ART" "$LOGS" 8090\n'
                                 'if st_init "$ART" "$LOGS"; then echo accepted; else echo rejected; fi\n', env=env)
                self.assertEqual(done.stdout.strip().splitlines()[-1], "accepted", done.stdout)


if __name__ == "__main__":
    unittest.main()
