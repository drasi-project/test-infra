import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SCRAPE = str(Path(__file__).with_name("scrape.py"))
BODY = "# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total 1.5\n"


class FakeMetricsServer:
    """Serves /metrics; ``mode`` switches between ok, 503 and hang."""

    def __init__(self):
        self.mode = "ok"
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                try:
                    if fake.mode == "hang":
                        time.sleep(3)
                    if fake.mode == "503":
                        payload = b'{"code":"TELEMETRY_SCRAPE_UNAVAILABLE"}'
                        self.send_response(503)
                        self.send_header("Content-Type", "application/json")
                    else:
                        payload = BODY.encode()
                        self.send_response(200)
                        self.send_header("Content-Type", "text/plain; version=0.0.4")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                except OSError:
                    pass

            def log_message(self, *args):
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}/metrics"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def stop(self):
        self.httpd.shutdown()
        self.httpd.server_close()


def wait_until(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


class ScrapeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = Path(self.tmp.name) / "samples.jsonl"
        self.server = FakeMetricsServer()
        self.proc = None

    def tearDown(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()
        try:
            self.server.stop()
        except OSError:
            pass
        self.tmp.cleanup()

    def start(self, interval):
        self.proc = subprocess.Popen(
            [sys.executable, SCRAPE, "--endpoint", self.server.url,
             "--interval", str(interval), "--output", str(self.out)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

    def complete_lines(self):
        if not self.out.exists():
            return []
        text = self.out.read_text()
        return [json.loads(line) for line in text.split("\n")[:-1]]

    def stop_scraper(self):
        self.proc.send_signal(signal.SIGTERM)
        return self.proc.wait(timeout=5)

    def test_records_every_attempt_and_keeps_going_through_errors(self):
        self.start(interval=0.1)
        self.assertTrue(wait_until(lambda: any(r["ok"] for r in self.complete_lines())))
        self.server.mode = "503"
        self.assertTrue(wait_until(lambda: any(r["status"] == 503 for r in self.complete_lines())))
        self.server.stop()
        seen = len(self.complete_lines())
        self.assertTrue(wait_until(
            lambda: any(r["status"] is None for r in self.complete_lines()[seen:])))
        self.assertIsNone(self.proc.poll(), "scraper must survive 503s and refused connections")

        self.assertEqual(self.stop_scraper(), 0)
        text = self.out.read_text()
        self.assertTrue(text.endswith("\n"), "SIGTERM must not leave a partial line")
        records = [json.loads(line) for line in text.splitlines()]
        ok = [r for r in records if r["ok"]]
        unavailable = [r for r in records if r["status"] == 503]
        refused = [r for r in records[seen:] if r["status"] is None]
        self.assertEqual((ok[0]["status"], ok[0]["body"]), (200, BODY))
        self.assertTrue(all(not r["ok"] and "body" not in r for r in unavailable))
        self.assertTrue(all(not r["ok"] and r["error"] for r in refused))
        times = [r["t"] for r in records]
        self.assertEqual(times, sorted(times))

    def test_cuts_a_hung_request_short_and_tries_again(self):
        self.server.mode = "hang"
        self.start(interval=0.2)
        self.assertTrue(wait_until(lambda: len(self.complete_lines()) >= 3))
        self.assertEqual(self.stop_scraper(), 0)
        records = self.complete_lines()
        self.assertTrue(all(not r["ok"] and r["error"] for r in records))
        # The server hangs for 3 s; the default timeout is 90% of the interval.
        self.assertTrue(all(r["duration_ms"] < 1000 for r in records), records)

    def test_exits_when_the_launching_process_goes_away(self):
        launch = (
            f'"{sys.executable}" "{SCRAPE}" --endpoint "{self.server.url}" '
            f'--interval 0.1 --output "{self.out}" >/dev/null 2>&1 & echo $!; sleep 1'
        )
        pid = int(subprocess.run(["bash", "-c", launch], capture_output=True,
                                 text=True, check=True).stdout)
        self.assertGreater(len(self.complete_lines()), 0, "scraper never started")

        def gone():
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
            return False

        self.assertTrue(wait_until(gone), "orphaned scraper kept running")


if __name__ == "__main__":
    unittest.main()
