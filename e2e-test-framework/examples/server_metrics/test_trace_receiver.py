import base64
import http.client
import json
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

RECEIVER = str(Path(__file__).with_name("trace_receiver.py"))


def post(port, path, body, headers):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("POST", path, body=body, headers=headers)
        response = conn.getresponse()
        return response.status, response.headers, response.read()
    finally:
        conn.close()


def post_without_content_length(port, path):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.putrequest("POST", path)
        conn.endheaders()
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


class TraceReceiverTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        root = Path(self._tmp.name)
        self.output = root / "requests.jsonl"
        ready = root / "port"
        self.proc = subprocess.Popen(
            [sys.executable, RECEIVER, "--port", "0", "--output", str(self.output),
             "--ready-file", str(ready)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        # A cleanup rather than tearDown, so it also runs when setUp fails.
        self.addCleanup(self.stop_receiver)
        deadline = time.monotonic() + 5
        while not ready.exists() and self.proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.02)
        if not ready.exists():
            self.fail("trace_receiver.py never wrote its ready file")
        self.port = int(ready.read_text())

    def stop_receiver(self):
        if self.proc.poll() is None:
            self.proc.terminate()
        self.proc.wait(timeout=5)

    def test_appends_raw_body_and_replies_empty_protobuf(self):
        status, headers, body = post(self.port, "/v1/traces", b"\x0a\x00",
                                     {"Content-Encoding": "gzip",
                                      "Content-Type": "application/x-protobuf"})
        self.assertEqual(status, 200)
        self.assertEqual(headers["Content-Type"], "application/x-protobuf")
        self.assertEqual(headers["Content-Length"], "0")
        self.assertEqual(body, b"")
        lines = self.output.read_text().splitlines()
        self.assertEqual(len(lines), 1)
        line = json.loads(lines[0])
        self.assertEqual(base64.b64decode(line["body_b64"]), b"\x0a\x00")
        self.assertEqual(line["encoding"], "gzip")
        self.assertEqual(line["content_type"], "application/x-protobuf")
        self.assertIsInstance(line["t"], float)

    def test_other_paths_are_404_and_not_recorded(self):
        status, _, _ = post(self.port, "/v1/metrics", b"x", {})
        self.assertEqual(status, 404)
        self.assertFalse(self.output.exists() and self.output.read_text())

    def test_missing_content_length_is_411_and_not_recorded(self):
        status, _ = post_without_content_length(self.port, "/v1/traces")
        self.assertEqual(status, 411)
        self.assertFalse(self.output.exists() and self.output.read_text())

    def test_sigterm_exits_cleanly(self):
        self.proc.send_signal(signal.SIGTERM)
        self.assertEqual(self.proc.wait(timeout=5), 0)


if __name__ == "__main__":
    unittest.main()
