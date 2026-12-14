#!/usr/bin/env python3
# Copyright 2026 The Drasi Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
"""Receive OTLP/HTTP trace exports from Drasi Server and keep them raw.

Listens on 127.0.0.1 and appends one JSON line per POST /v1/traces to
--output, flushed before the reply, so the file stays usable even if the
receiver is killed:

    {"t": 1796180739.123, "encoding": "gzip", "content_type":
     "application/x-protobuf", "body_b64": "<base64 request body>"}

The body is stored exactly as sent (still compressed, still protobuf); decoding
happens later, off the VM. Each export gets an empty 200
application/x-protobuf reply, which is a valid ExportTraceServiceResponse.
Other paths get 404 and a request without Content-Length gets 411; neither is
recorded.

Once bound it writes the actual port to --ready-file (useful with --port 0).
It stops on SIGTERM with exit code 0.
"""

import argparse
import base64
import json
import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TRACES_PATH = "/v1/traces"


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def log(message):
    print(f"[trace_receiver {iso(time.time())}] {message}", file=sys.stderr, flush=True)


def make_handler(out, lock):
    class Handler(BaseHTTPRequestHandler):
        def reply(self, status, content_type=None):
            self.send_response(status)
            if content_type:
                self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_POST(self):
            if self.path != TRACES_PATH:
                self.reply(404)
                return
            length = self.headers.get("Content-Length")
            if length is None:
                self.reply(411)
                return
            body = self.rfile.read(int(length))
            record = {
                "t": round(time.time(), 3),
                "encoding": self.headers.get("Content-Encoding"),
                "content_type": self.headers.get("Content-Type"),
                "body_b64": base64.b64encode(body).decode("ascii"),
            }
            with lock:
                out.write(json.dumps(record, separators=(",", ":")) + "\n")
                out.flush()
            self.reply(200, "application/x-protobuf")

        def log_message(self, format, *args):
            log(f"{self.address_string()} {format % args}")

    return Handler


def write_ready_file(path, port):
    # Write then rename, so a poller never reads a half-written port.
    partial = f"{path}.partial"
    with open(partial, "w", encoding="utf-8") as ready:
        ready.write(f"{port}\n")
    os.replace(partial, path)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, required=True, help="port to listen on; 0 picks a free one")
    parser.add_argument("--output", required=True, help="requests.jsonl to append to")
    parser.add_argument("--ready-file", required=True, help="written with the bound port once listening")
    args = parser.parse_args(argv)

    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    lock = threading.Lock()
    with open(args.output, "a", encoding="utf-8") as out:
        server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(out, lock))

        def on_sigterm(_signum, _frame):
            # shutdown() waits for serve_forever() to return, and this handler
            # runs on the thread inside serve_forever(), so it must not block.
            threading.Thread(target=server.shutdown, daemon=True).start()

        signal.signal(signal.SIGTERM, on_sigterm)
        port = server.server_address[1]
        write_ready_file(args.ready_file, port)
        log(f"listening on http://127.0.0.1:{port}{TRACES_PATH} -> {args.output}")
        try:
            server.serve_forever()
        finally:
            server.server_close()
            # Under the lock, so a request that is mid-write finishes its line first.
            with lock:
                out.close()

    log("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
