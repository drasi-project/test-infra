#!/usr/bin/env python3
"""Scrape a Prometheus /metrics endpoint for the length of a test run.

Appends one JSON line per attempt to --output and flushes it straight away, so
the file stays usable even if the driver is killed:

    {"t": 1796180739.123, "ts": "...Z", "ok": true, "status": 200,
     "error": null, "duration_ms": 1.9, "body": "<exposition text>"}

Failed attempts (connection refused while the server boots or restarts, 503
while it is overloaded or shutting down, timeouts) are recorded with ok=false
and no body; they are the gaps the summary step reports. The scraper never
exits because of them.

It stops after finishing the current line on SIGTERM or SIGINT, and on its own
when the process that launched it goes away (it is re-parented), so a killed
driver never leaves it running.
"""

import argparse
import json
import os
import signal
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def log(message):
    print(f"[scrape {iso(time.time())}] {message}", file=sys.stderr, flush=True)


def scrape_once(endpoint, timeout):
    t = time.time()
    started = time.monotonic()
    status, error, body = None, None, None
    try:
        request = urllib.request.Request(endpoint, headers={"Accept": "text/plain"})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status = response.status
            text = response.read().decode("utf-8", errors="replace")
        if status == 200:
            body = text
        else:
            error = f"HTTP {status}"
    except urllib.error.HTTPError as exc:
        status = exc.code
        try:
            detail = exc.read(200).decode("utf-8", errors="replace")
        except Exception:
            detail = ""
        error = f"HTTP {exc.code}: {detail}".rstrip(": ")
    except Exception as exc:
        reason = exc.reason if isinstance(exc, urllib.error.URLError) else exc
        error = f"{type(reason).__name__}: {reason}"
    record = {
        "t": round(t, 3),
        "ts": iso(t),
        "ok": body is not None,
        "status": status,
        "error": error,
        "duration_ms": round((time.monotonic() - started) * 1000, 1),
    }
    if body is not None:
        record["body"] = body
    return record


def positive_float(value):
    number = float(value)
    if number <= 0:
        raise argparse.ArgumentTypeError(f"must be > 0, got {value}")
    return number


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoint", required=True, help="e.g. http://127.0.0.1:8090/metrics")
    parser.add_argument("--output", required=True, help="samples.jsonl to append to")
    parser.add_argument("--interval", type=positive_float, default=2.0, help="seconds between attempts (2)")
    parser.add_argument("--timeout", type=positive_float,
                        help="per-request timeout in seconds (90%% of the interval)")
    args = parser.parse_args(argv)
    timeout = args.timeout or args.interval * 0.9

    stop = {"reason": None}

    def on_signal(signum, _frame):
        stop["reason"] = signal.Signals(signum).name

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    parent = os.getppid()

    def stopping():
        if stop["reason"] is None and os.getppid() != parent:
            stop["reason"] = "launching process exited"
        return stop["reason"] is not None

    output_dir = os.path.dirname(os.path.abspath(args.output))
    os.makedirs(output_dir, exist_ok=True)
    log(f"scraping {args.endpoint} every {args.interval}s (timeout {timeout:.2f}s) -> {args.output}")

    available = None
    next_due = time.monotonic()
    with open(args.output, "a", encoding="utf-8") as out:
        while not stopping():
            record = scrape_once(args.endpoint, timeout)
            out.write(json.dumps(record, separators=(",", ":")) + "\n")
            out.flush()
            if record["ok"] != available:
                available = record["ok"]
                log("endpoint available" if available else f"endpoint unavailable: {record['error']}")

            next_due += args.interval
            now = time.monotonic()
            if next_due <= now:
                # A slow attempt overran the schedule: skip the missed ticks
                # instead of firing them back to back.
                next_due += ((now - next_due) // args.interval + 1) * args.interval
            while not stopping():
                remaining = next_due - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(remaining, 0.1))

    log(f"stopped ({stop['reason']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
