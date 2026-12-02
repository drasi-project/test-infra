#!/usr/bin/env python3
"""Run labels and driver events for the server_metrics artifact.

    run_meta.py meta --out meta.json --scenario S --variant V [options]
    run_meta.py event --file events.jsonl NAME [key=value ...]

`meta` writes the labels a run's samples are read with: scenario, variant,
config, drasi-server / drasi-core / test-infra commit, server version and
runner. Server and core commits are read from their git checkouts:

* drasi-server: --server-dir, else the checkout that contains --server-bin;
* drasi-core: --core-dir, else ../drasi-core next to the server checkout (where
  the server's path dependencies point), else the drasi-core git source pinned
  in the server's Cargo.lock (CI source builds patch core in by git).

A binary outside any checkout (a downloaded release) gets null commits; its
--server-source string still says where it came from.

`event` appends one line with a millisecond timestamp, for markers only the
driver knows about (server start, crash, load start/end). Values that look like
booleans or integers are stored as such; an empty value is stored as null.
"""

import argparse
import json
import os
import platform
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

_LOCK_SOURCE = re.compile(
    r'^source = "git\+(?P<url>[^"?#]*drasi-core[^"?#]*)(?:\?(?P<query>[^"#]*))?#(?P<sha>[0-9a-f]{7,40})"',
    re.MULTILINE,
)


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def typed(value):
    if value == "":
        return None
    if value in ("true", "false"):
        return value == "true"
    if re.fullmatch(r"-?\d+", value):
        return int(value)
    return value


def key_values(pairs):
    result = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key:
            raise SystemExit(f"expected key=value, got {pair!r}")
        result[key] = typed(value)
    return result


def git(path, *args):
    try:
        done = subprocess.run(["git", "-C", str(path), *args], capture_output=True, text=True, timeout=15)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return done.stdout.strip() if done.returncode == 0 else None


def checkout_info(path, ref=None):
    if not path or not Path(path).is_dir():
        return None
    sha = git(path, "rev-parse", "HEAD")
    if not sha:
        return None
    branch = ref or git(path, "rev-parse", "--abbrev-ref", "HEAD")
    status = git(path, "status", "--porcelain", "--untracked-files=no")
    return {
        "sha": sha,
        "branch": None if branch == "HEAD" else branch,
        "dirty": None if status is None else bool(status),
    }


def checkout_root(path):
    if not path or not Path(path).is_dir():
        return None
    return git(path, "rev-parse", "--show-toplevel")


def core_from_cargo_lock(server_dir):
    lock = Path(server_dir) / "Cargo.lock"
    try:
        match = _LOCK_SOURCE.search(lock.read_text())
    except OSError:
        return None
    if not match:
        return None
    query = dict(part.partition("=")[::2] for part in (match["query"] or "").split("&") if part)
    repo = re.sub(r"^https?://github\.com/|\.git$", "", match["url"])
    return {"sha": match["sha"], "branch": query.get("branch") or query.get("tag") or query.get("rev"),
            "repo": repo, "from": "Cargo.lock"}


def server_version(server_bin):
    if not server_bin:
        return None
    try:
        done = subprocess.run([server_bin, "--version"], capture_output=True, text=True, timeout=15)
    except (OSError, subprocess.TimeoutExpired):
        return None
    lines = done.stdout.strip().splitlines()
    return lines[0] if done.returncode == 0 and lines else None


def runner_label():
    label = os.environ.get("RUNNER_LABEL")
    if label:
        return label
    return f"local-{platform.system().lower()}-{platform.machine().lower()}"


def build_meta(args):
    server_dir = args.server_dir or (checkout_root(Path(args.server_bin).parent) if args.server_bin else None)
    server = checkout_info(server_dir, args.server_ref) or {"sha": None, "branch": args.server_ref or None, "dirty": None}
    server.update(source=args.server_source or None, version=server_version(args.server_bin))

    core = None
    if args.core_dir:
        core = checkout_info(args.core_dir, args.core_ref)
    elif server_dir:
        core = checkout_info(Path(server_dir).parent / "drasi-core", args.core_ref) or core_from_cargo_lock(server_dir)

    now = time.time()
    return {
        "schema_version": 1,
        "scenario": args.scenario,
        "variant": args.variant,
        "config": key_values(args.config),
        "telemetry_profile": args.telemetry_profile or None,
        "drasi_server": server,
        "drasi_core": core,
        "test_infra": checkout_info(args.repo_root) if args.repo_root else None,
        "runner": runner_label(),
        "endpoint": args.endpoint or None,
        "interval_s": args.interval,
        "started_at": iso(now),
        "started_at_unix": round(now, 3),
    }


def append_event(path, name, pairs):
    now = time.time()
    record = {"t": round(now, 3), "ts": iso(now), "event": name, **key_values(pairs)}
    with open(path, "a", encoding="utf-8") as out:
        out.write(json.dumps(record, separators=(",", ":")) + "\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)

    meta = commands.add_parser("meta", help="write meta.json")
    meta.add_argument("--out", required=True)
    meta.add_argument("--scenario", required=True)
    meta.add_argument("--variant", required=True)
    meta.add_argument("--config", action="append", default=[], metavar="KEY=VALUE")
    meta.add_argument("--server-bin", default="")
    meta.add_argument("--server-dir", default="")
    meta.add_argument("--core-dir", default="")
    meta.add_argument("--server-ref", default="")
    meta.add_argument("--core-ref", default="")
    meta.add_argument("--server-source", default="")
    meta.add_argument("--repo-root", default="")
    meta.add_argument("--telemetry-profile", default="")
    meta.add_argument("--endpoint", default="")
    meta.add_argument("--interval", type=float)

    event = commands.add_parser("event", help="append one driver event")
    event.add_argument("--file", required=True)
    event.add_argument("name")
    event.add_argument("pairs", nargs="*", metavar="KEY=VALUE")

    args = parser.parse_args(argv)
    if args.command == "meta":
        Path(args.out).write_text(json.dumps(build_meta(args), indent=2) + "\n")
    else:
        append_event(args.file, args.name, args.pairs)
    return 0


if __name__ == "__main__":
    sys.exit(main())
