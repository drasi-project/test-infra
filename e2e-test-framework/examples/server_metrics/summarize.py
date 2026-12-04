#!/usr/bin/env python3
"""Turn a run's server_metrics/ folder into per-run numbers (summary.json).

    summarize.py SERVER_METRICS_DIR [--perf-root DIR] [--baseline PATH] [--out FILE]

Reads samples.jsonl (or samples.jsonl.gz), events.jsonl and meta.json from the
folder, plus the reactions' PerformanceMetrics files under --perf-root (default:
the folder's parent, i.e. the run's artifacts directory). Writes summary.json
into the folder and prints a one-line headline. Safe to rerun on a downloaded
CI artifact.

Load window. Headline numbers cover the load, not server boot or teardown:
from the first record the earliest reaction received (the same start the
published records/sec uses) to the last reaction's stop. A run ended by
count-settle ends at the driver's last observed count change instead; a run
without reaction metrics falls back to the driver's load_started / load_ended
events. Any fallback is flagged "approximate".

Server lifetimes. A crash-restart starts a new process, which resets every
counter and histogram. Samples are grouped by process_start_time_seconds,
increases are taken per lifetime (from zero at the process start) and summed,
and the time the server was down counts for neither the numerator nor the
denominator. Failed scrapes inside a lifetime are interpolated across.
"""

import argparse
import gzip
import json
import math
import sys
from bisect import bisect_left, bisect_right
from datetime import datetime, timezone
from pathlib import Path

import recovery
from exposition import family_of, parse

MIB = 1048576
CPU = ("process_cpu_seconds_total", ())
RSS = ("process_resident_memory_bytes", ())
THREADS = ("process_threads", ())
OPEN_FDS = ("process_open_fds", ())
PROCESS_START = ("process_start_time_seconds", ())
START_EVENTS = ("server_started", "server_restarted")
QUANTILES = (("p50", 0.5), ("p90", 0.9), ("p99", 0.99))
LABEL_KEYS = ("scenario", "variant", "config", "telemetry_profile", "drasi_server", "drasi_core",
              "test_infra", "runner")


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def rounded(value, digits):
    return None if value is None else round(value, digits)


def significant(value, digits=6):
    return None if value is None else float(f"{value:.{digits}g}")


def is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def iter_jsonl(path):
    if not path.exists():
        return
    opener = gzip.open if path.suffix == ".gz" else open
    try:
        with opener(path, "rt", encoding="utf-8") as lines:
            for line in lines:
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(record, dict):
                    yield record
    except (OSError, EOFError):
        # A cut-off gzip stream still yields every complete line before the cut.
        return


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError):
        return None


class Lifetime:
    """The ok samples of one server process."""

    def __init__(self, key, start):
        self.key = key
        self.start = start
        self.pid = None
        self.times = []
        self.series = {}

    @property
    def counter_start(self):
        # Counters are zero when the process starts, so a known start extends
        # counter coverage back to it.
        if self.start is not None and self.start <= self.times[0]:
            return self.start
        return self.times[0]

    def counter_points(self, key):
        ts, vs = self.series[key]
        zeros = []
        before = bisect_left(self.times, ts[0])
        if before > 0:
            # Absent from the previous scrape: the series was registered since, at zero.
            zeros.append(self.times[before - 1])
        if self.start is not None and self.start < (zeros[0] if zeros else ts[0]):
            zeros.insert(0, self.start)
        return zeros + ts, [0.0] * len(zeros) + vs


def load_samples(path, events):
    starts = [e for e in events if e.get("event") in START_EVENTS]
    attempts, lifetimes, types = [], {}, {}
    current = None
    for record in iter_jsonl(path):
        t = record.get("t")
        if not is_number(t):
            continue
        ok = bool(record.get("ok")) and isinstance(record.get("body"), str)
        attempts.append((t, ok))
        if not ok:
            continue
        exposition = parse(record["body"])
        types.update(exposition.types)
        values = {(name, labels): value for name, labels, value in exposition.samples if math.isfinite(value)}

        start = values.get(PROCESS_START)
        if start is not None:
            key = ("process", start)
        elif current is not None and not any(current.times[-1] < e["t"] <= t for e in starts):
            key, start = current.key, current.start
        else:
            earlier = [e for e in starts if e["t"] <= t]
            key = ("event", len(earlier))
            start = earlier[-1]["t"] if earlier else None
        life = lifetimes.get(key)
        if life is None:
            life = lifetimes[key] = Lifetime(key, start)
        current = life
        life.times.append(t)
        for series_key, value in values.items():
            ts, vs = life.series.setdefault(series_key, ([], []))
            ts.append(t)
            vs.append(value)

    attempts.sort()
    ordered = sorted(lifetimes.values(), key=lambda life: life.times[0])
    for life in ordered:
        earlier = [e for e in starts if e["t"] <= life.times[0]]
        if earlier:
            life.pid = earlier[-1].get("pid")
    return attempts, ordered, types


def load_perf(root, run_start):
    perf = []
    if root is None or not Path(root).is_dir():
        return perf
    for path in Path(root).rglob("performance_metrics/*.json"):
        data = read_json(path)
        if not isinstance(data, dict):
            continue
        start_ns, end_ns = data.get("start_time_ns"), data.get("end_time_ns")
        if not isinstance(start_ns, int) or not isinstance(end_ns, int):
            continue
        # Local runs keep the test-service data cache between runs.
        if run_start is not None and start_ns / 1e9 < run_start - 1:
            continue
        perf.append(data)
    return perf


def find_window(perf, events):
    load_started = next((e for e in events if e.get("event") == "load_started"), None)
    load_ended = next((e for e in reversed(events) if e.get("event") == "load_ended"), None)
    how = load_ended.get("how") if load_ended else None
    with_records = [p for p in perf if (p.get("record_count") or 0) > 0]

    if with_records:
        start, start_source = min(p["start_time_ns"] for p in with_records) / 1e9, "first_reaction_record"
    elif load_started:
        start, start_source = float(load_started["t"]), "load_started"
    else:
        return None

    end = end_source = None
    if how == "settle" and is_number(load_ended.get("last_change_at")):
        end, end_source = float(load_ended["last_change_at"]), "settle_last_change"
    elif how in (None, "marker") and perf:
        end, end_source = max(p["end_time_ns"] for p in perf) / 1e9, "last_reaction_stop"
    elif load_ended:
        end, end_source = float(load_ended["t"]), "load_ended"
    if end is None or end <= start:
        return None
    return {
        "start": round(start, 3), "start_iso": iso(start), "start_source": start_source,
        "end": round(end, 3), "end_iso": iso(end), "end_source": end_source,
        "seconds": round(end - start, 3), "how": how,
        "approximate": start_source != "first_reaction_record" or end_source != "last_reaction_stop",
    }


def value_at(ts, vs, t):
    if t <= ts[0]:
        return vs[0]
    if t >= ts[-1]:
        return vs[-1]
    i = bisect_right(ts, t)
    t0, t1, v0, v1 = ts[i - 1], ts[i], vs[i - 1], vs[i]
    return v1 if t1 == t0 else v0 + (v1 - v0) * (t - t0) / (t1 - t0)


def increase(ts, vs, lo, hi):
    values = [value_at(ts, vs, lo)] + vs[bisect_right(ts, lo):bisect_left(ts, hi)] + [value_at(ts, vs, hi)]
    total = 0.0
    for before, after in zip(values, values[1:]):
        total += after - before if after >= before else after
    return total


def counter_increase(lifetimes, key, lo, hi):
    """Increase of a counter over [lo, hi], summed over server lifetimes."""
    total = covered = None
    for life in lifetimes:
        if key not in life.series:
            continue
        x, y = max(lo, life.counter_start), min(hi, life.times[-1])
        if y <= x:
            continue
        ts, vs = life.counter_points(key)
        total = (total or 0.0) + increase(ts, vs, x, y)
        covered = (covered or 0.0) + (y - x)
    return total, covered


def gauge_stats(lifetimes, key, lo, hi):
    """Peak and time-weighted average of a gauge over [lo, hi]."""
    area = duration = 0.0
    peak = None
    for life in lifetimes:
        if key not in life.series:
            continue
        ts, vs = life.series[key]
        x, y = max(lo, ts[0]), min(hi, ts[-1])
        if y < x:
            continue
        points = [(x, value_at(ts, vs, x))]
        points += list(zip(ts[bisect_right(ts, x):bisect_left(ts, y)], vs[bisect_right(ts, x):bisect_left(ts, y)]))
        points.append((y, value_at(ts, vs, y)))
        area += sum((t1 - t0) * (v0 + v1) / 2 for (t0, v0), (t1, v1) in zip(points, points[1:]))
        duration += y - x
        observed = vs[bisect_left(ts, x):bisect_right(ts, y)] or [points[0][1], points[-1][1]]
        peak = max(observed) if peak is None else max(peak, *observed)
    if peak is None:
        return None, None
    return peak, (area / duration if duration > 0 else peak)


def process_block(lifetimes, window):
    rss_all = [v for life in lifetimes for v in life.series.get(RSS, ([], []))[1]]
    block = {"rss_peak_mib": None, "rss_avg_mib": None, "cpu_avg_cores": None, "cpu_seconds": None,
             "threads_peak": None, "open_fds_peak": None,
             "rss_peak_mib_whole_run": rounded(max(rss_all) / MIB, 1) if rss_all else None}
    if window is None:
        return block
    lo, hi = window["start"], window["end"]
    cpu, covered = counter_increase(lifetimes, CPU, lo, hi)
    if cpu is not None and covered:
        block["cpu_avg_cores"] = round(cpu / covered, 3)
        block["cpu_seconds"] = round(cpu, 3)
    rss_peak, rss_avg = gauge_stats(lifetimes, RSS, lo, hi)
    if rss_peak is not None:
        block["rss_peak_mib"] = round(rss_peak / MIB, 1)
        block["rss_avg_mib"] = round(rss_avg / MIB, 1)
    block["threads_peak"] = gauge_stats(lifetimes, THREADS, lo, hi)[0]
    block["open_fds_peak"] = gauge_stats(lifetimes, OPEN_FDS, lo, hi)[0]
    return block


def component_names(lifetimes):
    names, edges = {}, {}
    for life in lifetimes:
        for (name, labels), (_, vs) in life.series.items():
            if vs[-1] != 1:
                continue
            label = dict(labels)
            if name == "drasi_component_info" and "component_id" in label and "component_name" in label:
                names[label["component_id"]] = label["component_name"]
            elif name == "drasi_queue_edge_info" and "queue_id" in label:
                edges.setdefault(label["queue_id"], set()).add(
                    (label.get("from_component_id"), label.get("to_component_id")))
    return names, edges


def names_for(labels, names, edges):
    result = {}
    for key, value in labels:
        if key.endswith("_id") and value in names:
            result[key[:-3] + "_name"] = names[value]
    queue = dict(labels).get("queue_id")
    if queue in edges:
        result["queue_edges"] = sorted(f"{names.get(a, a)} -> {names.get(b, b)}" for a, b in edges[queue])
    return result


def quantile(q, buckets):
    """Prometheus histogram_quantile over cumulative (upper_bound, count) buckets."""
    total = buckets[-1][1]
    rank = q * total
    for i, (upper, count) in enumerate(buckets):
        if count >= rank:
            break
    if math.isinf(upper):
        finite = [b for b, _ in buckets if not math.isinf(b)]
        return (finite[-1] if finite else None), True
    lower, lower_count = (0.0, 0.0) if i == 0 else buckets[i - 1]
    if count == lower_count:
        return upper, False
    return lower + (upper - lower) * (rank - lower_count) / (count - lower_count), False


def histogram_entry(lifetimes, group, lo, hi):
    buckets = []
    for le, key in group["buckets"].items():
        try:
            upper = float(le)
        except (TypeError, ValueError):
            continue
        buckets.append((upper, counter_increase(lifetimes, key, lo, hi)[0] or 0.0))
    if not buckets:
        return None
    buckets.sort()
    running, cumulative = 0.0, []
    for upper, count in buckets:
        running = max(running, count)
        cumulative.append((upper, running))
    count = cumulative[-1][1] if math.isinf(cumulative[-1][0]) else (
        counter_increase(lifetimes, group["count"], lo, hi)[0] if group["count"] else None)
    if not count:
        return None
    total = counter_increase(lifetimes, group["sum"], lo, hi)[0] if group["sum"] else None
    entry = {"count": rounded(count, 6), "sum": rounded(total, 9),
             "mean": rounded(total / count, 9) if total is not None else None, "quantiles_capped": []}
    for name, q in QUANTILES:
        value, capped = quantile(q, cumulative)
        entry[name] = significant(value)
        if capped:
            entry["quantiles_capped"].append(name)
    return entry


def series_sections(lifetimes, types, window):
    counters, gauges, histograms = {}, {}, {}
    if window is None:
        return counters, gauges, histograms
    lo, hi = window["start"], window["end"]
    names, edges = component_names(lifetimes)
    keys = list(dict.fromkeys(key for life in lifetimes for key in life.series))
    groups = {}
    for name, labels in keys:
        family, part = family_of(name, types)
        if part:
            base = tuple(kv for kv in labels if kv[0] != "le")
            group = groups.setdefault((family, base), {"buckets": {}, "sum": None, "count": None})
            if part == "bucket":
                group["buckets"][dict(labels).get("le")] = (name, labels)
            else:
                group[part] = (name, labels)
            continue
        described = {"labels": dict(labels), "names": names_for(labels, names, edges)}
        if types.get(name) == "counter":
            total, _ = counter_increase(lifetimes, (name, labels), lo, hi)
            if total is not None:
                counters.setdefault(name, []).append({**described, "increase": rounded(total, 6)})
        elif not name.endswith("_info"):
            peak, avg = gauge_stats(lifetimes, (name, labels), lo, hi)
            if peak is not None:
                gauges.setdefault(name, []).append({**described, "peak": rounded(peak, 6), "avg": rounded(avg, 6)})
    for (family, base), group in groups.items():
        entry = histogram_entry(lifetimes, group, lo, hi)
        if entry is not None:
            histograms.setdefault(family, []).append(
                {"labels": dict(base), "names": names_for(base, names, edges), **entry})
    return counters, gauges, histograms


def coverage_block(attempts, lifetimes):
    gaps, last_ok, failed_run, leading = [], None, 0, 0
    for t, ok in attempts:
        if ok:
            if last_ok is not None and failed_run:
                gaps.append({"start": last_ok, "end": t, "seconds": round(t - last_ok, 3),
                             "failed_attempts": failed_run})
            last_ok, failed_run = t, 0
        elif last_ok is None:
            leading += 1
        else:
            failed_run += 1
    ok_times = [t for t, ok in attempts if ok]
    return {
        "attempts": len(attempts), "ok": len(ok_times), "failed": len(attempts) - len(ok_times),
        "first_ok_at": ok_times[0] if ok_times else None, "last_ok_at": ok_times[-1] if ok_times else None,
        "failed_before_first_ok": leading, "failed_after_last_ok": failed_run, "gaps": gaps,
        "lifetimes": [{"process_start": life.start, "pid": life.pid, "first_ok_at": life.times[0],
                       "last_ok_at": life.times[-1], "samples": len(life.times)} for life in lifetimes],
    }


def crash_block(events, attempts, lifetimes):
    kill = next((e for e in events if e.get("event") == "crash_sigkill"), None)
    if kill is None:
        return None
    at = kill["t"]

    def first_event(name):
        return next((e["t"] for e in events if e.get("event") == name and e["t"] > at), None)

    before = next((t for t, ok in reversed(attempts) if ok and t <= at), None)
    failed_after = next((t for t, ok in attempts if not ok and t > at), None)
    ok_after = next((t for t, ok in attempts if ok and t > at), None)
    new_start = next((life.start for life in lifetimes
                      if ok_after is not None and life.times[0] <= ok_after <= life.times[-1]), None)
    return {
        "sigkill_at": at, "killed_pid": kill.get("pid"), "last_ok_scrape_before": before,
        "first_failed_scrape_after": failed_after, "first_ok_scrape_after": ok_after,
        "server_restarted_at": first_event("server_restarted"), "server_healthy_at": first_event("server_healthy"),
        "new_process_start": new_start,
        "metrics_gap_s": round(ok_after - before, 3) if ok_after is not None and before is not None else None,
    }


def build_summary(folder, perf_root=None, baseline=None):
    folder = Path(folder)
    meta = read_json(folder / "meta.json") or {}
    events = sorted((e for e in iter_jsonl(folder / "events.jsonl") if is_number(e.get("t"))), key=lambda e: e["t"])
    plain = folder / "samples.jsonl"
    attempts, lifetimes, types = load_samples(plain if plain.exists() else folder / "samples.jsonl.gz", events)

    known_starts = [t for t in (attempts[0][0] if attempts else None, events[0]["t"] if events else None,
                                meta.get("started_at_unix")) if is_number(t)]
    perf = load_perf(perf_root if perf_root else folder.parent, min(known_starts) if known_starts else None)
    window = find_window(perf, events)
    counters, gauges, histograms = series_sections(lifetimes, types, window)
    names = component_names(lifetimes)[0]
    summary = {
        "schema_version": 1,
        "labels": {key: meta[key] for key in LABEL_KEYS if key in meta},
        "window": window,
        "coverage": coverage_block(attempts, lifetimes),
        "process": process_block(lifetimes, window),
        "histograms": histograms,
        "counters": counters,
        "gauges": gauges,
        "crash": crash_block(events, attempts, lifetimes),
        "recovery": recovery.recovery_block(events, lifetimes, perf, window, meta, names),
        "progress": recovery.progress_block(lifetimes, perf, names),
    }
    if baseline and summary["recovery"] is not None:
        summary["recovery"]["overhead"] = recovery.overhead_block(summary, baseline)
    return summary


def headline(summary):
    coverage, process, window = summary["coverage"], summary["process"], summary["window"]
    scrapes = f"{coverage['ok']}/{coverage['attempts']} scrapes ok, {len(coverage['gaps'])} gap(s), " \
              f"{len(coverage['lifetimes'])} server lifetime(s)"
    if window is None:
        text = f"no load window; {scrapes}"
    else:
        text = (f"load window {window['seconds']}s ({window['start_source']} -> {window['end_source']}): "
                f"RSS peak {process['rss_peak_mib']} MiB, avg {process['rss_avg_mib']} MiB, "
                f"CPU avg {process['cpu_avg_cores']} cores; {scrapes}")
    return text + recovery.headline(summary.get("recovery"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("dir", help="the run's server_metrics/ folder")
    parser.add_argument("--perf-root", help="where to look for performance_metrics/*.json (the folder's parent)")
    parser.add_argument("--baseline",
                        help="a crash run's no-crash baseline: its artifacts folder, server_metrics/ folder or "
                             "summary.json; adds recovery.overhead")
    parser.add_argument("--out", help="output file (DIR/summary.json)")
    args = parser.parse_args(argv)

    folder = Path(args.dir)
    if not folder.is_dir():
        print(f"error: {folder} is not a directory", file=sys.stderr)
        return 1
    summary = build_summary(folder, args.perf_root, args.baseline)
    out = Path(args.out) if args.out else folder / "summary.json"
    tmp = out.with_name(out.name + ".tmp")
    tmp.write_text(json.dumps(summary, indent=2) + "\n")
    tmp.replace(out)
    print(headline(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
