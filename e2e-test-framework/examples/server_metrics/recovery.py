#!/usr/bin/env python3
"""Recovery numbers for crash-restart runs (#108).

summarize.py adds recovery_block() to summary.json when events.jsonl has a
crash_sigkill. All times are seconds after the SIGKILL.

* Caught up: a test-service reaction has caught up when it receives its last
  expected record, i.e. its PerformanceMetrics stop in a run that ended by the
  completion marker. The recovery time is the slowest reaction's. A run that
  did not end by the marker (settle, timeout, error, or interrupted before
  load_ended) has none.
* Breakdown: when the server answered /health again, and when each query's
  processed-event count stopped rising (its backlog drained, to within one
  scrape interval).
* Per server reaction: the first checkpoint lag scraped after the restart (an
  upper bound on the backlog replayed from the outbox), and the gaps, recovery
  triggers and dedup skips counted by the restarted server.
* Per query: the outbox entries and processed-event count at the last scrape
  before the SIGKILL.
* Overhead, against a no-crash baseline's summary.json:
  - after the crash: the time the crash run needed after the SIGKILL against
    the time the baseline needed for the same remaining work (each reaction's
    query aligned on its processed-event count at the crash, using the
    baseline's `progress`). The run-level number is the reaction that caught up
    last;
  - the whole load window and the CPU-seconds in it, crash run minus baseline;
  - the run labels that differ.

The restarted process reports a whole-second process start that can precede
the SIGKILL, so the post-crash lifetime is chosen by its first scrape.
"""

import argparse
import json
import sys
from bisect import bisect_right
from datetime import datetime, timezone
from pathlib import Path

TRIGGER_POLICIES = ("strict", "auto_reset", "auto_skip_gap")
LABEL_PATHS = ("scenario", "variant", "telemetry_profile", "runner", "drasi_server.sha", "drasi_server.dirty",
               "drasi_core.sha", "drasi_core.dirty", "test_infra.sha", "test_infra.dirty")
START, END = "<!-- recovery -->", "<!-- /recovery -->"
COLUMNS = ("Query", "Outbox at crash", "Backlog drained", "Lag at restart (≤)", "Gaps", "Recovery triggers",
           "Dedup skips", "Caught up", "Determinism")
ALIGN = ("---", "---:", "---:", "---:", "---:", "---", "---:", "---:", "---")
OUTBOX = "drasi_query_outbox_entries"
PROCESSED = "drasi_query_events_processed"
LAG = "drasi_reaction_checkpoint_lag_events"
GAPS = "drasi_reaction_gaps_detected"
DEDUP = "drasi_reaction_dedup_skips"
TRIGGERS = "drasi_reaction_recovery_triggers"


def seconds(value):
    return None if value is None else round(value, 3)


def count(value):
    return None if value is None else int(round(value))


def split_lifetimes(lifetimes, kill):
    """The lifetime holding the last ok scrape at or before the kill, and the
    first lifetime whose first scrape is after it."""
    pre, last = None, None
    for life in lifetimes:
        i = bisect_right(life.times, kill)
        if i and (last is None or life.times[i - 1] > last):
            pre, last = life, life.times[i - 1]
    post = min((life for life in lifetimes if life.times[0] > kill), key=lambda life: life.times[0], default=None)
    return pre, post


def matching(life, name, **labels):
    """[(labels, ts, vs)] for the `name` series of `life` carrying `labels`."""
    if life is None:
        return []
    found = []
    for (series, pairs), (ts, vs) in life.series.items():
        label = dict(pairs)
        if series == name and all(label.get(k) == v for k, v in labels.items()):
            found.append((label, ts, vs))
    return found


def subscriptions(lives):
    """{query_id: {reaction_id}} from the query and reaction series."""
    queries = {}
    for life in lives:
        for name, pairs in life.series:
            label = dict(pairs)
            query = label.get("query_id")
            if query is None:
                continue
            if name in (OUTBOX, PROCESSED):
                queries.setdefault(query, set())
            elif name.startswith("drasi_reaction_") and "reaction_id" in label:
                queries.setdefault(query, set()).add(label["reaction_id"])
    return queries


def outbox_at_crash(pre, query, kill):
    for _, ts, vs in matching(pre, OUTBOX, query_id=query):
        i = bisect_right(ts, kill)
        if i:
            return vs[i - 1], kill - ts[i - 1]
    return None, None


def processed_points(life, query):
    """[(t, total)] of the query's processed-event count at each scrape of `life`,
    summed over phase."""
    totals = {}
    for _, ts, vs in matching(life, PROCESSED, query_id=query):
        for t, v in zip(ts, vs):
            totals[t] = totals.get(t, 0.0) + v
    return sorted(totals.items())


def processed_at_crash(pre, query, kill):
    """The query's processed-event count at the last scrape before the kill, and
    that scrape's age at the kill."""
    before = [(t, total) for t, total in processed_points(pre, query) if t <= kill]
    return (before[-1][1], kill - before[-1][0]) if before else (None, None)


def backlog_drained_at(post, query):
    """First scrape from which the query's processed-event count no longer rose,
    or None when it was still rising at the restarted server's last scrape."""
    points = processed_points(post, query)
    if not points:
        return None
    final = points[-1][1]
    if len(points) >= 2 and points[-2][1] != final:
        return None
    return next(t for t, total in points if total == final)


def last_total(found):
    return sum(vs[-1] for _, _, vs in found) if found else None


def server_reaction(post, reaction, query, kill, names):
    lag = lag_at = None
    found = matching(post, LAG, reaction_id=reaction, query_id=query)
    if found:
        _, ts, vs = min(found, key=lambda item: item[1][0])
        lag, lag_at = vs[0], ts[0]
    triggers = None
    found = [item for item in matching(post, TRIGGERS, reaction_id=reaction, query_id=query) if "policy" in item[0]]
    if found:
        triggers = {policy: 0 for policy in TRIGGER_POLICIES}
        for label, _, vs in found:
            triggers[label["policy"]] = count(vs[-1])
    return {
        "reaction_name": names.get(reaction, reaction), "reaction_id": reaction,
        "lag_at_restart": count(lag), "lag_at_restart_s": seconds(lag_at - kill) if lag_at is not None else None,
        "gaps_detected": count(last_total(matching(post, GAPS, reaction_id=reaction, query_id=query))),
        "recovery_triggers": triggers,
        "dedup_skips": count(last_total(matching(post, DEDUP, reaction_id=reaction, query_id=query))),
    }


def reaction_name(metrics):
    """The test-service reaction id: the last part of test_run_reaction_id."""
    return str(metrics.get("test_run_reaction_id") or "").rsplit(".", 1)[-1]


def reaction_statuses(perf, kill, how):
    """Caught up only in a run that ended by the completion marker: otherwise a
    reaction that never caught up may simply have no PerformanceMetrics."""
    ended = f"run ended by {how}" if how else "no load_ended event (run interrupted?)"
    rows = []
    for metrics in perf:
        end = metrics["end_time_ns"] / 1e9
        row = {"reaction": reaction_name(metrics),
               "records": metrics.get("record_count"), "status": "caught_up", "caught_up_s": None, "note": None}
        if end <= kill:
            row["status"] = "finished_before_crash"
        elif how != "marker":
            row.update(status="not_caught_up", note=ended)
        else:
            row["caught_up_s"] = seconds(end - kill)
        rows.append(row)
    return sorted(rows, key=lambda row: row["reaction"])


def recovery_time(rows):
    caught = [row["caught_up_s"] for row in rows if row["status"] == "caught_up"]
    stuck = next((row["note"] for row in rows if row["status"] == "not_caught_up"), None)
    if stuck:
        return None, stuck
    if not rows:
        return None, "no reaction metrics"
    if not caught:
        return None, "no reaction was still running at the SIGKILL"
    return max(caught), None


def recovery_block(events, lifetimes, perf, window, meta, names):
    """The `recovery` block of summary.json, or None for a run without a crash."""
    kill = next((e["t"] for e in events if e.get("event") == "crash_sigkill"), None)
    if kill is None:
        return None
    healthy = next((e["t"] for e in events if e.get("event") == "server_healthy" and e["t"] > kill), None)
    pre, post = split_lifetimes(lifetimes, kill)
    load_ended = next((e for e in reversed(events) if e.get("event") == "load_ended"), None)
    rows = reaction_statuses(perf, kill, load_ended.get("how") if load_ended else None)
    time, note = recovery_time(rows)
    capacity = (meta.get("config") or {}).get("outbox_capacity")

    queries = []
    for query, reactions in subscriptions([life for life in (pre, post) if life is not None]).items():
        outbox, age = outbox_at_crash(pre, query, kill)
        processed, processed_age = processed_at_crash(pre, query, kill)
        drained = backlog_drained_at(post, query)
        queries.append({
            "query_name": names.get(query, query), "query_id": query,
            "outbox_entries_at_crash": count(outbox), "outbox_scrape_age_s": seconds(age),
            "outbox_capacity": capacity,
            "processed_at_crash": count(processed), "processed_scrape_age_s": seconds(processed_age),
            "backlog_drained_s": seconds(drained - kill) if drained is not None else None,
            "reactions": sorted((server_reaction(post, reaction, query, kill, names) for reaction in reactions),
                                key=lambda row: row["reaction_name"]),
        })
    queries.sort(key=lambda row: row["query_name"])
    return {
        "sigkill_at": kill,
        "sigkill_into_window_s": seconds(kill - window["start"]) if window else None,
        "server_healthy_s": seconds(healthy - kill) if healthy is not None else None,
        "recovery_time_s": time, "recovery_time_note": note,
        "reactions": rows, "queries": queries, "overhead": None,
    }


def progress_block(lifetimes, perf, names):
    """What a later crash run needs to align against this run as its baseline:
    each query's processed-event count per scrape (a later server lifetime is
    offset by the previous lifetime's last count) and each reaction's stop."""
    queries = sorted({dict(labels).get("query_id") for life in lifetimes for name, labels in life.series
                      if name == PROCESSED} - {None})
    rows = []
    for query in queries:
        points, offset = [], 0.0
        for life in lifetimes:
            life_points = processed_points(life, query)
            points += [[round(t, 3), int(round(offset + total))] for t, total in life_points]
            if life_points:
                offset += life_points[-1][1]
        rows.append({"query_name": names.get(query, query), "query_id": query, "points": points})
    reactions = [{"reaction": reaction_name(metrics), "end": round(metrics["end_time_ns"] / 1e9, 3),
                  "records": metrics.get("record_count")} for metrics in perf]
    return {"queries": sorted(rows, key=lambda row: row["query_name"]),
            "reactions": sorted(reactions, key=lambda row: row["reaction"])}


def resolve_baseline(path):
    """The baseline's summary.json: PATH itself, PATH/summary.json or PATH/server_metrics/summary.json."""
    path = Path(path)
    for candidate in (path, path / "summary.json", path / "server_metrics" / "summary.json"):
        if candidate.is_file():
            return candidate
    return None


def label_at(labels, path):
    value = labels
    for part in path.split("."):
        value = value.get(part) if isinstance(value, dict) else None
    return value


def label_mismatches(crash, baseline):
    configs = [labels.get("config") if isinstance(labels.get("config"), dict) else {} for labels in (crash, baseline)]
    # Every crash run sets these by design, so they would flag on every proper pair.
    keys = (set(configs[0]) | set(configs[1])) - {"crash_inject", "persist_config"}
    paths = sorted(list(LABEL_PATHS) + [f"config.{key}" for key in keys])
    return [{"label": path, "crash": label_at(crash, path), "baseline": label_at(baseline, path)}
            for path in paths if label_at(crash, path) != label_at(baseline, path)]


def is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def compare(crash, baseline):
    if not is_number(crash) or not is_number(baseline):
        return None
    delta = crash - baseline
    return {"crash": round(crash, 3), "baseline": round(baseline, 3), "delta": round(delta, 3),
            "delta_pct": round(100 * delta / baseline, 1) if baseline else None}


def reached_at(points, count):
    """When a [[t, processed], ...] curve first reached `count`, interpolated
    between scrapes; None if it never did."""
    if count is None:
        return None
    previous = None
    for t, processed in points:
        if processed >= count:
            if previous is None or processed == count:
                return round(float(t), 3)
            t0, before = previous
            return round(t0 + (t - t0) * (count - before) / (processed - before), 3)
        previous = (t, processed)
    return None


AFTER_KEYS = ("reaction", "processed_at_crash", "scrape_age_s", "baseline_reached_at", "crash_s", "baseline_s",
              "delta", "delta_pct", "note")


def after_crash_block(summary, baseline):
    """The time each caught-up reaction needed after the SIGKILL against the time
    the baseline needed for the same remaining work; the top level is the
    reaction that caught up last. The crash run's count comes from the scrape
    `scrape_age_s` before the kill, so the baseline's time is counted from that
    long after it reached the same count."""
    empty = {**dict.fromkeys(AFTER_KEYS), "by_reaction": []}
    progress = baseline.get("progress")
    if not isinstance(progress, dict):
        return {**empty, "note": "baseline summary.json has no progress; re-run summarize.py on it"}
    block = summary.get("recovery") or {}
    caught = [row for row in block.get("reactions") or [] if row.get("status") == "caught_up"]
    if not caught:
        return {**empty, "note": "no reaction caught up after the crash"}
    processed = {query["query_name"]: query for query in block.get("queries") or []}
    points = {query.get("query_name"): query.get("points") or [] for query in progress.get("queries") or []}
    ends = {row.get("reaction"): row.get("end") for row in progress.get("reactions") or []}
    entries = []
    for row in caught:
        name = row["reaction"]
        query = processed.get(name) or {}
        entry = {**dict.fromkeys(AFTER_KEYS), "reaction": name, "processed_at_crash": query.get("processed_at_crash"),
                 "scrape_age_s": query.get("processed_scrape_age_s"), "crash_s": row["caught_up_s"]}
        reached = reached_at(points.get(name, []), entry["processed_at_crash"])
        if entry["processed_at_crash"] is None:
            entry["note"] = f"no processed-event count for {name} before the crash"
        elif reached is None:
            entry["note"] = f"the baseline's {name} never processed {entry['processed_at_crash']} events"
        elif ends.get(name) is None:
            entry["note"] = f"the baseline has no end time for {name}"
        else:
            baseline_s = round(ends[name] - reached - (entry["scrape_age_s"] or 0.0), 3)
            delta = round(entry["crash_s"] - baseline_s, 3)
            entry.update(baseline_reached_at=reached, baseline_s=baseline_s, delta=delta,
                         delta_pct=round(100 * delta / baseline_s, 1) if baseline_s else None)
        entries.append(entry)
    return {**max(entries, key=lambda entry: entry["crash_s"]), "by_reaction": entries}


def overhead_block(summary, baseline):
    """The crash run against a no-crash run's summary.json: after the crash (same
    remaining work), the whole load window, and its CPU."""
    block = {"baseline": baseline, "error": None, "label_mismatches": [], "approximate": None,
             "after_crash": None, "window_s": None, "cpu_s": None, "note": None}
    path = resolve_baseline(baseline)
    try:
        base = json.loads(path.read_text(encoding="utf-8")) if path else None
    except (OSError, ValueError):
        base = None
    if not isinstance(base, dict):
        block["error"] = f"no summary.json at {baseline}"
        return block
    labels = base.get("labels") or {}
    if label_at(labels, "config.crash_inject") not in (None, "off") or base.get("crash"):
        block["error"] = "the baseline is itself a crash run"
        return block
    crash_window, base_window = summary.get("window") or {}, base.get("window") or {}
    base_process = base.get("process") or {}
    block.update(
        label_mismatches=label_mismatches(summary.get("labels") or {}, labels),
        approximate=bool(crash_window.get("approximate") or base_window.get("approximate")),
        after_crash=after_crash_block(summary, base),
        window_s=compare(crash_window.get("seconds"), base_window.get("seconds")),
        cpu_s=compare((summary.get("process") or {}).get("cpu_seconds"), base_process.get("cpu_seconds")),
    )
    if "cpu_seconds" not in base_process:
        block["note"] = "baseline summary.json has no process.cpu_seconds; re-run summarize.py on it"
    return block


def headline(block):
    """The recovery part of summarize.py's one-line headline ("" without a crash)."""
    if not block:
        return ""
    if block["recovery_time_s"] is None:
        text = f"; recovery time n/a ({block['recovery_time_note']})"
    else:
        text = f"; recovery time {block['recovery_time_s']:.1f} s"
    overhead = block.get("overhead") or {}
    after = overhead.get("after_crash") or {}
    if after.get("delta") is not None:
        text += f" ({after['delta']:+.1f} s vs baseline after the crash)"
    elif overhead.get("error"):
        text += f", baseline: {overhead['error']}"
    elif overhead:
        text += f" (vs baseline: n/a, {after.get('note')})"
    return text


def clock(t):
    ms = int(round(t * 1000))
    return f"{datetime.fromtimestamp(ms // 1000, timezone.utc):%H:%M:%S}.{ms % 1000:03d}Z"


def number(value):
    return "n/a" if value is None else f"{value:,}"


def after_kill(value):
    return "n/a" if value is None else f"+{value:.1f} s"


def outbox_cell(query):
    entries, capacity = query.get("outbox_entries_at_crash"), query.get("outbox_capacity")
    if entries is None:
        return "n/a"
    return f"{entries:,} / " + ("default" if capacity is None else f"{capacity:,}")


def triggers_cell(triggers):
    if triggers is None:
        return "n/a"
    fired = [f"{n:,} {policy}" for policy, n in triggers.items() if n]
    return ", ".join(fired) if fired else "0"


def caught_up_cell(row):
    if row is None:
        return "n/a"
    if row["status"] == "caught_up":
        return after_kill(row["caught_up_s"])
    return "before crash" if row["status"] == "finished_before_crash" else "not caught up"


def verdict_cell(verdict, name):
    entry = ((verdict or {}).get("results") or {}).get(name)
    passed = entry.get("passed") if isinstance(entry, dict) else None
    return "✅ pass" if passed is True else "❌ fail" if passed is False else "-"


def table_rows(block, verdict):
    """One row per (query, server reaction); caught up and determinism come from
    the test-service reaction named after the query."""
    reactions = {row["reaction"]: row for row in block.get("reactions") or []}
    rows = []
    for query in block.get("queries") or []:
        name = query["query_name"]
        for server in query.get("reactions") or [{}]:
            rows.append([f"`{name}`", outbox_cell(query), after_kill(query.get("backlog_drained_s")),
                         number(server.get("lag_at_restart")), number(server.get("gaps_detected")),
                         triggers_cell(server.get("recovery_triggers")), number(server.get("dedup_skips")),
                         caught_up_cell(reactions.get(name)), verdict_cell(verdict, name)])
    queries = {query["query_name"] for query in block.get("queries") or []}
    for name, row in reactions.items():
        if name not in queries:
            rows.append([f"`{name}`"] + ["n/a"] * 6 + [caught_up_cell(row), verdict_cell(verdict, name)])
    return rows


def percent(entry):
    return "n/a" if entry.get("delta_pct") is None else f"{entry['delta_pct']:+.1f} %"


def overhead_lines(overhead):
    if not overhead:
        return ["Overhead: no baseline (set `RECOVERY_BASELINE`, or rerun `summarize.py --baseline`)."]
    where = f"Overhead vs baseline `{overhead['baseline']}`"
    if overhead.get("error"):
        return [f"{where}: n/a ({overhead['error']})."]
    window, cpu, after = overhead.get("window_s"), overhead.get("cpu_s"), overhead.get("after_crash") or {}
    if after.get("delta") is not None:
        text = (f"after the crash {after['crash_s']:.1f} s vs {after['baseline_s']:.1f} s for the same remaining "
                f"work ({after['delta']:+.1f} s, {percent(after)})")
    else:
        text = f"after the crash n/a ({after['note']})" if after.get("note") else "after the crash n/a"
    text += "; whole run (approximate)" if overhead.get("approximate") else "; whole run"
    if window:
        text += f" {window['crash']:.1f} s vs {window['baseline']:.1f} s ({window['delta']:+.1f} s, {percent(window)})"
    else:
        text += " n/a"
    if cpu:
        text += f"; CPU {cpu['crash']:.1f} vs {cpu['baseline']:.1f} CPU-s ({cpu['delta']:+.1f}, {percent(cpu)})"
    else:
        text += f"; CPU n/a ({overhead['note']})" if overhead.get("note") else "; CPU n/a"
    mismatches = overhead.get("label_mismatches") or []
    labels = "Labels differ: " + ", ".join(f"`{m['label']}` ({m['crash']} vs {m['baseline']})" for m in mismatches) \
        + "." if mismatches else "Labels match."
    return [f"{where} (one pair, so it includes run-to-run noise): {text}.", labels]


def markdown(summary, verdict=None):
    """The Recovery section for summary.md, or "" for a run without a crash."""
    block = (summary or {}).get("recovery")
    if not block:
        return ""
    intro = f"SIGKILL at {clock(block['sigkill_at'])}"
    if block.get("sigkill_into_window_s") is not None:
        intro += f", {block['sigkill_into_window_s']:.1f} s into the load window"
    healthy = block.get("server_healthy_s")
    intro += "; server not healthy again." if healthy is None else f"; server healthy after {healthy:.1f} s."
    if block.get("recovery_time_s") is None:
        time = f"**Recovery time: n/a** ({block.get('recovery_time_note')})"
    else:
        time = f"**Recovery time: {block['recovery_time_s']:.1f} s** (SIGKILL → last reaction caught up)"
    lines = [START, "### Recovery", "", intro, "", time, ""]
    rows = table_rows(block, verdict)
    if rows:
        lines += ["| " + " | ".join(COLUMNS) + " |", "| " + " | ".join(ALIGN) + " |"]
        lines += ["| " + " | ".join(row) + " |" for row in rows] + [""]
    return "\n".join(lines + overhead_lines(block.get("overhead")) + [END]) + "\n"


def write_section(path, section):
    """Put the section at the end of an existing file, replacing an earlier copy."""
    path = Path(path)
    if not path.is_file():
        return False
    text = path.read_text(encoding="utf-8")
    start = text.find(START)
    if start >= 0:
        end = text.find(END, start)
        stop = len(text) if end < 0 else end + len(END)
        text = text[:start] + text[stop:].removeprefix("\n")
    path.write_text(text.rstrip("\n") + "\n\n" + section, encoding="utf-8")
    return True


def read_object(path):
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    md = commands.add_parser("markdown", help="render the Recovery section for summary.md")
    md.add_argument("summary", help="the run's server_metrics/summary.json")
    md.add_argument("--verdict", help="determinism_verdict.json (default: in the folder holding server_metrics/)")
    md.add_argument("--into", help="put the section into this file, if it exists")
    md.add_argument("--also-append", help="also append the section to this file, e.g. $GITHUB_STEP_SUMMARY")
    args = parser.parse_args(argv)

    summary = read_object(args.summary)
    if summary is None:
        print(f"error: cannot read {args.summary}", file=sys.stderr)
        return 1
    verdict = read_object(args.verdict or Path(args.summary).parent.parent / "determinism_verdict.json")
    section = markdown(summary, verdict)
    if not section:
        return 0
    if args.into:
        write_section(args.into, section)
    if args.also_append:
        with open(args.also_append, "a", encoding="utf-8") as out:
            out.write("\n" + section)
    if not args.into and not args.also_append:
        sys.stdout.write(section)
    return 0


if __name__ == "__main__":
    sys.exit(main())
