#!/usr/bin/env python3
"""Recovery numbers for crash-restart runs (#108).

summarize.py adds recovery_block() to summary.json when events.jsonl has a
crash_sigkill. All times are seconds after the SIGKILL.

* Caught up: a test-service reaction has caught up when it receives its last
  expected record, i.e. its PerformanceMetrics stop in a run that ended by the
  completion marker. The recovery time is the slowest reaction's. A run ended
  by settle, timeout or error has none.
* Breakdown: when the server answered /health again, and when each query's
  processed-event count stopped rising (its backlog drained, to within one
  scrape interval).
* Per server reaction: the first checkpoint lag scraped after the restart (an
  upper bound on the backlog replayed from the outbox), and the gaps, recovery
  triggers and dedup skips counted by the restarted server.
* Per query: the outbox entries at the last scrape before the SIGKILL.

The restarted process reports a whole-second process start that can precede
the SIGKILL, so the post-crash lifetime is chosen by its first scrape.
"""

from bisect import bisect_right

TRIGGER_POLICIES = ("strict", "auto_reset", "auto_skip_gap")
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


def backlog_drained_at(post, query):
    """First scrape from which the query's processed-event count no longer rose,
    or None when it was still rising at the restarted server's last scrape."""
    totals = {}
    for _, ts, vs in matching(post, PROCESSED, query_id=query):
        for t, v in zip(ts, vs):
            totals[t] = totals.get(t, 0.0) + v
    if not totals:
        return None
    times = sorted(totals)
    if len(times) >= 2 and totals[times[-1]] != totals[times[-2]]:
        return None
    return next(t for t in times if totals[t] == totals[times[-1]])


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


def reaction_statuses(perf, kill, how):
    rows = []
    for metrics in perf:
        end = metrics["end_time_ns"] / 1e9
        row = {"reaction": str(metrics.get("test_run_reaction_id") or "").rsplit(".", 1)[-1],
               "records": metrics.get("record_count"), "status": "caught_up", "caught_up_s": None, "note": None}
        if end <= kill:
            row["status"] = "finished_before_crash"
        elif how not in (None, "marker"):
            row.update(status="not_caught_up", note=f"run ended by {how}")
        else:
            row["caught_up_s"] = seconds(end - kill)
        rows.append(row)
    return sorted(rows, key=lambda row: row["reaction"])


def recovery_time(rows, how):
    caught = [row["caught_up_s"] for row in rows if row["status"] == "caught_up"]
    if any(row["status"] == "not_caught_up" for row in rows):
        return None, f"run ended by {how}"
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
    how = window.get("how") if window else None
    rows = reaction_statuses(perf, kill, how)
    time, note = recovery_time(rows, how)
    capacity = (meta.get("config") or {}).get("outbox_capacity")

    queries = []
    for query, reactions in subscriptions([life for life in (pre, post) if life is not None]).items():
        outbox, age = outbox_at_crash(pre, query, kill)
        drained = backlog_drained_at(post, query)
        queries.append({
            "query_name": names.get(query, query), "query_id": query,
            "outbox_entries_at_crash": count(outbox), "outbox_scrape_age_s": seconds(age),
            "outbox_capacity": capacity,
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
