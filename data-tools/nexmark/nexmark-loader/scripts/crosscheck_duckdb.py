#!/usr/bin/env python3
# Copyright 2026 The Drasi Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Check the loader's answer keys against upstream Nexmark's own SQL.

    pip install duckdb
    python3 scripts/crosscheck_duckdb.py [--events N] [--generators 1 8] [--queries q0 q1 ...]

For each generator count, this:
1. generates the events with nexmark-generator;
2. loads them into DuckDB as one table, split into the `person`, `auction` and
   `bid` views by upstream's own `ddl_views.sql`;
3. runs each query's `SELECT` from upstream's `q<N>.sql`, downloaded at the
   pinned commit, with only the dialect changes DuckDB needs (`--show-sql`
   prints them);
4. compares the rows with `nexmark-loader expected` as multisets (duplicate rows
   count).

Value conventions compared, not rewritten into the SQL:
- q1: upstream's price is an exact DECIMAL(23, 3); the loader's (and Drasi's) is
  the 64-bit float `0.908 * price`. Rounded to 3 places it must equal upstream's
  decimal, and it must be exactly the float Drasi computes.
- q4: upstream's output column is BIGINT, and Flink's AVG of a BIGINT rounds
  down; DuckDB's AVG is a DOUBLE, so it is rounded down for the comparison.

Exits with status 0 when every query matches.
"""

import argparse
import json
import math
import re
import subprocess
import sys
import tempfile
import urllib.request
from collections import Counter
from decimal import Decimal
from pathlib import Path

UPSTREAM_COMMIT = "6b3646c3baec701f1fa74baf938d235f742e5d3c"
UPSTREAM_QUERIES = (
    f"https://raw.githubusercontent.com/nexmark/nexmark/{UPSTREAM_COMMIT}"
    "/nexmark-flink/src/main/resources/queries"
)

LOADER_DIR = Path(__file__).resolve().parent.parent
GENERATOR_DIR = LOADER_DIR.parent / "nexmark-generator"

# The loader's result columns, in RETURN order (src/query.rs).
COLUMNS = {
    "q0": ["auction", "bidder", "price", "dateTime", "extra"],
    "q1": ["auction", "bidder", "price", "dateTime", "extra"],
    "q2": ["auction", "price"],
    "q3": ["name", "city", "state", "id"],
    "q4": ["id", "final"],
    "q8": ["id", "name", "stime"],
}

# Generator JSON lines, typed so a line without a key reads as NULL.
EVENT_COLUMNS = {
    "event_id": "BIGINT",
    "event_type": "VARCHAR",
    "person": "STRUCT(id BIGINT, name VARCHAR, emailAddress VARCHAR, creditCard VARCHAR, "
              "city VARCHAR, state VARCHAR, dateTime BIGINT, extra VARCHAR)",
    "auction": "STRUCT(id BIGINT, itemName VARCHAR, description VARCHAR, initialBid BIGINT, "
               "reserve BIGINT, dateTime BIGINT, expires BIGINT, seller BIGINT, category BIGINT, "
               "extra VARCHAR)",
    "bid": "STRUCT(auction BIGINT, bidder BIGINT, price BIGINT, channel VARCHAR, url VARCHAR, "
           "dateTime BIGINT, extra VARCHAR)",
}


def fetch(name, cache):
    path = cache / name
    if not path.exists():
        with urllib.request.urlopen(f"{UPSTREAM_QUERIES}/{name}", timeout=60) as response:
            path.write_bytes(response.read())
    return path.read_text()


def strip_comments(sql):
    return "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))


def to_duckdb(sql):
    """The only dialect changes: Flink's backtick identifiers, and the TUMBLE
    table function rewritten as Flink defines its windows (window_start =
    t - t % size) over epoch-millisecond `dateTime`."""
    sql = sql.replace("`", '"')
    tumble = re.compile(
        r"TABLE\(\s*TUMBLE\(\s*TABLE\s+(\w+)\s*,\s*DESCRIPTOR\(\s*\"dateTime\"\s*\)\s*,"
        r"\s*INTERVAL\s+'(\d+)'\s+SECOND\s*\)\s*\)",
        re.IGNORECASE,
    )

    def window(match):
        table, ms = match.group(1), int(match.group(2)) * 1000
        start = f'"dateTime" - "dateTime" % {ms}'
        return (f"(SELECT *, {start} AS window_start, {start} + {ms} AS window_end "
                f"FROM {table})")

    return tumble.sub(window, sql)


def upstream_select(query, cache):
    """The SELECT that feeds upstream's blackhole table."""
    sql = strip_comments(fetch(f"{query}.sql", cache))
    match = re.search(rf"INSERT\s+INTO\s+nexmark_{query}\s+(.*?);", sql, re.IGNORECASE | re.DOTALL)
    if not match:
        raise SystemExit(f"no INSERT INTO nexmark_{query} in upstream {query}.sql")
    return to_duckdb(match.group(1).strip())


def load_events(con, events_path, cache):
    columns = ", ".join(f"{name}: '{kind}'" for name, kind in EVENT_COLUMNS.items())
    # As ddl_gen.sql: event_type 0/1/2 and a top-level `dateTime` per event type.
    con.execute(f"""
        CREATE TABLE nexmark AS
        SELECT CASE event_type WHEN 'person' THEN 0 WHEN 'auction' THEN 1 ELSE 2 END AS event_type,
               person, auction, bid,
               CASE event_type WHEN 'person' THEN person.dateTime
                               WHEN 'auction' THEN auction.dateTime
                               ELSE bid.dateTime END AS "dateTime"
        FROM read_json('{events_path}', format = 'newline_delimited', columns = {{{columns}}})
    """)
    views = strip_comments(fetch("ddl_views.sql", cache)).replace("${NEXMARK_TABLE}", "nexmark")
    for statement in to_duckdb(views).split(";"):
        if statement.strip():
            con.execute(statement)


def loader_rows(binary, query, args, generators):
    out = subprocess.run(
        [binary, "expected", "--query", query, "--events", str(args.events),
         "--seed", str(args.seed), "--generators", str(generators)],
        check=True, capture_output=True, text=True).stdout
    return [tuple(json.loads(line)[c] for c in COLUMNS[query]) for line in out.splitlines()]


def normalise(query, loader, upstream):
    """Brings both sides to upstream's value conventions; returns (loader, upstream, notes)."""
    notes = []
    if query == "q1":
        if any(not isinstance(r[2], float) for r in loader):
            notes.append("some loader prices aren't floats")
        loader = [(a, b, Decimal(p).quantize(Decimal("0.001")), t, e) for a, b, p, t, e in loader]
        upstream = [(a, b, Decimal(p), t, e) for a, b, p, t, e in upstream]
    if query == "q4":
        def flink_avg(value):
            nearest = round(value)
            return nearest if abs(value - nearest) < 1e-6 else math.floor(value)
        upstream = [(category, flink_avg(avg)) for category, avg in upstream]
    return loader, upstream, notes


def q1_floats_match_drasi(con, loader):
    """Every q1 price is exactly the float Drasi computes, 0.908 * (price as f64)."""
    drasi = con.execute(
        'SELECT auction, bidder, 0.908::DOUBLE * price::DOUBLE, "dateTime", extra FROM bid'
    ).fetchall()
    return Counter(loader) == Counter(drasi)


def compare(loader, upstream):
    lc, uc = Counter(loader), Counter(upstream)
    return list((uc - lc).elements()), list((lc - uc).elements())


def build(crate):
    subprocess.run(["cargo", "build", "--release", "--quiet"], cwd=crate, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--events", type=int, default=1_000_000)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--generators", type=int, nargs="+", default=[1, 8])
    parser.add_argument("--queries", nargs="+", default=list(COLUMNS))
    parser.add_argument("--show-sql", action="store_true",
                        help="print the SQL run for each query (to stderr)")
    args = parser.parse_args()
    try:
        import duckdb
    except ImportError:
        raise SystemExit("this check needs DuckDB: pip install duckdb")
    unknown = sorted(set(args.queries) - set(COLUMNS))
    if unknown:
        raise SystemExit(f"unsupported queries: {unknown} (expected some of {list(COLUMNS)})")

    build(GENERATOR_DIR)
    build(LOADER_DIR)
    generator_bin = GENERATOR_DIR / "target/release/nexmark-generator"
    loader_bin = LOADER_DIR / "target/release/nexmark-loader"

    failures = 0
    print(f"upstream nexmark/nexmark@{UPSTREAM_COMMIT[:7]}, DuckDB {duckdb.__version__}, "
          f"{args.events:,} events, seed {args.seed}\n")
    print("| Generators | Query | Loader rows | Upstream rows | Result |")
    print("|---:|---|---:|---:|---|")
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        cache = tmp / "upstream"
        cache.mkdir()
        for generators in args.generators:
            events = tmp / f"events-{generators}.jsonl"
            with events.open("w") as out:
                subprocess.run([generator_bin, "--events", str(args.events), "--seed",
                                str(args.seed), "--generators", str(generators)],
                               check=True, stdout=out)
            con = duckdb.connect()
            load_events(con, events, cache)
            for query in args.queries:
                sql = upstream_select(query, cache)
                if args.show_sql:
                    print(f"\n-- {query} ({generators} generators)\n{sql}\n", file=sys.stderr)
                upstream = con.execute(sql).fetchall()
                raw_loader = loader_rows(loader_bin, query, args, generators)
                loader, upstream, notes = normalise(query, raw_loader, upstream)
                missing, extra = compare(loader, upstream)
                if query == "q1" and not q1_floats_match_drasi(con, raw_loader):
                    notes.append("prices aren't exactly 0.908 * price as f64")
                ok = not missing and not extra and not notes
                failures += not ok
                verdict = "match" if ok else (
                    f"MISMATCH: {len(missing)} missing, {len(extra)} extra"
                    + (f"; {'; '.join(notes)}" if notes else "")
                    + (f"; e.g. missing {missing[:2]}" if missing else "")
                    + (f"; e.g. extra {extra[:2]}" if extra else ""))
                print(f"| {generators} | {query} | {len(loader):,} | {len(upstream):,} | {verdict} |",
                      flush=True)
            con.close()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
