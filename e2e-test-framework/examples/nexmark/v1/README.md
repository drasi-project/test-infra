# Nexmark V1-derived benchmark for Drasi

Measures how long Drasi Server takes to process a
[Nexmark](https://github.com/nexmark/nexmark) workload, one query at a time.
Only Drasi's time is measured: events are generated before the clock starts,
and the harness is checked so it doesn't become the bottleneck. q0–q3 and q8
run today. q4 is written but blocked by a Drasi bug. See [Queries](#queries)
for the full list, including the queries Drasi can't express yet.

**This is a Nexmark V1-derived benchmark, not an official Nexmark result.**
Every deviation from upstream V1 is listed below and in each run's
`summary.md`. Results are not directly comparable with published Flink or
RisingWave Nexmark numbers.

```
nexmark-loader ──gRPC StreamEvents──▶ Drasi Server: source → query → reaction ──gRPC ProcessResults──▶ nexmark-loader
```

- [`nexmark-generator`](../../../../data-tools/nexmark/nexmark-generator/README.md)
  produces the events, using the upstream generator's rules.
- [`nexmark-loader`](../../../../data-tools/nexmark/nexmark-loader/README.md)
  pre-generates them, sends them to Drasi's gRPC source, receives the query's
  results from Drasi's gRPC reaction, checks them, and times the run.
- `run.sh` starts a fresh Drasi Server, applies the components for one query,
  runs the loader, and summarizes Drasi's CPU and memory over exactly the timed
  window.

## Prerequisites

- A Drasi Server release binary, with the `source_grpc` and `reaction_grpc`
  plugins (`libdrasi_source_grpc.*`, `libdrasi_reaction_grpc.*`) in
  `$(dirname $DRASI_SERVER_BIN)/plugins`.
- Rust and `protoc` to build the loader (for example `brew install protobuf`).
- `curl`, `jq` and `python3`.
- Free local ports 8080, 50051 and 50052 (configurable).

## Running

```bash
cd e2e-test-framework/examples/nexmark/v1

# Default: q0, 100,000 events, persistent state.
DRASI_SERVER_BIN=/path/to/drasi-server/target/release/drasi-server ./run.sh

# q3, 1,000,000 events, in-memory state.
DRASI_SERVER_BIN=/path/to/drasi-server/target/release/drasi-server \
NEXMARK_QUERY=q3 NEXMARK_STATE=memory NEXMARK_EVENTS=1000000 NEXMARK_TIMEOUT_SECS=1800 \
./run.sh

# Every supported query in turn, stopping at the first failure.
for q in q0 q1 q2 q3 q8; do
  DRASI_SERVER_BIN=/path/to/drasi-server/target/release/drasi-server \
  NEXMARK_QUERY=$q NEXMARK_STATE=memory ./run.sh || break
done
```

The script exits with status 0 when the run passed. Every run starts from an
empty data folder (a cold start) and writes to a new
`artifacts/<timestamp>/` folder. Like upstream, each query runs on its own.

| Setting | Default | Meaning |
|---|---|---|
| `DRASI_SERVER_BIN` | required | Drasi Server binary; its plugins must be in `$(dirname)/plugins` |
| `NEXMARK_QUERY` | q0 | `q0`, `q1`, `q2`, `q3` or `q8`; `q4` only with `NEXMARK_ALLOW_BLOCKED=1` |
| `NEXMARK_ALLOW_BLOCKED` | unset | `1` runs a query blocked by a known Drasi bug (q4), for example to check a Drasi build with the fix |
| `NEXMARK_EVENTS` | 100000 | Events to send (all types; about 92% are bids) |
| `NEXMARK_STATE` | persistent | `persistent` or `memory`; see [State](#state) |
| `NEXMARK_SEED` | 0 | Generator seed |
| `NEXMARK_GENERATORS` | 1 | Nexmark generators (Flink V1 uses 8) |
| `NEXMARK_TIMEOUT_SECS` | 600 | Limit for each loader phase; the whole timed window must fit in it, so raise it for large runs |
| `NEXMARK_SETTLE_SECS` | 2 | Time results still in flight get after the end marker's result, and the wait after completion for any unexpected extra result |
| `NEXMARK_LOADER_BIN` | built | A pre-built `nexmark-loader`; by default the script runs `cargo build --release` |
| `DRASI_ADMIN_PORT` | 8080 | Drasi Server admin and metrics port |
| `DRASI_SOURCE_PORT` | 50051 | Drasi's gRPC source port |
| `LOADER_PORT` | 50052 | Port the loader receives the query's results on |
| `METRICS_SCRAPE_INTERVAL_SECS` | 0.25 | How often Drasi's metrics are scraped |
| `WORK_DIR` | `.work/<timestamp>` | Scratch folder (server data, start file); must be new or empty |
| `ARTIFACTS_DIR` | `artifacts/<timestamp>` | Results folder; must be new or empty |

### What a run does

1. Build and start `nexmark-loader`. It pre-generates every event and waits.
2. Start Drasi Server from an empty data folder with
   `base/drasi_server.<state>.yaml`, and start scraping its metrics.
3. Apply the gRPC source, the query (`components/<query>.json`) and the gRPC
   reaction (`components/reaction.json`), and wait until all three are
   `Running`.
4. Signal the loader. It sends a warm-up probe, starts the clock, streams every
   event followed by an [end marker](#end-marker), and stops the clock when the
   end marker's result has arrived and the result set is the expected one.
5. Stop the server and write `summary.md`.

### Running a suite

`run_suite.sh` runs several queries, state modes and repeats with `run.sh`,
then writes one combined table:

```bash
DRASI_SERVER_BIN=/path/to/drasi-server/target/release/drasi-server \
NEXMARK_STATES=memory NEXMARK_REPEATS=3 ./run_suite.sh
```

| Setting | Default | Meaning |
|---|---|---|
| `NEXMARK_QUERIES` | `q0 q1 q2 q3 q8` | Queries to run |
| `NEXMARK_STATES` | `$NEXMARK_STATE`, else `persistent` | State modes to run, for example `memory persistent` |
| `NEXMARK_REPEATS` | 3 | Runs of each query and state mode |
| `SUITE_DIR` | `artifacts/suite-<timestamp>` | Results folder; one subfolder per run, named `<query>-<state>-<repeat>` |

Every `run.sh` setting (`NEXMARK_EVENTS`, `NEXMARK_TIMEOUT_SECS`, ports, ...)
applies to every run.
- **Order:** each repeat runs every query and state once before the next
  repeat starts, so a slow drift in the machine affects every query alike.
- **Failures:** a failed run doesn't stop the suite, but the script exits
  non-zero.
- **Report:** `suite_report.py SUITE_DIR` (run automatically) writes
  `SUITE_DIR/suite.md`. Per query and state mode it shows:
  - the median throughput over the passed runs, with the minimum, maximum and
    spread;
  - Drasi's median cores, throughput per core and highest peak RSS;
  - Flink V1's published throughput per core next to Drasi's.

  Failed runs are listed with their reason.

## Results

Each run writes `artifacts/<timestamp>/`:

| Path | Contents |
|---|---|
| `summary.md` | Verdict, headline table, details, where the time went, and the methodology deviations |
| `nexmark_v1_result.json` | The loader's full report: timings, delivery, correctness, loader self-check |
| `performance_metrics/nexmark-<query>.json` | The timed window the server metrics are summarized over |
| `server_metrics/summary.json` | Drasi's CPU, memory, queue depths and per-operation timings over that window |
| `server_metrics/samples.jsonl.gz` | Every raw metrics scrape |
| `drasi_config/` | The exact server config and component bodies the run applied |
| `logs/` | `loader.log` and `drasi-server.log` |

The headline table in `summary.md`:

| Column | Meaning |
|---|---|
| Results | Rows in the query's final result set (the probe's and end marker's excluded) |
| Time (s) | From the first event sent until the end marker's result has arrived and the result set is the expected one |
| Throughput (events/s) | All generated events, divided by the time (as upstream); the end marker isn't counted |
| Drasi cores (avg) | Drasi Server's process CPU over the timed window |
| Cores × time | Core-seconds Drasi used |
| Throughput / core | Upstream's headline efficiency metric |
| Drasi peak RSS (MiB) | Drasi Server's peak resident memory in the window |

The timed window covers only the run itself. It excludes pre-generation,
server start-up, component start-up and the warm-up probe.

### Where the time went, and checking that Drasi was the bottleneck

For a run that passed, `summary.md` has a **Where the time went** section, from
Drasi's metrics over the timed window:
- **Time per event**, broken into the query's processing (`transform`, with
  the query engine's share) and confirming delivery (`confirm_outputs`). The
  query handles one event at a time, so the stages add up to roughly the time
  per event.
- **A bottleneck verdict.** "Drasi" means both:
  - the query's input queue averaged at least 80% of its peak depth, so events
    were waiting on Drasi;
  - the loader used less than 80% of a core.

  Otherwise the verdict is "not established", and the result may not measure
  Drasi's limit. A short `persistent` run whose queue was still filling gets
  this verdict too.

The figures come from `server_metrics/summary.json`: the query's
`drasi_component_operation_duration` and `drasi_query_engine_duration`, and
the `drasi_queue_depth` entry whose `queue_edges` end in `-> <query>`.

## Queries

Upstream V1 defines q0–q22, plus q23 added in December 2025
(`nexmark-flink/src/main/resources/queries/` at
[`6b3646c`](https://github.com/nexmark/nexmark/tree/6b3646c3baec701f1fa74baf938d235f742e5d3c/nexmark-flink/src/main/resources/queries)).
q1–q8 come from the original Nexmark paper; the others were added later.

| Query | Name | Status |
|---|---|---|
| q0 | Pass through | Runs |
| q1 | Currency conversion | Runs |
| q2 | Selection | Runs |
| q3 | Local item suggestion | Runs |
| q4 | Average price for a category | [Blocked by a Drasi bug](#q4-is-blocked-by-a-drasi-bug) |
| q5 | Hot items | [Not expressible in Drasi yet](#queries-drasi-cant-express-yet) |
| q6 | Average selling price by seller | [Skipped](#queries-drasi-cant-express-yet); upstream doesn't run it on Flink either |
| q7 | Highest bid | [Not expressible in Drasi yet](#queries-drasi-cant-express-yet) |
| q8 | Monitor new users | Runs |
| q9–q23 | Beam and later additions | Not attempted yet |

Each query is the Cypher equivalent of upstream's SQL, in
`components/<query>.json`. Upstream sends every result to a `blackhole` sink;
only the `SELECT` part is shown below.

Events arrive as nodes labelled `Person`, `Auction` and `Bid`, with upstream's
field names as properties. Upstream likewise reads one stream and splits it
into the `person`, `auction` and `bid` views (`ddl_views.sql`), so every query
uses one Drasi source.

### q0: pass through

```sql
SELECT auction, bidder, price, `dateTime`, extra FROM bid;
```

```cypher
MATCH (b:Bid)
RETURN b.auction AS auction, b.bidder AS bidder, b.price AS price,
       b.dateTime AS dateTime, b.extra AS extra
```

### q1: currency conversion

```sql
SELECT auction, bidder, 0.908 * price as price, `dateTime`, extra FROM bid;
```

```cypher
MATCH (b:Bid)
RETURN b.auction AS auction, b.bidder AS bidder, 0.908 * b.price AS price,
       b.dateTime AS dateTime, b.extra AS extra
```

Upstream's `price` is an exact `DECIMAL(23, 3)`. Drasi has no decimal type, so
it is a 64-bit float (for example `127.12000000000001` rather than `127.120`).
There's no rounding step, because upstream has none.

### q2: selection

```sql
SELECT auction, price FROM bid WHERE MOD(auction, 123) = 0;
```

```cypher
MATCH (b:Bid)
WHERE b.auction % 123 = 0
RETURN b.auction AS auction, b.price AS price
```

The original Nexmark paper selects five fixed auction ids. V1 replaced them
with `MOD(auction, 123) = 0` because the fixed ids return only a few dozen rows
however large the run is; this benchmark follows V1.

### q3: local item suggestion

```sql
SELECT P.name, P.city, P.state, A.id
FROM auction AS A INNER JOIN person AS P on A.seller = P.id
WHERE A.category = 10 and (P.state = 'OR' OR P.state = 'ID' OR P.state = 'CA');
```

```cypher
MATCH (a:Auction)-[:SELLER]->(p:Person)
WHERE a.category = 10 AND p.state IN ['OR', 'ID', 'CA']
RETURN p.name AS name, p.city AS city, p.state AS state, a.id AS id
```

`SELLER` is a Drasi synthetic join, defined in the query's `joins`: it links an
`Auction` to the `Person` whose `id` equals the auction's `seller`. It is
Drasi's equivalent of SQL `JOIN … ON`. The loader never sends relationships;
Drasi does the join.

### q4: average price for a category

```sql
SELECT Q.category, AVG(Q.final)
FROM (
    SELECT MAX(B.price) AS final, A.category
    FROM auction A, bid B
    WHERE A.id = B.auction AND B.`dateTime` BETWEEN A.`dateTime` AND A.expires
    GROUP BY A.id, A.category
) Q
GROUP BY Q.category;
```

```cypher
MATCH (b:Bid)-[:AUCTION]->(a:Auction)
WHERE b.dateTime >= a.dateTime AND b.dateTime <= a.expires
WITH a.id AS auction, a.category AS category, max(b.price) AS final
RETURN category AS id, toInteger(avg(final)) AS final
```

- `AUCTION` is a synthetic join from `Bid.auction` to `Auction.id`.
- The `WITH` stage is the inner query (each auction's winning bid); the
  `RETURN` stage averages them per category. The columns are named after
  upstream's output table (`id`, `final`).
- Flink's `AVG` of a `BIGINT` is a `BIGINT` (integer division). Drasi's `avg`
  is a float, so `toInteger` (which rounds down) gives the same whole number for
  these positive values.
- There are five rows, one per category, and each is **updated** whenever an
  auction's winning bid rises: about 15,000 updates per 100,000 events. Flink
  also emits these updates, but its mini-batch combines them.
- **Drasi bug seen here:** a new group of the second (`RETURN`) aggregation
  whose first value equals the aggregate's default (0) is never emitted. Real
  prices are at least 100, so only a zero-priced test row is affected; the
  probe and end marker use non-zero prices. drasi-core tracks a related issue,
  [drasi-core#806](https://github.com/drasi-project/drasi-core/issues/806).

#### q4 is blocked by a Drasi bug

`run.sh` refuses q4 unless `NEXMARK_ALLOW_BLOCKED=1` is set, because Drasi
can't evaluate it correctly today
([drasi-core#1045](https://github.com/drasi-project/drasi-core/issues/1045)):
- **The bug:** when an auction's highest bid rises, the inner `max` stage
  passes the new value to the outer stage as a new row, not as an update of the
  old one. The outer `avg` (or `sum`, `count`) never drops the old value.
  - *Example:* one auction with bids 100 and 300 gives an average of 200 and
    a count of 2 auctions; the correct answer is 300 and 1.
  - Every later bid on the auction adds its maximum again. At 100,000 events,
    the per-category counts add up to about 91,000 "auctions" instead of about
    6,000.
  - The same query shape with an inner `sum` is correct, so the bug is
    specific to `max` in the first stage.
- **Why the run hangs:** on the Nexmark stream, `avg` fails with
  `FunctionError { function_name: "Avg", error: InvalidArgument(0) }` at the
  29th event, the first bid that raises an auction's existing maximum. The
  query then stops processing for good: its input queue stays full and the CPU
  idle. The error is only recorded in the query's own log
  (`/api/v1/instances/<instance>/queries/<id>/logs`) and in
  `drasi_errors{error_kind="processing"}`, not in the server log.
- **No fair rewrite:** replacing `avg` with `sum`/`count` avoids the error but
  returns wrong values, which the [methodology](#methodology) rules out.
  Drasi's Cypher has no other way to express "each auction's highest bid".

The loader keeps full q4 support (answer key, change tracking, probe and end
marker), so q4 can run as soon as Drasi has a fix.

### q8: monitor new users

```sql
SELECT P.id, P.name, P.starttime
FROM (
  SELECT id, name, window_start AS starttime, window_end AS endtime
  FROM TABLE(TUMBLE(TABLE person, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
  GROUP BY id, name, window_start, window_end
) P
JOIN (
  SELECT seller, window_start AS starttime, window_end AS endtime
  FROM TABLE(TUMBLE(TABLE auction, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
  GROUP BY seller, window_start, window_end
) A
ON P.id = A.seller AND P.starttime = A.starttime AND P.endtime = A.endtime;
```

```cypher
MATCH (a:Auction)-[:SELLER]->(p:Person)
WHERE p.dateTime - p.dateTime % 10000 = a.dateTime - a.dateTime % 10000
WITH p.id AS id, p.name AS name, p.dateTime - p.dateTime % 10000 AS starttime,
     count(a) AS auctions
RETURN id, name, starttime AS stime
```

- **Windows:** Drasi has no event-time window function (`drasi.slidingWindow`
  measures against the wall clock), so the 10-second tumbling window is
  computed from `dateTime`. `dateTime - dateTime % 10000` is exactly the window
  start Flink's `TUMBLE` assigns (`timestamp - timestamp % size`).
- **One row per person and window:** grouping by person and window (the `WITH`
  stage) gives one row per person per window however many auctions they
  created, as upstream's `GROUP BY` does. The `count` is only there to group;
  it isn't returned, so Drasi adds each row once and sends nothing for the
  person's later auctions in that window.
- **Output timing:** Drasi returns a row as soon as a person's window has an
  auction; Flink returns it when the window closes.
- **Window start type:** `stime` is epoch milliseconds rather than
  `TIMESTAMP(3)`.
- **Window span:** at V1's event rate (10 million events per second of event
  time), a 1,000,000-event run spans 0.1 s, so every event falls in one window.
  Upstream's 100,000,000 events span 10 s, also one window.

### Results that change

q0–q3 and q8 only add rows. q4's rows are aggregates that change, and Drasi's
gRPC reaction sends every change as an `UPDATE`:
- each item carries `row_signature`, the group's stable identity (the same for
  every update of one category);
- a new group's `UPDATE` comes from a default row (average 0) that was never
  added; a changed group's comes from its previous row;
- a change that leaves the returned row as it was isn't sent.

So for q4 the loader keeps the live result set keyed by `row_signature`, as
Drasi's own result index is: each `UPDATE` (or `ADD`) sets its group's row and
a `DELETE` removes it, and `before` isn't used. A change older (by `sequence`)
than the group's current row is ignored. The run is complete when that live
set equals the answer key.

### Results are kept, not discarded

Flink's q0–q3 hold no result state: each row goes straight to the `blackhole`
sink. A Drasi query is continuous and keeps its current result set, which
grows with the number of result rows (every bid for q0 and q1). It lives in RAM
in `memory` mode and on disk in `persistent` mode. Check a run's peak RSS in
`summary.md` before scaling up a `memory` run.

Keeping and delivering results is also most of Drasi's cost per event, so
queries that return few rows (q2, q3) run faster than q0 and q1.

### End marker

A query that returns few rows can finish its last result long before Drasi has
processed the last event: q2's last result at 100,000 events comes about 1,000
events before the end. So after the last generated event the loader sends an
end marker that the query always returns a row for:

| Query | End-marker events | Its row |
|---|---|---|
| q0, q1 | One bid: auction 0, price 1, `extra` `nexmark-loader-end` | Recognised by `extra` |
| q2 | The same bid (0 % 123 = 0) | Auction 0 with price 1 (generated auctions start at 1000) |
| q3 | A person (id 2, state `OR`, name `nexmark-loader-end`) and an auction (id 2, seller 2, category 10) | Recognised by `name` |
| q4 | An auction (id 2, category 2) and an in-time bid on it, price 2 | Category 2 (generated categories are 10–14) |
| q8 | A person (id 2, name `nexmark-loader-end`) and an auction (id 2, seller 2) in the same window | Recognised by `name` |

The marker's events use their own ids, sellers and categories, so they never
join or group with generated events. Generated person and auction ids start at
1000.

Drasi processes a source's events in the order the source accepted them, so
the marker's row proves every event before it was processed. The reaction may
still be delivering earlier results, and may deliver them in either order. The
rules are:
- **Clock stop:** once the marker's row has arrived and the result set is the
  expected one: every expected row (q0–q3, q8), or a live result set equal to
  the answer key (q4).
- **Late results:** results still in flight get `NEXMARK_SETTLE_SECS` after
  the marker's row. A run whose results are still incomplete or wrong after
  that fails.
- **Counting:** the marker isn't counted in the events or the results.
- **Probe:** the warm-up probe works the same way, with id 1 (price 0 for
  q0–q2, 1 for q4), before the clock starts.

### Queries Drasi can't express yet

These limits are in Drasi's Cypher today (checked against drasi-core):
- **Only the first `MATCH` is evaluated.** The query builder builds pattern
  matching from the first query part only
  (`core/src/query/query_builder.rs`: `MatchPath::from_query(&query.parts[0])`),
  so a `MATCH` after `WITH` has no effect.
- **No `UNWIND` clause.** Drasi's `unwind` is a source middleware that expands
  arrays already stored on an element, not a query step.
- **No event-time windows.** `drasi.slidingWindow` keeps "the last N minutes
  from now" against the wall clock (`get_realtime`), so it can't group events
  by their own `dateTime` into numbered windows.

Event-time **tumbling** windows can still be computed from `dateTime` with
arithmetic (`dateTime - dateTime % 10000` is the start of a 10-second window),
so those queries remain possible.

**q7: highest bid.** Upstream:

```sql
SELECT B.auction, B.price, B.bidder, B.`dateTime`, B.extra
from bid B
JOIN (
  SELECT MAX(price) AS maxprice, window_end as `dateTime`
  FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
  GROUP BY window_start, window_end
) B1
ON B.price = B1.maxprice
WHERE B.`dateTime` BETWEEN B1.`dateTime` - INTERVAL '10' SECOND AND B1.`dateTime`;
```

It needs two steps: find each window's highest price, then go back to the
individual bids and return those with that price. In Drasi, `WITH window,
max(b.price)` leaves one row per window: the individual bids are gone, and
there's no second `MATCH`, `UNWIND` or join to a computed value to bring them
back. The only workaround carries every bid of the window through the
aggregation in a list (`collect`) and filters it for the maximum. That returns
one row per window holding a list instead of one row per bid, and Drasi
re-filters the whole list on every new bid: with all 920,000 bids of a
1,000,000-event run in one window, the work grows with the square of the bid
count. It would measure the workaround, not q7, so it isn't included.

**q5: hot items.** Upstream counts bids per auction in hopping windows (10
seconds long, starting every 2 seconds) with Flink's `HOP`, then returns, per
window, the auctions whose count equals the window's maximum. Two steps are
missing in Drasi:
- every bid belongs to five overlapping windows, so one bid must become five
  rows, one per window. Drasi has no query step that does this. The `unwind`
  middleware could only do it if the loader sent each bid with its five window
  starts already computed, which is the harness doing the query's work;
- after counting, it needs q7's "go back to the rows that equal the maximum"
  step.

**q6: average selling price by seller.** Upstream marks q6 as not supported on
Flink ([FLINK-19059](https://issues.apache.org/jira/browse/FLINK-19059)) and
publishes no Flink result. It also needs each seller's last 10 auctions
(`ROW_NUMBER` and an `OVER` window), which Drasi's Cypher can't express (no
`ORDER BY`, `LIMIT` or windowed aggregates). Following upstream, it's skipped.

Either of two Drasi features would make q7 expressible, and q5 with `UNWIND`
or a hopping-window function: `UNWIND`, or `MATCH` (or a subquery) after
`WITH`.

## State

Upstream V1 runs Flink with the RocksDB state backend and exactly-once
checkpoints every 3 minutes. Drasi's state mode is a run setting:

| | `persistent` (default, headline) | `memory` |
|---|---|---|
| Drasi indexes | RocksDB (`persistIndex: true`) | In memory |
| gRPC source | Write-ahead log on (`durability.max_events` = events + 1,000) | No write-ahead log |
| Compared with upstream | Closest Drasi equivalent; heavier, because Drasi writes each change durably instead of checkpointing every 3 minutes | Lighter than upstream; always labelled, never the headline |

Drasi requires a replayable source for a persistent query, so `persistent`
mode also turns on the source's write-ahead log. The two base configs are
otherwise identical, including telemetry, so state is the only difference.

### Persistent mode on macOS

On macOS, persistent runs measure the Mac's disk flush more than Drasi:
- In `persistent` mode Drasi makes every change durable before moving on: the
  source's write-ahead log and the query's RocksDB writes are synced to disk
  for each event.
- On macOS a durable sync is `F_FULLFSYNC`, which flushes the drive's cache. On
  Apple laptop SSDs this takes milliseconds per call, so each event costs the
  query several milliseconds and Drasi mostly waits on the disk.
- Linux gives the same guarantee with `fsync`, whose cost depends on the disk.
  Measure it on the benchmark machine and record it with the results.

Run headline `persistent` results on the Linux benchmark machine. Don't weaken
durability to make persistent runs faster: that would break the methodology
rules below. To finish a persistent run on a Mac anyway, raise
`NEXMARK_TIMEOUT_SECS` well above the default.

### Persistent runs must be long enough

In `persistent` mode, a run has two phases with different speeds:
1. **While the loader is sending:** the source writes each event to its
   write-ahead log while the query writes its own index. The two compete for
   the disk. The source accepts events faster than the query processes them,
   so up to about 10,000 events (the query's input queue) pile up.
2. **After the last event is accepted (`drain_s` in `summary.md`):** the query
   works through that backlog alone, much faster.

A short run therefore reports a higher throughput than the steady state. For
example, a 20,000-event q0 run on a Mac:
- processed 135 events/s while the source was writing and 705 events/s while
  draining;
- handled 44% of its events in the drain;
- reported 211 events/s overall.

**Use enough events that the drain is a small share of the run:** at least
200,000 events keeps the backlog under about 5%, and check that `drain_s` is
small compared with the total time. `memory` mode doesn't have this effect,
because there is no disk to compete for.

## Methodology

The benchmark follows upstream Nexmark V1 (`nexmark/nexmark` at
[`6b3646c`](https://github.com/nexmark/nexmark/tree/6b3646c3baec701f1fa74baf938d235f742e5d3c)).
These rules are a hard requirement for every change to it:

1. **Follow upstream.** The workload, query semantics and measurement follow
   upstream V1.
2. **Deviate only when Drasi requires it.** A deviation must be the closest
   Drasi equivalent of what upstream does, and it must be listed here and in
   every `summary.md`.
3. **Nothing that artificially raises throughput:** every generated event
   counts; no query-specific shortcuts in Drasi or the harness; no Drasi tuning
   beyond the closest equivalent of upstream's settings; no precomputed
   results; no state setting lighter than upstream's for the headline.
4. **Nothing that artificially lowers it:** no delays upstream doesn't have
   (such as a flush timer holding the last results), and the harness must not
   become the bottleneck.
5. **Record everything.** Every run keeps the exact Drasi configuration it used
   next to its results (`drasi_config/`).

| Aspect | Upstream V1 (Flink) | This benchmark | Why |
|---|---|---|---|
| Events | Nexmark generator, 1:3:46 person/auction/bid, every event counts | Same rules (Rust port), every event counts | — |
| Event generation | Inside the engine, during the run; its CPU counts | In the loader, before the clock | Only Drasi's time is measured; Drasi has no Nexmark source |
| Ingestion | In-process from the generator | gRPC `StreamEvents` into Drasi's gRPC source | Drasi's standard external ingestion path; adds cost upstream doesn't have |
| Query | Flink SQL | The Cypher equivalent; see [Queries](#queries) | Drasi's query language. q1's price is a float (no decimal type); q8's windows are computed from `dateTime` (no event-time window function) |
| Output | `blackhole` connector (discards rows) | gRPC reaction to the loader: adaptive batches up to 1,000, 10 ms flush, `outputFormat: proto` | Drasi has no discard reaction, and results must come back to check completion and correctness. This is Drasi's cheapest delivery. |
| State | RocksDB state backend, checkpoints every 3 min | `persistent` (headline) or `memory`; see [State](#state) | Closest Drasi equivalent |
| Engine batching | Flink mini-batch (2 s, 50,000 rows) | Drasi defaults | No equivalent Drasi setting; nothing is tuned |
| Parallelism | 8 task slots on 8-core workers | One Drasi Server process with its own threading | Drasi's deployment model; cores used are reported |
| Time | Source start to all events processed | First event sent until the [end marker](#end-marker)'s result has arrived and the result set is the expected one | Closest equivalent observable from outside the engine; the marker adds one event (two for q3, q4 and q8) |
| Cores | Process CPU of the cluster during the run | Drasi Server's process CPU over the same window | — |

The reaction's default batching (fixed 100 items, 1,000 ms flush) would hold the
last results for up to a second, a delay upstream doesn't have. Its default
output format also adds a duplicate JSON copy of every row. Both would lower
throughput artificially, so the reaction uses the settings above.

## Files

| Path | Purpose |
|---|---|
| `run.sh` | Runs one query's benchmark (`NEXMARK_QUERY`) |
| `write_summary.py` | Writes `summary.md` from the loader's report and the server metrics |
| `test_write_summary.py` | Tests for `write_summary.py` (`python3 -m unittest test_write_summary`) |
| `run_suite.sh` | Runs several queries, state modes and repeats, then writes `suite.md` |
| `suite_report.py` | Writes a suite's combined table (`suite.md`) |
| `test_suite_report.py` | Tests for `suite_report.py` (`python3 -m unittest test_suite_report`) |
| `base/drasi_server.persistent.yaml`, `base/drasi_server.memory.yaml` | Drasi Server configs for each state mode |
| `components/source.json` | The gRPC source |
| `components/q0.json` … `q4.json`, `q8.json` | The queries |
| `components/reaction.json` | The gRPC reaction; the script sets its id and query |
