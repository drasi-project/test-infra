# nexmark-loader

Feeds [Nexmark](https://github.com/nexmark/nexmark) events into Drasi Server
over gRPC, receives one query's results back, checks them against an answer
key, and times how long Drasi takes. It is the driver for Drasi's Nexmark
V1-derived benchmark; see
[`e2e-test-framework/examples/nexmark/v1`](../../../e2e-test-framework/examples/nexmark/v1/README.md)
for how to run the benchmark, the Cypher for each query, and how it relates to
upstream Nexmark.

```
nexmark-loader ──gRPC StreamEvents──▶ Drasi Server: source → query → reaction ──gRPC ProcessResults──▶ nexmark-loader
```

Supported queries: q0, q1, q2, q3, q4 and q8. q4 is blocked on the Drasi side
by a bug in nested aggregation over `max`, and q5–q7 can't be expressed in
Drasi yet; the benchmark README explains both.

The loader exists so that the benchmark measures Drasi and not the harness:
- every event is generated and encoded, and the answer key computed,
  **before** the clock starts;
- during the timed window it only copies pre-encoded bytes into one gRPC stream
  and checks the results that come back;
- it reports its own CPU use, so a run where it may have limited the throughput
  is flagged.

The crate is standalone. It depends on
[`nexmark-generator`](../nexmark-generator/README.md) and crates.io, not on
`drasi-core` or other test-infra crates. It compiles Drasi's official
`drasi.v1` protocol from
`e2e-test-framework/test-run-host/proto/drasi/v1/`, so building it needs
`protoc` (for example `brew install protobuf`).

## Usage

The run script, `e2e-test-framework/examples/nexmark/v1/run.sh`, starts the
loader, Drasi Server and the components in the right order. To run the loader
by hand, start it first, then apply the components and create the start file
once they are all `Running`:

```bash
cd data-tools/nexmark/nexmark-loader
cargo build --release
./target/release/nexmark-loader run --query q1 --events 100000 --query-id <q1 UUID> \
    --start-file /tmp/nexmark-start --out ./out
./target/release/nexmark-loader run --help
```

| Flag | Default | Meaning |
|---|---|---|
| `--query <Q>` | required | `q0`, `q1`, `q2`, `q3`, `q4` or `q8` |
| `--events <N>` | required | Number of Nexmark events to send |
| `--query-id <UUID>` | required | The query's component UUID; every result call must carry it |
| `--seed <S>` | 0 | Generator seed |
| `--generators <G>` | 1 | Nexmark generators (Flink V1 uses 8) |
| `--source-addr <HOST:PORT>` | 127.0.0.1:50051 | Drasi's gRPC source |
| `--listen <ADDR>` | 127.0.0.1:50052 | Where Drasi's gRPC reaction delivers the results |
| `--start-file <PATH>` | none | Start once this file exists; without it, start right after `READY` |
| `--out <DIR>` | none | Directory for the result files |
| `--timeout-secs <T>` | 600 | Limit for each wait: start signal, probe, and the timed window up to the end marker's result |
| `--settle-secs <S>` | 2 | Time results still in flight get after the end marker's result, and the wait after completion for any unexpected extra result |
| `--state <MODE>` | unspecified | Drasi's state mode, recorded with the result |

The loader prints `READY <addr>` on stdout once it has pre-generated every event
and its reaction server is listening. At the end it prints one `PASS` or `FAIL`
line. It exits with status 0 when the run passed and 1 otherwise, including on a
timeout.

### Printing the answer key

```bash
./target/release/nexmark-loader expected --query q3 --events 100000
```

Prints the query's final result set for those events, one JSON object per row,
keyed by column name. It takes the same `--seed` and `--generators` flags as
`run`. Use it to inspect the answer key or to compare it with another engine's
output.

## Event → Drasi change

Each Nexmark event becomes one `SourceChange` that inserts a node:

| Event | Label | `element_id` | Properties |
|---|---|---|---|
| Person | `Person` | `person:<id>` | id, name, emailAddress, creditCard, city, state, dateTime, extra |
| Auction | `Auction` | `auction:<id>` | id, itemName, description, initialBid, reserve, dateTime, expires, seller, category, extra |
| Bid | `Bid` | `bid:<event_id>` | auction, bidder, price, channel, url, dateTime, extra |

- Property names are the generator's, which are upstream's SQL column names.
- Numbers are protobuf numbers (doubles). Every value is below 2^53, so they
  stay exact, and Drasi's gRPC source stores whole numbers as integers.
- `metadata.effective_from` is the event's `dateTime` in nanoseconds.
- All N events are sent, whatever the query, because upstream's queries also
  read every event.

## Answer keys

Computed from the generated events during pre-generation, following upstream's
SQL (`nexmark-flink/src/main/resources/queries/q<N>.sql` at `6b3646c`):

| Query | Columns | Rows |
|---|---|---|
| q0 | auction, bidder, price, dateTime, extra | Every bid |
| q1 | same, with `price` = `0.908 * price` as a 64-bit float | Every bid |
| q2 | auction, price | Bids with `auction % 123 == 0`; identical rows are kept |
| q3 | name, city, state, id | Category-10 auctions joined with their sellers in OR, ID or CA |
| q4 | id (the category), final | Per category, the integer average of each auction's highest bid made between its `dateTime` and `expires` |
| q8 | id, name, stime | Each person whose 10-second window (`dateTime - dateTime % 10000`) also holds an auction they created, once |

Joins and aggregates are computed over the whole stream, so the key is the
final result set whatever order the two sides of a join arrive in.

### Checked against upstream's SQL

```bash
pip install duckdb
python3 scripts/crosscheck_duckdb.py [--events N] [--generators 1 8] [--queries q0 q1 ...] [--show-sql]
```

The script runs upstream's own SQL in DuckDB over the same events and
compares the result with `nexmark-loader expected`, as multisets (duplicate
rows count). It:
- loads the generator's events as one table and splits it with upstream's
  `ddl_views.sql`;
- runs each query's `SELECT` from upstream's `q<N>.sql`, downloaded at
  `6b3646c`. The only dialect changes are double quotes for Flink's backticks
  and, for q8, `TUMBLE` written as the window start Flink assigns
  (`dateTime - dateTime % 10000`). `--show-sql` prints the SQL run;
- compares two value conventions rather than rewriting the SQL:
  - **q1:** the loader's float price, rounded to 3 places, must equal
    upstream's `DECIMAL(23, 3)`, and must be exactly the float Drasi computes
    (`0.908 * price` in 64-bit floating point);
  - **q4:** DuckDB's `AVG` is a double; Flink's `AVG` of a `BIGINT` rounds
    down, so DuckDB's result is rounded down before comparing.

Results (1,000,000 events, seed 0, DuckDB 2.0.1): every query matches, with 1
and with 8 generators.

| Query | Rows |
|---|---:|
| q0, q1 | 920,000 |
| q2 | 6,832, of which 45 repeat another row |
| q3 | 6,465 |
| q4 | 5 |
| q8 | 10,538 |

The check catches a wrong key: with q4's "between `dateTime` and `expires`"
made exclusive at the end, it reports 5 missing and 5 extra rows.

Each row is hashed with a fixed 64-bit hash over its typed values (integer,
float bit pattern or string, each with a type tag). The digest is the row count
plus the wrapping sum of the hashes, so it doesn't depend on order, catches
missing, extra and altered rows, and supports removing a row.

## Probe and end marker

Each query has a **warm-up probe** and an **end marker**: one event (q0–q2) or
two (q3, q4, q8) that make the query return exactly one recognisable row. Their
ids, sellers and categories never match a generated event, so they never join or
group with one (generated ids start at 1000, categories are 10–14).

| Query | Events (probe uses id 1, end marker id 2) | Row recognised by |
|---|---|---|
| q0, q1 | A bid on auction 0, price 0 (probe) or 1 (end), `extra` tagged | `extra` |
| q2 | The same bid (0 % 123 = 0) | auction 0 and the price |
| q3 | A person in `OR` named with the tag, and a category-10 auction they sell | `name` |
| q4 | An auction in category 1 or 2, and an in-time bid on it priced 1 or 2 (never 0: Drasi doesn't emit a new second-stage aggregate group whose first value is the default, 0) | the category |
| q8 | A person named with the tag, and an auction they sell in the same window | `name` |

The tags are `nexmark-loader-probe` and `nexmark-loader-end`. The end marker
uses the latest generated event time. Neither is counted in the events, the
results or the digest.

## Run sequence and timing points

1. **Pre-generate.** Generate and encode every event on all cores, compute the
   answer key, and build the probe and end marker.
2. **Listen.** Start the reaction server and print `READY`.
3. **Wait for the start signal** (`--start-file`). The run script creates it
   once the source, the query and the reaction are all `Running`. Drasi's
   source accepts events as soon as it is listening and silently drops them
   while nothing subscribes to it, so starting earlier would lose events.
4. **Warm-up probe.** Send the probe's events on their own stream and wait for
   their row. This proves the whole path works and keeps connection setup out
   of the timed window.
5. **`t_start`:** the clock starts, and the loader streams every pre-encoded
   event, then the end marker, on one `StreamEvents` call. gRPC flow control
   means it can only send as fast as Drasi's source accepts events.
6. **`t_ingested`:** the source's final reply arrives and reports every event
   sent, markers included. This means *accepted into Drasi's queues*, not
   processed.
7. **`t_marker`:** the end marker's row arrives. Drasi processes a source's
   events in order, so every event has been processed.
8. **`t_end`:** the result set is the expected one: every expected row has
   arrived (q0–q3, q8), or the live result set equals the answer key (q4).
   Results still in flight get `--settle-secs` after `t_marker`; otherwise the
   run fails. `t_end` is the latest of `t_ingested`, `t_marker` and the moment
   the result set became complete.
9. **Verify** after a further settle period: no extra results, and the count
   and digest equal the answer key.

| Reported | Meaning |
|---|---|
| `elapsed_s` | `t_end - t_start` |
| `throughput_eps` | generated events / `elapsed_s` (all event types, as upstream; the markers aren't counted) |
| `ingest_s` | `t_ingested - t_start` |
| `drain_s` | `t_end - t_ingested`: Drasi finishing queued work and delivering the last results |

## Result checks

The reaction server answers every `ProcessResults` call immediately with
`success: true` and `items_processed` equal to the number of items. Drasi's
reaction stops delivering under its default strict recovery policy if the count
is missing.

How items are applied:
- **q0–q3 and q8** only add rows: every item must be an `ADD`, and more rows
  than expected is a failure. (q8 groups, but returns no aggregate, so Drasi
  adds each row once.)
- **q4**'s rows change. Drasi's gRPC reaction sends every change as an
  `UPDATE` carrying `row_signature`, the group's stable identity. A new group's
  `UPDATE` comes from a default row that was never added, so `before` can't be
  used. The loader keeps the live result set keyed by `row_signature`, as
  Drasi's own result index is: `ADD`/`UPDATE` set the group's row, `DELETE`
  removes it, and a change older (by `sequence`) than the group's current row
  is ignored.

The run fails on:
- a result with a `query_id` other than `--query-id`;
- an item type the query doesn't allow;
- a row whose columns aren't exactly the query's, or whose values have the
  wrong type (integers must be exact, q1's price a finite number, text a
  string);
- any row other than the probe's before the clock starts;
- a second probe or end-marker row, or a delete of one;
- (q4) a change without `row_signature`, or a delete of a row never added;
- a `success: false` reply from the source, or a final `events_processed` other
  than the number of events sent;
- results still incomplete or wrong `--settle-secs` after the end marker's row,
  or a count or digest that doesn't match after the final settle period;
- a timeout in any phase.

## Outputs

With `--out DIR`:

- `DIR/nexmark_v1_result.json`: the full report.
  - **Run:** query, state, events, marker events, results (rows in the final
    result set), seed, generators, generator and loader versions.
  - **`timings`:** `t_start_ns`, `t_ingested_ns`, `t_last_result_ns` (when the
    result set became complete), `t_marker_ns`, `t_end_ns` (epoch ns),
    `elapsed_s`, `ingest_s`, `drain_s`.
  - **`throughput_eps`**.
  - **`delivery`:** reaction calls, and items per call (min/avg/max). For q4 the
    items include every update, so they can far exceed the results.
  - **`passed`** and **`failure`**.
  - **`loader`:** pre-generation time, encoded bytes, CPU seconds in the timed
    window, max RSS, `may_be_bottleneck`.
  - **`expected_digest`** and **`received_digest`**.
- `DIR/performance_metrics/nexmark-<query>.json`: `start_time_ns`,
  `end_time_ns` and `record_count` for a run that completed. This is the format
  `e2e-test-framework/examples/server_metrics/summarize.py` reads, so Drasi's
  CPU and memory are summarized over exactly the timed window.

## Bottleneck check

`may_be_bottleneck` is set, and the `PASS` line carries a warning, when the
loader used more than 80% of one core during the timed window. A result with
that warning may be measuring the loader rather than Drasi.

## Tests

```bash
cd data-tools/nexmark/nexmark-loader
cargo test
```

The tests don't need Drasi. There are unit tests for:
- the mapping and the digest;
- each query's answer key, probe and end marker;
- the result checks, including out-of-order updates;
- pre-generation.

`tests/e2e.rs` runs whole benchmarks of every query against an in-process fake
Drasi source:
- **Like Drasi:** it sends a progress reply every 100 events and the final reply
  only after the loader closes its side.
- **Its own evaluation:** it computes each query itself, independently of the
  answer key, including q3's join, q4's aggregates and q8's windows. It
  delivers the changes as Drasi's reaction does.
- **Faults:** each of these must end in a failure: a dropped row, an altered
  row (for q4, every later change to one category), a missing end marker, an
  under-reported count, a failure reply.
- **Late delivery:** the end marker's row delivered before the others must
  still pass.
