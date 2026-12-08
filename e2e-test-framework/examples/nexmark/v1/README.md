# Nexmark V1-derived benchmark for Drasi (q0)

Measures how long Drasi Server takes to process a
[Nexmark](https://github.com/nexmark/nexmark) workload, starting with query q0.
Only Drasi's time is measured: events are generated before the clock starts,
and the harness is checked so it doesn't become the bottleneck.

**This is a Nexmark V1-derived benchmark, not an official Nexmark result.**
Every deviation from upstream V1 is listed below and in each run's
`summary.md`. Results are not directly comparable with published Flink or
RisingWave Nexmark numbers.

```
nexmark-loader ──gRPC StreamEvents──▶ Drasi Server: source → q0 → reaction ──gRPC ProcessResults──▶ nexmark-loader
```

- [`nexmark-generator`](../../../../data-tools/nexmark/nexmark-generator/README.md)
  produces the events, using the upstream generator's rules.
- [`nexmark-loader`](../../../../data-tools/nexmark/nexmark-loader/README.md)
  pre-generates them, sends them to Drasi's gRPC source, receives q0's results
  from Drasi's gRPC reaction, checks them, and times the run.
- `run_q0.sh` starts a fresh Drasi Server, applies the components, runs the
  loader, and summarizes Drasi's CPU and memory over exactly the timed window.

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

# Default: 100,000 events, persistent state.
DRASI_SERVER_BIN=/path/to/drasi-server/target/release/drasi-server ./run_q0.sh

# 1,000,000 events with in-memory state.
DRASI_SERVER_BIN=/path/to/drasi-server/target/release/drasi-server \
NEXMARK_STATE=memory NEXMARK_EVENTS=1000000 NEXMARK_TIMEOUT_SECS=1800 \
./run_q0.sh
```

The script exits with status 0 when the run passed. Every run starts from an
empty data folder (a cold start) and writes to a new
`artifacts/<timestamp>/` folder.

| Setting | Default | Meaning |
|---|---|---|
| `DRASI_SERVER_BIN` | required | Drasi Server binary; its plugins must be in `$(dirname)/plugins` |
| `NEXMARK_EVENTS` | 100000 | Events to send (all types; about 92% are bids) |
| `NEXMARK_STATE` | persistent | `persistent` or `memory`; see [State](#state) |
| `NEXMARK_SEED` | 0 | Generator seed |
| `NEXMARK_GENERATORS` | 1 | Nexmark generators (Flink V1 uses 8) |
| `NEXMARK_TIMEOUT_SECS` | 600 | Limit for each loader phase; the whole timed window must fit in it, so raise it for large runs |
| `NEXMARK_SETTLE_SECS` | 2 | Wait after completion for any unexpected extra result |
| `NEXMARK_LOADER_BIN` | built | A pre-built `nexmark-loader`; by default the script runs `cargo build --release` |
| `DRASI_ADMIN_PORT` | 8080 | Drasi Server admin and metrics port |
| `DRASI_SOURCE_PORT` | 50051 | Drasi's gRPC source port |
| `LOADER_PORT` | 50052 | Port the loader receives q0 results on |
| `METRICS_SCRAPE_INTERVAL_SECS` | 0.25 | How often Drasi's metrics are scraped |
| `WORK_DIR` | `.work/<timestamp>` | Scratch folder (server data, start file); must be new or empty |
| `ARTIFACTS_DIR` | `artifacts/<timestamp>` | Results folder; must be new or empty |

### What a run does

1. Build and start `nexmark-loader`. It pre-generates every event and waits.
2. Start Drasi Server from an empty data folder with
   `base/drasi_server.<state>.yaml`, and start scraping its metrics.
3. Apply the gRPC source, q0 and the gRPC reaction from `components/`, and
   wait until all three are `Running`.
4. Signal the loader. It sends one warm-up probe, starts the clock, streams
   every event, and stops the clock when the last q0 result has arrived.
5. Stop the server and write `summary.md`.

## Results

Each run writes `artifacts/<timestamp>/`:

| Path | Contents |
|---|---|
| `summary.md` | Verdict, headline table, details and the methodology deviations |
| `nexmark_v1_result.json` | The loader's full report: timings, delivery, correctness, loader self-check |
| `performance_metrics/nexmark-q0.json` | The timed window the server metrics are summarized over |
| `server_metrics/summary.json` | Drasi's CPU, memory, queue depths and per-operation timings over that window |
| `server_metrics/samples.jsonl.gz` | Every raw metrics scrape |
| `drasi_config/` | The exact server config and component bodies the run applied |
| `logs/` | `loader.log` and `drasi-server.log` |

The headline table in `summary.md`:

| Column | Meaning |
|---|---|
| Time (s) | From the first event sent to the last q0 result received |
| Throughput (events/s) | All events sent, divided by the time (as upstream) |
| Drasi cores (avg) | Drasi Server's process CPU over the timed window |
| Cores × time | Core-seconds Drasi used |
| Throughput / core | Upstream's headline efficiency metric |
| Drasi peak RSS (MiB) | Drasi Server's peak resident memory in the window |

The timed window covers only the run itself. It excludes pre-generation,
server start-up, component start-up and the warm-up probe.

### Checking that Drasi was the bottleneck

A result measures Drasi only if both of these hold:
- `summary.md` has no warning that the loader may have been the bottleneck
  (the loader used more than 80% of a core in the window);
- in `server_metrics/summary.json`, under `gauges.drasi_queue_depth`, the
  queue whose `queue_edges` end in `-> q0` has an `avg` close to its `peak`. A
  full input queue means events were waiting on Drasi, not on the loader.

## q0

Upstream q0 (`nexmark-flink/src/main/resources/queries/q0.sql`) passes every
bid through to a sink that discards it:

```sql
CREATE TABLE nexmark_q0 (
  auction  BIGINT,
  bidder  BIGINT,
  price  BIGINT,
  `dateTime`  TIMESTAMP(3),
  extra  VARCHAR
) WITH (
  'connector' = 'blackhole'
);

INSERT INTO nexmark_q0
SELECT auction, bidder, price, `dateTime`, extra FROM bid;
```

The Drasi equivalent (`components/q0.json`):

```cypher
MATCH (b:Bid)
RETURN b.auction AS auction,
       b.bidder AS bidder,
       b.price AS price,
       b.dateTime AS dateTime,
       b.extra AS extra
```

**Semantic difference:** Flink's q0 holds no state. Drasi's query is
continuous: it keeps every bid in q0's result set, and that state grows with
the number of events. It lives in RAM in `memory` mode and on disk in
`persistent` mode. Check a run's peak RSS in `summary.md` before scaling up a
`memory` run.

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
  source's write-ahead log and q0's RocksDB writes are synced to disk for each
  event.
- On macOS a durable sync is `F_FULLFSYNC`, which flushes the drive's cache. On
  Apple laptop SSDs this takes milliseconds per call, so each event costs q0
  several milliseconds and Drasi mostly waits on the disk.
- Linux gives the same guarantee with `fsync`, whose cost depends on the disk.
  Measure it on the benchmark machine and record it with the results.

Run headline `persistent` results on the Linux benchmark machine. Don't weaken
durability to make persistent runs faster: that would break the methodology
rules below. To finish a persistent run on a Mac anyway, raise
`NEXMARK_TIMEOUT_SECS` well above the default.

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
| Query | Flink SQL | The Cypher equivalent | Drasi's query language |
| Output | `blackhole` connector (discards rows) | gRPC reaction to the loader: adaptive batches up to 1,000, 10 ms flush, `outputFormat: proto` | Drasi has no discard reaction, and results must come back to check completion and correctness. This is Drasi's cheapest delivery. |
| State | RocksDB state backend, checkpoints every 3 min | `persistent` (headline) or `memory`; see [State](#state) | Closest Drasi equivalent |
| Engine batching | Flink mini-batch (2 s, 50,000 rows) | Drasi defaults | No equivalent Drasi setting; nothing is tuned |
| Parallelism | 8 task slots on 8-core workers | One Drasi Server process with its own threading | Drasi's deployment model; cores used are reported |
| Time | Source start to all events processed | First event sent to last q0 result received | Closest equivalent observable from outside the engine |
| Cores | Process CPU of the cluster during the run | Drasi Server's process CPU over the same window | — |

The reaction's default batching (fixed 100 items, 1,000 ms flush) would hold the
last results for up to a second, a delay upstream doesn't have. Its default
output format also adds a duplicate JSON copy of every row. Both would lower
throughput artificially, so the reaction uses the settings above.

## Files

| Path | Purpose |
|---|---|
| `run_q0.sh` | Runs one q0 benchmark |
| `write_summary.py` | Writes `summary.md` from the loader's report and the server metrics |
| `test_write_summary.py` | Tests for `write_summary.py` (`python3 -m unittest test_write_summary`) |
| `base/drasi_server.persistent.yaml`, `base/drasi_server.memory.yaml` | Drasi Server configs for each state mode |
| `components/source.json`, `q0.json`, `q0_reaction.json` | The source, query and reaction the script applies |
