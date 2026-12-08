# nexmark-loader

Feeds [Nexmark](https://github.com/nexmark/nexmark) events into Drasi Server
over gRPC, receives the q0 results back, and times how long Drasi takes. It is
the driver for Drasi's Nexmark V1-derived benchmark; see
[`e2e-test-framework/examples/nexmark/v1`](../../../e2e-test-framework/examples/nexmark/v1/README.md)
for how to run the benchmark and how it relates to upstream Nexmark.

```
nexmark-loader ──gRPC StreamEvents──▶ Drasi Server: source → q0 → reaction ──gRPC ProcessResults──▶ nexmark-loader
```

The loader exists so that the benchmark measures Drasi and not the harness:
- every event is generated and encoded **before** the clock starts;
- during the timed window it only copies pre-encoded bytes into one gRPC stream
  and counts the results that come back;
- it reports its own CPU use, so a run where it may have limited the throughput
  is flagged.

The crate is standalone. It depends on
[`nexmark-generator`](../nexmark-generator/README.md) and crates.io, not on
`drasi-core` or other test-infra crates. It compiles Drasi's official
`drasi.v1` protocol from
`e2e-test-framework/test-run-host/proto/drasi/v1/`, so building it needs
`protoc` (for example `brew install protobuf`).

## Usage

The run script, `e2e-test-framework/examples/nexmark/v1/run_q0.sh`, starts the
loader, Drasi Server and the components in the right order. To run the loader
by hand, start it first, then apply the components and create the start file
once they are all `Running`:

```bash
cd data-tools/nexmark/nexmark-loader
cargo build --release
./target/release/nexmark-loader run --events 100000 --query-id <q0 UUID> \
    --start-file /tmp/nexmark-start --out ./out
cargo run --release -- run --help
```

| Flag | Default | Meaning |
|---|---|---|
| `--events <N>` | required | Number of Nexmark events to send |
| `--query-id <UUID>` | required | q0's component UUID; every result call must carry it |
| `--seed <S>` | 0 | Generator seed |
| `--generators <G>` | 1 | Nexmark generators (Flink V1 uses 8) |
| `--source-addr <HOST:PORT>` | 127.0.0.1:50051 | Drasi's gRPC source |
| `--listen <ADDR>` | 127.0.0.1:50052 | Where Drasi's gRPC reaction delivers q0 results |
| `--start-file <PATH>` | none | Start once this file exists; without it, start right after `READY` |
| `--out <DIR>` | none | Directory for the result files |
| `--timeout-secs <T>` | 600 | Limit for each wait: start signal, probe, and the timed window as a whole |
| `--settle-secs <S>` | 2 | Wait after completion for any unexpected extra result |
| `--state <MODE>` | unspecified | Drasi's state mode, recorded with the result |

The loader prints `READY <addr>` on stdout once it has pre-generated every event
and its reaction server is listening. At the end it prints one `PASS` or `FAIL`
line. It exits with status 0 when the run passed and 1 otherwise, including on a
timeout.

## Event → Drasi change

Each Nexmark event becomes one `SourceChange` that inserts a node:

| Event | Label | `element_id` | Properties |
|---|---|---|---|
| Person | `Person` | `person:<id>` | id, name, emailAddress, creditCard, city, state, dateTime, extra |
| Auction | `Auction` | `auction:<id>` | id, itemName, description, initialBid, reserve, dateTime, expires, seller, category, extra |
| Bid | `Bid` | `bid:<event_id>` | auction, bidder, price, channel, url, dateTime, extra |

- Property names are the generator's, which are upstream's SQL column names.
- Numbers are protobuf numbers (doubles). Every value is below 2^53, so they
  stay exact.
- `metadata.effective_from` is the event's `dateTime` in nanoseconds.
- All N events are sent, persons and auctions included, because upstream q0
  also reads every event and keeps the bids.

## Run sequence and timing points

1. **Pre-generate.** Generate and encode every event on all cores, and record
   the expected q0 results: the number of bids and an order-independent digest
   of their five q0 columns.
2. **Listen.** Start the reaction server and print `READY`.
3. **Wait for the start signal** (`--start-file`). The run script creates it
   once the source, q0 and the reaction are all `Running`. Drasi's source
   accepts events as soon as it is listening and silently drops them while
   nothing subscribes to it, so starting earlier would lose events.
4. **Warm-up probe.** Send one probe bid (`element_id: probe:0`,
   `extra: nexmark-loader-probe`) on its own stream and wait for its result.
   This proves the whole path works and keeps connection setup out of the
   timed window. The probe isn't counted anywhere.
5. **`t_start`:** the clock starts, and the loader streams every pre-encoded
   event on one `StreamEvents` call. gRPC flow control means it can only send
   as fast as Drasi's source accepts events.
6. **`t_ingested`:** the source's final reply arrives and reports
   `events_processed == N`. This means *accepted into Drasi's queues*, not
   processed.
7. **`t_end`:** the later of `t_ingested` and the arrival of the result that
   completes the expected count.
8. **Verify** after a short settle period: the result count and digest must
   equal the expected ones.

| Reported | Meaning |
|---|---|
| `elapsed_s` | `t_end - t_start` |
| `throughput_eps` | events / `elapsed_s` (all event types, as upstream) |
| `ingest_s` | `t_ingested - t_start` |
| `drain_s` | `t_end - t_ingested`: Drasi finishing queued work and delivering the last results |

## Result checks

The reaction server answers every `ProcessResults` call immediately with
`success: true` and `items_processed` equal to the number of items. Drasi's
reaction stops delivering under its default strict recovery policy if the count
is missing.

The run fails on:
- a result with a `query_id` other than `--query-id`;
- an UPDATE or DELETE item (q0 only adds rows);
- a row whose columns aren't exactly `auction, bidder, price, dateTime, extra`,
  or whose numbers aren't exact integers;
- more results than expected, or any result before the clock starts other than
  the probe;
- a `success: false` reply from the source, or a final `events_processed` other
  than N;
- a count or digest that doesn't match after the settle period;
- a timeout in any phase.

The digest hashes each row's five values with a fixed 64-bit hash and adds the
hashes with wrapping arithmetic. It catches missing, extra and altered rows
regardless of delivery order, in constant memory.

## Outputs

With `--out DIR`:

- `DIR/nexmark_v1_result.json`: the full report.
  - **Run:** query, state, events, bids, seed, generators, generator and
    loader versions.
  - **`timings`:** `t_start_ns`, `t_ingested_ns`, `t_last_result_ns`,
    `t_end_ns` (epoch ns), `elapsed_s`, `ingest_s`, `drain_s`.
  - **`throughput_eps`**.
  - **`delivery`:** reaction calls, and items per call (min/avg/max).
  - **`passed`** and **`failure`**.
  - **`loader`:** pre-generation time, encoded bytes, CPU seconds in the timed
    window, max RSS, `may_be_bottleneck`.
  - **`expected_digest`** and **`received_digest`**.
- `DIR/performance_metrics/nexmark-q0.json`: `start_time_ns`, `end_time_ns` and
  `record_count` for a run that completed. This is the format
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

The tests don't need Drasi. Besides unit tests for the mapping, digest, result
checks and pre-generation, `tests/e2e.rs` runs whole benchmarks against an
in-process fake Drasi source that behaves like the real one: a progress reply
every 100 events, the final reply only after the loader closes its side, and
results forwarded in batches. Fault cases (a dropped bid, an altered price, an
under-reported count, a failure reply) must each end in a failure.
