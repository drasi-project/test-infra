# nexmark-generator

Generates repeatable [Nexmark](https://github.com/nexmark/nexmark) benchmark
events: new people, new auctions and bids. It is the event source for Drasi's
Nexmark V1-derived benchmark.

The rules are ported from the official generator in `nexmark/nexmark` at
commit [`6b3646c`](https://github.com/nexmark/nexmark/tree/6b3646c3baec701f1fa74baf938d235f742e5d3c/nexmark-flink/src/main/java/com/github/nexmark/flink/generator).
That covers the event mix, the ID and hot-key rules, value distributions, event
sizes and timestamps. Unlike upstream, the same seed and settings always
produce exactly the same events.

This is a Nexmark-derived generator, not an official Nexmark implementation.
Results produced with it are not directly comparable with published
Flink or RisingWave Nexmark numbers.

The crate is standalone: it depends only on crates.io (`serde`, `serde_json`,
`clap`, `libm`), not on `drasi-core` or other test-infra crates.

## Usage

```bash
cd data-tools/nexmark/nexmark-generator
cargo run --release -- --events 1000 > events.jsonl
cargo run --release -- --help
```

| Flag | Default | Meaning |
|---|---|---|
| `--events <N>` | required | Number of events |
| `--seed <S>` | 0 | Same seed and settings give the same events |
| `--generators <G>` | 1 | Number of generators (see below) |
| `--base-time-ms <MS>` | 1436918400000 | Event time of the first event (2015-07-15T00:00:00Z) |
| `--events-per-second <R>` | 10000000 | Event-time rate that spaces timestamps; output is not paced |

Each output line is one event:

```json
{"event_id":2,"event_type":"auction","auction":{"id":1001,"itemName":"...","description":"...","initialBid":2349,"reserve":3120,"dateTime":1436918400000,"expires":1436918400001,"seller":1000,"category":12,"extra":"..."}}
{"event_id":4,"event_type":"bid","bid":{"auction":1000,"bidder":2001,"price":140,"channel":"Facebook","url":"https://www.nexmark.com/...","dateTime":1436918400000,"extra":"..."}}
```

- Field names match upstream's SQL columns (`dateTime`, `emailAddress`,
  `initialBid`, …).
- `dateTime` and `expires` are epoch milliseconds.
- `event_type` is `person`, `auction` or `bid`.

The CLI exits with status 0 when its reader stops early (for example
`| head`). It exits with status 1 and an `error:` message for invalid
settings.

As a library, any event can be computed directly from its position, and the
generator can be shared across threads:

```rust
use nexmark_generator::{GeneratorConfig, NexmarkGenerator};

let generator = NexmarkGenerator::new(GeneratorConfig { seed: 7, ..GeneratorConfig::new(1_000_000) })?;
let last = generator.event(999_999);
for event in generator.events(0..1_000) {
    println!("{}", serde_json::to_string(&event)?);
}
```

## Defaults

The defaults reproduce the upstream V1 suite (`conf/nexmark.yaml`,
`NexmarkTableSourceFactory`).

| Setting | Default | Upstream |
|---|---|---|
| `seed` | 0 | none (unseeded) |
| `num_event_generators` | 1 | Flink V1 uses its parallelism (8 in the published setup) |
| `first_event_id`, `first_event_number` | 1, 1 | same, so the first event ID is 2 |
| `base_time_ms` | 1436918400000 | the wall clock at job start |
| `events_per_second` | 10,000,000 | V1 `tps` |
| person / auction / bid proportion | 1 / 3 / 46 | same |
| average person / auction / bid size | 200 / 500 / 100 bytes | same |
| hot auction / seller / bidder ratio | 2 / 4 / 4 | same |
| `num_in_flight_auctions`, `num_active_people` | 100, 1000 | same |

At these defaults:
- the stream starts with two auctions, and the first person is event ID 50;
- 10,000 events share each millisecond of event time;
- auctions expire 1–2 ms after they are created.

## Generators

Projects differ in how many generators they use:
- the Flink V1 runner copies Flink's parallelism (8 in the published setup);
- Beam defaults to 100;
- nexmark-rs and RisingWave keep one logical stream and let workers read every
  Nth event of it.

**With 1 generator (the default)**, the data has one timeline and one set of hot
keys. The first M events of a larger dataset equal an M-event dataset.

**`--generators 8` reproduces Flink V1's data shape.** Each generator gets its
own block of event IDs, as in upstream `GeneratorConfig.split`:
- events in each block are spaced 8 times further apart, so each generator
  covers the full event-time range;
- the generators take turns (round-robin) in the output, and the last
  generator's extra events come at the end;
- Flink's real interleaving depends on worker timing and doesn't repeat.

## Deviations from upstream

- **Kept as upstream:**
  - proportions and event order;
  - ID and hot-key rules, field formats and size targets;
  - the timestamp formula and the V1 rate;
  - the generator split rule;
  - the bidder ID getting `FIRST_PERSON_ID` (1000) added twice.
- **Changed:**
  - every event is seeded from (seed, event ID) with the crate's own SplitMix64.
    Upstream uses an unseeded random source.
  - the hot URLs, the channel table and the `extra` padding pool are built from
    the seed. Upstream uses an unseeded random source.
  - the default base time is fixed; upstream uses the wall clock.
  - the `extra` pool uses only a–z. Upstream's arithmetic also lets a few other
    characters in; sizes are unchanged.
  - multiple generators are merged round-robin.
  - prices use `libm::pow`, so they are identical on every platform.
- **Not supported:** out-of-order groups, rate shapes (sine/square), real-time
  pacing.

## Dataset identity

A dataset is identified by:
- the crate version;
- the full config;
- the seed;
- the event count. With one generator, a smaller count gives a prefix of a larger
  dataset; with several, the count changes the blocks.

Runs are comparable only when all of these match. The golden files in
`tests/fixtures/` lock the output. An intentional change to generated data means
regenerating both fixtures and bumping the crate's minor version.

## Comparison with the official Java generator

```bash
crosscheck/run.sh [EVENTS [GENERATORS...]]   # default: 1000000 1 8
```

Needs a JDK, `python3`, `curl` and `cargo`. The script:
1. downloads upstream's generator sources at `6b3646c`;
2. makes the only three edits needed to compile them without Flink: it drops
   the Flink Jackson annotations and JSON `toString` in `NexmarkConfiguration`,
   replaces Flink's `checkNotNull` with the JDK's `requireNonNull`, and drops
   `@Nullable` in `Event`;
3. compiles them with `crosscheck/java/` (a `main` that prints the same JSON
   format, and a stand-in for upstream's Flink-dependent `NexmarkUtils`);
4. generates the same events with both generators (V1 settings, same base
   time) and runs `crosscheck/compare.py`. It exits non-zero on any structural
   mismatch.

Results (1M events):
- **Exact match** for event type, event ID, person and auction IDs and
  `dateTime` on every line: 0 mismatches with 1 generator, and 0 with 8.
  These are deterministic upstream.
- **Within about 2%** for value statistics. Upstream's values are unseeded, so
  they can only match statistically, and each Java run differs a little.

1 generator (the 8-generator run looks the same, with `expires - dateTime` of
1..4 ms on both sides):

| Statistic | Ours | Java |
|---|---|---|
| count person / auction / bid | 20000 / 60000 / 920000 | 20000 / 60000 / 920000 |
| avg size person / auction / bid (upstream accounting) | 199.5 / 499.4 / 99.5 | 199.5 / 499.8 / 99.5 |
| person.id min..max | 1001..21000 | 1001..21000 |
| auction.id min..max | 1001..61000 | 1001..61000 |
| bid.auction min..max | 1000..61006 | 1000..61006 |
| bid.bidder min..max | 2000..21987 | 2000..21985 |
| auction.seller min..max | 1000..21000 | 1000..21000 |
| price p10 / p50 / p90 (cents) | 396 / 100742 / 25028269 | 397 / 100289 / 25095065 |
| category 10–14 share | 0.199 / 0.201 / 0.199 / 0.202 / 0.199 | 0.199 / 0.201 / 0.200 / 0.200 / 0.200 |
| hot channel share | 0.4991 | 0.5006 |
| hot auction share | 0.5048 | 0.5041 |
| hot bidder share | 0.7492 | 0.7507 |
| expires - dateTime (ms) | 1..2 | 1..2 |

## Performance

A release build writes about 3 million events per second as JSON on one thread:
10M events (3.2 GB of JSON) in 3.3–3.6 s on an Apple M5, with output sent to
`/dev/null`.

## Attribution

The generation rules are ported from
[nexmark/nexmark](https://github.com/nexmark/nexmark) (Apache License 2.0),
files under `nexmark-flink/src/main/java/com/github/nexmark/flink/generator/`.
Each ported module names its upstream source.
