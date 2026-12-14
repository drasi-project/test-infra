# Server metrics collection

Collects Drasi Server's Prometheus metrics for the whole of an E2E run and turns
them into per-run numbers (issue #107). It is the shared input for the Phase II
reporting issues: memory and CPU (#83), latency (#82), recovery time (#108) and
telemetry overhead (#109).

The scenario server configs turn on telemetry, which serves `/metrics` on the
admin port and includes process CPU and memory:

```yaml
telemetry:
  profile: basic          # persistence in the persistence/recovery base configs
  metrics:
    backend: prometheus
    processMetrics: true
```

While the server runs, a background scraper saves every `/metrics` response.
When the run ends, `summarize.py` reduces the samples to `summary.json`. Two
drivers are wired up:

- `building_comfort/dynamic/run_dynamic.sh`, which covers every `run_variant.sh`
  variant except `drasi_lib` (in-process, no server, no `/metrics`).
- `stock_market/ci/drasi_server_http_grpc_join/run_test_ci.sh`.

Collection never fails a run. If the endpoint is unavailable (the server is
booting, crashed and restarting, shutting down, or returns 503 under load), the
scraper records the gap and keeps going.

## Settings

| Env var | Default | Meaning |
| --- | --- | --- |
| `SERVER_TELEMETRY` | `on` | `off` removes the `telemetry:` block from the driver's copy of the server config and scrapes nothing. Use it for telemetry-off comparison runs, or with a drasi-server that does not support `telemetry:` (it rejects the block at startup). |
| `METRICS_ENDPOINT` | `http://127.0.0.1:$DRASI_ADMIN_PORT/metrics` | Scrape URL. |
| `METRICS_SCRAPE_INTERVAL_SECS` | `2` | Seconds between scrapes. Each request times out at 90% of the interval. |
| `DRASI_SERVER_DIR` | checkout containing `DRASI_SERVER_BIN` | drasi-server checkout whose commit labels the run. |
| `DRASI_CORE_DIR` | `../drasi-core` next to the server checkout | drasi-core checkout whose commit labels the run. When the folder is missing, the core commit pinned in the server's `Cargo.lock` is used (CI source builds). |
| `SERVER_TRACING` | `off` | `on` adds a `tracing:` block to the driver's copy of the server config and runs a local trace receiver that saves the server's raw OTLP/HTTP exports. Needs `SERVER_TELEMETRY=on`, a `telemetry:` block in the config and a drasi-server that supports telemetry; otherwise it warns and runs without tracing. Only `building_comfort/dynamic/run_dynamic.sh` is wired up. |
| `TRACE_SAMPLE_RATIO` | `0.01` | Fraction of traces the server samples, in (0, 1]. Written to the config as `sampleRatio`. |
| `TRACE_RECEIVER_PORT` | `4318` | Port the receiver listens on (127.0.0.1). The server exports to `http://127.0.0.1:<port>/v1/traces` with `protocol: http/protobuf`. 4318 is the standard OTLP/HTTP port: if a local collector already holds it, the receiver exits with a warning and no traces are saved, so pick a free port. |

## Output: `$ARTIFACTS_DIR/server_metrics/`

The folder is cleared at the start of each run. The scraper writes into it
directly, so it survives a run that exits non-zero.

| File | Written by | Contents |
| --- | --- | --- |
| `meta.json` | driver, when the server starts | Labels: `scenario`, `variant`, `config` (persist_index, state_store, crash_inject, batching, query tuning, bootstrap size, `tracing`, `trace_sample_ratio`, …), `telemetry_profile`, `drasi_server` / `drasi_core` / `test_infra` (`sha`, `branch`, `dirty`), server `source` and `version`, `runner` (`RUNNER_LABEL`, else `local-<os>-<arch>`), `endpoint`, `interval_s`, `started_at`. |
| `samples.jsonl.gz` | `scrape.py` | One line per scrape attempt: `t` (unix seconds), `ts`, `ok`, `status`, `error`, `duration_ms`, and on success the raw exposition text in `body`. The file stays uncompressed (`samples.jsonl`) until the driver's cleanup gzips it. |
| `events.jsonl` | driver | Timestamped markers only the driver knows: `server_started` (pid), `server_healthy`, `components_applied`, `load_started`, `load_ended` (`how`: `marker`, `settle` with `last_change_at`, `timeout` or `error`), `crash_sigkill` (pid), `server_restarted` (pid), `server_stopped`, `scraper_stopped`. |
| `summary.json` | `summarize.py` | Per-run numbers, below. |

The scraper's own log is `logs/scraper.log`.

## Output: `$ARTIFACTS_DIR/server_traces/` (`SERVER_TRACING=on`)

Tracing requires `SERVER_TELEMETRY=on` and a telemetry-capable drasi-server.
When it is on, the driver adds this block under `telemetry:`:

```yaml
telemetry:
  tracing:
    endpoint: http://127.0.0.1:4318/v1/traces   # TRACE_RECEIVER_PORT
    protocol: http/protobuf
    sampleRatio: 0.01                           # TRACE_SAMPLE_RATIO
```

The receiver (`trace_receiver.py`, standard library only) starts before the
server and stays up across crash restarts. The driver stops it after the
server, so the server's final export is kept. The folder is cleared at the start
of each run, and `meta.json` records `tracing` (`true`/`false`) and
`trace_sample_ratio` (`null` when tracing is off).

| File | Written by | Contents |
| --- | --- | --- |
| `requests.jsonl.gz` | `trace_receiver.py` | One line per `POST /v1/traces`: `t` (unix seconds), `encoding` (`Content-Encoding`), `content_type`, and the request body exactly as sent in `body_b64` (base64 of the protobuf, still compressed when `encoding` says so; decoding happens off the VM). The file stays uncompressed (`requests.jsonl`) until the driver's cleanup gzips it, and is not gzipped when no export arrived. |
| `receiver.port` | `trace_receiver.py` | The port the receiver bound, written once it listens. |
| `logs/trace_receiver.log` | `trace_receiver.py` | The receiver's own log (under `$ARTIFACTS_DIR/logs/`, with the other logs). |

## `summary.json`

- **`window`**: the load window used by every headline number.
  - It starts at the earliest reaction's first record and ends at the last
    reaction's stop (from the PerformanceMetrics files). This is the same
    span as the published records/sec.
  - A run ended by count-settle ends at the driver's last observed count
    change instead.
  - Without reaction metrics, the window falls back to the `load_started` /
    `load_ended` events, and `approximate` is `true`.
  - Work before the first reaction record (for example the node inserts of a
    bootstrap preset) is outside the window, as it is for records/sec.
- **`coverage`**:
  - scrape attempts, successes and failures
  - `gaps` between successful scrapes
  - server `lifetimes` (process start, pid, first and last sample)
- **`process`** (#83):
  - `rss_peak_mib` and `rss_avg_mib`, the time-weighted average
  - `cpu_avg_cores`, which is CPU seconds divided by the seconds the server
    was up in the window
  - `threads_peak`, `open_fds_peak`
  - `rss_peak_mib_whole_run`, over all samples from server start to shutdown
  - MiB means 1,048,576 bytes.
- **`histograms`** (#82): per series, the `count`, `sum`, `mean`, `p50`, `p90`
  and `p99` of the observations made in the window.
  - Quantiles are interpolated within buckets, as Prometheus's
    `histogram_quantile` does.
  - `quantiles_capped` lists any quantile that fell in the `+Inf` bucket. It
    then reports the top finite bucket edge.
- **`counters`**: per series, the `increase` in the window.
- **`gauges`**: per series, the `peak` and time-weighted `avg` in the window,
  for example `drasi_queue_depth`.
- **`crash`** (#108 inputs, crash runs only):
  - SIGKILL time and the killed pid
  - the last successful scrape before the kill, and the first failed and first
    successful scrapes after it
  - restart and healthy times, and the new process's start time
  - `metrics_gap_s`
  - No recovery time is derived here; that definition is #108's.

**Labels on series entries.** Each entry keeps its Prometheus `labels` and adds
`names` for readability:
- Labels ending in `_id` get a matching name from `drasi_component_info`, for
  example `query_id` gives `query_name`.
- Queues get their edges as `"facilities-db -> building-comfort"`.

**Server restarts.** A crash-restart starts a new process, which resets every
counter and histogram.
- Samples are grouped by `process_start_time_seconds`.
- Increases are taken per lifetime, starting from zero at the process start,
  and then added up.
- The time the server was down counts toward neither the CPU seconds nor the
  covered time.
- Failed scrapes inside one lifetime are interpolated across.

**Fractional counts.** The window rarely starts or ends exactly on a scrape, so
values at its edges are interpolated between the two scrapes around each edge.
Histogram counts and counter increases can therefore be fractional.

## Re-summarize an artifact

`summarize.py` works on a downloaded artifact folder. It looks for
`performance_metrics/*.json` under the folder's parent by default:

```bash
python3 e2e-test-framework/examples/server_metrics/summarize.py path/to/artifacts/server_metrics
```

## Tests

Standard library only:

```bash
python3 -m unittest discover -s e2e-test-framework/examples/server_metrics -p 'test_*.py'
```

## Known limits

- **Coarse latency buckets.** The server's histogram bucket edges step ×2 and
  ×5 (…, 5 ms, 10 ms, 50 ms, …), so p99 is an estimate within one bucket.
- **Whole-process figures only.** Process metrics cover the whole server
  process, with no per-component attribution.
- **No disk usage.** The server does not emit it.
- **Older servers reject the config.** drasi-server releases without telemetry
  support refuse the `telemetry:` block. Run those with `SERVER_TELEMETRY=off`.
