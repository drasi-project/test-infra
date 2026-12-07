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
| `RECOVERY_BASELINE` | unset | A no-crash run of the same scenario: its artifacts folder, its `server_metrics/` folder or its `summary.json`. A crash run then reports its recovery overhead against it. `sm_init` warns at startup when no `summary.json` is found there. |

## Output: `$ARTIFACTS_DIR/server_metrics/`

The folder is cleared at the start of each run. The scraper writes into it
directly, so it survives a run that exits non-zero.

| File | Written by | Contents |
| --- | --- | --- |
| `meta.json` | driver, when the server starts | Labels: `scenario`, `variant`, `config` (persist_index, state_store, crash_inject, batching, query tuning, bootstrap size, persist_config, server_rust_log, …), `telemetry_profile`, `drasi_server` / `drasi_core` / `test_infra` (`sha`, `branch`, `dirty`), server `source` and `version`, `runner` (`RUNNER_LABEL`, else `local-<os>-<arch>`), `endpoint`, `interval_s`, `started_at`. |
| `samples.jsonl.gz` | `scrape.py` | One line per scrape attempt: `t` (unix seconds), `ts`, `ok`, `status`, `error`, `duration_ms`, and on success the raw exposition text in `body`. The file stays uncompressed (`samples.jsonl`) until the driver's cleanup gzips it. |
| `events.jsonl` | driver | Timestamped markers only the driver knows: `server_started` (pid), `server_healthy`, `components_applied`, `load_started`, `load_ended` (`how`: `marker`, `settle` with `last_change_at`, `timeout` or `error`), `crash_sigkill` (pid), `server_restarted` (pid), `server_stopped`, `scraper_stopped`. |
| `summary.json` | `summarize.py` | Per-run numbers, below. |

The scraper's own log is `logs/scraper.log`.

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
    was up in the window, and `cpu_seconds`, the CPU seconds themselves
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
- **`recovery`** (#108, crash runs only). Times are seconds after the SIGKILL.
  - `server_healthy_s`: when the restarted server answered `/health`.
  - `reactions`: per test-service reaction, `caught_up_s`, when it received
    its last expected record (its PerformanceMetrics stop). A reaction that
    stopped before the kill is `finished_before_crash`. In a run ended by
    count-settle, timeout or error, or interrupted before the driver recorded
    `load_ended`, the reactions are `not_caught_up`.
  - `recovery_time_s`: the slowest reaction's `caught_up_s`. It is null, with
    `recovery_time_note`, when it can't be measured.
  - `queries`, per query:
    - `outbox_entries_at_crash`, from the last scrape before the kill, next to
      the configured `outbox_capacity` (null = server default);
    - `processed_at_crash`: the query's processed-event count at the last
      scrape before the kill, and `processed_scrape_age_s`, how long before the
      kill that scrape was. Used to align the run with a baseline;
    - `backlog_drained_s`: the first scrape after which the query's
      processed-event count stopped rising (to within one scrape interval);
    - per server reaction: `lag_at_restart`, the first checkpoint lag scraped
      after the restart, an upper bound on the backlog replayed from the
      outbox; and `gaps_detected`, `recovery_triggers` by policy and
      `dedup_skips`, as counted by the restarted server.
  - `overhead`, with `--baseline` (or `RECOVERY_BASELINE` in the driver):
    - `after_crash`, the headline overhead: for each caught-up reaction, the
      time after the SIGKILL (`crash_s`) against the time the baseline needed
      for the same remaining work (`baseline_s`).
      - The crash run's count is `processed_at_crash`, from the last scrape
        before the kill, which is `scrape_age_s` older than the kill.
      - `baseline_reached_at` is when the baseline's query reached that count:
        a unix time on the baseline's clock, interpolated between scrapes,
        from the baseline's `progress`.
      - `baseline_s` is the baseline reaction's end minus
        `baseline_reached_at` minus `scrape_age_s`, so both runs are timed from
        the same point in the work.
      - The top level is the reaction that caught up last; `by_reaction` has
        them all.
      - `baseline_s`, `delta` and `delta_pct` are null, with a `note`, when the
        baseline has no `progress`, never reached the count, or no reaction
        caught up.
    - `window_s` and `cpu_s`: the whole load window and its CPU seconds,
      crash run against baseline (`delta`, `delta_pct`). These include
      whatever happened before the crash, run-to-run variance included;
    - `label_mismatches`: the run labels that differ (scenario, variant,
      config, telemetry profile, server / core / test-infra commits, runner).
      `crash_inject` and `persist_config` are left out because every crash run
      sets them; `server_rust_log` (the level the server actually got:
      `DRASI_RUST_LOG`, else an inherited `RUST_LOG`, else `info`) is compared.
      The numbers are computed anyway;
    - `error` when the baseline has no readable `summary.json`, or is itself a
      crash run.
  - The driver puts the same numbers in a Recovery section at the end of
    `summary.md`, with the determinism verdict per query. The overhead line
    leads with "after the crash … for the same remaining work", and the
    `[metrics]` headline reads, for example, `recovery time 91.1 s (+3.7 s vs
    baseline after the crash)`.
- **`progress`** (every run): what a later crash run needs to use this run as
  its baseline.
  - `queries[].points`: each query's processed-event count per scrape, as
    `[t, count]` pairs (`t` in unix seconds). Counts are summed over `phase`,
    and a later server lifetime is offset by the previous one's last count.
  - `reactions[]`: each test-service reaction's stop (`end`, unix seconds) and
    `records`.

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

For a crash run, `--baseline path/to/no-crash/artifacts` adds the recovery
overhead, and `recovery.py` renders the Recovery section (printed, or put into
a file with `--into`):

```bash
python3 e2e-test-framework/examples/server_metrics/recovery.py markdown \
  path/to/artifacts/server_metrics/summary.json --into path/to/artifacts/summary.md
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
- **Checkpoint lag only at the restart.** On the current server/core build,
  `drasi_reaction_checkpoint_lag_events` follows a plugin reaction's
  checkpoint only when the reaction starts, not as it delivers (and
  `drasi_reaction_results_processed` stays 0), so the lag never returns to 0.
  Recovery uses only its first value after the restart, and "caught up" comes
  from the reactions' PerformanceMetrics instead.
- **Duplicates count.** A reaction's record count includes any re-delivered
  duplicates, so a crash run can reach its expected count early.
- **One baseline pair.** The overhead compares two single runs. Measuring from
  the crash onward limits run-to-run noise to the last minutes, but doesn't
  remove it; the whole-run delta still contains all of it.
- **Per-reaction alignment ignores the queries competing with each other.**
  The queries share the server, so a reaction other than the slowest can come
  out negative. On building_comfort, floor-agg comes out at about −15 s. Use
  the top-level number, which is the reaction that caught up last.
- **Baselines need a `progress` block.** A baseline summarized before it
  existed gives null after-crash numbers until you re-run `summarize.py` on it.
