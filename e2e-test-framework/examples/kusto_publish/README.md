# Publish performance results to Kusto

`publish.py` reads completed **private Blob staging bundles** after a benchmark has finished. Each bundle is an immutable snapshot for one VM and one original workflow attempt. The publisher streams the converter's rows to disk and validates the whole bundle before queueing anything from it. A failed benchmark is still useful data: its `Runs.Status` and `ExitCode` are preserved.

## Local setup and offline dry run

From `e2e-test-framework/examples/kusto_publish`, using Python 3.12 (CI) or 3.14:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest discover -v
```

Provide a **parent** directory with one extracted bundle per immediate subdirectory. Directory names are not used as run identities:

```text
bundles/
  vm-a-attempt-1/
    workflow-labels.json
    suite-results.jsonl
    http_standard/
  vm-a-attempt-2/
    workflow-labels.json
    ...
```

With an authorized local copy of the private bundles:

```sh
umask 077
.venv/bin/python publish.py --artifacts "$HOME/private/drasi/bundles" \
  --dry-run --out "$HOME/private/drasi/converted"
```

A dry run does not import the Azure SDK, authenticate, query or upload. It prints `table RunKey rows`; the JSONL contents stay in `--out/<RunKey>/<Table>.jsonl`. Use a private output directory separate from the input. The bundles and spools can contain raw traces, labels, diagnostics and configuration. **Do not commit them, print them in CI, attach them to issues, or upload them as GitHub artifacts.**

## Live publishing and replay

The [benchmark](../../../.github/workflows/building-comfort-azure.yml) calls the publisher for its own run after the [VM suite](../../../.github/workflows/building-comfort-azure-suite.yml) finishes. To replay, dispatch [the publisher](../../../.github/workflows/publish-kusto.yml) with the **original benchmark's numeric GitHub run ID**. The protected publisher reads completed bundles from `perf-runs/runs/<run_id>/<attempt>/<vm_size>/` in private Blob Storage during the 90-day staging window. It keeps the attempts separate and invokes:

```sh
python publish.py --artifacts "$BUNDLE_PARENT" \
  --cluster "$KUSTO_CLUSTER_URI" --database "$KUSTO_DATABASE"
```

A reusable caller can select a staged run with `with: {run_id: 12345}` (an unquoted YAML number). Omit `run_id` or pass `0` for the caller's own run. For IDs above `9007199254740991`, use the standalone dispatch to preserve every digit. Replay needs `KUSTO_STAGE_ACCOUNT` and the protected `kusto` publisher configuration, but not the staging writer's client or tenant ID.

The repository is public; **there is no GitHub raw artifact replay or fallback**. Only the existing shareable benchmark summary belongs on GitHub. Staging, downloading and the workflow itself are separate from this CLI.

### Failed VM setup or build

Before teardown, the controller downloads the VM's `build-failure.json`, if written.
On a failed run, private staging accepts only its bounded, validated fields: setup/build
phase, tool or error category, exit code, and (for Cargo) the first `E####` compiler
code from the failing invocation, if available. No command lines, compiler messages,
SSH transcripts or credentials are included in this diagnostic. Replay validates it
again but does **not** convert it to ADX rows or a GitHub summary.

With Blob Reader access on an authorized private workstation, run the following from
this directory using the **original** run ID, attempt and VM size:

```sh
umask 077
python handoff.py download "$RUN_ID" "$PRIVATE_DIR/bundles"
jq . "$PRIVATE_DIR/bundles/$RUN_ID.$ATTEMPT.$VM_SIZE/build-failure.json"
```

Set `KUSTO_STAGE_ACCOUNT` to the stable staging account and use your existing authorized
Azure CLI login. For example, `server_build` / `cargo` identifies the server compile;
`test_service_build` / `cargo` identifies the harness compile. Use `rustc --explain E####`
with the recorded code, or reproduce that phase at the original revisions. A transport
loss, abrupt VM termination, incomplete download or disabled staging can leave no
diagnostic. Do not copy private files into an issue to troubleshoot.

### Publication behavior

Live mode uses Azure CLI authentication for the query endpoint and its `ingest-` counterpart. The database defaults to `drasi_perf`. The default live spool is private and removed on exit; an explicit `--out` retains local files.

* `RunKey` is `<run_id>.<original_attempt>.<vm_size>.<variant>`. Replaying an immutable bundle uses the same key; rerunning the benchmark gives it a new attempt.
* Before queueing anything, the publisher compares every table's live columns (`getschema`) with the contract. MULTIJSON ingestion silently drops properties a table lacks, and row counts would still verify, so a missing or retyped column stops publishing with no rows queued. Redeploy `schema.kql` first. Extra columns in Kusto are fine.
* For each table/key, an exact existing count skips the submission. A **nonzero mismatch** fails the bundle's preflight; inspect it privately rather than deleting or resubmitting rows. Missing groups are queued as MULTIJSON with matching deterministic `ingest_by_tags` and `ingest_if_not_exists`. The service-side condition protects concurrent retries, including a previous request that is queued but not yet queryable.
* Queue acceptance is not success. The publisher checks counts immediately, then polls missing groups every 15 seconds for up to 10 minutes. A timeout, mismatch, malformed bundle or service error yields a warning and nonzero publisher status. After an ambiguous queue error or timeout, replay the **same bundle**, not an edited copy. The workflow's publish job is intended to be `continue-on-error`; its result must not replace the benchmark's outcome.
* An empty input parent does nothing. A legacy bundle without `workflow-labels.json` is skipped with a warning; unreadable or malformed labels are errors. Other bundles can still publish.

## Table contract

[`infra/azure/kusto/schema.kql`](../../../infra/azure/kusto/schema.kql) defines the columns and types. JSON fields map by column name:

| Tables | Contents |
|---|---|
| `Runs`, `ReactionResults` | Variant outcome and per-reaction phase results |
| `RunMetrics`, `RunEvents` | Summary statistics and run events |
| `Scrapes`, `MetricSamples`, `HistogramSamples` | Scrape status, scalar samples and histogram distributions |
| `Spans` | Sampled OTLP spans when captured |

Throughput is per query. On each `ReactionResults` `total` row:
- **`ChangesPerSec`** is the input rate: `SourceChanges ÷ (SourceStartTime → EndTime)`.
  - `SourceChanges` and `SourceStartTime` come from the test service's
    `sources/<id>/test_run_summary.json`: changes sent minus skipped, and the first send.
  - `EndTime` is when that query's last expected result arrived.
- **`RecordsPerSec`** is the output rate: results from the first result to the last.

The three source columns stay null without exactly one current-run source summary.

`Runs.TotalRecordsPerSec` is null from `SchemaVersion` 2 on, because it summed
different queries' outputs. `TotalRecords` is a sum of results, not a throughput.

`workflow-labels.json` records **requested** settings. Each variant's
`effective-config.json` records the queries and expected reaction IDs resolved by
its driver before launch. The embedded `drasi_lib` benchmark runs the `all-rooms`
and `floor-agg` queries from `ci/drasi_lib/config.json`; its `Config` does not
inherit the dispatch's server, persistence or bootstrap settings. Server builds
report a checkout SHA and, when available, the core revision pinned in `Cargo.lock`;
downloaded releases have no inferred source SHA.

Public and private whole-run totals require snapshots for exactly the expected
reactions. Missing or older driver evidence leaves the totals unknown, not zero;
available per-reaction observations remain queryable. `TrendRuns()` also checks
that all expected total-phase rows and rates are present in ADX. `LatencyTrend()`
retains `RunKey`, revision, configuration and raw histogram `Labels`; use
`Operation` and `Phase` to distinguish otherwise identical percentile series.

Building comfort is the only publishing scenario. When onboarding another
scenario, have its driver supply `Config.expected_reaction_ids`: runs without
that evidence remain queryable in `Runs` and `ReactionResults` but are not
included in the default trend functions.
