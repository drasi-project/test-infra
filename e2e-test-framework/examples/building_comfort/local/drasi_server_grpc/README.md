# Building Comfort &mdash; External Drasi Server (gRPC)

End-to-end test that drives an **external Drasi Server** with a synthetic
building-hierarchy data stream over gRPC.

The Server configuration is one graph definition: a `drasi.network/grpc-source`,
two `drasi.query/indexed` queries and two `drasi.network/grpc-reaction`
reactions. The generator supplies initial inserts, so the queries declare
`bootstrap: none`.

## What this test does

1. The E2E test service generates change events for a `BuildingHierarchy` model
   (Building &rarr; Floor &rarr; Room with `temperature` / `humidity` / `co2`
   sensor properties).
2. Events are dispatched as `drasi.v1.SourceService` gRPC calls to a Drasi
   Server source named `facilities-db` listening on **localhost:50051**.
3. Drasi Server runs the `building-comfort` continuous Cypher query
   (`MATCH (r:Room) RETURN ...`) and streams results back as
   `drasi.v1.ChangeService/ProcessChanges` calls to the test service's gRPC reaction
   handler at **0.0.0.0:50052**.
4. The test service logs results and stops after **100,000** events
   (`stop_triggers.RecordCount`).

```
test-service  --gRPC source-->  Drasi Server  --gRPC reaction-->  test-service
   (ports 8080)    :50051          (port 8080)        :50052          (logs/JSONL)
```

## Prerequisites

- A Server built against the matching drasi-core checkout, and the plugin
  libraries `drasi-source-grpc`, `drasi-reaction-grpc` and the query plugin
  `drasi-transformer-query`, built from that drasi-core (for example
  `make build-local-plugins` in drasi-server). Rebuilding the Server alone does
  not rebuild its plugins.
- This repository's E2E test service buildable via `cargo build --release`.

## 1. Start the external Drasi Server

Run from this folder with the matching local plugin libraries. This profile does
not auto-install plugins from a registry.

```bash
<path/to/drasi-server> --config drasi_server_config.yaml \
  --plugins-dir <path/to/native-libraries> --skip-verification
```

Drasi Server will:

- Bind its admin API on `0.0.0.0:8080` (the test service uses a different
  port, see below).
- Start the `facilities-db` gRPC source on `127.0.0.1:50051`.
- Auto-start the `building-comfort` query.
- Auto-start the `building-comfort-out` gRPC reaction, which connects to
  `grpc://localhost:50052`.

> Drasi Server's admin port (`8080`) clashes with the E2E test service's
> default API port. Edit `host`/`port` in `drasi_server_config.yaml` (or
> change the test service's API port) so they don't collide.

## 2. Run the E2E test

From this folder:

```bash
./run_test.sh
```

For verbose tracing use `./run_test_debug.sh`.

### Optional: per-reaction SHA-256 determinism check

Set `SHA_CHECK=1` to attach a `DeterminismHash` output logger to each
reaction and a `Sha256Determinism` completion handler (with an empty
baseline and `missing_baseline: "Warn"`) to the test definition. The
run then prints the per-reaction SHA-256 in the framework log without
failing the test:

```bash
SHA_CHECK=1 ./run_test.sh
```

Requires `jq` on `PATH`. Two successive runs on the same machine should
produce identical SHAs; the CI `grpc_standard` variant
([`dynamic/config.json`](../../dynamic/config.json)) maintains a locked
baseline. To enforce a baseline locally, paste the SHAs into a
`Sha256Determinism` block in `config.json` directly (see the CI variant's
config for the exact shape).

## Inspect / control while running

The test service exposes a REST API on `http://localhost:8080`. The
`web_api_source.http`, `web_api_query.http`, and `web_api_reaction.http`
files in this folder contain ready-to-run requests for VS Code's REST
Client extension (or `curl`).

## Default ports

| Component                                     | Port  |
|-----------------------------------------------|-------|
| Test service REST API                         | 8080  |
| Drasi Server admin API                        | 8080 (override needed) |
| Drasi Server gRPC source (`facilities-db`)    | 50051 |
| Test service gRPC reaction handler            | 50052 |

## Troubleshooting

- **Connection refused on 50051** &mdash; Drasi Server is not running or its
  source did not bind. Confirm the server logs show
  `gRPC source listening on 127.0.0.1:50051`.
- **No reaction events received** &mdash; Drasi Server's gRPC reaction
  connects to `grpc://localhost:50052`. The test service must be started so
  the gRPC reaction handler is listening; the graph retries a failed delivery.
- **`address already in use: 8080`** &mdash; Either the test service or
  Drasi Server is already bound. Stop the other process or change one of
  their ports.
