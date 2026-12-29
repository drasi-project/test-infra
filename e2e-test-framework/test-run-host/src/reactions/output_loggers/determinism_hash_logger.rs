// Copyright 2025 The Drasi Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Order-sensitive streaming SHA-256 over a reaction's canonical payload.
//!
//! For each incoming `HandlerRecord`, the logger projects to a canonical
//! payload (`payload.request_body` for `ReactionInvocation`,
//! `payload.reaction_output` for `ReactionOutput`, otherwise the whole
//! `payload` object), re-serialises it as compact JSON with recursively
//! sorted keys, and feeds the bytes (plus a trailing newline) into a running
//! `Sha256`. On `end_test_run` the digest is finalised and published via
//! `OutputLoggerResult.summary` as `{ "sha256": "<hex>", "record_count": N }`.
//!
//! The hash is intentionally order-sensitive: emission order is part of the
//! contract being verified, not noise. Tests where reaction-output ordering
//! is not deterministic (e.g. cross-transport joins) should not enable this
//! logger.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use test_data_store::test_run_storage::TestRunReactionId;

use crate::common::{HandlerPayload, HandlerRecord};

use super::{OutputLogger, OutputLoggerResult};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DeterminismHashOutputLoggerConfig {
    /// Hash only each change's result row, leaving out the envelope around it.
    /// Envelopes carry values Drasi generates for each run (component ids,
    /// identity namespaces, `effectiveFrom`), so a whole-payload hash differs
    /// between runs that returned the same results. Off by default, which
    /// keeps existing baselines valid.
    #[serde(default)]
    pub rows_only: bool,
}

pub struct DeterminismHashOutputLogger {
    test_run_reaction_id: TestRunReactionId,
    rows_only: bool,
    hasher: Sha256,
    record_count: u64,
}

impl DeterminismHashOutputLogger {
    #[allow(clippy::new_ret_no_self)]
    pub fn new(
        test_run_reaction_id: TestRunReactionId,
        config: &DeterminismHashOutputLoggerConfig,
    ) -> anyhow::Result<Box<dyn OutputLogger + Send + Sync>> {
        log::debug!("Creating DeterminismHashOutputLogger for {test_run_reaction_id}");
        Ok(Box::new(Self {
            test_run_reaction_id,
            rows_only: config.rows_only,
            hasher: Sha256::new(),
            record_count: 0,
        }))
    }
}

#[async_trait]
impl OutputLogger for DeterminismHashOutputLogger {
    async fn end_test_run(&mut self) -> anyhow::Result<OutputLoggerResult> {
        let digest = std::mem::replace(&mut self.hasher, Sha256::new()).finalize();
        let hex_sha = hex::encode(digest);
        log::info!(
            "DeterminismHashOutputLogger finalised for {}: sha256={} record_count={}",
            self.test_run_reaction_id,
            hex_sha,
            self.record_count
        );
        Ok(OutputLoggerResult {
            has_output: true,
            logger_name: "DeterminismHash".to_string(),
            output_folder_path: None,
            summary: Some(json!({
                "sha256": hex_sha,
                "record_count": self.record_count,
            })),
        })
    }

    async fn log_handler_record(&mut self, record: &HandlerRecord) -> anyhow::Result<()> {
        // Skip empty-results heartbeats: drasi-lib re-evaluations that coalesce
        // to zero rows still produce a HandlerRecord (`{query_id, results: []}`),
        // and how many of those land between two real records is decided by
        // tokio's scheduler. Hashing them makes the SHA host-dependent. Real
        // records use the singular `result` key, so the filter is precise.
        let canonical = if self.rows_only {
            canonical_row_bytes(record)?
        } else {
            canonical_payload_bytes(record)?
        };
        let Some(canonical) = canonical else {
            return Ok(());
        };
        self.hasher.update(&canonical);
        self.hasher.update(b"\n");
        self.record_count += 1;
        Ok(())
    }
}

/// Project a `HandlerRecord` to the canonical payload bytes that participate
/// in the determinism hash, or `Ok(None)` to skip the record entirely.
///
/// Matches the historical bash pipeline:
///   - `ReactionInvocation` -> `request_body`
///   - `ReactionOutput`     -> `reaction_output`
///   - anything else        -> the entire `payload` object (serde-tagged form)
///
/// The chosen value is re-serialised to compact JSON with recursively sorted
/// keys (equivalent of `jq -cS`) so logically identical objects always hash
/// to the same bytes regardless of in-memory field order. Volatile keys
/// (see [`VOLATILE_KEYS`]) are stripped first so wall-clock timestamps and
/// per-emission sequence ids do not make the hash run-dependent.
///
/// Records whose projected payload is an object containing `results: []`
/// (the drasi-lib in-process "empty re-evaluation" heartbeat shape) are
/// excluded from the hash — see the comment in `log_handler_record`.
pub(crate) fn canonical_payload_bytes(record: &HandlerRecord) -> anyhow::Result<Option<Vec<u8>>> {
    let projected = projected_payload(record)?;
    if is_empty_results_heartbeat(&projected) {
        return Ok(None);
    }
    let canonical = sort_json_keys(strip_volatile_keys(projected));
    Ok(Some(serde_json::to_vec(&canonical)?))
}

fn projected_payload(record: &HandlerRecord) -> anyhow::Result<Value> {
    Ok(match &record.payload {
        HandlerPayload::ReactionInvocation { request_body, .. } => request_body.clone(),
        HandlerPayload::ReactionOutput { reaction_output } => reaction_output.clone(),
        _ => serde_json::to_value(&record.payload)?,
    })
}

/// The canonical bytes of the row a change carries, or `Ok(None)` for an
/// empty-results heartbeat. A record without a recognisable row is an error, so
/// an envelope change cannot turn into a hash that still passes.
///
/// The change is under `change` (gRPC), `result` (in-process) or the HTTP
/// handler's nested `request_body`; its row is `after`, or `data` for an
/// in-process add. A change with neither is a deletion, tagged so that it never
/// hashes like an add of the same row.
fn canonical_row_bytes(record: &HandlerRecord) -> anyhow::Result<Option<Vec<u8>>> {
    let projected = projected_payload(record)?;
    if is_empty_results_heartbeat(&projected) {
        return Ok(None);
    }
    let change = ["request_body", "change", "result"]
        .into_iter()
        .find_map(|key| projected.get(key))
        .unwrap_or(&projected);
    let image = |key: &str| change.get(key).filter(|row| row.is_object()).cloned();
    let row = image("after")
        .or_else(|| image("data"))
        .or_else(|| image("before").map(|row| json!({ "deleted": row })))
        .ok_or_else(|| anyhow::anyhow!("reaction record {} has no result row", record.sequence))?;
    let canonical = sort_json_keys(numbers_as_f64(row));
    Ok(Some(serde_json::to_vec(&canonical)?))
}

/// Protobuf carries every number as a double while JSON keeps integers, so `4`
/// and `4.0` have to hash alike.
fn numbers_as_f64(value: Value) -> Value {
    match value {
        Value::Number(number) => number.as_f64().map_or(Value::Number(number), Value::from),
        Value::Array(items) => Value::Array(items.into_iter().map(numbers_as_f64).collect()),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| (key, numbers_as_f64(value)))
                .collect(),
        ),
        other => other,
    }
}

/// Keys whose values are not stable across runs and therefore must not
/// participate in the determinism hash:
///   - `timestamp`  — the wall-clock time of the originating query emission.
///   - `sequenceId` — the monotonic per-emission sequence id.
///   - `batch_index` / `result_index` — the position of a result within the
///     HTTP reaction handler's *per-run batch grouping*. The adaptive HTTP
///     reaction coalesces results into `{"batch":[...]}` POSTs whose boundaries
///     are timing-dependent, so the same logical result lands in a different
///     `batch_index`/`result_index` each run. These are framework-assigned
///     bookkeeping fields (see the batch branch of `handle_reaction`), not
///     query data, so stripping them keeps the adaptive HTTP hash stable
///     run-to-run. Non-batched paths (single-event HTTP, gRPC) never emit them,
///     so stripping is a no-op there and existing baselines are unaffected.
///
/// Reaction payloads that forward the raw Drasi notification verbatim carry
/// these fields — notably the HTTP `DefaultChangeNotification` envelope. The
/// gRPC converter already projects items down to `{type, before, after}` and
/// never emits them, so stripping here keeps the two transports comparable
/// and makes the HTTP hash stable run-to-run.
const VOLATILE_KEYS: &[&str] = &["timestamp", "sequenceId", "batch_index", "result_index"];

/// Recursively remove [`VOLATILE_KEYS`] from every object in `value`.
fn strip_volatile_keys(value: Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .filter(|(k, _)| !VOLATILE_KEYS.contains(&k.as_str()))
                .map(|(k, v)| (k, strip_volatile_keys(v)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(strip_volatile_keys).collect()),
        other => other,
    }
}

/// True for the in-process drasi-lib heartbeat shape
/// `{ "query_id": ..., "results": [] }` (and any superset with `results: []`).
/// HTTP/gRPC reaction payloads use different field names
/// (`addedResults`, `updatedResults`, ...) so they are never matched.
fn is_empty_results_heartbeat(value: &Value) -> bool {
    match value {
        Value::Object(map) => match map.get("results") {
            Some(Value::Array(items)) => items.is_empty(),
            _ => false,
        },
        _ => false,
    }
}

fn sort_json_keys(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut sorted: std::collections::BTreeMap<String, Value> =
                std::collections::BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k, sort_json_keys(v));
            }
            Value::Object(sorted.into_iter().collect())
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sort_json_keys).collect()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{HandlerPayload, HandlerRecord};
    use serde_json::json;
    use test_data_store::test_run_storage::{TestRunId, TestRunReactionId};

    fn make_record(seq: u64, payload: HandlerPayload) -> HandlerRecord {
        HandlerRecord {
            id: format!("rec-{seq}"),
            sequence: seq,
            created_time_ns: seq * 1_000_000,
            processed_time_ns: seq * 1_000_000 + 500,
            traceparent: None,
            tracestate: None,
            profiling: None,
            payload,
        }
    }

    #[test]
    fn canonical_payload_uses_request_body_for_invocations() {
        let rec = make_record(
            1,
            HandlerPayload::ReactionInvocation {
                reaction_type: "http".into(),
                query_id: "q1".into(),
                request_method: "POST".into(),
                request_path: "/r".into(),
                request_body: json!({ "b": 2, "a": 1 }),
                headers: Default::default(),
            },
        );
        let bytes = canonical_payload_bytes(&rec).unwrap().unwrap();
        // Keys recursively sorted -> a before b.
        assert_eq!(std::str::from_utf8(&bytes).unwrap(), r#"{"a":1,"b":2}"#);
    }

    #[test]
    fn canonical_payload_uses_reaction_output_for_outputs() {
        let rec = make_record(
            2,
            HandlerPayload::ReactionOutput {
                reaction_output: json!({ "z": [3, 2, 1], "a": { "y": 1, "x": 2 } }),
            },
        );
        let bytes = canonical_payload_bytes(&rec).unwrap().unwrap();
        // Array order is preserved; nested object keys are sorted.
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            r#"{"a":{"x":2,"y":1},"z":[3,2,1]}"#
        );
    }

    #[test]
    fn profiling_metadata_does_not_change_the_result_hash() {
        let mut record = make_record(
            1,
            HandlerPayload::ReactionOutput {
                reaction_output: json!({"query_id": "query", "result": {"value": 42}}),
            },
        );
        let expected = canonical_payload_bytes(&record).unwrap();
        record.profiling = Some(json!({
            "query_id": "query",
            "query_sequence": 99,
            "timestamps": {"query_core_call_ns": 100, "query_core_return_ns": 140}
        }));
        assert_eq!(canonical_payload_bytes(&record).unwrap(), expected);
        assert!(serde_json::to_value(&record).unwrap()["profiling"].is_object());
    }

    #[test]
    fn canonical_payload_skips_empty_results_heartbeat() {
        let rec = make_record(
            3,
            HandlerPayload::ReactionOutput {
                reaction_output: json!({ "query_id": "q1", "results": [] }),
            },
        );
        assert!(canonical_payload_bytes(&rec).unwrap().is_none());
    }

    #[test]
    fn canonical_payload_keeps_non_empty_results() {
        let rec = make_record(
            4,
            HandlerPayload::ReactionOutput {
                reaction_output: json!({ "query_id": "q1", "results": [{"a": 1}] }),
            },
        );
        assert!(canonical_payload_bytes(&rec).unwrap().is_some());
    }

    #[test]
    fn canonical_payload_strips_volatile_keys() {
        // Mirrors the HTTP `DefaultChangeNotification` envelope the handler
        // forwards verbatim: only `operation`/`before`/`after` are stable,
        // while `timestamp` and `sequenceId` vary run-to-run.
        let with_volatile = make_record(
            5,
            HandlerPayload::ReactionInvocation {
                reaction_type: "http".into(),
                query_id: "q1".into(),
                request_method: "POST".into(),
                request_path: "/reaction".into(),
                request_body: json!({
                    "operation": "ADD",
                    "queryId": "q1",
                    "sequenceId": 42,
                    "timestamp": "2026-01-01T00:00:00+00:00",
                    "after": { "id": 1 }
                }),
                headers: Default::default(),
            },
        );
        let without_volatile = make_record(
            6,
            HandlerPayload::ReactionInvocation {
                reaction_type: "http".into(),
                query_id: "q1".into(),
                request_method: "POST".into(),
                request_path: "/reaction".into(),
                request_body: json!({
                    "operation": "ADD",
                    "queryId": "q1",
                    "sequenceId": 99,
                    "timestamp": "2027-06-06T12:34:56+00:00",
                    "after": { "id": 1 }
                }),
                headers: Default::default(),
            },
        );
        let a = canonical_payload_bytes(&with_volatile).unwrap().unwrap();
        let b = canonical_payload_bytes(&without_volatile).unwrap().unwrap();
        // Differing timestamp / sequenceId must not change the hashed bytes.
        assert_eq!(a, b);
        assert_eq!(
            std::str::from_utf8(&a).unwrap(),
            r#"{"after":{"id":1},"operation":"ADD","queryId":"q1"}"#
        );
    }

    #[test]
    fn canonical_payload_strips_batch_grouping_indices() {
        // Reproduces the adaptive-HTTP flapping-hash bug: the batch branch of
        // `handle_reaction` wraps each result with `batch_index`/`result_index`
        // describing its position in that run's (timing-dependent) batch
        // grouping. The same logical result therefore carries different indices
        // across runs and must NOT change the hashed bytes.
        let run_a = make_record(
            7,
            HandlerPayload::ReactionInvocation {
                reaction_type: "http".into(),
                query_id: "q1".into(),
                request_method: "POST".into(),
                request_path: "/reaction/batch".into(),
                request_body: json!({
                    "query_id": "q1",
                    "reaction_type": "added",
                    "batch_index": 0,
                    "result_index": 3,
                    "request_body": { "operation": "ADD", "after": { "id": 1 } }
                }),
                headers: Default::default(),
            },
        );
        let run_b = make_record(
            8,
            HandlerPayload::ReactionInvocation {
                reaction_type: "http".into(),
                query_id: "q1".into(),
                request_method: "POST".into(),
                request_path: "/reaction/batch".into(),
                request_body: json!({
                    "query_id": "q1",
                    "reaction_type": "added",
                    "batch_index": 17,
                    "result_index": 0,
                    "request_body": { "operation": "ADD", "after": { "id": 1 } }
                }),
                headers: Default::default(),
            },
        );
        let a = canonical_payload_bytes(&run_a).unwrap().unwrap();
        let b = canonical_payload_bytes(&run_b).unwrap().unwrap();
        // Differing batch_index / result_index must not change the hashed bytes.
        assert_eq!(a, b);
        assert_eq!(
            std::str::from_utf8(&a).unwrap(),
            r#"{"query_id":"q1","reaction_type":"added","request_body":{"after":{"id":1},"operation":"ADD"}}"#
        );
    }

    #[tokio::test]
    async fn streaming_hash_ignores_interleaved_heartbeats() {
        let test_run_id = TestRunId::new("repo", "test", "run");
        let reaction_id = TestRunReactionId::new(&test_run_id, "r");

        let data1 = make_record(
            0,
            HandlerPayload::ReactionOutput {
                reaction_output: json!({ "query_id": "q1", "result": { "v": 1 } }),
            },
        );
        let data2 = make_record(
            1,
            HandlerPayload::ReactionOutput {
                reaction_output: json!({ "query_id": "q1", "result": { "v": 2 } }),
            },
        );
        let beat = make_record(
            2,
            HandlerPayload::ReactionOutput {
                reaction_output: json!({ "query_id": "q1", "results": [] }),
            },
        );

        // Stream A: just the two data records.
        let mut a =
            DeterminismHashOutputLogger::new(reaction_id.clone(), &Default::default()).unwrap();
        a.log_handler_record(&data1).await.unwrap();
        a.log_handler_record(&data2).await.unwrap();
        let a_sum = a.end_test_run().await.unwrap();

        // Stream B: same two data records with five heartbeats sprinkled in.
        let mut b = DeterminismHashOutputLogger::new(reaction_id, &Default::default()).unwrap();
        b.log_handler_record(&beat).await.unwrap();
        b.log_handler_record(&data1).await.unwrap();
        b.log_handler_record(&beat).await.unwrap();
        b.log_handler_record(&beat).await.unwrap();
        b.log_handler_record(&data2).await.unwrap();
        b.log_handler_record(&beat).await.unwrap();
        b.log_handler_record(&beat).await.unwrap();
        let b_sum = b.end_test_run().await.unwrap();

        assert_eq!(a_sum.summary, b_sum.summary);
        assert_eq!(
            a_sum.summary.as_ref().unwrap()["record_count"].as_u64(),
            Some(2)
        );
    }

    #[tokio::test]
    async fn streaming_hash_is_stable_for_same_record_sequence() {
        let test_run_id = TestRunId::new("repo", "test", "run");
        let reaction_id = TestRunReactionId::new(&test_run_id, "r");

        let mut logger_a =
            DeterminismHashOutputLogger::new(reaction_id.clone(), &Default::default()).unwrap();
        let mut logger_b =
            DeterminismHashOutputLogger::new(reaction_id, &Default::default()).unwrap();

        let records = vec![
            make_record(
                0,
                HandlerPayload::ReactionOutput {
                    reaction_output: json!({ "value": 1 }),
                },
            ),
            make_record(
                1,
                HandlerPayload::ReactionOutput {
                    reaction_output: json!({ "value": 2 }),
                },
            ),
            make_record(
                2,
                HandlerPayload::ReactionOutput {
                    reaction_output: json!({ "value": 3 }),
                },
            ),
        ];

        for r in &records {
            logger_a.log_handler_record(r).await.unwrap();
            logger_b.log_handler_record(r).await.unwrap();
        }
        let a = logger_a.end_test_run().await.unwrap();
        let b = logger_b.end_test_run().await.unwrap();
        assert_eq!(a.summary, b.summary);
        let sha = a.summary.as_ref().unwrap()["sha256"].as_str().unwrap();
        assert_eq!(sha.len(), 64);
        assert_eq!(
            a.summary.as_ref().unwrap()["record_count"].as_u64(),
            Some(3)
        );
    }

    #[tokio::test]
    async fn streaming_hash_differs_when_record_order_changes() {
        let test_run_id = TestRunId::new("repo", "test", "run");
        let reaction_id = TestRunReactionId::new(&test_run_id, "r");

        let r1 = make_record(
            0,
            HandlerPayload::ReactionOutput {
                reaction_output: json!({ "value": 1 }),
            },
        );
        let r2 = make_record(
            1,
            HandlerPayload::ReactionOutput {
                reaction_output: json!({ "value": 2 }),
            },
        );

        let mut forward =
            DeterminismHashOutputLogger::new(reaction_id.clone(), &Default::default()).unwrap();
        forward.log_handler_record(&r1).await.unwrap();
        forward.log_handler_record(&r2).await.unwrap();
        let f = forward.end_test_run().await.unwrap();

        let mut reverse =
            DeterminismHashOutputLogger::new(reaction_id, &Default::default()).unwrap();
        reverse.log_handler_record(&r2).await.unwrap();
        reverse.log_handler_record(&r1).await.unwrap();
        let r = reverse.end_test_run().await.unwrap();

        assert_ne!(f.summary, r.summary);
    }

    async fn rows_only_summary(bodies: Vec<Value>) -> anyhow::Result<Value> {
        let reaction_id = TestRunReactionId::new(&TestRunId::new("repo", "test", "run"), "r");
        let config = serde_json::from_value(json!({ "rows_only": true }))?;
        let mut logger = DeterminismHashOutputLogger::new(reaction_id, &config)?;
        for (sequence, request_body) in bodies.into_iter().enumerate() {
            let record = make_record(
                sequence as u64,
                HandlerPayload::ReactionInvocation {
                    reaction_type: "Grpc".into(),
                    query_id: "unknown".into(),
                    request_method: "POST".into(),
                    request_path: "/".into(),
                    request_body,
                    headers: Default::default(),
                },
            );
            logger.log_handler_record(&record).await?;
        }
        Ok(logger.end_test_run().await?.summary.unwrap())
    }

    fn grpc_change(component: &str, after: Value) -> Value {
        json!({
            "output": { "alias": "q", "component": component, "port": "out" },
            "change": {
                "operation": "REPLACE",
                "identity": { "namespace": format!("drasi.output/{component}"), "id": "e1" },
                "before": { "RoomId": "R1", "Count": 3.0 },
                "after": after,
            },
        })
    }

    #[tokio::test]
    async fn rows_only_hash_ignores_per_run_ids_and_transport_envelope() {
        let grpc_run_1 = grpc_change("component-1", json!({ "RoomId": "R1", "Count": 4.0 }));
        let grpc_run_2 = grpc_change("component-2", json!({ "RoomId": "R1", "Count": 4.0 }));
        // The HTTP handler nests the notification, and JSON keeps integers.
        let http = json!({
            "query_id": "q",
            "reaction_type": "unknown",
            "request_body": {
                "operation": "REPLACE",
                "effectiveFrom": 1_798_501_077_831_u64,
                "identity": { "namespace": "drasi.output/component-3", "id": "e1" },
                "before": { "RoomId": "R1", "Count": 3 },
                "after": { "RoomId": "R1", "Count": 4 },
            },
        });
        let in_process = json!({
            "query_id": "q",
            "result": {
                "type": "UPDATE",
                "row_signature": 7,
                "before": { "RoomId": "R1", "Count": 3 },
                "after": { "RoomId": "R1", "Count": 4 },
            },
        });

        let expected = rows_only_summary(vec![grpc_run_1]).await.unwrap();
        for body in [grpc_run_2, http, in_process] {
            assert_eq!(rows_only_summary(vec![body]).await.unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn rows_only_hash_changes_with_row_values_order_and_deletion() {
        let row = |count: f64| json!({ "RoomId": "R1", "Count": count });
        let added =
            |count| json!({ "query_id": "q", "result": { "type": "ADD", "data": row(count) } });
        let deleted = |count| json!({ "query_id": "q", "result": { "type": "DELETE", "before": row(count) } });

        let expected = rows_only_summary(vec![added(1.0), added(2.0)])
            .await
            .unwrap();
        for bodies in [
            vec![added(1.0), added(2.5)],
            vec![added(2.0), added(1.0)],
            vec![added(1.0), deleted(2.0)],
        ] {
            assert_ne!(rows_only_summary(bodies).await.unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn rows_only_rejects_a_record_without_a_row() {
        let error = rows_only_summary(vec![json!({ "query_id": "q", "unexpected": 1 })])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("no result row"), "{error}");
    }

    #[tokio::test]
    async fn rows_only_skips_empty_results_heartbeats() {
        let data = json!({ "query_id": "q", "result": { "type": "ADD", "data": { "v": 1 } } });
        let heartbeat = json!({ "query_id": "q", "results": [] });
        assert_eq!(
            rows_only_summary(vec![heartbeat, data.clone()])
                .await
                .unwrap(),
            rows_only_summary(vec![data]).await.unwrap()
        );
    }
}
