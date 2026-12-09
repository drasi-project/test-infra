// Copyright 2026 The Drasi Authors.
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

//! The whole loader against a fake Drasi: a gRPC source that behaves like
//! Drasi's (progress every 100 events, final reply after the client closes),
//! evaluates the query itself (joins emit when the second side arrives), and
//! delivers the changes to the loader's reaction server the way Drasi's gRPC
//! reaction does: ADD items for queries that only add rows (q0–q3, q8), and
//! for q4's aggregates an UPDATE per change carrying the group's stable
//! `row_signature`. A new group's UPDATE comes from a default row (average 0)
//! that was never added, and a change that leaves the row as it was isn't sent.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use nexmark_generator::GeneratorConfig;
use nexmark_loader::output::write_outputs;
use nexmark_loader::proto::reaction_service_client::ReactionServiceClient;
use nexmark_loader::proto::source_service_server::{SourceService, SourceServiceServer};
use nexmark_loader::proto::{
    element, source_change, BootstrapRequest, BootstrapResponse, HealthCheckResponse,
    ProcessResultsRequest, QueryResult, QueryResultItem, QueryResultItemType, SourceChange,
    StreamEventResponse, SubmitEventRequest, SubmitEventResponse,
};
use nexmark_loader::query::Query;
use nexmark_loader::run::{run, RunConfig, RunReport, StartSignal};
use nexmark_loader::tracker::{row_struct, Cell, Row};
use prost_types::value::Kind;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status, Streaming};

const QID: &str = "1b7f8a2c-1111-5222-8333-444455556666";

#[derive(Clone, Copy, PartialEq, Debug)]
enum Fault {
    None,
    DropOneRow,
    AlterOneRow,
    UnderReport,
    FailureResponse,
    DropMarker,
    /// Holds every row until the stream ends, then delivers the end marker's
    /// row before the others (Drasi's reaction may reorder deliveries).
    MarkerFirst,
}

#[derive(Clone)]
struct FakeSource {
    target: Arc<OnceLock<SocketAddr>>,
    query: Query,
    batch: usize,
    fault: Fault,
}

/// One inserted node, as the fake reads it.
struct NodeInsert {
    label: String,
    element_id: String,
    fields: prost_types::Struct,
}

impl NodeInsert {
    fn from(change: &SourceChange) -> Option<Self> {
        let Some(source_change::Change::Element(e)) = &change.change else {
            return None;
        };
        let Some(element::Element::Node(node)) = &e.element else {
            return None;
        };
        let metadata = node.metadata.as_ref()?;
        Some(Self {
            label: metadata.labels.first()?.clone(),
            element_id: metadata.reference.as_ref()?.element_id.clone(),
            fields: node.properties.clone()?,
        })
    }

    fn number(&self, key: &str) -> f64 {
        match self.fields.fields[key].kind {
            Some(Kind::NumberValue(v)) => v,
            _ => panic!("{key} is not a number"),
        }
    }

    fn int(&self, key: &str) -> Cell {
        Cell::Int(self.number(key) as i64)
    }

    fn text(&self, key: &str) -> String {
        match &self.fields.fields[key].kind {
            Some(Kind::StringValue(s)) => s.clone(),
            _ => panic!("{key} is not a string"),
        }
    }
}

/// One result change, as the fake delivers it.
struct Change {
    kind: QueryResultItemType,
    signature: u64,
    sequence: u64,
    before: Option<Row>,
    after: Row,
}

impl From<Row> for Change {
    fn from(after: Row) -> Self {
        Change {
            kind: QueryResultItemType::Add,
            signature: 0,
            sequence: 0,
            before: None,
            after,
        }
    }
}

fn update(signature: u64, before: Row, after: Row) -> Change {
    Change {
        kind: QueryResultItemType::Update,
        signature,
        sequence: 0,
        before: Some(before),
        after,
    }
}

/// The fake's own evaluation of the queries, independent of the loader's
/// answer key.
#[derive(Default)]
struct Evaluator {
    /// q3: persons in OR/ID/CA by id → (name, city, state).
    persons: HashMap<i64, (String, String, String)>,
    /// q3: category-10 auctions whose seller hasn't arrived, by seller.
    waiting: HashMap<i64, Vec<i64>>,
    /// q4: auctions by id → (category, dateTime, expires).
    auctions: HashMap<i64, (i64, i64, i64)>,
    /// q4: bids whose auction hasn't arrived, by auction → (price, dateTime).
    early_bids: HashMap<i64, Vec<(i64, i64)>>,
    /// q4: each auction's highest in-time bid.
    winning: HashMap<i64, i64>,
    /// q4: per category, (sum, count) of winning bids.
    categories: HashMap<i64, (i64, i64)>,
    /// q8: persons by id → (name, window start).
    people: HashMap<i64, (String, i64)>,
    /// q8: (seller, window start) of every auction.
    selling: std::collections::HashSet<(i64, i64)>,
    /// q8: (person, window start) rows already returned.
    returned: std::collections::HashSet<(i64, i64)>,
}

impl Evaluator {
    fn changes(&mut self, query: Query, node: &NodeInsert) -> Vec<Change> {
        match query {
            Query::Q4 => return self.q4(node),
            Query::Q8 => return self.q8(node),
            _ => {}
        }
        self.rows(query, node)
            .into_iter()
            .map(Change::from)
            .collect()
    }

    fn q4(&mut self, node: &NodeInsert) -> Vec<Change> {
        let bids = match node.label.as_str() {
            "Auction" => {
                let id = node.number("id") as i64;
                let auction = (
                    node.number("category") as i64,
                    node.number("dateTime") as i64,
                    node.number("expires") as i64,
                );
                self.auctions.insert(id, auction);
                self.early_bids
                    .remove(&id)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(price, t)| (id, price, t))
                    .collect()
            }
            "Bid" => {
                let bid = (
                    node.number("auction") as i64,
                    node.number("price") as i64,
                    node.number("dateTime") as i64,
                );
                if !self.auctions.contains_key(&bid.0) {
                    self.early_bids
                        .entry(bid.0)
                        .or_default()
                        .push((bid.1, bid.2));
                    return vec![];
                }
                vec![bid]
            }
            _ => vec![],
        };
        let mut changes = Vec::new();
        for (auction, price, t) in bids {
            let (category, start, expires) = self.auctions[&auction];
            if t < start || t > expires {
                continue;
            }
            let old = self.winning.get(&auction).copied();
            if old.is_some_and(|best| best >= price) {
                continue;
            }
            self.winning.insert(auction, price);
            let (sum, count) = self.categories.get(&category).copied().unwrap_or((0, 0));
            let row = |sum: i64, count: i64| {
                // A new group's `before` is the default row: average 0.
                let average = if count == 0 { 0 } else { sum / count };
                Row(vec![Cell::Int(category), Cell::Int(average)])
            };
            let before = row(sum, count);
            let (sum, count) = match old {
                Some(best) => (sum - best + price, count),
                None => (sum + price, count + 1),
            };
            self.categories.insert(category, (sum, count));
            let after = row(sum, count);
            if before != after {
                changes.push(update(category as u64, before, after));
            }
        }
        changes
    }

    fn q8(&mut self, node: &NodeInsert) -> Vec<Change> {
        let window = |node: &NodeInsert| {
            let t = node.number("dateTime") as i64;
            t - t % 10_000
        };
        let person = match node.label.as_str() {
            "Person" => {
                let id = node.number("id") as i64;
                self.people.insert(id, (node.text("name"), window(node)));
                id
            }
            "Auction" => {
                let seller = node.number("seller") as i64;
                self.selling.insert((seller, window(node)));
                seller
            }
            _ => return vec![],
        };
        let Some((name, w)) = self.people.get(&person) else {
            return vec![];
        };
        // Drasi adds the row once, when the window first has both sides.
        if !self.selling.contains(&(person, *w)) || !self.returned.insert((person, *w)) {
            return vec![];
        }
        vec![Change::from(Row(vec![
            Cell::Int(person),
            Cell::Text(name.clone()),
            Cell::Int(*w),
        ]))]
    }

    fn rows(&mut self, query: Query, node: &NodeInsert) -> Vec<Row> {
        let bid = node.label == "Bid";
        match query {
            Query::Q0 if bid => vec![Row(vec![
                node.int("auction"),
                node.int("bidder"),
                node.int("price"),
                node.int("dateTime"),
                Cell::Text(node.text("extra")),
            ])],
            Query::Q1 if bid => vec![Row(vec![
                node.int("auction"),
                node.int("bidder"),
                Cell::Float(0.908 * node.number("price")),
                node.int("dateTime"),
                Cell::Text(node.text("extra")),
            ])],
            Query::Q2 if bid && node.number("auction") as i64 % 123 == 0 => {
                vec![Row(vec![node.int("auction"), node.int("price")])]
            }
            Query::Q3 if node.label == "Person" => {
                let state = node.text("state");
                if !["OR", "ID", "CA"].contains(&state.as_str()) {
                    return vec![];
                }
                let id = node.number("id") as i64;
                let person = (node.text("name"), node.text("city"), state);
                self.persons.insert(id, person.clone());
                self.waiting
                    .remove(&id)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|auction| q3_row(&person, auction))
                    .collect()
            }
            Query::Q3 if node.label == "Auction" && node.number("category") == 10.0 => {
                let (id, seller) = (node.number("id") as i64, node.number("seller") as i64);
                match self.persons.get(&seller) {
                    Some(person) => vec![q3_row(person, id)],
                    None => {
                        self.waiting.entry(seller).or_default().push(id);
                        vec![]
                    }
                }
            }
            _ => vec![],
        }
    }
}

fn q3_row((name, city, state): &(String, String, String), auction: i64) -> Row {
    Row(vec![
        Cell::Text(name.clone()),
        Cell::Text(city.clone()),
        Cell::Text(state.clone()),
        Cell::Int(auction),
    ])
}

fn progress(processed: u64, success: bool) -> StreamEventResponse {
    StreamEventResponse {
        success,
        message: format!("Processed {processed} events"),
        error: if success {
            String::new()
        } else {
            "bad event".into()
        },
        events_processed: processed,
    }
}

async fn flush(
    client: &mut ReactionServiceClient<tonic::transport::Channel>,
    query: Query,
    changes: &mut Vec<Change>,
) {
    if changes.is_empty() {
        return;
    }
    let results = changes
        .drain(..)
        .map(|c| QueryResultItem {
            item_type: c.kind as i32,
            row_signature: c.signature,
            sequence: c.sequence,
            before: c.before.map(|r| row_struct(query, &r)),
            after: Some(row_struct(query, &c.after)),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let n = results.len() as u32;
    let reply = client
        .process_results(ProcessResultsRequest {
            results: Some(QueryResult {
                query_id: QID.into(),
                results,
                timestamp: None,
            }),
            metadata: Default::default(),
        })
        .await
        .expect("ProcessResults call")
        .into_inner();
    // Like Drasi's strict reaction: delivery stops unless every item is acked.
    assert!(
        reply.success && reply.items_processed == n,
        "the loader must acknowledge every item: {reply:?}"
    );
}

#[tonic::async_trait]
impl SourceService for FakeSource {
    async fn submit_event(
        &self,
        _: Request<SubmitEventRequest>,
    ) -> Result<Response<SubmitEventResponse>, Status> {
        Err(Status::unimplemented("fake source"))
    }

    type StreamEventsStream = ReceiverStream<Result<StreamEventResponse, Status>>;

    async fn stream_events(
        &self,
        request: Request<Streaming<SourceChange>>,
    ) -> Result<Response<Self::StreamEventsStream>, Status> {
        let mut stream = request.into_inner();
        let (tx, rx) = mpsc::channel(128);
        let me = self.clone();
        tokio::spawn(async move {
            let target = *me.target.get().expect("loader reaction address");
            let mut client = ReactionServiceClient::connect(format!("http://{target}"))
                .await
                .expect("connect to loader reaction server");
            let mut processed = 0u64;
            let mut real_rows = 0u64;
            // For q4, a dropped or altered change only matters if no later
            // change to its group replaces it, so the fault hits the whole
            // group from the 10th change on.
            let mut faulty_group = None;
            let mut evaluator = Evaluator::default();
            let mut pending = Vec::new();
            let mut marker_rows = Vec::new();
            while let Ok(Some(change)) = stream.message().await {
                processed += 1;
                if let Some(node) = NodeInsert::from(&change) {
                    let is_end = node.element_id.starts_with("end:");
                    let is_probe = node.element_id.starts_with("probe:");
                    for mut change in evaluator.changes(me.query, &node) {
                        change.sequence = processed;
                        if is_end {
                            match me.fault {
                                Fault::DropMarker => {}
                                Fault::MarkerFirst => marker_rows.push(change),
                                _ => pending.push(change),
                            }
                            continue;
                        }
                        if !is_probe {
                            real_rows += 1;
                            if real_rows == 10 && me.query.changes_results() {
                                faulty_group = Some(change.signature);
                            }
                            let hit = match faulty_group {
                                Some(group) => change.signature == group,
                                None => real_rows == 10,
                            };
                            if hit {
                                if me.fault == Fault::DropOneRow {
                                    continue;
                                }
                                if me.fault == Fault::AlterOneRow {
                                    let row = &mut change.after;
                                    row.0[1] = match &row.0[1] {
                                        Cell::Int(n) => Cell::Int(n + 1),
                                        Cell::Float(f) => Cell::Float(f + 1.0),
                                        Cell::Text(t) => Cell::Text(format!("{t}!")),
                                    };
                                }
                            }
                        }
                        pending.push(change);
                    }
                    let hold = me.fault == Fault::MarkerFirst && !is_probe;
                    if pending.len() >= me.batch && !hold {
                        flush(&mut client, me.query, &mut pending).await;
                    }
                }
                if processed == 50 && me.fault == Fault::FailureResponse {
                    let _ = tx.send(Ok(progress(processed, false))).await;
                }
                if processed.is_multiple_of(100) {
                    let _ = tx.send(Ok(progress(processed, true))).await;
                }
            }
            let reported = if me.fault == Fault::UnderReport && processed > 1 {
                processed - 1
            } else {
                processed
            };
            let last_reply = StreamEventResponse {
                success: true,
                message: format!("Stream completed. Processed {reported} events"),
                error: String::new(),
                events_processed: reported,
            };
            if me.fault == Fault::MarkerFirst && !marker_rows.is_empty() {
                // The marker's row and the final reply, then the other rows
                // well afterwards: only they can end the run.
                flush(&mut client, me.query, &mut marker_rows).await;
                let _ = tx.send(Ok(last_reply)).await;
                drop(tx); // ends the reply stream, as Drasi's source does
                tokio::time::sleep(Duration::from_millis(200)).await;
                flush(&mut client, me.query, &mut pending).await;
            } else {
                flush(&mut client, me.query, &mut pending).await;
                let _ = tx.send(Ok(last_reply)).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    type RequestBootstrapStream = ReceiverStream<Result<BootstrapResponse, Status>>;

    async fn request_bootstrap(
        &self,
        _: Request<BootstrapRequest>,
    ) -> Result<Response<Self::RequestBootstrapStream>, Status> {
        Err(Status::unimplemented("fake source"))
    }

    async fn health_check(&self, _: Request<()>) -> Result<Response<HealthCheckResponse>, Status> {
        Ok(Response::new(HealthCheckResponse {
            status: 1,
            ..Default::default()
        }))
    }
}

async fn run_against_fake(
    query: Query,
    events: u64,
    batch: usize,
    fault: Fault,
    timeout: Duration,
) -> RunReport {
    let target = Arc::new(OnceLock::new());
    let fake = FakeSource {
        target: target.clone(),
        query,
        batch,
        fault,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source_addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(SourceServiceServer::new(fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );

    let config = RunConfig {
        generator: GeneratorConfig::new(events),
        query,
        query_id: QID.into(),
        source_addr: source_addr.to_string(),
        listen: "127.0.0.1:0".parse().unwrap(),
        start: StartSignal::Immediate,
        timeout,
        // Longer than the marker-first fault holds the other rows (200 ms).
        settle: Duration::from_millis(600),
        state: "test".into(),
    };
    run(config, move |addr| {
        target.set(addr).unwrap();
    })
    .await
    .expect("run should produce a report")
}

fn failure(report: &RunReport) -> &str {
    assert!(!report.passed, "the run should have failed");
    report.failure.as_deref().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn q0_passes_with_single_item_batches() {
    let report = run_against_fake(Query::Q0, 2_000, 1, Fault::None, Duration::from_secs(20)).await;
    assert!(report.passed, "{:?}", report.failure);
    assert_eq!((report.events, report.results), (2_000, 1_840));
    assert_eq!(report.marker_events, 1);
    // Every bid's row, plus the end marker's.
    assert_eq!(report.delivery.calls, 1_841);
    assert_eq!(report.delivery.items_max, 1);
    assert!(report.timings.elapsed_s.unwrap() > 0.0);
    assert!(report.throughput_eps.unwrap() > 0.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn q0_passes_with_large_batches() {
    let report =
        run_against_fake(Query::Q0, 5_000, 500, Fault::None, Duration::from_secs(20)).await;
    assert!(report.passed, "{:?}", report.failure);
    assert_eq!(report.delivery.items_max, 500);
    assert_eq!(report.received_digest, report.expected_digest);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_other_query_passes() {
    for (query, events) in [
        (Query::Q1, 3_000),
        (Query::Q2, 20_000),
        (Query::Q3, 20_000),
        (Query::Q4, 20_000),
        (Query::Q8, 20_000),
    ] {
        let report =
            run_against_fake(query, events, 50, Fault::None, Duration::from_secs(30)).await;
        assert!(report.passed, "{query}: {:?}", report.failure);
        assert_eq!(report.query, query.name());
        assert!(report.results > 0, "{query} should return rows");
        assert_eq!(report.received_digest, report.expected_digest, "{query}");
        let markers = if matches!(query, Query::Q0 | Query::Q1 | Query::Q2) {
            1
        } else {
            2
        };
        assert_eq!(report.marker_events, markers, "{query}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn q4_delivers_more_changes_than_final_rows() {
    let report =
        run_against_fake(Query::Q4, 20_000, 50, Fault::None, Duration::from_secs(30)).await;
    assert!(report.passed, "{:?}", report.failure);
    assert_eq!(report.results, 5, "one row per category");
    let items = (report.delivery.items_avg * report.delivery.calls as f64).round() as u64;
    assert!(
        items > 10 * report.results,
        "{items} items for {} rows",
        report.results
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_end_marker_arriving_before_other_rows_still_passes() {
    for query in [Query::Q0, Query::Q3] {
        let report = run_against_fake(
            query,
            20_000,
            1_000_000,
            Fault::MarkerFirst,
            Duration::from_secs(30),
        )
        .await;
        assert!(report.passed, "{query}: {:?}", report.failure);
        let t = &report.timings;
        let (marker, last, end) = (
            t.t_marker_ns.unwrap(),
            t.t_last_result_ns.unwrap(),
            t.t_end_ns.unwrap(),
        );
        assert!(
            marker + 100_000_000 < last,
            "{query}: rows came 200 ms after the marker"
        );
        assert!(end >= last, "{query}: the clock must wait for every row");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_end_marker_times_out() {
    let report = run_against_fake(
        Query::Q2,
        5_000,
        50,
        Fault::DropMarker,
        Duration::from_secs(2),
    )
    .await;
    let failure = failure(&report);
    assert!(failure.contains("timed out"), "{failure}");
    assert!(failure.contains("end marker's result"), "{failure}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_row_fails_soon_after_the_end_marker() {
    for query in [Query::Q0, Query::Q4] {
        let report = run_against_fake(
            query,
            20_000,
            50,
            Fault::DropOneRow,
            Duration::from_secs(30),
        )
        .await;
        let failure = failure(&report);
        assert!(
            failure.contains("after the end marker"),
            "{query}: {failure}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_altered_row_fails_the_digest() {
    for query in [Query::Q0, Query::Q3, Query::Q4, Query::Q8] {
        let report = run_against_fake(
            query,
            20_000,
            50,
            Fault::AlterOneRow,
            Duration::from_secs(20),
        )
        .await;
        assert!(
            failure(&report).contains("digest"),
            "{query}: {:?}",
            report.failure
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_under_reported_ingest_count_fails() {
    let report = run_against_fake(
        Query::Q0,
        2_000,
        50,
        Fault::UnderReport,
        Duration::from_secs(20),
    )
    .await;
    assert!(failure(&report).contains("events_processed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_response_from_the_source_fails() {
    let report = run_against_fake(
        Query::Q0,
        2_000,
        50,
        Fault::FailureResponse,
        Duration::from_secs(20),
    )
    .await;
    assert!(failure(&report).contains("bad event"));
}

#[tokio::test(flavor = "multi_thread")]
async fn outputs_include_the_result_and_the_metrics_window() {
    let report =
        run_against_fake(Query::Q2, 20_000, 100, Fault::None, Duration::from_secs(20)).await;
    let dir = std::env::temp_dir().join(format!("nexmark-loader-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    write_outputs(&report, &dir).unwrap();

    let result: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("nexmark_v1_result.json")).unwrap())
            .unwrap();
    assert_eq!(result["query"], "q2");
    assert_eq!(result["state"], "test");
    assert_eq!(result["passed"], true);

    let perf: serde_json::Value = serde_json::from_slice(
        &std::fs::read(dir.join("performance_metrics/nexmark-q2.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(perf["start_time_ns"], result["timings"]["t_start_ns"]);
    assert_eq!(perf["end_time_ns"], result["timings"]["t_end_ns"]);
    assert_eq!(perf["record_count"], report.results + 1);
    std::fs::remove_dir_all(&dir).unwrap();
}
