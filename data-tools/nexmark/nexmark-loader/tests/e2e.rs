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
//! Drasi's (progress every 100 events, final reply after the client closes)
//! and forwards every Bid to the loader's reaction server as q0 rows.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use nexmark_generator::GeneratorConfig;
use nexmark_loader::mapping::PROBE_EXTRA;
use nexmark_loader::output::write_outputs;
use nexmark_loader::proto::reaction_service_client::ReactionServiceClient;
use nexmark_loader::proto::source_service_server::{SourceService, SourceServiceServer};
use nexmark_loader::proto::{
    element, source_change, BootstrapRequest, BootstrapResponse, HealthCheckResponse,
    ProcessResultsRequest, QueryResult, QueryResultItem, QueryResultItemType, SourceChange,
    StreamEventResponse, SubmitEventRequest, SubmitEventResponse,
};
use nexmark_loader::run::{run, RunConfig, RunReport, StartSignal};
use nexmark_loader::tracker::{q0_struct, Q0Row};
use prost_types::value::Kind;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status, Streaming};

const QID: &str = "1b7f8a2c-1111-5222-8333-444455556666";

#[derive(Clone, Copy, PartialEq, Debug)]
enum Fault {
    None,
    DropOneBid,
    AlterOnePrice,
    UnderReport,
    FailureResponse,
}

#[derive(Clone)]
struct FakeSource {
    target: Arc<OnceLock<SocketAddr>>,
    batch: usize,
    fault: Fault,
    bids_seen: Arc<AtomicU64>,
}

fn bid_row(change: &SourceChange) -> Option<Q0Row> {
    let Some(source_change::Change::Element(e)) = &change.change else {
        return None;
    };
    let Some(element::Element::Node(node)) = &e.element else {
        return None;
    };
    if !node.metadata.as_ref()?.labels.iter().any(|l| l == "Bid") {
        return None;
    }
    let fields = &node.properties.as_ref()?.fields;
    let number = |k: &str| match fields[k].kind {
        Some(Kind::NumberValue(v)) => v as u64,
        _ => panic!("{k} is not a number"),
    };
    let extra = match &fields["extra"].kind {
        Some(Kind::StringValue(s)) => s.clone(),
        _ => panic!("extra is not a string"),
    };
    Some(Q0Row {
        auction: number("auction"),
        bidder: number("bidder"),
        price: number("price"),
        date_time: number("dateTime"),
        extra,
    })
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
    rows: &mut Vec<Q0Row>,
) {
    if rows.is_empty() {
        return;
    }
    let results = rows
        .drain(..)
        .map(|r| QueryResultItem {
            item_type: QueryResultItemType::Add as i32,
            after: Some(q0_struct(&r)),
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
            let mut pending = Vec::new();
            while let Ok(Some(change)) = stream.message().await {
                processed += 1;
                if let Some(mut row) = bid_row(&change) {
                    let is_probe = row.extra == PROBE_EXTRA;
                    let nth = if is_probe {
                        0
                    } else {
                        me.bids_seen.fetch_add(1, Ordering::SeqCst) + 1
                    };
                    let skip = nth == 10 && me.fault == Fault::DropOneBid;
                    if nth == 10 && me.fault == Fault::AlterOnePrice {
                        row.price += 1;
                    }
                    if !skip {
                        pending.push(row);
                    }
                    if pending.len() >= me.batch {
                        flush(&mut client, &mut pending).await;
                    }
                }
                if processed == 50 && me.fault == Fault::FailureResponse {
                    let _ = tx.send(Ok(progress(processed, false))).await;
                }
                if processed.is_multiple_of(100) {
                    let _ = tx.send(Ok(progress(processed, true))).await;
                }
            }
            flush(&mut client, &mut pending).await;
            let reported = if me.fault == Fault::UnderReport && processed > 1 {
                processed - 1
            } else {
                processed
            };
            let _ = tx
                .send(Ok(StreamEventResponse {
                    success: true,
                    message: format!("Stream completed. Processed {reported} events"),
                    error: String::new(),
                    events_processed: reported,
                }))
                .await;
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

async fn run_against_fake(events: u64, batch: usize, fault: Fault, timeout: Duration) -> RunReport {
    let target = Arc::new(OnceLock::new());
    let fake = FakeSource {
        target: target.clone(),
        batch,
        fault,
        bids_seen: Arc::new(AtomicU64::new(0)),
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
        query_id: QID.into(),
        source_addr: source_addr.to_string(),
        listen: "127.0.0.1:0".parse().unwrap(),
        start: StartSignal::Immediate,
        timeout,
        settle: Duration::from_millis(200),
        state: "test".into(),
    };
    run(config, move |addr| {
        target.set(addr).unwrap();
    })
    .await
    .expect("run should produce a report")
}

#[tokio::test(flavor = "multi_thread")]
async fn passes_with_single_item_batches() {
    let report = run_against_fake(2_000, 1, Fault::None, Duration::from_secs(20)).await;
    assert!(report.passed, "{:?}", report.failure);
    assert_eq!((report.events, report.bids), (2_000, 1_840));
    assert_eq!(report.delivery.calls, 1_840);
    assert_eq!(report.delivery.items_max, 1);
    assert!(report.timings.elapsed_s.unwrap() > 0.0);
    assert!(report.throughput_eps.unwrap() > 0.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn passes_with_large_batches() {
    let report = run_against_fake(5_000, 500, Fault::None, Duration::from_secs(20)).await;
    assert!(report.passed, "{:?}", report.failure);
    assert_eq!(report.delivery.items_max, 500);
    assert_eq!(report.received_digest, report.expected_digest);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_bid_times_out() {
    let report = run_against_fake(2_000, 50, Fault::DropOneBid, Duration::from_secs(2)).await;
    assert!(!report.passed);
    assert!(
        report.failure.as_deref().unwrap().contains("timed out"),
        "{:?}",
        report.failure
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_altered_price_fails_the_digest() {
    let report = run_against_fake(2_000, 50, Fault::AlterOnePrice, Duration::from_secs(20)).await;
    assert!(!report.passed);
    assert!(
        report.failure.as_deref().unwrap().contains("digest"),
        "{:?}",
        report.failure
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_under_reported_ingest_count_fails() {
    let report = run_against_fake(2_000, 50, Fault::UnderReport, Duration::from_secs(20)).await;
    assert!(!report.passed);
    assert!(
        report
            .failure
            .as_deref()
            .unwrap()
            .contains("events_processed"),
        "{:?}",
        report.failure
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_response_from_the_source_fails() {
    let report = run_against_fake(2_000, 50, Fault::FailureResponse, Duration::from_secs(20)).await;
    assert!(!report.passed);
    assert!(
        report.failure.as_deref().unwrap().contains("bad event"),
        "{:?}",
        report.failure
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn outputs_include_the_result_and_the_metrics_window() {
    let report = run_against_fake(1_000, 100, Fault::None, Duration::from_secs(20)).await;
    let dir = std::env::temp_dir().join(format!("nexmark-loader-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    write_outputs(&report, &dir).unwrap();

    let result: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("nexmark_v1_result.json")).unwrap())
            .unwrap();
    assert_eq!(result["query"], "q0");
    assert_eq!(result["state"], "test");
    assert_eq!(result["passed"], true);

    let perf: serde_json::Value = serde_json::from_slice(
        &std::fs::read(dir.join("performance_metrics/nexmark-q0.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(perf["start_time_ns"], result["timings"]["t_start_ns"]);
    assert_eq!(perf["end_time_ns"], result["timings"]["t_end_ns"]);
    assert_eq!(perf["record_count"], report.bids);
    std::fs::remove_dir_all(&dir).unwrap();
}
