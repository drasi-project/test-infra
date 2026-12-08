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

//! One q0 benchmark run:
//! 1. Prepare every event and the expected results.
//! 2. Listen for the reaction and report ready.
//! 3. Wait for the start signal.
//! 4. Send the warm-up probe.
//! 5. Start the clock, stream every event, and wait for every q0 result.
//! 6. Stop the clock, let late results arrive, and verify.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexmark_generator::GeneratorConfig;
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use crate::digest::Digest;
use crate::mapping::{encode, probe_change};
use crate::prepare::{prepare, Prepared};
use crate::process;
use crate::reaction;
use crate::source::{connect, stream_events};
use crate::tracker::{now_ns, Snapshot, Tracker};

/// A run is flagged when the loader used more CPU than this share of the
/// timed window: it may have limited the measured throughput.
const BOTTLENECK_CPU_SHARE: f64 = 0.8;

pub enum StartSignal {
    Immediate,
    /// Start once this file exists (the run script creates it when the source,
    /// q0 and the reaction are all Running).
    File(PathBuf),
}

pub struct RunConfig {
    pub generator: GeneratorConfig,
    /// q0's component UUID: the `query_id` every result call must carry.
    pub query_id: String,
    pub source_addr: String,
    pub listen: SocketAddr,
    pub start: StartSignal,
    /// Limit for each phase: start signal, probe, sending, results.
    pub timeout: Duration,
    /// Time to wait after completion for any unexpected extra result.
    pub settle: Duration,
    /// Drasi's state mode, recorded with the result (`persistent`, `memory`).
    pub state: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunReport {
    pub benchmark: String,
    pub query: String,
    pub state: String,
    pub passed: bool,
    pub failure: Option<String>,
    pub events: u64,
    pub bids: u64,
    pub seed: u64,
    pub generators: u64,
    pub generator_version: String,
    pub loader_version: String,
    pub timings: Timings,
    pub throughput_eps: Option<f64>,
    pub delivery: Delivery,
    pub loader: LoaderStats,
    pub expected_digest: Digest,
    pub received_digest: Digest,
}

/// Epoch nanoseconds and seconds. `t_ingested` is when the source confirmed it
/// had accepted every event into Drasi's queues, not when they were processed.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Timings {
    pub t_start_ns: Option<u64>,
    pub t_ingested_ns: Option<u64>,
    pub t_last_result_ns: Option<u64>,
    pub t_end_ns: Option<u64>,
    pub elapsed_s: Option<f64>,
    pub ingest_s: Option<f64>,
    pub drain_s: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Delivery {
    pub calls: u64,
    pub items_min: u64,
    pub items_avg: f64,
    pub items_max: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct LoaderStats {
    pub prepare_s: f64,
    pub encoded_bytes: u64,
    pub cpu_s_in_window: Option<f64>,
    pub max_rss_bytes: u64,
    pub may_be_bottleneck: bool,
}

pub async fn run<F>(config: RunConfig, on_ready: F) -> anyhow::Result<RunReport>
where
    F: FnOnce(SocketAddr),
{
    let prepare_started = Instant::now();
    let generator_config = config.generator.clone();
    let prepared = tokio::task::spawn_blocking(move || prepare(&generator_config)).await??;
    let prepare_s = prepare_started.elapsed().as_secs_f64();

    let tracker = Arc::new(Tracker::new(&config.query_id, prepared.expected));
    let listener = TcpListener::bind(config.listen).await?;
    let addr = listener.local_addr()?;
    let (stop_tx, stop_rx) = oneshot::channel();
    let server = tokio::spawn(reaction::serve(listener, tracker.clone(), stop_rx));
    on_ready(addr);

    let mut report = RunReport::new(&config, &prepared, prepare_s);
    if let Err(failure) = measure(&config, &prepared, &tracker, &mut report).await {
        report.failure = Some(failure);
    }
    let snapshot = tracker.snapshot();
    report.received_digest = snapshot.received;
    report.delivery = Delivery::from(&snapshot);
    report.loader.max_rss_bytes = process::max_rss_bytes();
    report.passed = report.failure.is_none();

    let _ = stop_tx.send(());
    let _ = server.await;
    Ok(report)
}

async fn measure(
    config: &RunConfig,
    prepared: &Prepared,
    tracker: &Tracker,
    report: &mut RunReport,
) -> Result<(), String> {
    wait_for_start(&config.start, config.timeout).await?;
    let channel = connect(&config.source_addr, Instant::now() + config.timeout).await?;

    // Warm-up probe: proves the whole path works before the clock starts.
    let probe = Arc::new(vec![encode(&probe_change())]);
    let outcome = within(
        config.timeout,
        "sending the probe",
        stream_events(channel.clone(), probe),
    )
    .await?;
    if outcome.events_processed != 1 {
        return Err(format!(
            "the source reported events_processed {} for the probe (expected 1)",
            outcome.events_processed
        ));
    }
    if !wait_until(tracker, Instant::now() + config.timeout, |s| {
        s.probe_received == 1 || s.failure.is_some()
    })
    .await
    {
        return Err(format!(
            "timed out after {}s waiting for the probe result",
            config.timeout.as_secs_f64()
        ));
    }
    if let Some(failure) = tracker.snapshot().failure {
        return Err(failure);
    }

    // The timed window.
    let cpu_start = process::cpu_seconds();
    tracker.start_clock();
    let started = Instant::now();
    report.timings.t_start_ns = Some(now_ns());

    let ingest = within(
        config.timeout,
        "sending events",
        stream_events(channel, prepared.messages.clone()),
    )
    .await?;
    let events = prepared.messages.len() as u64;
    if ingest.events_processed != events {
        return Err(format!(
            "the source reported events_processed {} but {events} events were sent",
            ingest.events_processed
        ));
    }
    let ingested_ns = report.timings.t_start_ns.unwrap_or(0)
        + ingest.finished_at.duration_since(started).as_nanos() as u64;
    report.timings.t_ingested_ns = Some(ingested_ns);

    let expected = tracker.expected().bids;
    let deadline = started + config.timeout;
    let complete = wait_until(tracker, deadline, |s| {
        s.received.count >= expected || s.failure.is_some()
    })
    .await;
    if let Some(failure) = tracker.snapshot().failure {
        return Err(failure);
    }
    if !complete {
        return Err(format!(
            "timed out after {}s waiting for q0 results: received {} of {expected}",
            config.timeout.as_secs_f64(),
            tracker.snapshot().received.count
        ));
    }
    let cpu_end = process::cpu_seconds();

    // The run ends when Drasi has accepted every event and every result has
    // arrived, whichever is later.
    let snapshot = tracker.snapshot();
    let last_result = snapshot.completed_at;
    let ended = last_result.map_or(ingest.finished_at, |t| t.max(ingest.finished_at));
    let t_start_ns = report.timings.t_start_ns.unwrap_or(0);
    let elapsed = ended.duration_since(started).as_secs_f64();
    let timings = &mut report.timings;
    timings.t_last_result_ns = snapshot.completed_at_ns;
    timings.t_end_ns = Some(t_start_ns + ended.duration_since(started).as_nanos() as u64);
    timings.elapsed_s = Some(elapsed);
    timings.ingest_s = Some(ingest.finished_at.duration_since(started).as_secs_f64());
    timings.drain_s = Some(ended.duration_since(ingest.finished_at).as_secs_f64());
    report.throughput_eps = (elapsed > 0.0).then(|| events as f64 / elapsed);
    let cpu = cpu_end - cpu_start;
    report.loader.cpu_s_in_window = Some(cpu);
    report.loader.may_be_bottleneck = elapsed > 0.0 && cpu > BOTTLENECK_CPU_SHARE * elapsed;

    tokio::time::sleep(config.settle).await;
    tracker.verify()
}

async fn wait_for_start(start: &StartSignal, timeout: Duration) -> Result<(), String> {
    let StartSignal::File(path) = start else {
        return Ok(());
    };
    let deadline = Instant::now() + timeout;
    while !path.exists() {
        if Instant::now() >= deadline {
            return Err(format!(
                "start file {} did not appear within {}s",
                path.display(),
                timeout.as_secs_f64()
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

async fn within<T>(
    timeout: Duration,
    what: &str,
    future: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    tokio::time::timeout(timeout, future)
        .await
        .unwrap_or_else(|_| Err(format!("timed out after {}s {what}", timeout.as_secs_f64())))
}

/// Waits until `condition` holds or `deadline` passes; returns whether it held.
async fn wait_until(
    tracker: &Tracker,
    deadline: Instant,
    condition: impl Fn(&Snapshot) -> bool,
) -> bool {
    let mut changes = tracker.subscribe();
    loop {
        if condition(&tracker.snapshot()) {
            return true;
        }
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        match tokio::time::timeout(deadline - now, changes.changed()).await {
            Ok(Ok(())) => {}
            _ => return condition(&tracker.snapshot()),
        }
    }
}

impl RunReport {
    fn new(config: &RunConfig, prepared: &Prepared, prepare_s: f64) -> Self {
        Self {
            benchmark: "nexmark_v1".into(),
            query: "q0".into(),
            state: config.state.clone(),
            passed: false,
            failure: None,
            events: config.generator.num_events,
            bids: prepared.expected.bids,
            seed: config.generator.seed,
            generators: config.generator.num_event_generators,
            generator_version: nexmark_generator::VERSION.into(),
            loader_version: env!("CARGO_PKG_VERSION").into(),
            timings: Timings::default(),
            throughput_eps: None,
            delivery: Delivery::default(),
            loader: LoaderStats {
                prepare_s,
                encoded_bytes: prepared.encoded_bytes,
                ..Default::default()
            },
            expected_digest: prepared.expected.digest,
            received_digest: Digest::default(),
        }
    }
}

impl From<&Snapshot> for Delivery {
    fn from(s: &Snapshot) -> Self {
        Self {
            calls: s.calls,
            items_min: s.items_min,
            items_avg: if s.calls == 0 {
                0.0
            } else {
                s.items_total as f64 / s.calls as f64
            },
            items_max: s.items_max,
        }
    }
}
