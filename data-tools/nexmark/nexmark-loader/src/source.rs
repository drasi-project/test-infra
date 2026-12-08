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

//! Sends pre-encoded events to Drasi's gRPC source over one `StreamEvents`
//! stream, reading the source's replies while sending.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

use crate::codec::PassThroughCodec;
use crate::proto::StreamEventResponse;

const STREAM_EVENTS: &str = "/drasi.v1.SourceService/StreamEvents";

pub struct StreamOutcome {
    /// `events_processed` from the source's final reply.
    pub events_processed: u64,
    pub finished_at: Instant,
}

/// Connects to the source, retrying until `deadline`.
pub async fn connect(addr: &str, deadline: Instant) -> Result<Channel, String> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .map_err(|e| format!("invalid source address {addr:?}: {e}"))?
        .connect_timeout(Duration::from_secs(5));
    loop {
        match endpoint.connect().await {
            Ok(channel) => return Ok(channel),
            Err(e) if Instant::now() >= deadline => {
                return Err(format!("could not connect to the source at {addr}: {e}"))
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

/// Streams every message and returns when the source's final reply arrives.
/// Fails on any `success: false` reply (the source keeps the stream open after
/// a bad event) or a transport error.
pub async fn stream_events(
    channel: Channel,
    messages: Arc<Vec<Bytes>>,
) -> Result<StreamOutcome, String> {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready()
        .await
        .map_err(|e| format!("source connection not ready: {e}"))?;
    let count = messages.len();
    let requests = tokio_stream::iter((0..count).map(move |i| messages[i].clone()));
    let response = grpc
        .streaming(
            Request::new(requests),
            PathAndQuery::from_static(STREAM_EVENTS),
            PassThroughCodec::<StreamEventResponse>::default(),
        )
        .await
        .map_err(|e| format!("StreamEvents failed: {e}"))?;
    let mut replies = response.into_inner();
    let mut last: Option<StreamEventResponse> = None;
    loop {
        match replies.message().await {
            Ok(Some(reply)) => {
                if !reply.success {
                    return Err(format!(
                        "the source reported a failure: {} {}",
                        reply.message, reply.error
                    ));
                }
                last = Some(reply);
            }
            Ok(None) => break,
            Err(e) => return Err(format!("StreamEvents reply stream failed: {e}")),
        }
    }
    let finished_at = Instant::now();
    let last = last.ok_or("the source closed the stream without a reply")?;
    Ok(StreamOutcome {
        events_processed: last.events_processed,
        finished_at,
    })
}
