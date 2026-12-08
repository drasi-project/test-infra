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

//! The `drasi.v1.ReactionService` endpoint Drasi's gRPC reaction delivers query
//! results to. Each call is checked and counted by the `Tracker`, and answered
//! at once.

use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, Streaming};

use crate::proto::reaction_health_check_response::Status as HealthStatus;
use crate::proto::reaction_service_server::{ReactionService, ReactionServiceServer};
use crate::proto::{
    ProcessResultsRequest, ProcessResultsResponse, QueryResult, ReactionHealthCheckResponse,
    StreamResultsResponse, SubscribeRequest,
};
use crate::tracker::Tracker;

/// Far above any reaction batch; tonic's default is 4 MB.
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

pub struct ReactionReceiver {
    tracker: Arc<Tracker>,
}

#[tonic::async_trait]
impl ReactionService for ReactionReceiver {
    async fn process_results(
        &self,
        request: Request<ProcessResultsRequest>,
    ) -> Result<Response<ProcessResultsResponse>, Status> {
        let result = request.into_inner().results.unwrap_or_default();
        // The reaction requires `items_processed` to equal the item count;
        // anything else stops its delivery.
        let reply = match self.tracker.handle(&result) {
            Ok(items) => ProcessResultsResponse {
                success: true,
                message: String::new(),
                error: String::new(),
                items_processed: items,
            },
            Err(error) => ProcessResultsResponse {
                success: false,
                message: "rejected by nexmark-loader".into(),
                error,
                items_processed: 0,
            },
        };
        Ok(Response::new(reply))
    }

    type StreamResultsStream = tokio_stream::Empty<Result<StreamResultsResponse, Status>>;

    async fn stream_results(
        &self,
        _: Request<Streaming<QueryResult>>,
    ) -> Result<Response<Self::StreamResultsStream>, Status> {
        Err(Status::unimplemented(
            "nexmark-loader accepts ProcessResults only",
        ))
    }

    type SubscribeStream = tokio_stream::Empty<Result<QueryResult, Status>>;

    async fn subscribe(
        &self,
        _: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        Err(Status::unimplemented(
            "nexmark-loader accepts ProcessResults only",
        ))
    }

    async fn health_check(
        &self,
        _: Request<()>,
    ) -> Result<Response<ReactionHealthCheckResponse>, Status> {
        Ok(Response::new(ReactionHealthCheckResponse {
            status: HealthStatus::Healthy as i32,
            message: String::new(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            pending_items: 0,
        }))
    }
}

/// Serves until `shutdown` fires.
pub async fn serve(
    listener: TcpListener,
    tracker: Arc<Tracker>,
    shutdown: oneshot::Receiver<()>,
) -> Result<(), tonic::transport::Error> {
    let service = ReactionServiceServer::new(ReactionReceiver { tracker })
        .max_decoding_message_size(MAX_MESSAGE_BYTES);
    tonic::transport::Server::builder()
        .add_service(service)
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
            let _ = shutdown.await;
        })
        .await
}
