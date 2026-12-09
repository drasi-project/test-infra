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

//! Feeds Nexmark events into Drasi Server over gRPC, receives one query's
//! results (q0–q4, q8) from Drasi's gRPC reaction, and times the run.
//! Everything expensive happens before the clock starts, so the measured time
//! is Drasi's.

pub mod codec;
pub mod digest;
pub mod mapping;
pub mod output;
pub mod prepare;
pub mod process;
pub mod query;
pub mod reaction;
pub mod run;
pub mod source;
pub mod tracker;

pub mod proto {
    #![allow(clippy::all)]
    tonic::include_proto!("drasi.v1");
}
