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

//! Repeatable Nexmark event generator, ported from the rules of the official
//! `nexmark/nexmark` generator (commit 6b3646c3baec701f1fa74baf938d235f742e5d3c).

pub mod config;
pub mod events;
pub mod generator;
pub mod model;
pub mod rng;
pub mod rules;
pub mod strings;
pub mod tables;

pub use config::{ConfigError, GeneratorConfig};
pub use generator::NexmarkGenerator;

/// This crate's version: part of a dataset's identity (see the README).
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub use model::{Auction, Bid, Event, EventKind, GeneratedEvent, Person};
