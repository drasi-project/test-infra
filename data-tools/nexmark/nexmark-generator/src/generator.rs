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

//! Maps a position in the merged stream to its event. The split into several
//! generators is ported from nexmark/nexmark `GeneratorConfig.split`, and the
//! per-event logic from `NexmarkGenerator.nextEvent`.

use std::ops::Range;

use crate::config::{ConfigError, GeneratorConfig};
use crate::events::{next_auction, next_bid, next_person};
use crate::model::{Event, EventKind, GeneratedEvent};
use crate::rng::SplitMix64;
use crate::rules::{event_kind, timestamp_for_event};
use crate::tables::SharedTables;

/// Generates any event of a dataset directly from its position. Read-only
/// after construction, so ranges can be generated on several threads.
#[derive(Debug)]
pub struct NexmarkGenerator {
    config: GeneratorConfig,
    tables: SharedTables,
    events_per_generator: u64,
}

impl NexmarkGenerator {
    pub fn new(config: GeneratorConfig) -> Result<Self, ConfigError> {
        config.validate()?;
        let tables = SharedTables::new(config.seed);
        let events_per_generator = config.num_events / config.num_event_generators;
        Ok(Self {
            config,
            tables,
            events_per_generator,
        })
    }

    pub fn config(&self) -> &GeneratorConfig {
        &self.config
    }

    pub fn num_events(&self) -> u64 {
        self.config.num_events
    }

    /// `(generator index, local index)` for a position in the merged stream.
    /// Generators take turns (round-robin); the last generator's extra events,
    /// when the count doesn't divide evenly, come at the end.
    pub fn locate(&self, position: u64) -> (u64, u64) {
        let n = self.config.num_event_generators;
        let per_generator = self.events_per_generator;
        if position < n * per_generator {
            (position % n, position / n)
        } else {
            (n - 1, per_generator + (position - n * per_generator))
        }
    }

    pub fn event(&self, position: u64) -> GeneratedEvent {
        let config = &self.config;
        assert!(
            position < config.num_events,
            "position {position} is past the end of a {}-event dataset",
            config.num_events
        );
        let (generator, local) = self.locate(position);
        let event_number = config.first_event_number + local;
        let event_id = config.first_event_id + generator * self.events_per_generator + event_number;
        let timestamp = timestamp_for_event(config, event_number);
        let mut rng = SplitMix64::for_event(config.seed, event_id);
        let event = match event_kind(config, event_id) {
            EventKind::Person => Event::Person(next_person(
                config,
                &self.tables,
                event_id,
                timestamp,
                &mut rng,
            )),
            EventKind::Auction => Event::Auction(next_auction(
                config,
                &self.tables,
                event_id,
                event_number,
                timestamp,
                &mut rng,
            )),
            EventKind::Bid => Event::Bid(next_bid(
                config,
                &self.tables,
                event_id,
                timestamp,
                &mut rng,
            )),
        };
        GeneratedEvent { event_id, event }
    }

    pub fn events(&self, positions: Range<u64>) -> impl Iterator<Item = GeneratedEvent> + '_ {
        assert!(
            positions.end <= self.config.num_events,
            "positions end {} is past the end of a {}-event dataset",
            positions.end,
            self.config.num_events
        );
        positions.map(move |position| self.event(position))
    }
}
