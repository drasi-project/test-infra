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

//! Generator configuration. Defaults reproduce the upstream V1 suite
//! (`NexmarkConfiguration.java`, `GeneratorConfig.java`,
//! `NexmarkTableSourceFactory.java` and `conf/nexmark.yaml` in nexmark/nexmark).

use std::fmt;

pub const FIRST_PERSON_ID: u64 = 1000;
pub const FIRST_AUCTION_ID: u64 = 1000;
pub const FIRST_CATEGORY_ID: u64 = 10;
pub const NUM_CATEGORIES: u64 = 5;
pub const PERSON_ID_LEAD: u64 = 10;
pub const AUCTION_ID_LEAD: u64 = 10;
/// Upstream's `HOT_AUCTION_RATIO`, `HOT_BIDDER_RATIO` and `HOT_SELLER_RATIO`:
/// hot keys are picked from batches of this many IDs.
pub const HOT_BATCH_SIZE: u64 = 100;
pub const HOT_CHANNELS_RATIO: u64 = 2;
pub const CHANNELS_NUMBER: u64 = 10_000;
pub const MIN_STRING_LENGTH: u64 = 3;
/// 2015-07-15T00:00:00Z, Beam Nexmark's fixed `BASE_TIME`. Upstream Flink uses
/// the wall clock instead, which makes runs unrepeatable.
pub const DEFAULT_BASE_TIME_MS: u64 = 1_436_918_400_000;
/// The V1 suite's `tps`.
pub const DEFAULT_EVENTS_PER_SECOND: u64 = 10_000_000;

#[derive(Debug, Clone, PartialEq)]
pub struct GeneratorConfig {
    pub num_events: u64,
    pub seed: u64,
    pub num_event_generators: u64,
    pub first_event_id: u64,
    pub first_event_number: u64,
    pub base_time_ms: u64,
    pub events_per_second: u64,
    pub person_proportion: u64,
    pub auction_proportion: u64,
    pub bid_proportion: u64,
    pub avg_person_byte_size: u64,
    pub avg_auction_byte_size: u64,
    pub avg_bid_byte_size: u64,
    pub hot_auction_ratio: u64,
    pub hot_sellers_ratio: u64,
    pub hot_bidders_ratio: u64,
    pub num_in_flight_auctions: u64,
    pub num_active_people: u64,
}

impl GeneratorConfig {
    pub fn new(num_events: u64) -> Self {
        Self {
            num_events,
            seed: 0,
            num_event_generators: 1,
            first_event_id: 1,
            first_event_number: 1,
            base_time_ms: DEFAULT_BASE_TIME_MS,
            events_per_second: DEFAULT_EVENTS_PER_SECOND,
            person_proportion: 1,
            auction_proportion: 3,
            bid_proportion: 46,
            avg_person_byte_size: 200,
            avg_auction_byte_size: 500,
            avg_bid_byte_size: 100,
            hot_auction_ratio: 2,
            hot_sellers_ratio: 4,
            hot_bidders_ratio: 4,
            num_in_flight_auctions: 100,
            num_active_people: 1000,
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.num_events == 0 {
            return Err(ConfigError::ZeroEvents);
        }
        if self.person_proportion == 0 || self.auction_proportion == 0 || self.bid_proportion == 0 {
            return Err(ConfigError::ZeroProportion);
        }
        if self.events_per_second == 0 {
            return Err(ConfigError::ZeroEventRate);
        }
        if self.hot_auction_ratio == 0 || self.hot_sellers_ratio == 0 || self.hot_bidders_ratio == 0
        {
            return Err(ConfigError::ZeroHotRatio);
        }
        if self.num_event_generators == 0 || self.num_event_generators > self.num_events {
            return Err(ConfigError::InvalidGeneratorCount {
                generators: self.num_event_generators,
                events: self.num_events,
            });
        }
        Ok(())
    }

    pub fn total_proportion(&self) -> u64 {
        self.person_proportion + self.auction_proportion + self.bid_proportion
    }

    /// Microseconds of event time between consecutive events of one generator.
    /// The operation order matches upstream so timestamps match exactly.
    pub fn inter_event_delay_us(&self) -> f64 {
        1_000_000.0 / self.events_per_second as f64 * self.num_event_generators as f64
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    ZeroEvents,
    ZeroProportion,
    ZeroEventRate,
    ZeroHotRatio,
    InvalidGeneratorCount { generators: u64, events: u64 },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::ZeroEvents => write!(f, "num_events must be at least 1"),
            ConfigError::ZeroProportion => write!(
                f,
                "person, auction and bid proportions must all be at least 1"
            ),
            ConfigError::ZeroEventRate => write!(f, "events_per_second must be at least 1"),
            ConfigError::ZeroHotRatio => write!(
                f,
                "hot auction, seller and bidder ratios must all be at least 1"
            ),
            ConfigError::InvalidGeneratorCount { generators, events } => write!(
                f,
                "num_event_generators must be between 1 and num_events ({events}), got {generators}"
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_uses_upstream_v1_defaults() {
        let c = GeneratorConfig::new(5);
        assert_eq!(
            (
                c.num_events,
                c.seed,
                c.num_event_generators,
                c.first_event_id,
                c.first_event_number
            ),
            (5, 0, 1, 1, 1)
        );
        assert_eq!(
            (c.base_time_ms, c.events_per_second),
            (1_436_918_400_000, 10_000_000)
        );
        assert_eq!(
            (
                c.person_proportion,
                c.auction_proportion,
                c.bid_proportion,
                c.total_proportion()
            ),
            (1, 3, 46, 50)
        );
        assert_eq!(
            (
                c.avg_person_byte_size,
                c.avg_auction_byte_size,
                c.avg_bid_byte_size
            ),
            (200, 500, 100)
        );
        assert_eq!(
            (
                c.hot_auction_ratio,
                c.hot_sellers_ratio,
                c.hot_bidders_ratio
            ),
            (2, 4, 4)
        );
        assert_eq!((c.num_in_flight_auctions, c.num_active_people), (100, 1000));
    }

    #[test]
    fn validate_rejects_bad_values() {
        let base = GeneratorConfig::new(10);
        assert_eq!(
            GeneratorConfig {
                num_events: 0,
                ..base.clone()
            }
            .validate(),
            Err(ConfigError::ZeroEvents)
        );
        assert_eq!(
            GeneratorConfig {
                bid_proportion: 0,
                ..base.clone()
            }
            .validate(),
            Err(ConfigError::ZeroProportion)
        );
        assert_eq!(
            GeneratorConfig {
                events_per_second: 0,
                ..base.clone()
            }
            .validate(),
            Err(ConfigError::ZeroEventRate)
        );
        assert_eq!(
            GeneratorConfig {
                hot_bidders_ratio: 0,
                ..base.clone()
            }
            .validate(),
            Err(ConfigError::ZeroHotRatio)
        );
        assert_eq!(
            GeneratorConfig {
                num_event_generators: 0,
                ..base.clone()
            }
            .validate(),
            Err(ConfigError::InvalidGeneratorCount {
                generators: 0,
                events: 10
            })
        );
        assert_eq!(
            GeneratorConfig {
                num_event_generators: 11,
                ..base.clone()
            }
            .validate(),
            Err(ConfigError::InvalidGeneratorCount {
                generators: 11,
                events: 10
            })
        );
        assert!(base.validate().is_ok());
    }
}
