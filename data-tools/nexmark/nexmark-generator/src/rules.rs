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

//! Event type, ID, timestamp and price rules, ported from nexmark/nexmark
//! `GeneratorConfig.java`, `PersonGenerator.java`, `AuctionGenerator.java`,
//! `PriceGenerator.java` and `LongGenerator.java`. IDs are `i64` to keep Java
//! `long` semantics (`last_base0_auction_id` can be -1 before the first auction).

use crate::config::{GeneratorConfig, AUCTION_ID_LEAD, PERSON_ID_LEAD};
use crate::model::EventKind;
use crate::rng::SplitMix64;

pub fn event_kind(config: &GeneratorConfig, event_id: u64) -> EventKind {
    let rem = event_id % config.total_proportion();
    if rem < config.person_proportion {
        EventKind::Person
    } else if rem < config.person_proportion + config.auction_proportion {
        EventKind::Auction
    } else {
        EventKind::Bid
    }
}

/// The base-0 ID of the last person generated at or before `event_id`.
pub fn last_base0_person_id(config: &GeneratorConfig, event_id: u64) -> i64 {
    let total = config.total_proportion() as i64;
    let person = config.person_proportion as i64;
    let event_id = event_id as i64;
    let epoch = event_id / total;
    let mut offset = event_id % total;
    if offset >= person {
        offset = person - 1;
    }
    epoch * person + offset
}

/// The base-0 ID of the last auction generated at or before `event_id`.
pub fn last_base0_auction_id(config: &GeneratorConfig, event_id: u64) -> i64 {
    let total = config.total_proportion() as i64;
    let person = config.person_proportion as i64;
    let auction = config.auction_proportion as i64;
    let event_id = event_id as i64;
    let mut epoch = event_id / total;
    let mut offset = event_id % total;
    if offset < person {
        epoch -= 1;
        offset = auction - 1;
    } else if offset >= person + auction {
        offset = auction - 1;
    } else {
        offset -= person;
    }
    epoch * auction + offset
}

/// A random recently active person, possibly a few IDs ahead of the last one.
pub fn next_base0_person_id(config: &GeneratorConfig, event_id: u64, rng: &mut SplitMix64) -> i64 {
    let num_people = last_base0_person_id(config, event_id) + 1;
    let active_people = num_people.min(config.num_active_people as i64);
    let n = rng.next_below((active_people + PERSON_ID_LEAD as i64) as u64) as i64;
    num_people - active_people + n
}

/// A random auction likely to still be in flight, possibly a few IDs ahead.
pub fn next_base0_auction_id(config: &GeneratorConfig, event_id: u64, rng: &mut SplitMix64) -> i64 {
    let max_auction = last_base0_auction_id(config, event_id);
    let min_auction = (max_auction - config.num_in_flight_auctions as i64).max(0);
    let span = max_auction - min_auction + 1 + AUCTION_ID_LEAD as i64;
    min_auction + rng.next_below(span as u64) as i64
}

/// Upstream `timestampForEvent`: truncate to whole microseconds, then integer
/// division to milliseconds.
pub fn timestamp_for_event(config: &GeneratorConfig, event_number: u64) -> u64 {
    config.base_time_ms + ((event_number as f64 * config.inter_event_delay_us()) as u64) / 1000
}

/// Upstream `nextAuctionLengthMs`: on average, auctions close when the auction
/// `num_in_flight_auctions` ahead of this one is created.
pub fn next_auction_length_ms(
    config: &GeneratorConfig,
    event_number: u64,
    timestamp: u64,
    rng: &mut SplitMix64,
) -> u64 {
    let num_events_for_auctions =
        config.num_in_flight_auctions * config.total_proportion() / config.auction_proportion;
    let future_auction = timestamp_for_event(config, event_number + num_events_for_auctions);
    let horizon_ms = future_auction as i64 - timestamp as i64;
    1 + rng.next_below((horizon_ms * 2).max(1) as u64)
}

/// Upstream `nextPrice`, in cents: 10^(0..6) dollars, log-uniform. `libm::pow`
/// keeps the result identical on every platform.
pub fn next_price(rng: &mut SplitMix64) -> u64 {
    (libm::pow(10.0, rng.next_f64() * 6.0) * 100.0).round() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_and_last_ids_follow_upstream() {
        let c = GeneratorConfig::new(1000);
        // (event_id, kind, last_base0_person_id, last_base0_auction_id)
        for (id, kind, lp, la) in [
            (2, EventKind::Auction, 0, 1),
            (3, EventKind::Auction, 0, 2),
            (4, EventKind::Bid, 0, 2),
            (49, EventKind::Bid, 0, 2),
            (50, EventKind::Person, 1, 2),
            (51, EventKind::Auction, 1, 3),
            (53, EventKind::Auction, 1, 5),
            (54, EventKind::Bid, 1, 5),
            (100, EventKind::Person, 2, 5),
            (101, EventKind::Auction, 2, 6),
        ] {
            assert_eq!(
                (
                    event_kind(&c, id),
                    last_base0_person_id(&c, id),
                    last_base0_auction_id(&c, id)
                ),
                (kind, lp, la),
                "event_id {id}"
            );
        }
    }

    #[test]
    fn next_base0_ids_stay_in_upstream_ranges() {
        let c = GeneratorConfig::new(1000);
        let mut rng = SplitMix64::new(1);
        for _ in 0..10_000 {
            let early = next_base0_person_id(&c, 5_000, &mut rng);
            assert!((0..111).contains(&early), "person {early}");
            let late = next_base0_person_id(&c, 100_000, &mut rng);
            assert!((1001..2011).contains(&late), "person {late}");
            let auction = next_base0_auction_id(&c, 5_004, &mut rng);
            assert!((202..=312).contains(&auction), "auction {auction}");
        }
    }

    #[test]
    fn timestamps_match_upstream_formula() {
        let c = GeneratorConfig::new(1000);
        let b = c.base_time_ms;
        assert_eq!(timestamp_for_event(&c, 1), b);
        assert_eq!(timestamp_for_event(&c, 9_999), b);
        assert_eq!(timestamp_for_event(&c, 10_000), b + 1);
        assert_eq!(timestamp_for_event(&c, 100_000_000), b + 10_000);
        let c8 = GeneratorConfig {
            num_event_generators: 8,
            ..c
        };
        assert_eq!(timestamp_for_event(&c8, 1_249), b);
        assert_eq!(timestamp_for_event(&c8, 1_250), b + 1);
    }

    #[test]
    fn auction_length_is_1_to_2_ms_for_one_generator_and_1_to_4_for_eight() {
        let c = GeneratorConfig::new(1000);
        let c8 = GeneratorConfig {
            num_event_generators: 8,
            ..c.clone()
        };
        for (config, max) in [(&c, 2), (&c8, 4)] {
            let mut rng = SplitMix64::new(3);
            let mut longest = 0;
            for n in 1..20_000 {
                let length =
                    next_auction_length_ms(config, n, timestamp_for_event(config, n), &mut rng);
                assert!((1..=max).contains(&length), "length {length} at {n}");
                longest = longest.max(length);
            }
            assert_eq!(longest, max);
        }
    }

    #[test]
    fn prices_cover_upstream_range() {
        let mut rng = SplitMix64::new(5);
        let mut prices: Vec<u64> = (0..100_000).map(|_| next_price(&mut rng)).collect();
        assert!(prices.iter().all(|p| (100..=100_000_000).contains(p)));
        prices.sort_unstable();
        let median = prices[prices.len() / 2];
        assert!((80_000..=125_000).contains(&median), "median {median}");
    }
}
