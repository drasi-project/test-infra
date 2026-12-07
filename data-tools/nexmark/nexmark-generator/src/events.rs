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

//! Person, Auction and Bid builders, ported from nexmark/nexmark
//! `PersonGenerator.java`, `AuctionGenerator.java` and `BidGenerator.java`.
//! Random draws happen in upstream's order. "With probability 1 - 1/ratio"
//! is upstream's `nextInt(ratio) > 0`.

use crate::config::{
    GeneratorConfig, CHANNELS_NUMBER, FIRST_AUCTION_ID, FIRST_CATEGORY_ID, FIRST_PERSON_ID,
    HOT_BATCH_SIZE, HOT_CHANNELS_RATIO, NUM_CATEGORIES,
};
use crate::model::{Auction, Bid, Person};
use crate::rng::SplitMix64;
use crate::rules::{
    last_base0_auction_id, last_base0_person_id, next_auction_length_ms, next_base0_auction_id,
    next_base0_person_id, next_price,
};
use crate::strings::{next_extra, next_string};
use crate::tables::{SharedTables, HOT_CHANNELS};

pub const US_STATES: [&str; 6] = ["AZ", "CA", "ID", "OR", "WA", "WY"];
pub const US_CITIES: [&str; 10] = [
    "Phoenix",
    "Los Angeles",
    "San Francisco",
    "Boise",
    "Portland",
    "Bend",
    "Redmond",
    "Seattle",
    "Kent",
    "Cheyenne",
];
pub const FIRST_NAMES: [&str; 11] = [
    "Peter", "Paul", "Luke", "John", "Saul", "Vicky", "Kate", "Julie", "Sarah", "Deiter", "Walter",
];
pub const LAST_NAMES: [&str; 9] = [
    "Shultz", "Abrams", "Spencer", "White", "Bartels", "Walton", "Smith", "Jones", "Noris",
];

/// Size upstream counts for each numeric field when sizing `extra`.
const NUMBER_SIZE: usize = 8;

pub fn next_person(
    config: &GeneratorConfig,
    tables: &SharedTables,
    event_id: u64,
    timestamp: u64,
    rng: &mut SplitMix64,
) -> Person {
    let id = to_id(last_base0_person_id(config, event_id), FIRST_PERSON_ID);
    let first_name = pick(rng, &FIRST_NAMES);
    let last_name = pick(rng, &LAST_NAMES);
    let name = format!("{first_name} {last_name}");
    let user = next_string(rng, 7, ' ');
    let domain = next_string(rng, 5, ' ');
    let email_address = format!("{user}@{domain}.com");
    let credit_card = (0..4)
        .map(|_| format!("{:04}", rng.next_below(10_000)))
        .collect::<Vec<_>>()
        .join(" ");
    let city = pick(rng, &US_CITIES).to_string();
    let state = pick(rng, &US_STATES).to_string();
    let current_size = NUMBER_SIZE
        + name.len()
        + email_address.len()
        + credit_card.len()
        + city.len()
        + state.len();
    let extra = next_extra(
        &tables.extra_pool,
        rng,
        current_size,
        config.avg_person_byte_size as usize,
    );
    Person {
        id,
        name,
        email_address,
        credit_card,
        city,
        state,
        date_time: timestamp,
        extra,
    }
}

pub fn next_auction(
    config: &GeneratorConfig,
    tables: &SharedTables,
    event_id: u64,
    event_number: u64,
    timestamp: u64,
    rng: &mut SplitMix64,
) -> Auction {
    let id = to_id(last_base0_auction_id(config, event_id), FIRST_AUCTION_ID);
    let seller_base0 = if rng.next_below(config.hot_sellers_ratio) > 0 {
        hot_batch_start(last_base0_person_id(config, event_id))
    } else {
        next_base0_person_id(config, event_id, rng)
    };
    let seller = to_id(seller_base0, FIRST_PERSON_ID);
    let category = FIRST_CATEGORY_ID + rng.next_below(NUM_CATEGORIES);
    let initial_bid = next_price(rng);
    let expires = timestamp + next_auction_length_ms(config, event_number, timestamp, rng);
    let item_name = next_string(rng, 20, ' ');
    let description = next_string(rng, 100, ' ');
    let reserve = initial_bid + next_price(rng);
    let current_size = NUMBER_SIZE + item_name.len() + description.len() + 5 * NUMBER_SIZE;
    let extra = next_extra(
        &tables.extra_pool,
        rng,
        current_size,
        config.avg_auction_byte_size as usize,
    );
    Auction {
        id,
        item_name,
        description,
        initial_bid,
        reserve,
        date_time: timestamp,
        expires,
        seller,
        category,
        extra,
    }
}

pub fn next_bid(
    config: &GeneratorConfig,
    tables: &SharedTables,
    event_id: u64,
    timestamp: u64,
    rng: &mut SplitMix64,
) -> Bid {
    let auction_base0 = if rng.next_below(config.hot_auction_ratio) > 0 {
        hot_batch_start(last_base0_auction_id(config, event_id))
    } else {
        next_base0_auction_id(config, event_id, rng)
    };
    let auction = to_id(auction_base0, FIRST_AUCTION_ID);
    // The second person of the hot batch, so hot bidders and hot sellers differ.
    let bidder_base0 = if rng.next_below(config.hot_bidders_ratio) > 0 {
        hot_batch_start(last_base0_person_id(config, event_id)) + 1
    } else {
        next_base0_person_id(config, event_id, rng)
    };
    let mut bidder = to_id(bidder_base0, FIRST_PERSON_ID);
    let price = next_price(rng);
    let (channel, url) = if rng.next_below(HOT_CHANNELS_RATIO) > 0 {
        let i = rng.next_below(HOT_CHANNELS.len() as u64) as usize;
        (HOT_CHANNELS[i].to_string(), tables.hot_urls[i].clone())
    } else {
        tables.channels[rng.next_below(CHANNELS_NUMBER) as usize].clone()
    };
    // Upstream adds FIRST_PERSON_ID to the bidder twice; kept for fidelity.
    bidder += FIRST_PERSON_ID;
    let extra = next_extra(
        &tables.extra_pool,
        rng,
        4 * NUMBER_SIZE,
        config.avg_bid_byte_size as usize,
    );
    Bid {
        auction,
        bidder,
        price,
        channel,
        url,
        date_time: timestamp,
        extra,
    }
}

fn pick<'a>(rng: &mut SplitMix64, items: &[&'a str]) -> &'a str {
    items[rng.next_below(items.len() as u64) as usize]
}

fn hot_batch_start(base0_id: i64) -> i64 {
    (base0_id / HOT_BATCH_SIZE as i64) * HOT_BATCH_SIZE as i64
}

fn to_id(base0_id: i64, first_id: u64) -> u64 {
    (base0_id + first_id as i64) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules::timestamp_for_event;
    use crate::tables::HOT_CHANNELS;

    fn setup() -> (GeneratorConfig, SharedTables) {
        (GeneratorConfig::new(1_000), SharedTables::new(0))
    }

    #[test]
    fn person_fields_follow_upstream_formats() {
        let (c, t) = setup();
        let ts = timestamp_for_event(&c, 49);
        let mut rng = SplitMix64::new(21);
        for _ in 0..200 {
            let p = next_person(&c, &t, 50, ts, &mut rng);
            assert_eq!(p.id, 1001);
            assert_eq!(p.date_time, ts);
            let (first, last) = p.name.split_once(' ').expect("first and last name");
            assert!(
                FIRST_NAMES.contains(&first) && LAST_NAMES.contains(&last),
                "{}",
                p.name
            );
            assert_eq!(
                p.email_address.matches('@').count(),
                1,
                "{}",
                p.email_address
            );
            assert!(p.email_address.ends_with(".com"), "{}", p.email_address);
            let groups: Vec<&str> = p.credit_card.split(' ').collect();
            assert_eq!(groups.len(), 4, "{}", p.credit_card);
            assert!(groups
                .iter()
                .all(|g| g.len() == 4 && g.bytes().all(|b| b.is_ascii_digit())));
            assert!(US_CITIES.contains(&p.city.as_str()), "{}", p.city);
            assert!(US_STATES.contains(&p.state.as_str()), "{}", p.state);
        }
    }

    #[test]
    fn auction_fields_follow_upstream_rules() {
        let (c, t) = setup();
        let mut rng = SplitMix64::new(22);
        for (event_id, event_number, expected_id) in [(2, 1, 1001), (51, 50, 1003)] {
            let ts = timestamp_for_event(&c, event_number);
            for _ in 0..200 {
                let a = next_auction(&c, &t, event_id, event_number, ts, &mut rng);
                assert_eq!(a.id, expected_id);
                assert_eq!(a.date_time, ts);
                assert!((10..=14).contains(&a.category), "category {}", a.category);
                assert!(a.reserve >= a.initial_bid + 100);
                assert!(
                    (ts + 1..=ts + 2).contains(&a.expires),
                    "expires {}",
                    a.expires
                );
                assert!(a.item_name.len() <= 19 && a.description.len() <= 99);
            }
        }
    }

    #[test]
    fn bid_channel_and_url_come_from_tables() {
        let (c, t) = setup();
        let ts = timestamp_for_event(&c, 53);
        let mut rng = SplitMix64::new(23);
        let (mut hot, mut other) = (0, 0);
        for _ in 0..1_000 {
            let b = next_bid(&c, &t, 54, ts, &mut rng);
            if let Some(i) = HOT_CHANNELS.iter().position(|h| *h == b.channel) {
                assert_eq!(b.url, t.hot_urls[i]);
                hot += 1;
            } else {
                let n: usize = b
                    .channel
                    .strip_prefix("channel-")
                    .and_then(|n| n.parse().ok())
                    .unwrap_or_else(|| panic!("unexpected channel {}", b.channel));
                assert_eq!(b.url, t.channels[n].1);
                other += 1;
            }
            assert!(
                (54..=81).contains(&b.extra.len()),
                "extra {}",
                b.extra.len()
            );
            assert!(b.bidder >= 2000, "bidder {}", b.bidder);
            assert!(b.auction >= 1000, "auction {}", b.auction);
            assert_eq!(b.date_time, ts);
        }
        assert!(hot > 0 && other > 0);
    }
}
