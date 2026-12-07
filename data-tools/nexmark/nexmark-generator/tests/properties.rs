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

use std::ops::Range;

use nexmark_generator::rules::{last_base0_auction_id, last_base0_person_id};
use nexmark_generator::{Event, EventKind, GeneratedEvent, GeneratorConfig, NexmarkGenerator};

fn gen(c: GeneratorConfig) -> NexmarkGenerator {
    NexmarkGenerator::new(c).unwrap()
}

fn lines(g: &NexmarkGenerator, r: Range<u64>) -> Vec<String> {
    g.events(r)
        .map(|e| serde_json::to_string(&e).unwrap())
        .collect()
}

fn date_time(e: &GeneratedEvent) -> u64 {
    match &e.event {
        Event::Person(p) => p.date_time,
        Event::Auction(a) => a.date_time,
        Event::Bid(b) => b.date_time,
    }
}

#[test]
fn mix_is_1_3_46_and_starts_like_upstream_v1() {
    let g = gen(GeneratorConfig::new(50_000));
    let (mut persons, mut auctions, mut bids) = (0, 0, 0);
    for e in g.events(0..50_000) {
        match e.event.kind() {
            EventKind::Person => persons += 1,
            EventKind::Auction => auctions += 1,
            EventKind::Bid => bids += 1,
        }
    }
    assert_eq!((persons, auctions, bids), (1_000, 3_000, 46_000));

    let first = |p| {
        let e = g.event(p);
        (e.event_id, e.event.kind())
    };
    assert_eq!(first(0), (2, EventKind::Auction));
    assert_eq!(first(1), (3, EventKind::Auction));
    for p in 2..=47 {
        assert_eq!(first(p), (p + 2, EventKind::Bid));
    }
    assert_eq!(first(48), (50, EventKind::Person));
}

#[test]
fn same_config_same_output_and_seed_changes_values() {
    let a = lines(&gen(GeneratorConfig::new(10_000)), 0..10_000);
    let b = lines(&gen(GeneratorConfig::new(10_000)), 0..10_000);
    assert_eq!(a, b);

    let seed0 = gen(GeneratorConfig::new(10_000));
    let seed1 = gen(GeneratorConfig {
        seed: 1,
        ..GeneratorConfig::new(10_000)
    });
    let shape = |g: &NexmarkGenerator| -> Vec<(u64, EventKind)> {
        g.events(0..10_000)
            .map(|e| (e.event_id, e.event.kind()))
            .collect()
    };
    assert_eq!(shape(&seed0), shape(&seed1));
    assert_ne!(lines(&seed0, 0..10_000), lines(&seed1, 0..10_000));
}

#[test]
fn events_range_matches_full_run() {
    let g = gen(GeneratorConfig::new(10_000));
    assert_eq!(
        lines(&g, 5_000..5_010),
        lines(&g, 0..10_000)[5_000..5_010].to_vec()
    );
}

#[test]
fn one_generator_prefix_property() {
    assert_eq!(
        lines(&gen(GeneratorConfig::new(1_000)), 0..1_000),
        lines(&gen(GeneratorConfig::new(10_000)), 0..1_000)
    );
}

#[test]
fn eight_generators_split_and_interleave() {
    let config = GeneratorConfig {
        num_event_generators: 8,
        ..GeneratorConfig::new(10_000)
    };
    let base = config.base_time_ms;
    let g = gen(config);
    for p in 0..8 {
        assert_eq!(g.event(p).event_id, 2 + p * 1250, "position {p}");
    }
    assert_eq!(g.event(8).event_id, 3);
    assert_eq!(g.locate(9_992), (0, 1249));
    assert_eq!(date_time(&g.event(9_992)), base + 1);
    assert_eq!(g.locate(9_984), (0, 1248));
    assert_eq!(date_time(&g.event(9_984)), base);
}

#[test]
fn each_block_follows_the_pattern_from_its_own_starting_id() {
    // 1251 events per block is not a multiple of 50, so each block starts at
    // a different point of the 1:3:46 cycle.
    let g = gen(GeneratorConfig {
        num_event_generators: 8,
        ..GeneratorConfig::new(10_008)
    });
    for position in 0..10_008 {
        let (block, local) = g.locate(position);
        let expected_id = 1 + block * 1251 + 1 + local;
        let e = g.event(position);
        assert_eq!(e.event_id, expected_id, "position {position}");
        let (epoch, rem) = (expected_id / 50, expected_id % 50);
        match (&e.event, rem) {
            (Event::Person(p), 0) => assert_eq!(p.id, epoch + 1000),
            (Event::Auction(a), 1..=3) => assert_eq!(a.id, epoch * 3 + rem - 1 + 1000),
            (Event::Bid(_), 4..) => {}
            (other, _) => panic!("event {expected_id} has kind {:?}", other.kind()),
        }
    }
}

#[test]
fn remainder_goes_to_last_generator_and_ids_are_unique() {
    let g = gen(GeneratorConfig {
        num_event_generators: 3,
        ..GeneratorConfig::new(10)
    });
    let ids: Vec<u64> = g.events(0..10).map(|e| e.event_id).collect();
    assert_eq!(ids, [2, 5, 8, 3, 6, 9, 4, 7, 10, 11]);
}

#[test]
fn timestamps_never_decrease_with_one_generator() {
    let g = gen(GeneratorConfig::new(100_000));
    let times: Vec<u64> = g.events(0..100_000).map(|e| date_time(&e)).collect();
    assert!(times.windows(2).all(|w| w[0] <= w[1]));
}

#[test]
fn ids_follow_upstream_rules() {
    let config = GeneratorConfig::new(100_000);
    let g = gen(config.clone());
    let (mut next_person, mut next_auction) = (1001, 1001);
    for e in g.events(0..100_000) {
        let lp = last_base0_person_id(&config, e.event_id);
        let la = last_base0_auction_id(&config, e.event_id);
        let num_people = lp + 1;
        let active = num_people.min(config.num_active_people as i64);
        let random_people = (num_people - active)..(num_people + 10);
        match &e.event {
            Event::Person(p) => {
                assert_eq!(p.id, next_person);
                next_person += 1;
            }
            Event::Auction(a) => {
                assert_eq!(a.id, next_auction);
                next_auction += 1;
                let seller = a.seller as i64 - 1000;
                assert!(
                    seller == (lp / 100) * 100 || random_people.contains(&seller),
                    "seller {seller} at event {}",
                    e.event_id
                );
            }
            Event::Bid(b) => {
                let auction = b.auction as i64 - 1000;
                assert!(
                    auction == (la / 100) * 100 || ((la - 100).max(0)..=la + 10).contains(&auction),
                    "auction {auction} at event {}",
                    e.event_id
                );
                let bidder = b.bidder as i64 - 2000;
                assert!(
                    bidder == (lp / 100) * 100 + 1 || random_people.contains(&bidder),
                    "bidder {bidder} at event {}",
                    e.event_id
                );
            }
        }
    }
}

#[test]
fn average_sizes_hit_upstream_targets() {
    let g = gen(GeneratorConfig::new(50_000));
    let mut totals = [(0usize, 0usize); 3];
    for e in g.events(0..50_000) {
        let (slot, size) = match &e.event {
            Event::Person(p) => (
                0,
                8 + p.name.len()
                    + p.email_address.len()
                    + p.credit_card.len()
                    + p.city.len()
                    + p.state.len()
                    + p.extra.len(),
            ),
            Event::Auction(a) => (
                1,
                8 + a.item_name.len() + a.description.len() + 40 + a.extra.len(),
            ),
            Event::Bid(b) => (2, 32 + b.extra.len()),
        };
        totals[slot].0 += size;
        totals[slot].1 += 1;
    }
    for ((sum, count), target) in totals.iter().zip([200.0, 500.0, 100.0]) {
        let average = *sum as f64 / *count as f64;
        assert!(
            (average - target).abs() <= target * 0.05,
            "average {average} vs target {target}"
        );
    }
}

#[test]
fn hot_key_shares_match_upstream() {
    let config = GeneratorConfig::new(110_000);
    let g = gen(config.clone());
    let (mut bids, mut hot_auction, mut hot_bidder) = (0u64, 0u64, 0u64);
    for e in g.events(0..110_000) {
        if let Event::Bid(b) = &e.event {
            bids += 1;
            let la = last_base0_auction_id(&config, e.event_id);
            let lp = last_base0_person_id(&config, e.event_id);
            if b.auction as i64 == (la / 100) * 100 + 1000 {
                hot_auction += 1;
            }
            if b.bidder as i64 == (lp / 100) * 100 + 1 + 2000 {
                hot_bidder += 1;
            }
        }
    }
    let auction_share = hot_auction as f64 / bids as f64;
    let bidder_share = hot_bidder as f64 / bids as f64;
    assert!((0.47..=0.54).contains(&auction_share), "{auction_share}");
    assert!((0.72..=0.78).contains(&bidder_share), "{bidder_share}");
}

#[test]
fn threads_match_sequential() {
    let g = gen(GeneratorConfig::new(40_000));
    let parallel: Vec<String> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..4u64)
            .map(|i| {
                let g = &g;
                s.spawn(move || lines(g, i * 10_000..(i + 1) * 10_000))
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    assert_eq!(parallel, lines(&g, 0..40_000));
}

#[test]
fn last_event_of_100m_is_computed_directly() {
    let g = gen(GeneratorConfig::new(100_000_000));
    assert_eq!(g.event(99_999_999).event_id, 100_000_001);
}

#[test]
#[should_panic(expected = "position")]
fn event_past_end_panics() {
    gen(GeneratorConfig::new(10)).event(10);
}
