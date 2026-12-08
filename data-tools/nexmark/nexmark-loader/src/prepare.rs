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

//! Builds, converts and encodes every event before the clock starts, and
//! records what q0 must return: the number of bids and their digest.

use std::ops::Range;
use std::sync::Arc;
use std::thread;

use bytes::Bytes;
use nexmark_generator::{Event, GeneratorConfig, NexmarkGenerator};

use crate::digest::{Digest, Q0Row};
use crate::mapping::{encode, to_source_change};
use crate::tracker::Expected;

pub struct Prepared {
    /// One encoded `SourceChange` per event, in stream order.
    pub messages: Arc<Vec<Bytes>>,
    pub expected: Expected,
    pub encoded_bytes: u64,
}

/// Uses every available core; generation happens before the clock starts.
pub fn prepare(config: &GeneratorConfig) -> anyhow::Result<Prepared> {
    let threads = thread::available_parallelism().map_or(1, |n| n.get());
    prepare_with_threads(config, threads)
}

pub fn prepare_with_threads(config: &GeneratorConfig, threads: usize) -> anyhow::Result<Prepared> {
    let generator = NexmarkGenerator::new(config.clone())?;
    let total = generator.num_events();
    let threads = (threads.max(1) as u64).min(total);
    let chunk = total.div_ceil(threads);
    let ranges: Vec<Range<u64>> = (0..threads)
        .map(|i| (i * chunk).min(total)..((i + 1) * chunk).min(total))
        .collect();

    let parts: Vec<Part> = thread::scope(|scope| {
        let handles: Vec<_> = ranges
            .into_iter()
            .map(|range| {
                let generator = &generator;
                scope.spawn(move || build_part(generator, range))
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("event preparation thread panicked"))
            .collect()
    });

    let mut messages = Vec::with_capacity(total as usize);
    let mut expected = Expected {
        bids: 0,
        digest: Digest::default(),
    };
    let mut encoded_bytes = 0;
    for part in parts {
        messages.extend(part.messages);
        expected.bids += part.bids;
        expected.digest.merge(part.digest);
        encoded_bytes += part.encoded_bytes;
    }
    Ok(Prepared {
        messages: Arc::new(messages),
        expected,
        encoded_bytes,
    })
}

struct Part {
    messages: Vec<Bytes>,
    bids: u64,
    digest: Digest,
    encoded_bytes: u64,
}

fn build_part(generator: &NexmarkGenerator, range: Range<u64>) -> Part {
    let mut part = Part {
        messages: Vec::with_capacity((range.end - range.start) as usize),
        bids: 0,
        digest: Digest::default(),
        encoded_bytes: 0,
    };
    for event in generator.events(range) {
        if let Event::Bid(b) = &event.event {
            part.bids += 1;
            part.digest.add(
                Q0Row {
                    auction: b.auction,
                    bidder: b.bidder,
                    price: b.price,
                    date_time: b.date_time,
                    extra: b.extra.clone(),
                }
                .hash(),
            );
        }
        let bytes = encode(&to_source_change(&event));
        part.encoded_bytes += bytes.len() as u64;
        part.messages.push(bytes);
    }
    part
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::{to_source_change, SourceChange};
    use nexmark_generator::{Event, NexmarkGenerator};
    use prost::Message;

    #[test]
    fn prepare_matches_generating_one_by_one() {
        let config = GeneratorConfig::new(5_000);
        let prepared = prepare_with_threads(&config, 3).unwrap();
        let generator = NexmarkGenerator::new(config).unwrap();
        assert_eq!(prepared.messages.len(), 5_000);

        let mut bids = 0;
        let mut digest = Digest::default();
        for (i, event) in generator.events(0..5_000).enumerate() {
            let decoded = SourceChange::decode(prepared.messages[i].clone()).unwrap();
            assert_eq!(decoded, to_source_change(&event), "position {i}");
            if let Event::Bid(b) = &event.event {
                bids += 1;
                digest.add(
                    Q0Row {
                        auction: b.auction,
                        bidder: b.bidder,
                        price: b.price,
                        date_time: b.date_time,
                        extra: b.extra.clone(),
                    }
                    .hash(),
                );
            }
        }
        assert_eq!(prepared.expected, Expected { bids, digest });
        assert_eq!(bids, 4_600);
    }

    #[test]
    fn prepare_does_not_depend_on_the_thread_count() {
        let config = GeneratorConfig {
            num_event_generators: 8,
            ..GeneratorConfig::new(10_007)
        };
        let one = prepare_with_threads(&config, 1).unwrap();
        let many = prepare_with_threads(&config, 7).unwrap();
        assert_eq!(one.expected, many.expected);
        assert_eq!(one.encoded_bytes, many.encoded_bytes);
        assert!(one.messages.iter().eq(many.messages.iter()));
    }

    #[test]
    fn invalid_config_is_an_error() {
        assert!(prepare_with_threads(&GeneratorConfig::new(0), 2).is_err());
    }
}
