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
//! records what the query must return: its answer key, plus the probe and
//! end-marker rows.

use std::ops::Range;
use std::sync::Arc;
use std::thread;

use bytes::Bytes;
use nexmark_generator::{Event, GeneratorConfig, NexmarkGenerator};

use crate::mapping::{encode, to_source_change};
use crate::query::{AnswerKey, Query};
use crate::tracker::Expected;

pub struct Prepared {
    /// Every generated event, then the end marker, encoded in stream order.
    pub messages: Arc<Vec<Bytes>>,
    /// Generated events (the run's N); excludes the end marker.
    pub events: u64,
    /// The warm-up probe's events, sent before the clock.
    pub probe: Arc<Vec<Bytes>>,
    pub expected: Expected,
    /// Encoded size of the generated events.
    pub encoded_bytes: u64,
}

impl Prepared {
    pub fn marker_events(&self) -> u64 {
        self.messages.len() as u64 - self.events
    }
}

/// Uses every available core; generation happens before the clock starts.
pub fn prepare(config: &GeneratorConfig, query: Query) -> anyhow::Result<Prepared> {
    let threads = thread::available_parallelism().map_or(1, |n| n.get());
    prepare_with_threads(config, query, threads)
}

pub fn prepare_with_threads(
    config: &GeneratorConfig,
    query: Query,
    threads: usize,
) -> anyhow::Result<Prepared> {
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
                scope.spawn(move || build_part(generator, query, range))
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("event preparation thread panicked"))
            .collect()
    });

    let mut messages = Vec::with_capacity(total as usize + 2);
    let mut key = AnswerKey::new(query, false);
    let mut encoded_bytes = 0;
    let mut latest = 0;
    for part in parts {
        messages.extend(part.messages);
        key.merge(part.key);
        encoded_bytes += part.encoded_bytes;
        latest = latest.max(part.latest_date_time);
    }
    let answer = key.finish();
    let probe = query.probe();
    let end = query.end_marker(latest);
    messages.extend(end.changes.iter().map(encode));
    Ok(Prepared {
        messages: Arc::new(messages),
        events: total,
        probe: Arc::new(probe.changes.iter().map(encode).collect()),
        expected: Expected {
            query,
            results: answer.digest.count,
            digest: answer.digest,
            probe_row: probe.row,
            end_row: end.row,
        },
        encoded_bytes,
    })
}

struct Part {
    messages: Vec<Bytes>,
    key: AnswerKey,
    encoded_bytes: u64,
    latest_date_time: u64,
}

fn build_part(generator: &NexmarkGenerator, query: Query, range: Range<u64>) -> Part {
    let mut part = Part {
        messages: Vec::with_capacity((range.end - range.start) as usize),
        key: AnswerKey::new(query, false),
        encoded_bytes: 0,
        latest_date_time: 0,
    };
    for event in generator.events(range) {
        part.key.observe(&event);
        let date_time = match &event.event {
            Event::Person(p) => p.date_time,
            Event::Auction(a) => a.date_time,
            Event::Bid(b) => b.date_time,
        };
        part.latest_date_time = part.latest_date_time.max(date_time);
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
    use nexmark_generator::NexmarkGenerator;
    use prost::Message;

    #[test]
    fn prepare_matches_generating_one_by_one() {
        let config = GeneratorConfig::new(5_000);
        let generator = NexmarkGenerator::new(config.clone()).unwrap();
        for query in Query::ALL {
            let prepared = prepare_with_threads(&config, query, 3).unwrap();
            assert_eq!(prepared.events, 5_000);
            let mut key = AnswerKey::new(query, false);
            let mut latest = 0;
            for (i, event) in generator.events(0..5_000).enumerate() {
                let decoded = SourceChange::decode(prepared.messages[i].clone()).unwrap();
                assert_eq!(decoded, to_source_change(&event), "position {i}");
                key.observe(&event);
                latest = latest.max(match &event.event {
                    Event::Person(p) => p.date_time,
                    Event::Auction(a) => a.date_time,
                    Event::Bid(b) => b.date_time,
                });
            }
            let digest = key.finish().digest;
            assert_eq!(prepared.expected.digest, digest, "{query}");
            assert_eq!(prepared.expected.results, digest.count, "{query}");

            let end = query.end_marker(latest);
            let tail: Vec<SourceChange> = prepared.messages[5_000..]
                .iter()
                .map(|b| SourceChange::decode(b.clone()).unwrap())
                .collect();
            assert_eq!(tail, end.changes, "{query}: the end marker comes last");
            assert_eq!(prepared.marker_events(), end.changes.len() as u64);
            assert_eq!(prepared.expected.end_row, end.row);
            assert_eq!(prepared.expected.probe_row, query.probe().row);
            assert_eq!(prepared.probe.len(), query.probe().changes.len());
        }
    }

    #[test]
    fn q0_expects_every_bid() {
        let prepared = prepare_with_threads(&GeneratorConfig::new(5_000), Query::Q0, 2).unwrap();
        assert_eq!(prepared.expected.results, 4_600);
    }

    #[test]
    fn prepare_does_not_depend_on_the_thread_count() {
        let config = GeneratorConfig {
            num_event_generators: 8,
            ..GeneratorConfig::new(10_007)
        };
        for query in Query::ALL {
            let one = prepare_with_threads(&config, query, 1).unwrap();
            let many = prepare_with_threads(&config, query, 7).unwrap();
            assert_eq!(one.expected, many.expected, "{query}");
            assert_eq!(one.encoded_bytes, many.encoded_bytes);
            assert!(one.messages.iter().eq(many.messages.iter()));
        }
    }

    #[test]
    fn invalid_config_is_an_error() {
        assert!(prepare_with_threads(&GeneratorConfig::new(0), Query::Q0, 2).is_err());
    }
}
