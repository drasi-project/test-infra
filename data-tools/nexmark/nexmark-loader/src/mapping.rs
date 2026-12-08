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

//! Nexmark event → Drasi `SourceChange`: one node insert per event, labelled
//! `Person`, `Auction` or `Bid`, with the generator's (upstream's) field names
//! as properties.

use std::collections::BTreeMap;

use bytes::Bytes;
use nexmark_generator::{Event, GeneratedEvent};
use prost::Message;
use prost_types::{value::Kind, Struct, Timestamp, Value};

pub use crate::proto::SourceChange;
use crate::proto::{
    element, source_change, ChangeType, Element, ElementMetadata, ElementReference, Node,
};

/// The source's readable id. Drasi's gRPC source ignores it and fills in its
/// own, but it keeps the messages self-describing.
pub const SOURCE_ID: &str = "nexmark";
/// Text that marks the warm-up probe's events (a bid's `extra`, a person's
/// `name`); no generated event contains it.
pub const PROBE_TAG: &str = "nexmark-loader-probe";
/// Text that marks the end marker's events, as `PROBE_TAG` does the probe's.
pub const END_TAG: &str = "nexmark-loader-end";

const NS_PER_MS: u64 = 1_000_000;

pub fn to_source_change(event: &GeneratedEvent) -> SourceChange {
    change(event, None)
}

/// A probe or end-marker event, under its own element id so it can never
/// collide with a generated event's.
pub fn marker_change(event: &GeneratedEvent, element_id: &str) -> SourceChange {
    change(event, Some(element_id))
}

fn change(event: &GeneratedEvent, element_id: Option<&str>) -> SourceChange {
    let mut fields = BTreeMap::new();
    let (label, element_id_of_event, date_time) = match &event.event {
        Event::Person(p) => {
            number(&mut fields, "id", p.id);
            text(&mut fields, "name", &p.name);
            text(&mut fields, "emailAddress", &p.email_address);
            text(&mut fields, "creditCard", &p.credit_card);
            text(&mut fields, "city", &p.city);
            text(&mut fields, "state", &p.state);
            number(&mut fields, "dateTime", p.date_time);
            text(&mut fields, "extra", &p.extra);
            ("Person", format!("person:{}", p.id), p.date_time)
        }
        Event::Auction(a) => {
            number(&mut fields, "id", a.id);
            text(&mut fields, "itemName", &a.item_name);
            text(&mut fields, "description", &a.description);
            number(&mut fields, "initialBid", a.initial_bid);
            number(&mut fields, "reserve", a.reserve);
            number(&mut fields, "dateTime", a.date_time);
            number(&mut fields, "expires", a.expires);
            number(&mut fields, "seller", a.seller);
            number(&mut fields, "category", a.category);
            text(&mut fields, "extra", &a.extra);
            ("Auction", format!("auction:{}", a.id), a.date_time)
        }
        Event::Bid(b) => {
            bid_fields(
                &mut fields,
                [b.auction, b.bidder, b.price, b.date_time],
                &b.channel,
                &b.url,
                &b.extra,
            );
            ("Bid", format!("bid:{}", event.event_id), b.date_time)
        }
    };
    let element_id = element_id.map_or(element_id_of_event, str::to_string);
    node_insert(label, element_id, date_time, fields)
}

pub fn encode(change: &SourceChange) -> Bytes {
    Bytes::from(change.encode_to_vec())
}

fn bid_fields(
    fields: &mut BTreeMap<String, Value>,
    [auction, bidder, price, date_time]: [u64; 4],
    channel: &str,
    url: &str,
    extra: &str,
) {
    number(fields, "auction", auction);
    number(fields, "bidder", bidder);
    number(fields, "price", price);
    text(fields, "channel", channel);
    text(fields, "url", url);
    number(fields, "dateTime", date_time);
    text(fields, "extra", extra);
}

fn node_insert(
    label: &str,
    element_id: String,
    date_time_ms: u64,
    fields: BTreeMap<String, Value>,
) -> SourceChange {
    let metadata = ElementMetadata {
        reference: Some(ElementReference {
            source_id: SOURCE_ID.to_string(),
            element_id,
        }),
        labels: vec![label.to_string()],
        effective_from: date_time_ms * NS_PER_MS,
    };
    SourceChange {
        r#type: ChangeType::Insert as i32,
        change: Some(source_change::Change::Element(Element {
            element: Some(element::Element::Node(Node {
                metadata: Some(metadata),
                properties: Some(Struct { fields }),
            })),
        })),
        timestamp: Some(Timestamp {
            seconds: (date_time_ms / 1000) as i64,
            nanos: ((date_time_ms % 1000) * NS_PER_MS) as i32,
        }),
        source_id: SOURCE_ID.to_string(),
    }
}

// Protobuf numbers are doubles; every Nexmark value is below 2^53, so exact.
fn number(fields: &mut BTreeMap<String, Value>, key: &str, value: u64) {
    fields.insert(
        key.to_string(),
        Value {
            kind: Some(Kind::NumberValue(value as f64)),
        },
    );
}

fn text(fields: &mut BTreeMap<String, Value>, key: &str, value: &str) {
    fields.insert(
        key.to_string(),
        Value {
            kind: Some(Kind::StringValue(value.to_string())),
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{element, source_change, ChangeType, Node};
    use nexmark_generator::{
        Auction, Bid, Event, GeneratedEvent, GeneratorConfig, NexmarkGenerator, Person,
    };
    use prost::Message;
    use prost_types::value::Kind;

    fn node(change: &SourceChange) -> &Node {
        match change.change.as_ref() {
            Some(source_change::Change::Element(e)) => match e.element.as_ref() {
                Some(element::Element::Node(n)) => n,
                other => panic!("expected a node, got {other:?}"),
            },
            other => panic!("expected an element, got {other:?}"),
        }
    }

    fn props(change: &SourceChange) -> Vec<(String, Kind)> {
        node(change)
            .properties
            .as_ref()
            .unwrap()
            .fields
            .iter()
            .map(|(k, v)| (k.clone(), v.kind.clone().unwrap()))
            .collect()
    }

    fn sample_bid() -> GeneratedEvent {
        GeneratedEvent {
            event_id: 4,
            event: Event::Bid(Bid {
                auction: 1001,
                bidder: 2001,
                price: 512,
                channel: "Google".into(),
                url: "https://www.nexmark.com/a/b/c/item.htm?query=1".into(),
                date_time: 1_436_918_400_123,
                extra: "xyz".into(),
            }),
        }
    }

    #[test]
    fn bid_maps_to_insert_node_with_upstream_fields() {
        let change = to_source_change(&sample_bid());
        assert_eq!(change.r#type, ChangeType::Insert as i32);
        assert_eq!(change.source_id, SOURCE_ID);
        let ts = change.timestamp.as_ref().unwrap();
        assert_eq!((ts.seconds, ts.nanos), (1_436_918_400, 123_000_000));

        let metadata = node(&change).metadata.as_ref().unwrap();
        let reference = metadata.reference.as_ref().unwrap();
        assert_eq!(reference.element_id, "bid:4");
        assert_eq!(reference.source_id, SOURCE_ID);
        assert_eq!(metadata.labels, vec!["Bid".to_string()]);
        assert_eq!(metadata.effective_from, 1_436_918_400_123_000_000);

        assert_eq!(
            props(&change),
            vec![
                ("auction".into(), Kind::NumberValue(1001.0)),
                ("bidder".into(), Kind::NumberValue(2001.0)),
                ("channel".into(), Kind::StringValue("Google".into())),
                ("dateTime".into(), Kind::NumberValue(1_436_918_400_123.0)),
                ("extra".into(), Kind::StringValue("xyz".into())),
                ("price".into(), Kind::NumberValue(512.0)),
                (
                    "url".into(),
                    Kind::StringValue("https://www.nexmark.com/a/b/c/item.htm?query=1".into())
                ),
            ]
        );
    }

    #[test]
    fn person_and_auction_use_their_ids_labels_and_fields() {
        let person = to_source_change(&GeneratedEvent {
            event_id: 50,
            event: Event::Person(Person {
                id: 1001,
                name: "Peter Shultz".into(),
                email_address: "a@b.com".into(),
                credit_card: "0000 1111 2222 3333".into(),
                city: "Boise".into(),
                state: "ID".into(),
                date_time: 7,
                extra: String::new(),
            }),
        });
        let metadata = node(&person).metadata.as_ref().unwrap();
        assert_eq!(
            metadata.reference.as_ref().unwrap().element_id,
            "person:1001"
        );
        assert_eq!(metadata.labels, vec!["Person".to_string()]);
        let keys: Vec<String> = props(&person).into_iter().map(|(k, _)| k).collect();
        assert_eq!(
            keys,
            [
                "city",
                "creditCard",
                "dateTime",
                "emailAddress",
                "extra",
                "id",
                "name",
                "state"
            ]
        );

        let auction = to_source_change(&GeneratedEvent {
            event_id: 2,
            event: Event::Auction(Auction {
                id: 1001,
                item_name: "item".into(),
                description: "desc".into(),
                initial_bid: 100,
                reserve: 200,
                date_time: 7,
                expires: 9,
                seller: 1000,
                category: 10,
                extra: String::new(),
            }),
        });
        let metadata = node(&auction).metadata.as_ref().unwrap();
        assert_eq!(
            metadata.reference.as_ref().unwrap().element_id,
            "auction:1001"
        );
        assert_eq!(metadata.labels, vec!["Auction".to_string()]);
        let keys: Vec<String> = props(&auction).into_iter().map(|(k, _)| k).collect();
        assert_eq!(
            keys,
            [
                "category",
                "dateTime",
                "description",
                "expires",
                "extra",
                "id",
                "initialBid",
                "itemName",
                "reserve",
                "seller"
            ]
        );
    }

    #[test]
    fn encoded_bytes_decode_to_the_same_change() {
        let generator = NexmarkGenerator::new(GeneratorConfig::new(200)).unwrap();
        for event in generator.events(0..200) {
            let change = to_source_change(&event);
            let bytes = encode(&change);
            assert_eq!(SourceChange::decode(bytes).unwrap(), change);
        }
    }

    #[test]
    fn marker_change_keeps_the_event_but_uses_the_given_element_id() {
        let event = sample_bid();
        let marker = marker_change(&event, "end:bid");
        let metadata = node(&marker).metadata.as_ref().unwrap();
        assert_eq!(metadata.reference.as_ref().unwrap().element_id, "end:bid");
        assert_eq!(props(&marker), props(&to_source_change(&event)));
        assert_eq!(marker.timestamp, to_source_change(&event).timestamp);
    }
}
