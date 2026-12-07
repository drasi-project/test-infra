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

//! Nexmark event types with upstream's field names (`model/Person.java`,
//! `model/Auction.java`, `model/Bid.java` and `queries/ddl_gen.sql` in
//! nexmark/nexmark). Timestamps are epoch milliseconds.

use serde::ser::{Serialize, SerializeStruct, Serializer};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Person {
    pub id: u64,
    pub name: String,
    pub email_address: String,
    pub credit_card: String,
    pub city: String,
    pub state: String,
    pub date_time: u64,
    pub extra: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Auction {
    pub id: u64,
    pub item_name: String,
    pub description: String,
    pub initial_bid: u64,
    pub reserve: u64,
    pub date_time: u64,
    pub expires: u64,
    pub seller: u64,
    pub category: u64,
    pub extra: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Bid {
    pub auction: u64,
    pub bidder: u64,
    pub price: u64,
    pub channel: String,
    pub url: String,
    pub date_time: u64,
    pub extra: String,
}

/// Serializes on its own as `{"bid":{..}}`, keyed by kind.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Event {
    Person(Person),
    Auction(Auction),
    Bid(Bid),
}

impl Event {
    pub fn kind(&self) -> EventKind {
        match self {
            Event::Person(_) => EventKind::Person,
            Event::Auction(_) => EventKind::Auction,
            Event::Bid(_) => EventKind::Bid,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventKind {
    Person,
    Auction,
    Bid,
}

impl EventKind {
    pub fn as_str(self) -> &'static str {
        match self {
            EventKind::Person => "person",
            EventKind::Auction => "auction",
            EventKind::Bid => "bid",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeneratedEvent {
    pub event_id: u64,
    pub event: Event,
}

/// Serializes as `{"event_id":..,"event_type":"bid","bid":{..}}`.
impl Serialize for GeneratedEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let kind = self.event.kind().as_str();
        let mut state = serializer.serialize_struct("GeneratedEvent", 3)?;
        state.serialize_field("event_id", &self.event_id)?;
        state.serialize_field("event_type", kind)?;
        match &self.event {
            Event::Person(person) => state.serialize_field(kind, person)?,
            Event::Auction(auction) => state.serialize_field(kind, auction)?,
            Event::Bid(bid) => state.serialize_field(kind, bid)?,
        }
        state.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_bid_serializes_with_upstream_field_names() {
        let e = GeneratedEvent {
            event_id: 4,
            event: Event::Bid(Bid {
                auction: 1001,
                bidder: 2001,
                price: 512,
                channel: "Google".into(),
                url: "u".into(),
                date_time: 7,
                extra: "x".into(),
            }),
        };
        assert_eq!(
            serde_json::to_string(&e).unwrap(),
            r#"{"event_id":4,"event_type":"bid","bid":{"auction":1001,"bidder":2001,"price":512,"channel":"Google","url":"u","dateTime":7,"extra":"x"}}"#
        );
    }

    #[test]
    fn event_serializes_on_its_own_keyed_by_kind() {
        let event = Event::Bid(Bid {
            auction: 1001,
            bidder: 2001,
            price: 512,
            channel: "Google".into(),
            url: "u".into(),
            date_time: 7,
            extra: "x".into(),
        });
        assert_eq!(
            serde_json::to_string(&event).unwrap(),
            r#"{"bid":{"auction":1001,"bidder":2001,"price":512,"channel":"Google","url":"u","dateTime":7,"extra":"x"}}"#
        );
    }

    #[test]
    fn person_and_auction_use_camel_case() {
        let person = serde_json::to_string(&GeneratedEvent {
            event_id: 50,
            event: Event::Person(Person {
                id: 1001,
                name: "Peter Shultz".into(),
                email_address: "a@b.com".into(),
                credit_card: "0000 1111 2222 3333".into(),
                city: "Boise".into(),
                state: "ID".into(),
                date_time: 1,
                extra: String::new(),
            }),
        })
        .unwrap();
        assert!(person.contains(r#""event_type":"person","person":{"#));
        for key in ["\"emailAddress\"", "\"creditCard\"", "\"dateTime\""] {
            assert!(person.contains(key), "{person} lacks {key}");
        }

        let auction = serde_json::to_string(&GeneratedEvent {
            event_id: 2,
            event: Event::Auction(Auction {
                id: 1001,
                item_name: "item".into(),
                description: "desc".into(),
                initial_bid: 100,
                reserve: 200,
                date_time: 1,
                expires: 2,
                seller: 1000,
                category: 10,
                extra: String::new(),
            }),
        })
        .unwrap();
        assert!(auction.contains(r#""event_type":"auction","auction":{"#));
        for key in [
            "\"itemName\"",
            "\"initialBid\"",
            "\"dateTime\"",
            "\"expires\"",
        ] {
            assert!(auction.contains(key), "{auction} lacks {key}");
        }

        for json in [&person, &auction] {
            for snake in [
                "email_address",
                "credit_card",
                "date_time",
                "item_name",
                "initial_bid",
            ] {
                assert!(!json.contains(snake), "{json} contains {snake}");
            }
        }
    }
}
