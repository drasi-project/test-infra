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

//! The Nexmark V1 queries the loader can run, as upstream defines them
//! (`nexmark-flink/src/main/resources/queries/q<N>.sql` at `6b3646c`): each
//! query's result columns, its answer key (what it must return for a run's
//! events), and the probe and end-marker events that make it return one
//! recognisable row. q5–q7 aren't here: Drasi can't express them yet (see the
//! benchmark README).

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;

use nexmark_generator::{Auction, Bid, Event, GeneratedEvent, Person};

use crate::digest::{Cell, Digest, Row};
use crate::mapping::{marker_change, SourceChange, END_TAG, PROBE_TAG};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Query {
    /// Pass-through: every bid's five columns.
    Q0,
    /// Currency conversion: q0 with `price` multiplied by 0.908.
    Q1,
    /// Selection: `auction, price` of bids whose auction is a multiple of 123.
    Q2,
    /// Local item suggestion: category-10 auctions joined with their sellers in
    /// OR, ID or CA.
    Q3,
    /// Average price for a category: the average of each auction's winning
    /// (highest in-time) bid, per category. Rows are updated as bids arrive.
    Q4,
    /// Monitor new users: people who created an auction in the 10-second
    /// event-time window they joined in. Drasi adds each row once.
    Q8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Int,
    Float,
    Text,
}

use ColumnType::{Float, Int, Text};

/// q1's dollar-to-euro rate (`0.908 * price`).
pub const EURO_RATE: f64 = 0.908;
/// q2 keeps bids whose `MOD(auction, 123) = 0`.
pub const AUCTION_SKIP: u64 = 123;
/// q3's auction category.
pub const Q3_CATEGORY: u64 = 10;
/// q3's seller states.
pub const Q3_STATES: [&str; 3] = ["OR", "ID", "CA"];
/// q8's tumbling event-time window.
pub const Q8_WINDOW_MS: u64 = 10_000;

/// Person and auction ids of q3's probe and end marker. Generated ids and
/// sellers start at 1000, so these never join with a generated event.
const PROBE_ID: u64 = 1;
const END_ID: u64 = 2;

const BID_COLUMNS: [(&str, ColumnType); 5] = [
    ("auction", Int),
    ("bidder", Int),
    ("price", Int),
    ("dateTime", Int),
    ("extra", Text),
];
const Q1_COLUMNS: [(&str, ColumnType); 5] = [
    ("auction", Int),
    ("bidder", Int),
    ("price", Float),
    ("dateTime", Int),
    ("extra", Text),
];
const Q2_COLUMNS: [(&str, ColumnType); 2] = [("auction", Int), ("price", Int)];
const Q3_COLUMNS: [(&str, ColumnType); 4] =
    [("name", Text), ("city", Text), ("state", Text), ("id", Int)];
const Q4_COLUMNS: [(&str, ColumnType); 2] = [("id", Int), ("final", Int)];
const Q8_COLUMNS: [(&str, ColumnType); 3] = [("id", Int), ("name", Text), ("stime", Int)];

impl Query {
    pub const ALL: [Query; 6] = [
        Query::Q0,
        Query::Q1,
        Query::Q2,
        Query::Q3,
        Query::Q4,
        Query::Q8,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Query::Q0 => "q0",
            Query::Q1 => "q1",
            Query::Q2 => "q2",
            Query::Q3 => "q3",
            Query::Q4 => "q4",
            Query::Q8 => "q8",
        }
    }

    /// Whether the query's result rows are updated after they first appear
    /// (q4's per-category averages), rather than only added. q8 groups too,
    /// but returns no aggregate, so Drasi only ever adds its rows.
    pub fn changes_results(self) -> bool {
        matches!(self, Query::Q4)
    }

    /// Result columns in RETURN order, with the type each value must have.
    pub fn columns(self) -> &'static [(&'static str, ColumnType)] {
        match self {
            Query::Q0 => &BID_COLUMNS,
            Query::Q1 => &Q1_COLUMNS,
            Query::Q2 => &Q2_COLUMNS,
            Query::Q3 => &Q3_COLUMNS,
            Query::Q4 => &Q4_COLUMNS,
            Query::Q8 => &Q8_COLUMNS,
        }
    }

    /// Sent and answered before the clock starts.
    pub fn probe(self) -> Marker {
        self.marker("probe", PROBE_TAG, PROBE_ID, 0)
    }

    /// Sent after the last generated event. The query handles a source's
    /// events in order, so its row proves every event before it was processed.
    /// `date_time_ms` is the latest generated event time, so the marker never
    /// sorts earlier by time either.
    pub fn end_marker(self, date_time_ms: u64) -> Marker {
        self.marker("end", END_TAG, END_ID, date_time_ms)
    }

    fn marker(self, stage: &str, tag: &str, id: u64, date_time: u64) -> Marker {
        let person = |state: &str| {
            (
                format!("{stage}:person"),
                Event::Person(Person {
                    id,
                    name: tag.into(),
                    email_address: String::new(),
                    credit_card: String::new(),
                    city: String::new(),
                    state: state.into(),
                    date_time,
                    extra: String::new(),
                }),
            )
        };
        // Its own id, seller and category (generated categories are 10–14), so
        // it never joins or groups with a generated event.
        let auction = |category: u64| {
            (
                format!("{stage}:auction"),
                Event::Auction(Auction {
                    id,
                    item_name: String::new(),
                    description: String::new(),
                    initial_bid: 0,
                    reserve: 0,
                    date_time,
                    expires: date_time,
                    seller: id,
                    category,
                    extra: tag.into(),
                }),
            )
        };
        let bid = |auction: u64, price: u64| {
            (
                format!("{stage}:bid"),
                Event::Bid(Bid {
                    auction,
                    bidder: 0,
                    price,
                    channel: String::new(),
                    url: String::new(),
                    date_time,
                    extra: tag.into(),
                }),
            )
        };
        let events = match self {
            Query::Q3 => vec![person(Q3_STATES[0]), auction(Q3_CATEGORY)],
            // An auction in category `id` and an in-time bid on it. The price
            // must not be 0: Drasi doesn't emit a new second-stage aggregate
            // group whose first value equals its default (0).
            Query::Q4 => vec![auction(id), bid(id, id)],
            Query::Q8 => vec![person(""), auction(id)],
            // Auction 0 passes q2's filter; generated auctions start at 1000.
            // The price tells the probe (0) and the end marker (1) apart.
            Query::Q0 | Query::Q1 | Query::Q2 => vec![bid(0, id - 1)],
        };
        let events: Vec<(String, GeneratedEvent)> = events
            .into_iter()
            .map(|(element_id, event)| (element_id, GeneratedEvent { event_id: 0, event }))
            .collect();
        // The row comes from the same rules as every expected row.
        let mut key = AnswerKey::new(self, true);
        for (_, event) in &events {
            key.observe(event);
        }
        let mut rows = key.finish().rows;
        assert_eq!(rows.len(), 1, "{self} {stage} marker must return one row");
        Marker {
            changes: events
                .iter()
                .map(|(element_id, event)| marker_change(event, element_id))
                .collect(),
            row: rows.remove(0),
        }
    }
}

impl fmt::Display for Query {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Query {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Query::ALL
            .into_iter()
            .find(|q| q.name() == s)
            .ok_or_else(|| format!("unknown query {s:?} (expected q0, q1, q2, q3, q4 or q8)"))
    }
}

/// Events that make a query return exactly one row, and that row.
#[derive(Debug, Clone)]
pub struct Marker {
    pub changes: Vec<SourceChange>,
    pub row: Row,
}

/// What a query returns for a run's events.
#[derive(Debug, Clone, Default)]
pub struct Answer {
    pub digest: Digest,
    /// Every row, when the key was built with `keep_rows`; otherwise empty.
    pub rows: Vec<Row>,
}

/// Builds a query's answer from the events, which may arrive in chunks in any
/// order: `merge` the chunks, then `finish`. Joins and aggregates run in
/// `finish`, over the whole stream, so their result is the final one whatever
/// order the two sides arrived in.
pub struct AnswerKey {
    query: Query,
    keep_rows: bool,
    answer: Answer,
    /// q3: persons in a q3 state, by id → (name, city, state).
    persons: HashMap<u64, (String, String, String)>,
    /// q3: (id, seller) of category-10 auctions.
    auctions: Vec<(u64, u64)>,
    /// q4: every auction, by id → (category, dateTime, expires).
    q4_auctions: HashMap<u64, (u64, u64, u64)>,
    /// q4: every bid as (auction, price, dateTime).
    q4_bids: Vec<(u64, u64, u64)>,
    /// q8: every person, by id → (name, window start).
    q8_persons: HashMap<u64, (String, u64)>,
    /// q8: (seller, window start) of every auction.
    q8_sellers: HashSet<(u64, u64)>,
}

impl AnswerKey {
    pub fn new(query: Query, keep_rows: bool) -> Self {
        Self {
            query,
            keep_rows,
            answer: Answer::default(),
            persons: HashMap::new(),
            auctions: Vec::new(),
            q4_auctions: HashMap::new(),
            q4_bids: Vec::new(),
            q8_persons: HashMap::new(),
            q8_sellers: HashSet::new(),
        }
    }

    pub fn observe(&mut self, event: &GeneratedEvent) {
        match (self.query, &event.event) {
            (Query::Q0, Event::Bid(b)) => self.push(Row(vec![
                int(b.auction),
                int(b.bidder),
                int(b.price),
                int(b.date_time),
                Cell::Text(b.extra.clone()),
            ])),
            (Query::Q1, Event::Bid(b)) => self.push(Row(vec![
                int(b.auction),
                int(b.bidder),
                // Drasi computes Float × Integer as `0.908 * (price as f64)`.
                Cell::Float(EURO_RATE * b.price as f64),
                int(b.date_time),
                Cell::Text(b.extra.clone()),
            ])),
            (Query::Q2, Event::Bid(b)) if b.auction % AUCTION_SKIP == 0 => {
                self.push(Row(vec![int(b.auction), int(b.price)]))
            }
            (Query::Q3, Event::Person(p)) if Q3_STATES.contains(&p.state.as_str()) => {
                self.persons
                    .insert(p.id, (p.name.clone(), p.city.clone(), p.state.clone()));
            }
            (Query::Q3, Event::Auction(a)) if a.category == Q3_CATEGORY => {
                self.auctions.push((a.id, a.seller));
            }
            (Query::Q4, Event::Auction(a)) => {
                self.q4_auctions
                    .insert(a.id, (a.category, a.date_time, a.expires));
            }
            (Query::Q4, Event::Bid(b)) => self.q4_bids.push((b.auction, b.price, b.date_time)),
            (Query::Q8, Event::Person(p)) => {
                self.q8_persons
                    .insert(p.id, (p.name.clone(), window_start(p.date_time)));
            }
            (Query::Q8, Event::Auction(a)) => {
                self.q8_sellers
                    .insert((a.seller, window_start(a.date_time)));
            }
            _ => {}
        }
    }

    pub fn merge(&mut self, other: AnswerKey) {
        self.answer.digest.merge(other.answer.digest);
        self.answer.rows.extend(other.answer.rows);
        self.persons.extend(other.persons);
        self.auctions.extend(other.auctions);
        self.q4_auctions.extend(other.q4_auctions);
        self.q4_bids.extend(other.q4_bids);
        self.q8_persons.extend(other.q8_persons);
        self.q8_sellers.extend(other.q8_sellers);
    }

    pub fn finish(mut self) -> Answer {
        match self.query {
            Query::Q3 => {
                let mut auctions = std::mem::take(&mut self.auctions);
                auctions.sort_unstable();
                for (id, seller) in auctions {
                    if let Some((name, city, state)) = self.persons.get(&seller).cloned() {
                        self.push(Row(vec![
                            Cell::Text(name),
                            Cell::Text(city),
                            Cell::Text(state),
                            int(id),
                        ]));
                    }
                }
            }
            Query::Q4 => {
                // Inner query: each auction's highest bid made between its
                // dateTime and expires, inclusive.
                let mut winning: HashMap<u64, (u64, u64)> = HashMap::new();
                for &(auction, price, date_time) in &self.q4_bids {
                    if let Some(&(category, start, expires)) = self.q4_auctions.get(&auction) {
                        if (start..=expires).contains(&date_time) {
                            let best = winning.entry(auction).or_insert((category, price));
                            best.1 = best.1.max(price);
                        }
                    }
                }
                // Outer query: AVG per category. Flink's AVG of a BIGINT is a
                // BIGINT (integer division); every value is positive.
                let mut categories: HashMap<u64, (u64, u64)> = HashMap::new();
                for (category, price) in winning.into_values() {
                    let total = categories.entry(category).or_default();
                    total.0 += price;
                    total.1 += 1;
                }
                let mut categories: Vec<_> = categories.into_iter().collect();
                categories.sort_unstable();
                for (category, (sum, count)) in categories {
                    self.push(Row(vec![int(category), int(sum / count)]));
                }
            }
            Query::Q8 => {
                let mut persons: Vec<_> =
                    std::mem::take(&mut self.q8_persons).into_iter().collect();
                persons.sort_unstable_by_key(|(id, _)| *id);
                for (id, (name, start)) in persons {
                    if self.q8_sellers.contains(&(id, start)) {
                        self.push(Row(vec![int(id), Cell::Text(name), int(start)]));
                    }
                }
            }
            Query::Q0 | Query::Q1 | Query::Q2 => {}
        }
        self.answer
    }

    fn push(&mut self, row: Row) {
        self.answer.digest.add(row.hash());
        if self.keep_rows {
            self.answer.rows.push(row);
        }
    }
}

// Nexmark values are below 2^53, so they fit an i64 and a double exactly.
fn int(n: u64) -> Cell {
    Cell::Int(n as i64)
}

/// Start of the q8 window holding an event time: Flink's TUMBLE window start,
/// `timestamp - timestamp % size`.
pub fn window_start(date_time_ms: u64) -> u64 {
    date_time_ms - date_time_ms % Q8_WINDOW_MS
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bid(auction: u64, price: u64) -> GeneratedEvent {
        GeneratedEvent {
            event_id: 10,
            event: Event::Bid(Bid {
                auction,
                bidder: 2001,
                price,
                channel: "Google".into(),
                url: "u".into(),
                date_time: 7,
                extra: "x".into(),
            }),
        }
    }

    fn person(id: u64, state: &str) -> GeneratedEvent {
        GeneratedEvent {
            event_id: 50,
            event: Event::Person(Person {
                id,
                name: format!("p{id}"),
                email_address: "e".into(),
                credit_card: "c".into(),
                city: "Boise".into(),
                state: state.into(),
                date_time: 7,
                extra: String::new(),
            }),
        }
    }

    fn auction(id: u64, seller: u64, category: u64) -> GeneratedEvent {
        timed_auction(id, seller, category, 7, 9)
    }

    fn timed_auction(
        id: u64,
        seller: u64,
        category: u64,
        date_time: u64,
        expires: u64,
    ) -> GeneratedEvent {
        GeneratedEvent {
            event_id: 2,
            event: Event::Auction(Auction {
                id,
                item_name: "i".into(),
                description: "d".into(),
                initial_bid: 1,
                reserve: 2,
                date_time,
                expires,
                seller,
                category,
                extra: String::new(),
            }),
        }
    }

    fn timed_bid(auction: u64, price: u64, date_time: u64) -> GeneratedEvent {
        let mut event = bid(auction, price);
        if let Event::Bid(b) = &mut event.event {
            b.date_time = date_time;
        }
        event
    }

    fn timed_person(id: u64, date_time: u64) -> GeneratedEvent {
        let mut event = person(id, "WA");
        if let Event::Person(p) = &mut event.event {
            p.date_time = date_time;
        }
        event
    }

    fn answer(query: Query, events: &[GeneratedEvent]) -> Vec<Row> {
        let mut key = AnswerKey::new(query, true);
        for e in events {
            key.observe(e);
        }
        key.finish().rows
    }

    fn text(s: &str) -> Cell {
        Cell::Text(s.into())
    }

    #[test]
    fn names_parse_and_print() {
        for q in Query::ALL {
            assert_eq!(q.name().parse::<Query>(), Ok(q));
            assert_eq!(q.to_string(), q.name());
        }
        for unsupported in ["q5", "q6", "q7", "q9"] {
            assert!(unsupported.parse::<Query>().is_err(), "{unsupported}");
        }
        assert!("Q1".parse::<Query>().is_err());
    }

    #[test]
    fn q0_and_q1_return_every_bid_and_q1_converts_the_price() {
        let events = [bid(1000, 140), person(1000, "OR"), bid(1001, 3)];
        let q0 = answer(Query::Q0, &events);
        assert_eq!(q0.len(), 2);
        assert_eq!(
            q0[0],
            Row(vec![
                Cell::Int(1000),
                Cell::Int(2001),
                Cell::Int(140),
                Cell::Int(7),
                text("x")
            ])
        );
        let q1 = answer(Query::Q1, &events);
        assert_eq!(q1.len(), 2);
        assert_eq!(q1[0].0[2], Cell::Float(0.908_f64 * 140.0));
        assert_eq!(q1[1].0[2], Cell::Float(0.908_f64 * 3.0));
        assert_eq!(q1[0].0[..2], q0[0].0[..2]);
    }

    #[test]
    fn q2_keeps_multiples_of_123_and_duplicate_rows() {
        let events = [
            bid(1107, 5),
            bid(1108, 5),
            bid(1230, 9),
            bid(1230, 9),
            bid(1229, 9),
        ];
        let rows = answer(Query::Q2, &events);
        assert_eq!(
            rows,
            vec![
                Row(vec![Cell::Int(1107), Cell::Int(5)]),
                Row(vec![Cell::Int(1230), Cell::Int(9)]),
                Row(vec![Cell::Int(1230), Cell::Int(9)]),
            ]
        );
    }

    #[test]
    fn q3_joins_in_either_order_and_filters_state_and_category() {
        let events = [
            auction(2000, 1001, 10), // seller arrives later: counts
            person(1001, "ID"),
            person(1002, "WA"),      // wrong state
            auction(2001, 1002, 10), // seller in the wrong state
            auction(2002, 1001, 11), // wrong category
            auction(2003, 1001, 10), // same seller, second auction
            auction(2004, 9999, 10), // seller never arrives
            person(1003, "CA"),
            bid(2000, 5),
        ];
        let row = |id: i64| {
            Row(vec![
                text("p1001"),
                text("Boise"),
                text("ID"),
                Cell::Int(id),
            ])
        };
        assert_eq!(answer(Query::Q3, &events), vec![row(2000), row(2003)]);
    }

    #[test]
    fn q4_averages_each_auctions_highest_in_time_bid_per_category() {
        let events = [
            timed_bid(2000, 900, 15), // before its auction arrives: counts
            timed_auction(2000, 1000, 10, 10, 20),
            timed_bid(2000, 300, 10),  // at dateTime: counts
            timed_bid(2000, 5000, 21), // after expires: ignored
            timed_auction(2001, 1000, 10, 10, 20),
            timed_bid(2001, 200, 20), // at expires: counts
            timed_auction(2002, 1000, 11, 10, 20),
            timed_bid(2002, 7, 12),
            timed_auction(2003, 1000, 12, 10, 20), // no bids: no row
            timed_bid(9999, 50, 12),               // unknown auction: ignored
        ];
        assert_eq!(
            answer(Query::Q4, &events),
            vec![
                // (900 + 200) / 2 = 550; integer division like Flink's AVG.
                Row(vec![Cell::Int(10), Cell::Int(550)]),
                Row(vec![Cell::Int(11), Cell::Int(7)]),
            ]
        );
        let odd = [
            timed_auction(1, 1000, 10, 0, 9),
            timed_bid(1, 2, 1),
            timed_auction(2, 1000, 10, 0, 9),
            timed_bid(2, 5, 1),
        ];
        assert_eq!(
            answer(Query::Q4, &odd)[0].0[1],
            Cell::Int(3),
            "7 / 2 rounds down"
        );
    }

    #[test]
    fn q8_returns_each_person_once_per_window_with_an_auction_in_it() {
        let w = Q8_WINDOW_MS;
        let events = [
            timed_auction(2000, 1001, 10, w + 5, w + 6), // before the person: counts
            timed_person(1001, w + 1),
            timed_auction(2001, 1001, 11, w + 9, w + 10), // second auction: same row
            timed_person(1002, w + 1),
            timed_auction(2002, 1002, 10, 2 * w, 2 * w + 1), // next window: no row
            timed_person(1003, 3 * w - 1),
        ];
        assert_eq!(
            answer(Query::Q8, &events),
            vec![Row(vec![
                Cell::Int(1001),
                text("p1001"),
                Cell::Int(w as i64)
            ])]
        );
        assert_eq!(window_start(1_436_918_409_999), 1_436_918_400_000);
        assert_eq!(window_start(1_436_918_410_000), 1_436_918_410_000);
    }

    #[test]
    fn chunks_merge_to_the_same_answer() {
        let events = [
            person(1001, "OR"),
            auction(2000, 1001, 10),
            bid(1230, 1),
            auction(2001, 1001, 10),
            bid(1000, 2),
            bid(2000, 8),
            bid(2001, 9),
        ];
        for q in Query::ALL {
            let whole = {
                let mut k = AnswerKey::new(q, false);
                events.iter().for_each(|e| k.observe(e));
                k.finish().digest
            };
            let mut first = AnswerKey::new(q, false);
            let mut second = AnswerKey::new(q, false);
            events[..2].iter().for_each(|e| second.observe(e));
            events[2..].iter().for_each(|e| first.observe(e));
            first.merge(second);
            assert_eq!(first.finish().digest, whole, "{q}");
        }
    }

    #[test]
    fn probe_and_end_marker_return_distinct_tagged_rows() {
        for q in Query::ALL {
            let probe = q.probe();
            let end = q.end_marker(1_436_918_400_123);
            assert_ne!(probe.row, end.row, "{q}");
            let two = matches!(q, Query::Q3 | Query::Q4 | Query::Q8);
            assert_eq!(probe.changes.len(), if two { 2 } else { 1 });
            assert_eq!(end.changes.len(), probe.changes.len());
            assert_eq!(probe.row.0.len(), q.columns().len());
        }
        assert_eq!(
            Query::Q2.end_marker(5).row,
            Row(vec![Cell::Int(0), Cell::Int(1)])
        );
        assert_eq!(
            Query::Q3.end_marker(5).row,
            Row(vec![text(END_TAG), text(""), text("OR"), Cell::Int(2)])
        );
        assert_eq!(Query::Q0.probe().row.0[4], text(PROBE_TAG));
        assert_eq!(
            Query::Q4.end_marker(5).row,
            Row(vec![Cell::Int(2), Cell::Int(2)])
        );
        // Drasi drops a new q4 group whose first average is 0.
        assert_ne!(Query::Q4.probe().row.0[1], Cell::Int(0));
        assert_eq!(
            Query::Q8.end_marker(Q8_WINDOW_MS + 3).row,
            Row(vec![
                Cell::Int(2),
                text(END_TAG),
                Cell::Int(Q8_WINDOW_MS as i64)
            ])
        );
    }

    #[test]
    fn markers_use_their_own_element_ids_and_the_given_time() {
        use crate::proto::{element, source_change};
        let ids = |m: &Marker| -> Vec<(String, u64)> {
            m.changes
                .iter()
                .map(|c| match c.change.as_ref() {
                    Some(source_change::Change::Element(e)) => match e.element.as_ref() {
                        Some(element::Element::Node(n)) => {
                            let md = n.metadata.as_ref().unwrap();
                            (
                                md.reference.as_ref().unwrap().element_id.clone(),
                                md.effective_from,
                            )
                        }
                        _ => panic!("not a node"),
                    },
                    _ => panic!("not an element"),
                })
                .collect()
        };
        assert_eq!(ids(&Query::Q1.probe()), vec![("probe:bid".into(), 0)]);
        assert_eq!(
            ids(&Query::Q3.end_marker(7)),
            vec![
                ("end:person".into(), 7_000_000),
                ("end:auction".into(), 7_000_000)
            ]
        );
    }
}
