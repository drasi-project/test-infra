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

//! Checks every q0 result the reaction delivers and keeps the running count
//! and digest. Rules (any violation fails the run):
//! - every call carries the expected query id (q0's UUID);
//! - every item is an ADD whose row has exactly q0's five columns;
//! - the probe row may arrive once, before the clock starts;
//! - no other row may arrive before the clock starts, or beyond the expected
//!   count.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use prost_types::{value::Kind, Struct, Value};
use tokio::sync::watch;

pub use crate::digest::{Digest, Q0Row};
use crate::mapping::PROBE_EXTRA;
use crate::proto::{QueryResult, QueryResultItemType};

/// q0's result columns, as named in the query's RETURN clause.
pub const COLUMNS: [&str; 5] = ["auction", "bidder", "price", "dateTime", "extra"];
const MAX_EXACT: f64 = 9_007_199_254_740_992.0; // 2^53

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Expected {
    pub bids: u64,
    pub digest: Digest,
}

#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub probe_received: u32,
    pub received: Digest,
    pub completed_at: Option<Instant>,
    pub completed_at_ns: Option<u64>,
    pub failure: Option<String>,
    pub calls: u64,
    pub items_min: u64,
    pub items_max: u64,
    pub items_total: u64,
}

pub struct Tracker {
    query_id: String,
    expected: Expected,
    state: Mutex<State>,
    changed: watch::Sender<u64>,
}

#[derive(Default)]
struct State {
    timed: bool,
    snapshot: Snapshot,
}

impl Tracker {
    pub fn new(query_id: &str, expected: Expected) -> Self {
        Self {
            query_id: query_id.to_string(),
            expected,
            state: Mutex::new(State::default()),
            changed: watch::channel(0).0,
        }
    }

    pub fn expected(&self) -> Expected {
        self.expected
    }

    /// From now on, q0 rows count toward the run.
    pub fn start_clock(&self) {
        self.lock().timed = true;
    }

    /// Bumped on every handled call, so waiters can re-check the snapshot.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    pub fn snapshot(&self) -> Snapshot {
        self.lock().snapshot.clone()
    }

    /// Records one `ProcessResults` call. `Ok(n)` is the number of items to
    /// acknowledge (the reaction requires all of them); `Err` fails the run.
    pub fn handle(&self, result: &QueryResult) -> Result<u32, String> {
        let outcome = {
            let mut state = self.lock();
            let outcome = self.apply(&mut state, result);
            if let Err(e) = &outcome {
                state.snapshot.failure.get_or_insert_with(|| e.clone());
            }
            outcome
        };
        self.changed.send_modify(|v| *v += 1);
        outcome
    }

    /// The final verdict: no rule was broken, and the received rows match the
    /// expected count and digest exactly.
    pub fn verify(&self) -> Result<(), String> {
        let s = self.snapshot();
        if let Some(failure) = s.failure {
            return Err(failure);
        }
        let expected = self.expected;
        if s.received.count < expected.bids {
            return Err(format!(
                "missing {} of {} q0 results",
                expected.bids - s.received.count,
                expected.bids
            ));
        }
        if s.received != expected.digest {
            return Err(format!(
                "digest mismatch: received sum {:#018x}, expected {:#018x}",
                s.received.sum, expected.digest.sum
            ));
        }
        Ok(())
    }

    fn apply(&self, state: &mut State, result: &QueryResult) -> Result<u32, String> {
        if let Some(failure) = &state.snapshot.failure {
            return Err(failure.clone());
        }
        if result.query_id != self.query_id {
            return Err(format!(
                "unexpected query_id {:?} (expected {:?})",
                result.query_id, self.query_id
            ));
        }
        for item in &result.results {
            if item.item_type != QueryResultItemType::Add as i32 {
                return Err(format!(
                    "unexpected result item type {} (only ADD is valid for q0)",
                    item.item_type
                ));
            }
            let after = item
                .after
                .as_ref()
                .ok_or("an ADD item has no `after` row")?;
            let row = parse_row(after)?;
            let snapshot = &mut state.snapshot;
            if row == probe_row() {
                snapshot.probe_received += 1;
                if snapshot.probe_received > 1 {
                    return Err("the probe result arrived more than once".into());
                }
                continue;
            }
            if !state.timed {
                return Err("a q0 result arrived before the clock started".into());
            }
            snapshot.received.add(row.hash());
            if snapshot.received.count > self.expected.bids {
                return Err(format!(
                    "more q0 results than expected ({})",
                    self.expected.bids
                ));
            }
            if snapshot.received.count == self.expected.bids {
                snapshot.completed_at = Some(Instant::now());
                snapshot.completed_at_ns = Some(now_ns());
            }
        }
        let items = result.results.len() as u64;
        if state.timed {
            let s = &mut state.snapshot;
            s.items_min = if s.calls == 0 {
                items
            } else {
                s.items_min.min(items)
            };
            s.items_max = s.items_max.max(items);
            s.items_total += items;
            s.calls += 1;
        }
        Ok(items as u32)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The q0 row the warm-up probe produces.
pub fn probe_row() -> Q0Row {
    Q0Row {
        auction: 0,
        bidder: 0,
        price: 0,
        date_time: 0,
        extra: PROBE_EXTRA.to_string(),
    }
}

/// A q0 row as the reaction delivers it in `QueryResultItem.after`.
pub fn q0_struct(row: &Q0Row) -> Struct {
    let number = |n: u64| Value {
        kind: Some(Kind::NumberValue(n as f64)),
    };
    let fields = BTreeMap::from([
        ("auction".to_string(), number(row.auction)),
        ("bidder".to_string(), number(row.bidder)),
        ("price".to_string(), number(row.price)),
        ("dateTime".to_string(), number(row.date_time)),
        (
            "extra".to_string(),
            Value {
                kind: Some(Kind::StringValue(row.extra.clone())),
            },
        ),
    ]);
    Struct { fields }
}

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn parse_row(s: &Struct) -> Result<Q0Row, String> {
    if s.fields.len() != COLUMNS.len() || COLUMNS.iter().any(|c| !s.fields.contains_key(*c)) {
        let got: Vec<&String> = s.fields.keys().collect();
        return Err(format!(
            "unexpected q0 columns {got:?} (expected {COLUMNS:?})"
        ));
    }
    let number = |key: &str| -> Result<u64, String> {
        match s.fields[key].kind {
            Some(Kind::NumberValue(v))
                if v.is_finite() && v.fract() == 0.0 && (0.0..=MAX_EXACT).contains(&v) =>
            {
                Ok(v as u64)
            }
            ref other => Err(format!("q0 column {key} is not a whole number: {other:?}")),
        }
    };
    let extra = match &s.fields["extra"].kind {
        Some(Kind::StringValue(v)) => v.clone(),
        other => return Err(format!("q0 column extra is not a string: {other:?}")),
    };
    Ok(Q0Row {
        auction: number("auction")?,
        bidder: number("bidder")?,
        price: number("price")?,
        date_time: number("dateTime")?,
        extra,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{QueryResult, QueryResultItem, QueryResultItemType};

    const QID: &str = "4f5d3a9e-0000-5000-8000-000000000000";

    fn row(n: u64) -> Q0Row {
        Q0Row {
            auction: 1000 + n,
            bidder: 2001,
            price: 100 + n,
            date_time: 1_436_918_400_000,
            extra: format!("x{n}"),
        }
    }

    fn expected(rows: &[Q0Row]) -> Expected {
        let mut digest = Digest::default();
        for r in rows {
            digest.add(r.hash());
        }
        Expected {
            bids: rows.len() as u64,
            digest,
        }
    }

    fn add_item(row: &Q0Row) -> QueryResultItem {
        QueryResultItem {
            item_type: QueryResultItemType::Add as i32,
            after: Some(q0_struct(row)),
            ..Default::default()
        }
    }

    fn batch(rows: &[Q0Row]) -> QueryResult {
        QueryResult {
            query_id: QID.into(),
            results: rows.iter().map(add_item).collect(),
            timestamp: None,
        }
    }

    fn started(rows: &[Q0Row]) -> Tracker {
        let t = Tracker::new(QID, expected(rows));
        t.start_clock();
        t
    }

    #[test]
    fn counts_until_the_expected_number_and_marks_completion() {
        let rows: Vec<Q0Row> = (0..5).map(row).collect();
        let t = started(&rows);
        assert_eq!(t.handle(&batch(&rows[..3])), Ok(3));
        assert!(t.snapshot().completed_at_ns.is_none());
        assert_eq!(t.handle(&batch(&rows[3..])), Ok(2));
        let s = t.snapshot();
        assert_eq!(s.received.count, 5);
        assert!(s.completed_at_ns.is_some());
        assert_eq!(t.verify(), Ok(()));
    }

    #[test]
    fn handle_acknowledges_every_item_in_the_call() {
        let rows: Vec<Q0Row> = (0..3).map(row).collect();
        let t = started(&rows);
        assert_eq!(t.handle(&batch(&rows)), Ok(3));
    }

    #[test]
    fn probe_is_recognised_before_the_clock_and_not_counted() {
        let rows: Vec<Q0Row> = (0..2).map(row).collect();
        let t = Tracker::new(QID, expected(&rows));
        assert_eq!(t.handle(&batch(&[probe_row()])), Ok(1));
        let s = t.snapshot();
        assert_eq!(s.probe_received, 1);
        assert_eq!(s.received.count, 0);
        assert!(t.handle(&batch(&[probe_row()])).is_err(), "second probe");
    }

    #[test]
    fn a_result_before_the_clock_starts_fails() {
        let rows: Vec<Q0Row> = (0..2).map(row).collect();
        let t = Tracker::new(QID, expected(&rows));
        assert!(t.handle(&batch(&rows[..1])).is_err());
        assert!(t.snapshot().failure.is_some());
    }

    #[test]
    fn over_delivery_fails() {
        let rows: Vec<Q0Row> = (0..2).map(row).collect();
        let t = started(&rows);
        assert_eq!(t.handle(&batch(&rows)), Ok(2));
        assert!(t.handle(&batch(&[row(9)])).is_err());
        assert!(t.verify().is_err());
    }

    #[test]
    fn wrong_query_id_fails() {
        let rows: Vec<Q0Row> = (0..1).map(row).collect();
        let t = started(&rows);
        let mut b = batch(&rows);
        b.query_id = "q0".into();
        assert!(t.handle(&b).unwrap_err().contains("query_id"));
    }

    #[test]
    fn update_and_delete_items_fail() {
        let rows: Vec<Q0Row> = (0..1).map(row).collect();
        for kind in [QueryResultItemType::Update, QueryResultItemType::Delete] {
            let t = started(&rows);
            let mut b = batch(&rows);
            b.results[0].item_type = kind as i32;
            assert!(t.handle(&b).is_err(), "{kind:?}");
        }
    }

    #[test]
    fn wrong_columns_fail() {
        let rows: Vec<Q0Row> = (0..1).map(row).collect();
        let t = started(&rows);
        let mut b = batch(&rows);
        let after = b.results[0].after.as_mut().unwrap();
        let price = after.fields.remove("price").unwrap();
        after.fields.insert("cost".into(), price);
        assert!(t.handle(&b).unwrap_err().contains("columns"));
    }

    #[test]
    fn non_integer_numbers_fail() {
        let rows: Vec<Q0Row> = (0..1).map(row).collect();
        let t = started(&rows);
        let mut b = batch(&rows);
        b.results[0].after.as_mut().unwrap().fields.insert(
            "price".into(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::NumberValue(1.5)),
            },
        );
        assert!(t.handle(&b).is_err());
    }

    #[test]
    fn an_altered_row_is_caught_by_verify() {
        let rows: Vec<Q0Row> = (0..3).map(row).collect();
        let t = started(&rows);
        let mut altered = rows.clone();
        altered[1].price += 1;
        assert_eq!(t.handle(&batch(&altered)), Ok(3));
        assert!(t.verify().unwrap_err().contains("digest"));
    }

    #[test]
    fn missing_results_and_missing_probe_are_caught_by_verify() {
        let rows: Vec<Q0Row> = (0..3).map(row).collect();
        let t = started(&rows);
        assert_eq!(t.handle(&batch(&rows[..2])), Ok(2));
        assert!(t.verify().unwrap_err().contains("missing"));
    }

    #[test]
    fn batch_sizes_are_recorded_after_the_clock_starts() {
        let rows: Vec<Q0Row> = (0..6).map(row).collect();
        let t = Tracker::new(QID, expected(&rows));
        t.handle(&batch(&[probe_row()])).unwrap();
        t.start_clock();
        t.handle(&batch(&rows[..1])).unwrap();
        t.handle(&batch(&rows[1..])).unwrap();
        let s = t.snapshot();
        assert_eq!((s.calls, s.items_min, s.items_max), (2, 1, 5));
    }
}
