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

//! Checks every result the reaction delivers and keeps the running count and
//! digest. Rules (any violation fails the run):
//! - every call carries the expected query id (the query's UUID);
//! - every item is an ADD whose row has exactly the query's columns, each of
//!   the right type;
//! - the probe row may arrive once;
//! - no other row may arrive before the clock starts;
//! - the end marker's row may arrive once;
//! - no more rows than expected may arrive.
//!
//! The run is complete when the end marker's row and every expected row have
//! arrived, in either order: the reaction may deliver results out of order.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use prost_types::{value::Kind, Struct, Value};
use tokio::sync::watch;

pub use crate::digest::{Cell, Digest, Row};
use crate::proto::{QueryResult, QueryResultItemType};
use crate::query::{ColumnType, Query};

const MAX_EXACT: f64 = 9_007_199_254_740_992.0; // 2^53

/// What one run must receive.
#[derive(Debug, Clone, PartialEq)]
pub struct Expected {
    pub query: Query,
    /// Expected result rows, excluding the probe's and the end marker's.
    pub results: u64,
    pub digest: Digest,
    pub probe_row: Row,
    pub end_row: Row,
}

#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub probe_received: u32,
    pub marker_received: u32,
    pub received: Digest,
    /// When the expected number of rows was reached.
    pub completed_at: Option<Instant>,
    pub completed_at_ns: Option<u64>,
    /// When the end marker's row arrived.
    pub marker_at: Option<Instant>,
    pub marker_at_ns: Option<u64>,
    pub failure: Option<String>,
    pub calls: u64,
    pub items_min: u64,
    pub items_max: u64,
    pub items_total: u64,
}

impl Snapshot {
    /// Every expected row and the end marker's row have arrived.
    pub fn done(&self, expected_results: u64) -> bool {
        self.marker_received == 1 && self.received.count == expected_results
    }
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

    pub fn expected(&self) -> &Expected {
        &self.expected
    }

    /// From now on, rows count toward the run.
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

    /// The final verdict: no rule was broken, the end marker arrived, and the
    /// received rows match the expected count and digest exactly.
    pub fn verify(&self) -> Result<(), String> {
        let s = self.snapshot();
        if let Some(failure) = s.failure {
            return Err(failure);
        }
        let expected = &self.expected;
        let q = expected.query;
        if s.received.count < expected.results {
            return Err(format!(
                "missing {} of {} {q} results",
                expected.results - s.received.count,
                expected.results
            ));
        }
        if s.received != expected.digest {
            return Err(format!(
                "digest mismatch: received sum {:#018x}, expected {:#018x}",
                s.received.sum, expected.digest.sum
            ));
        }
        if s.marker_received != 1 {
            return Err("the end marker's result never arrived".into());
        }
        Ok(())
    }

    fn apply(&self, state: &mut State, result: &QueryResult) -> Result<u32, String> {
        if let Some(failure) = &state.snapshot.failure {
            return Err(failure.clone());
        }
        let q = self.expected.query;
        if result.query_id != self.query_id {
            return Err(format!(
                "unexpected query_id {:?} (expected {:?})",
                result.query_id, self.query_id
            ));
        }
        for item in &result.results {
            if item.item_type != QueryResultItemType::Add as i32 {
                return Err(format!(
                    "unexpected result item type {} (only ADD is valid for {q})",
                    item.item_type
                ));
            }
            let after = item
                .after
                .as_ref()
                .ok_or("an ADD item has no `after` row")?;
            let row = parse_row(q, after)?;
            let snapshot = &mut state.snapshot;
            if row == self.expected.probe_row {
                snapshot.probe_received += 1;
                if snapshot.probe_received > 1 {
                    return Err("the probe result arrived more than once".into());
                }
                continue;
            }
            if !state.timed {
                return Err(format!("a {q} result arrived before the clock started"));
            }
            if row == self.expected.end_row {
                snapshot.marker_received += 1;
                if snapshot.marker_received > 1 {
                    return Err("the end marker's result arrived more than once".into());
                }
                snapshot.marker_at = Some(Instant::now());
                snapshot.marker_at_ns = Some(now_ns());
                continue;
            }
            snapshot.received.add(row.hash());
            if snapshot.received.count > self.expected.results {
                return Err(format!(
                    "more {q} results than expected ({})",
                    self.expected.results
                ));
            }
            if snapshot.received.count == self.expected.results {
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

/// A row as the reaction delivers it in `QueryResultItem.after`.
pub fn row_struct(query: Query, row: &Row) -> Struct {
    let fields = query
        .columns()
        .iter()
        .zip(&row.0)
        .map(|((name, _), cell)| {
            let kind = match cell {
                Cell::Int(n) => Kind::NumberValue(*n as f64),
                Cell::Float(f) => Kind::NumberValue(*f),
                Cell::Text(s) => Kind::StringValue(s.clone()),
            };
            (name.to_string(), Value { kind: Some(kind) })
        })
        .collect::<BTreeMap<_, _>>();
    Struct { fields }
}

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn parse_row(query: Query, s: &Struct) -> Result<Row, String> {
    let columns = query.columns();
    if s.fields.len() != columns.len() || columns.iter().any(|(c, _)| !s.fields.contains_key(*c)) {
        let got: Vec<&String> = s.fields.keys().collect();
        let want: Vec<&str> = columns.iter().map(|(c, _)| *c).collect();
        return Err(format!(
            "unexpected {query} columns {got:?} (expected {want:?})"
        ));
    }
    columns
        .iter()
        .map(|(name, ty)| {
            let kind = &s.fields[*name].kind;
            match (ty, kind) {
                (ColumnType::Int, Some(Kind::NumberValue(v)))
                    if v.is_finite() && v.fract() == 0.0 && v.abs() <= MAX_EXACT =>
                {
                    Ok(Cell::Int(*v as i64))
                }
                (ColumnType::Float, Some(Kind::NumberValue(v))) if v.is_finite() => {
                    Ok(Cell::Float(*v))
                }
                (ColumnType::Text, Some(Kind::StringValue(v))) => Ok(Cell::Text(v.clone())),
                (ty, other) => Err(format!(
                    "{query} column {name} is not {}: {other:?}",
                    match ty {
                        ColumnType::Int => "a whole number",
                        ColumnType::Float => "a finite number",
                        ColumnType::Text => "a string",
                    }
                )),
            }
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{QueryResult, QueryResultItem, QueryResultItemType};

    const QID: &str = "4f5d3a9e-0000-5000-8000-000000000000";

    fn row(n: i64) -> Row {
        Row(vec![
            Cell::Int(1000 + n),
            Cell::Int(2001),
            Cell::Int(100 + n),
            Cell::Int(1_436_918_400_000),
            Cell::Text(format!("x{n}")),
        ])
    }

    fn expected_for(query: Query, rows: &[Row]) -> Expected {
        let mut digest = Digest::default();
        for r in rows {
            digest.add(r.hash());
        }
        Expected {
            query,
            results: rows.len() as u64,
            digest,
            probe_row: query.probe().row,
            end_row: query.end_marker(9).row,
        }
    }

    fn batch_for(query: Query, rows: &[Row]) -> QueryResult {
        QueryResult {
            query_id: QID.into(),
            results: rows
                .iter()
                .map(|r| QueryResultItem {
                    item_type: QueryResultItemType::Add as i32,
                    after: Some(row_struct(query, r)),
                    ..Default::default()
                })
                .collect(),
            timestamp: None,
        }
    }

    fn batch(rows: &[Row]) -> QueryResult {
        batch_for(Query::Q0, rows)
    }

    fn probe() -> Row {
        Query::Q0.probe().row
    }

    fn end() -> Row {
        Query::Q0.end_marker(9).row
    }

    fn started(rows: &[Row]) -> Tracker {
        let t = Tracker::new(QID, expected_for(Query::Q0, rows));
        t.start_clock();
        t
    }

    #[test]
    fn completion_needs_every_row_and_the_end_marker() {
        let rows: Vec<Row> = (0..5).map(row).collect();
        let t = started(&rows);
        assert_eq!(t.handle(&batch(&rows[..3])), Ok(3));
        assert_eq!(t.handle(&batch(&rows[3..])), Ok(2));
        let s = t.snapshot();
        assert_eq!(s.received.count, 5);
        assert!(s.completed_at_ns.is_some());
        assert!(!s.done(5), "the end marker has not arrived");
        assert!(t.verify().unwrap_err().contains("end marker"));
        assert_eq!(t.handle(&batch(&[end()])), Ok(1));
        assert!(t.snapshot().done(5));
        assert_eq!(t.verify(), Ok(()));
    }

    #[test]
    fn the_end_marker_may_arrive_before_the_last_rows() {
        let rows: Vec<Row> = (0..3).map(row).collect();
        let t = started(&rows);
        let mut first = rows[..1].to_vec();
        first.push(end());
        assert_eq!(t.handle(&batch(&first)), Ok(2));
        let s = t.snapshot();
        assert_eq!((s.marker_received, s.received.count), (1, 1));
        assert!(!s.done(3));
        assert_eq!(t.handle(&batch(&rows[1..])), Ok(2));
        assert!(t.snapshot().done(3));
        assert_eq!(t.verify(), Ok(()));
    }

    #[test]
    fn the_end_marker_before_the_clock_or_twice_fails() {
        let rows: Vec<Row> = (0..2).map(row).collect();
        let early = Tracker::new(QID, expected_for(Query::Q0, &rows));
        assert!(early.handle(&batch(&[end()])).unwrap_err().contains("clock"));

        let twice = started(&rows);
        assert_eq!(twice.handle(&batch(&[end()])), Ok(1));
        assert!(twice.handle(&batch(&[end()])).unwrap_err().contains("more than once"));
    }

    #[test]
    fn handle_acknowledges_every_item_in_the_call() {
        let rows: Vec<Row> = (0..3).map(row).collect();
        let t = started(&rows);
        assert_eq!(t.handle(&batch(&rows)), Ok(3));
    }

    #[test]
    fn probe_is_recognised_before_the_clock_and_not_counted() {
        let rows: Vec<Row> = (0..2).map(row).collect();
        let t = Tracker::new(QID, expected_for(Query::Q0, &rows));
        assert_eq!(t.handle(&batch(&[probe()])), Ok(1));
        let s = t.snapshot();
        assert_eq!(s.probe_received, 1);
        assert_eq!(s.received.count, 0);
        assert!(t.handle(&batch(&[probe()])).is_err(), "second probe");
    }

    #[test]
    fn a_result_before_the_clock_starts_fails() {
        let rows: Vec<Row> = (0..2).map(row).collect();
        let t = Tracker::new(QID, expected_for(Query::Q0, &rows));
        assert!(t.handle(&batch(&rows[..1])).is_err());
        assert!(t.snapshot().failure.is_some());
    }

    #[test]
    fn over_delivery_fails() {
        let rows: Vec<Row> = (0..2).map(row).collect();
        let t = started(&rows);
        assert_eq!(t.handle(&batch(&rows)), Ok(2));
        assert!(t.handle(&batch(&[row(9)])).is_err());
        assert!(t.verify().is_err());
    }

    #[test]
    fn wrong_query_id_fails() {
        let rows: Vec<Row> = (0..1).map(row).collect();
        let t = started(&rows);
        let mut b = batch(&rows);
        b.query_id = "q0".into();
        assert!(t.handle(&b).unwrap_err().contains("query_id"));
    }

    #[test]
    fn update_and_delete_items_fail() {
        let rows: Vec<Row> = (0..1).map(row).collect();
        for kind in [QueryResultItemType::Update, QueryResultItemType::Delete] {
            let t = started(&rows);
            let mut b = batch(&rows);
            b.results[0].item_type = kind as i32;
            assert!(t.handle(&b).is_err(), "{kind:?}");
        }
    }

    #[test]
    fn wrong_columns_fail() {
        let rows: Vec<Row> = (0..1).map(row).collect();
        let t = started(&rows);
        let mut b = batch(&rows);
        let after = b.results[0].after.as_mut().unwrap();
        let price = after.fields.remove("price").unwrap();
        after.fields.insert("cost".into(), price);
        assert!(t.handle(&b).unwrap_err().contains("columns"));
    }

    #[test]
    fn each_column_must_have_its_type() {
        let number = |v: f64| Value {
            kind: Some(Kind::NumberValue(v)),
        };
        // q0's price must be a whole number.
        let rows: Vec<Row> = (0..1).map(row).collect();
        let t = started(&rows);
        let mut b = batch(&rows);
        b.results[0].after.as_mut().unwrap().fields.insert("price".into(), number(1.5));
        assert!(t.handle(&b).unwrap_err().contains("whole number"));

        // q1's price may be fractional; q3's name must be a string.
        let q1_row = Row(vec![
            Cell::Int(1000),
            Cell::Int(2001),
            Cell::Float(0.908 * 3.0),
            Cell::Int(7),
            Cell::Text("x".into()),
        ]);
        let t = Tracker::new(QID, expected_for(Query::Q1, std::slice::from_ref(&q1_row)));
        t.start_clock();
        assert_eq!(t.handle(&batch_for(Query::Q1, &[q1_row])), Ok(1));

        let q3_row = Row(vec![
            Cell::Text("n".into()),
            Cell::Text("c".into()),
            Cell::Text("OR".into()),
            Cell::Int(2000),
        ]);
        let t = Tracker::new(QID, expected_for(Query::Q3, std::slice::from_ref(&q3_row)));
        t.start_clock();
        let mut b = batch_for(Query::Q3, &[q3_row]);
        b.results[0].after.as_mut().unwrap().fields.insert("name".into(), number(1.0));
        assert!(t.handle(&b).unwrap_err().contains("string"));
    }

    #[test]
    fn an_altered_row_is_caught_by_verify() {
        let rows: Vec<Row> = (0..3).map(row).collect();
        let t = started(&rows);
        let mut altered = rows.clone();
        altered[1].0[2] = Cell::Int(999);
        altered.push(end());
        assert_eq!(t.handle(&batch(&altered)), Ok(4));
        assert!(t.verify().unwrap_err().contains("digest"));
    }

    #[test]
    fn missing_results_are_caught_by_verify() {
        let rows: Vec<Row> = (0..3).map(row).collect();
        let t = started(&rows);
        assert_eq!(t.handle(&batch(&rows[..2])), Ok(2));
        assert!(t.verify().unwrap_err().contains("missing"));
    }

    #[test]
    fn batch_sizes_are_recorded_after_the_clock_starts() {
        let rows: Vec<Row> = (0..6).map(row).collect();
        let t = Tracker::new(QID, expected_for(Query::Q0, &rows));
        t.handle(&batch(&[probe()])).unwrap();
        t.start_clock();
        t.handle(&batch(&rows[..1])).unwrap();
        t.handle(&batch(&rows[1..])).unwrap();
        let s = t.snapshot();
        assert_eq!((s.calls, s.items_min, s.items_max), (2, 1, 5));
    }
}
