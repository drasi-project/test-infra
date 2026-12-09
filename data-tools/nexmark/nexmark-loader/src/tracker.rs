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

//! Checks every result the reaction delivers and keeps the digest of the
//! query's current result set. Rules (any violation fails the run):
//! - every call carries the expected query id (the query's UUID);
//! - every row has exactly the query's columns, each of the right type;
//! - queries that only add rows (q0–q3, q8) receive only ADD items, and never
//!   more rows than expected;
//! - for queries whose rows change (q4), every item carries the row's
//!   `row_signature`, its group's stable identity. ADD and UPDATE set that
//!   group's row and DELETE removes it, so the live result set is keyed by
//!   signature as Drasi's own result index is. `before` isn't used: Drasi sends
//!   a new aggregate group as an UPDATE from a default row that was never
//!   added. An item older (by `sequence`) than the group's current row is
//!   ignored;
//! - the probe row may arrive once; no other row may arrive before the clock
//!   starts;
//! - the end marker's row may arrive once, and probe and end-marker rows are
//!   never deleted.
//!
//! The run is complete when the end marker's row has arrived and the result
//! set is the expected one: every expected row has arrived (rows only added),
//! or the live result set equals the answer key (rows that change).

use std::collections::{BTreeMap, HashMap};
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
    /// The result set received so far (live, for queries whose rows change).
    pub received: Digest,
    /// When the result set last became the expected one: the expected number
    /// of rows (rows only added) or the answer key (rows that change).
    pub completed_at: Option<Instant>,
    /// When the end marker's row arrived.
    pub marker_at: Option<Instant>,
    pub failure: Option<String>,
    pub calls: u64,
    pub items_min: u64,
    pub items_max: u64,
    pub items_total: u64,
}

impl Snapshot {
    /// The end marker's row has arrived and the result set is complete.
    pub fn done(&self, expected: &Expected) -> bool {
        self.marker_received == 1
            && if expected.query.changes_results() {
                self.received == expected.digest
            } else {
                self.received.count == expected.results
            }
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
    /// Rows that change: each group's current row by `row_signature`, with the
    /// `sequence` of the item that set it.
    live: HashMap<u64, (u64, Row)>,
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
        if q.changes_results() && s.received != expected.digest {
            return Err(format!(
                "the {q} result set doesn't match the answer key: {} rows (expected {}), \
                 digest sum {:#018x} (expected {:#018x})",
                s.received.count as i64, expected.results, s.received.sum, expected.digest.sum
            ));
        }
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
        let changing = q.changes_results();
        let matched_before = state.snapshot.received == self.expected.digest;
        for item in &result.results {
            let row = |side: &Option<Struct>, name: &str| -> Result<Row, String> {
                parse_row(
                    q,
                    side.as_ref()
                        .ok_or(format!("an item has no `{name}` row"))?,
                )
            };
            let kind = QueryResultItemType::try_from(item.item_type);
            match kind {
                Ok(QueryResultItemType::Add) if !changing => {
                    self.add_row(state, row(&item.after, "after")?)?
                }
                Ok(QueryResultItemType::Add | QueryResultItemType::Update) if changing => {
                    let after = row(&item.after, "after")?;
                    self.set_row(state, item.row_signature, item.sequence, after)?
                }
                Ok(QueryResultItemType::Delete) if changing => {
                    let before = row(&item.before, "before")?;
                    self.delete_row(state, item.row_signature, item.sequence, before)?
                }
                _ => {
                    return Err(format!(
                        "unexpected result item type {} for {q} (it {})",
                        item.item_type,
                        if changing {
                            "accepts ADD, UPDATE and DELETE"
                        } else {
                            "only adds rows"
                        }
                    ))
                }
            }
        }
        let snapshot = &mut state.snapshot;
        if changing && !matched_before && snapshot.received == self.expected.digest {
            snapshot.completed_at = Some(Instant::now());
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

    fn add_row(&self, state: &mut State, row: Row) -> Result<(), String> {
        let q = self.expected.query;
        let snapshot = &mut state.snapshot;
        if row == self.expected.probe_row {
            snapshot.probe_received += 1;
            if snapshot.probe_received > 1 {
                return Err("the probe result arrived more than once".into());
            }
            return Ok(());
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
            return Ok(());
        }
        snapshot.received.add(row.hash());
        if !q.changes_results() {
            if snapshot.received.count > self.expected.results {
                return Err(format!(
                    "more {q} results than expected ({})",
                    self.expected.results
                ));
            }
            if snapshot.received.count == self.expected.results {
                snapshot.completed_at = Some(Instant::now());
            }
        }
        Ok(())
    }

    /// Rows that change: sets the row of the group `signature`.
    fn set_row(
        &self,
        state: &mut State,
        signature: u64,
        sequence: u64,
        row: Row,
    ) -> Result<(), String> {
        let q = self.expected.query;
        if row == self.expected.probe_row || row == self.expected.end_row {
            return self.add_row(state, row);
        }
        if !state.timed {
            return Err(format!("a {q} result arrived before the clock started"));
        }
        if signature == 0 {
            return Err(format!("a {q} result item has no row_signature"));
        }
        let received = &mut state.snapshot.received;
        match state.live.get(&signature) {
            Some((current, _)) if sequence < *current => return Ok(()),
            Some((_, old)) => received.remove(old.hash()),
            None => {}
        }
        received.add(row.hash());
        state.live.insert(signature, (sequence, row));
        Ok(())
    }

    /// Rows that change: removes the row of the group `signature`.
    fn delete_row(
        &self,
        state: &mut State,
        signature: u64,
        sequence: u64,
        row: Row,
    ) -> Result<(), String> {
        let q = self.expected.query;
        if row == self.expected.probe_row || row == self.expected.end_row {
            return Err(format!("a {q} probe or end-marker row was deleted"));
        }
        if !state.timed {
            return Err(format!("a {q} result changed before the clock started"));
        }
        match state.live.get(&signature) {
            None => Err(format!("a deleted {q} row was never added")),
            Some((current, _)) if sequence < *current => Ok(()),
            Some(_) => {
                let (_, old) = state.live.remove(&signature).expect("present");
                state.snapshot.received.remove(old.hash());
                Ok(())
            }
        }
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
        assert!(s.completed_at.is_some());
        assert!(!s.done(t.expected()), "the end marker has not arrived");
        assert!(t.verify().unwrap_err().contains("end marker"));
        assert_eq!(t.handle(&batch(&[end()])), Ok(1));
        assert!(t.snapshot().done(t.expected()));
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
        assert!(!s.done(t.expected()));
        assert_eq!(t.handle(&batch(&rows[1..])), Ok(2));
        assert!(t.snapshot().done(t.expected()));
        assert_eq!(t.verify(), Ok(()));
    }

    #[test]
    fn the_end_marker_before_the_clock_or_twice_fails() {
        let rows: Vec<Row> = (0..2).map(row).collect();
        let early = Tracker::new(QID, expected_for(Query::Q0, &rows));
        assert!(early
            .handle(&batch(&[end()]))
            .unwrap_err()
            .contains("clock"));

        let twice = started(&rows);
        assert_eq!(twice.handle(&batch(&[end()])), Ok(1));
        assert!(twice
            .handle(&batch(&[end()]))
            .unwrap_err()
            .contains("more than once"));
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
            let err = t.handle(&b).unwrap_err();
            assert!(err.contains("only adds rows"), "{kind:?}: {err}");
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
        b.results[0]
            .after
            .as_mut()
            .unwrap()
            .fields
            .insert("price".into(), number(1.5));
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
        b.results[0]
            .after
            .as_mut()
            .unwrap()
            .fields
            .insert("name".into(), number(1.0));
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

    fn q4_row(category: i64, average: i64) -> Row {
        Row(vec![Cell::Int(category), Cell::Int(average)])
    }

    /// An item for group `signature`, as the reaction sends q4's changes.
    fn item(
        kind: QueryResultItemType,
        signature: u64,
        sequence: u64,
        before: Option<&Row>,
        after: Option<&Row>,
    ) -> QueryResultItem {
        QueryResultItem {
            item_type: kind as i32,
            row_signature: signature,
            sequence,
            before: before.map(|r| row_struct(Query::Q4, r)),
            after: after.map(|r| row_struct(Query::Q4, r)),
            ..Default::default()
        }
    }

    fn call(items: Vec<QueryResultItem>) -> QueryResult {
        QueryResult {
            query_id: QID.into(),
            results: items,
            timestamp: None,
        }
    }

    /// A q4 tracker expecting categories 10 → 7 and 11 → 3, clock started.
    fn q4_tracker() -> Tracker {
        let t = Tracker::new(
            QID,
            expected_for(Query::Q4, &[q4_row(10, 7), q4_row(11, 3)]),
        );
        t.start_clock();
        t
    }

    fn end_q4() -> Row {
        Query::Q4.end_marker(9).row
    }

    #[test]
    fn changing_results_follow_each_groups_signature() {
        use QueryResultItemType::{Delete, Update};
        let t = q4_tracker();
        let calls = [
            // A new group arrives as an UPDATE from a default row that was
            // never added; `before` must be ignored.
            vec![
                item(Update, 10, 1, Some(&q4_row(10, 0)), Some(&q4_row(10, 5))),
                item(Update, 12, 1, Some(&q4_row(12, 0)), Some(&q4_row(12, 1))),
            ],
            vec![
                item(Update, 10, 2, Some(&q4_row(10, 5)), Some(&q4_row(10, 6))),
                item(Delete, 12, 2, Some(&q4_row(12, 1)), None),
            ],
            vec![item(Update, 2, 3, Some(&q4_row(2, 0)), Some(&end_q4()))],
            vec![item(
                Update,
                10,
                4,
                Some(&q4_row(10, 6)),
                Some(&q4_row(10, 7)),
            )],
        ];
        for c in calls {
            t.handle(&call(c)).unwrap();
            assert!(!t.snapshot().done(t.expected()));
        }
        t.handle(&call(vec![item(
            Update,
            11,
            5,
            Some(&q4_row(11, 0)),
            Some(&q4_row(11, 3)),
        )]))
        .unwrap();
        let s = t.snapshot();
        assert_eq!(s.received.count, 2);
        assert!(s.done(t.expected()));
        assert!(s.completed_at.is_some());
        assert_eq!(t.verify(), Ok(()));
    }

    #[test]
    fn an_older_change_to_a_group_is_ignored() {
        use QueryResultItemType::Update;
        let t = q4_tracker();
        t.handle(&call(vec![item(Update, 10, 9, None, Some(&q4_row(10, 7)))]))
            .unwrap();
        t.handle(&call(vec![item(Update, 10, 4, None, Some(&q4_row(10, 5)))]))
            .unwrap();
        t.handle(&call(vec![item(Update, 11, 9, None, Some(&q4_row(11, 3)))]))
            .unwrap();
        t.handle(&call(vec![item(Update, 2, 9, None, Some(&end_q4()))]))
            .unwrap();
        assert!(t.snapshot().done(t.expected()));
        assert_eq!(t.verify(), Ok(()));
    }

    #[test]
    fn a_wrong_final_value_fails_verify() {
        use QueryResultItemType::Update;
        let t = q4_tracker();
        for (sig, r) in [(10, q4_row(10, 8)), (11, q4_row(11, 3)), (2, end_q4())] {
            t.handle(&call(vec![item(Update, sig, 1, None, Some(&r))]))
                .unwrap();
        }
        assert!(!t.snapshot().done(t.expected()));
        assert!(t.verify().unwrap_err().contains("answer key"));
    }

    #[test]
    fn invalid_changes_fail() {
        use QueryResultItemType::{Delete, Update};
        let t = q4_tracker();
        t.handle(&call(vec![item(Update, 2, 1, None, Some(&end_q4()))]))
            .unwrap();
        let err = t
            .handle(&call(vec![item(Delete, 2, 2, Some(&end_q4()), None)]))
            .unwrap_err();
        assert!(err.contains("end-marker"), "{err}");

        let t = q4_tracker();
        let err = t
            .handle(&call(vec![item(Delete, 10, 1, Some(&q4_row(10, 1)), None)]))
            .unwrap_err();
        assert!(err.contains("never added"), "{err}");

        let t = q4_tracker();
        let err = t
            .handle(&call(vec![item(Update, 0, 1, None, Some(&q4_row(10, 1)))]))
            .unwrap_err();
        assert!(err.contains("row_signature"), "{err}");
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
