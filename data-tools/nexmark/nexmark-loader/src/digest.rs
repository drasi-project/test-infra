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

//! Result rows and their order-independent fingerprint: the count plus the
//! wrapping sum of each row's 64-bit hash. It catches missing, extra and
//! altered rows at any size in constant memory. Rows can also be removed, so
//! the digest can follow a result set that is updated in any order.

use nexmark_generator::rng::mix64;
use serde::Serialize;

/// One typed value of a result row.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Int(i64),
    Float(f64),
    Text(String),
}

/// One result row, its values in the query's column order.
#[derive(Debug, Clone, PartialEq)]
pub struct Row(pub Vec<Cell>);

impl Row {
    /// FNV-1a over the values in column order, then the SplitMix64 finalizer so
    /// the sum of many hashes stays well spread. Each value is written with a
    /// type tag (so `1` and `1.0` differ); integers and float bit patterns as
    /// little-endian u64, strings length-prefixed.
    pub fn hash(&self) -> u64 {
        let mut h = Fnv1a::new();
        for cell in &self.0 {
            match cell {
                Cell::Int(n) => {
                    h.write(&[1]);
                    h.write(&n.to_le_bytes());
                }
                Cell::Float(f) => {
                    h.write(&[2]);
                    h.write(&f.to_bits().to_le_bytes());
                }
                Cell::Text(s) => {
                    h.write(&[3]);
                    h.write(&(s.len() as u64).to_le_bytes());
                    h.write(s.as_bytes());
                }
            }
        }
        mix64(h.0)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Digest {
    pub count: u64,
    pub sum: u64,
}

impl Digest {
    pub fn add(&mut self, hash: u64) {
        self.count = self.count.wrapping_add(1);
        self.sum = self.sum.wrapping_add(hash);
    }

    /// Takes a row out again. Wrapping, so a removal delivered before its add
    /// still nets out.
    pub fn remove(&mut self, hash: u64) {
        self.count = self.count.wrapping_sub(1);
        self.sum = self.sum.wrapping_sub(hash);
    }

    pub fn merge(&mut self, other: Digest) {
        self.count = self.count.wrapping_add(other.count);
        self.sum = self.sum.wrapping_add(other.sum);
    }
}

struct Fnv1a(u64);

impl Fnv1a {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 = (self.0 ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(auction: i64, price: i64, extra: &str) -> Row {
        Row(vec![
            Cell::Int(auction),
            Cell::Int(2001),
            Cell::Int(price),
            Cell::Int(1_436_918_400_000),
            Cell::Text(extra.to_string()),
        ])
    }

    fn digest_of(rows: &[Row]) -> Digest {
        let mut d = Digest::default();
        for r in rows {
            d.add(r.hash());
        }
        d
    }

    #[test]
    fn order_does_not_change_the_digest() {
        let rows = vec![row(1000, 1, "a"), row(1001, 2, "b"), row(1002, 3, "c")];
        let mut reversed = rows.clone();
        reversed.reverse();
        assert_eq!(digest_of(&rows), digest_of(&reversed));
        assert_eq!(digest_of(&rows).count, 3);
    }

    #[test]
    fn changing_any_value_changes_the_hash() {
        let base = row(1000, 512, "xyz");
        for i in 0..base.0.len() {
            let mut v = base.clone();
            v.0[i] = match &v.0[i] {
                Cell::Int(n) => Cell::Int(n + 1),
                Cell::Float(f) => Cell::Float(f + 1.0),
                Cell::Text(s) => Cell::Text(format!("{s}!")),
            };
            assert_ne!(v.hash(), base.hash(), "column {i}");
        }
        assert_eq!(base.hash(), row(1000, 512, "xyz").hash());
    }

    #[test]
    fn value_types_and_boundaries_are_unambiguous() {
        assert_ne!(
            Row(vec![Cell::Int(1)]).hash(),
            Row(vec![Cell::Float(1.0)]).hash()
        );
        let split = |a: &str, b: &str| Row(vec![Cell::Text(a.into()), Cell::Text(b.into())]);
        assert_ne!(split("ab", "").hash(), split("a", "b").hash());
        // The smallest float difference changes the hash.
        let x = 0.908_f64 * 140.0;
        assert_ne!(
            Row(vec![Cell::Float(x)]).hash(),
            Row(vec![Cell::Float(f64::from_bits(x.to_bits() + 1))]).hash()
        );
    }

    #[test]
    fn a_duplicated_row_changes_the_digest() {
        let rows = vec![row(1000, 1, "a"), row(1001, 2, "b")];
        let mut duplicated = rows.clone();
        duplicated.push(rows[0].clone());
        assert_ne!(digest_of(&rows), digest_of(&duplicated));
    }

    #[test]
    fn removals_net_out_in_any_order() {
        let (a, b, c) = (row(1000, 1, "a"), row(1001, 2, "b"), row(1002, 3, "c"));
        let mut d = Digest::default();
        // b's removal arrives before its add.
        d.add(a.hash());
        d.remove(b.hash());
        d.add(c.hash());
        d.add(b.hash());
        assert_eq!(d, digest_of(&[a, c]));
    }

    #[test]
    fn merge_equals_adding_every_row() {
        let rows = vec![row(1000, 1, "a"), row(1001, 2, "b"), row(1002, 3, "c")];
        let mut merged = digest_of(&rows[..1]);
        merged.merge(digest_of(&rows[1..]));
        assert_eq!(merged, digest_of(&rows));
    }
}
