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

//! Order-independent fingerprint of q0's result rows: the count plus the
//! wrapping sum of each row's 64-bit hash. It catches missing, extra and
//! altered rows at any size in constant memory.

use nexmark_generator::rng::mix64;
use serde::Serialize;

/// One q0 result row: `auction, bidder, price, dateTime, extra`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Q0Row {
    pub auction: u64,
    pub bidder: u64,
    pub price: u64,
    pub date_time: u64,
    pub extra: String,
}

impl Q0Row {
    /// FNV-1a over the fields in column order (numbers as little-endian u64,
    /// the string length-prefixed), then the SplitMix64 finalizer so the sum
    /// of many hashes stays well spread.
    pub fn hash(&self) -> u64 {
        let mut h = Fnv1a::new();
        for n in [self.auction, self.bidder, self.price, self.date_time] {
            h.write(&n.to_le_bytes());
        }
        h.write(&(self.extra.len() as u64).to_le_bytes());
        h.write(self.extra.as_bytes());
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
        self.count += 1;
        self.sum = self.sum.wrapping_add(hash);
    }

    pub fn merge(&mut self, other: Digest) {
        self.count += other.count;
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

    fn row(auction: u64, price: u64, extra: &str) -> Q0Row {
        Q0Row {
            auction,
            bidder: 2001,
            price,
            date_time: 1_436_918_400_000,
            extra: extra.to_string(),
        }
    }

    fn digest_of(rows: &[Q0Row]) -> Digest {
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
    fn changing_any_field_changes_the_hash() {
        let base = row(1000, 512, "xyz");
        let variants = [
            Q0Row {
                auction: 1001,
                ..base.clone()
            },
            Q0Row {
                bidder: 2002,
                ..base.clone()
            },
            Q0Row {
                price: 513,
                ..base.clone()
            },
            Q0Row {
                date_time: base.date_time + 1,
                ..base.clone()
            },
            Q0Row {
                extra: "xya".into(),
                ..base.clone()
            },
        ];
        for v in &variants {
            assert_ne!(v.hash(), base.hash(), "{v:?}");
        }
        assert_eq!(base.hash(), row(1000, 512, "xyz").hash());
    }

    #[test]
    fn field_boundaries_are_unambiguous() {
        // Same bytes split differently between fields must not collide.
        let a = Q0Row {
            extra: "ab".into(),
            ..row(1, 1, "")
        };
        let b = Q0Row {
            extra: "a".into(),
            ..row(1, 1, "")
        };
        assert_ne!(a.hash(), b.hash());
    }

    #[test]
    fn a_duplicated_row_changes_the_digest() {
        let rows = vec![row(1000, 1, "a"), row(1001, 2, "b")];
        let mut duplicated = rows.clone();
        duplicated.push(rows[0].clone());
        assert_ne!(digest_of(&rows), digest_of(&duplicated));
    }

    #[test]
    fn merge_equals_adding_every_row() {
        let rows = vec![row(1000, 1, "a"), row(1001, 2, "b"), row(1002, 3, "c")];
        let mut merged = digest_of(&rows[..1]);
        merged.merge(digest_of(&rows[1..]));
        assert_eq!(merged, digest_of(&rows));
    }
}
