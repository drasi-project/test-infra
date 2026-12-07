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

//! The crate's own SplitMix64 random number generator, the algorithm behind
//! Java's `SplittableRandom`. Owning it means generated datasets never change
//! when a dependency is updated.

const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
const TABLES_STREAM: u64 = 0x5441_424C_4553_0001;

/// The SplitMix64 output finalizer.
pub fn mix64(z: u64) -> u64 {
    let z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[derive(Debug, Clone)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// The independent stream that draws every value of one event.
    pub fn for_event(seed: u64, event_id: u64) -> Self {
        Self::new(mix64(seed ^ mix64(event_id)))
    }

    /// The stream that builds the shared lookup tables.
    pub fn for_tables(seed: u64) -> Self {
        Self::new(mix64(seed ^ TABLES_STREAM))
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(GOLDEN_GAMMA);
        mix64(self.state)
    }

    /// A uniform value in `0..bound`, using Lemire's multiply-shift method
    /// with rejection so that no value is favoured.
    pub fn next_below(&mut self, bound: u64) -> u64 {
        assert!(bound > 0, "next_below requires a positive bound");
        let mut product = u128::from(self.next_u64()) * u128::from(bound);
        if (product as u64) < bound {
            let threshold = bound.wrapping_neg() % bound;
            while (product as u64) < threshold {
                product = u128::from(self.next_u64()) * u128::from(bound);
            }
        }
        (product >> 64) as u64
    }

    /// A uniform value in `[0, 1)` built from the top 53 bits.
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_reference_splitmix64_outputs() {
        let mut r = SplitMix64::new(0);
        assert_eq!(r.next_u64(), 0xe220_a839_7b1d_cdaf);
        assert_eq!(r.next_u64(), 0x6e78_9e6a_a1b9_65f4);
        assert_eq!(r.next_u64(), 0x06c4_5d18_8009_454f);
    }

    #[test]
    fn next_below_is_in_range_and_roughly_uniform() {
        let mut r = SplitMix64::new(42);
        let mut buckets = [0u32; 10];
        for _ in 0..100_000 {
            let v = r.next_below(10);
            assert!(v < 10, "next_below(10) returned {v}");
            buckets[v as usize] += 1;
        }
        for (value, count) in buckets.iter().enumerate() {
            assert!(
                (9_000..=11_000).contains(count),
                "value {value} drawn {count} times"
            );
        }
    }

    #[test]
    fn next_f64_is_in_unit_interval() {
        let mut r = SplitMix64::new(7);
        for _ in 0..10_000 {
            let x = r.next_f64();
            assert!((0.0..1.0).contains(&x), "next_f64 returned {x}");
        }
    }

    #[test]
    fn event_streams_differ_by_seed_and_event() {
        let a = SplitMix64::for_event(0, 1).next_u64();
        assert_ne!(a, SplitMix64::for_event(0, 2).next_u64());
        assert_ne!(a, SplitMix64::for_event(1, 1).next_u64());
        assert_eq!(a, SplitMix64::for_event(0, 1).next_u64());
    }
}
