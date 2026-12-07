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

//! Random text, ported from nexmark/nexmark `StringsGenerator.java` and the
//! URL builder in `BidGenerator.java`.

use crate::config::MIN_STRING_LENGTH;
use crate::rng::SplitMix64;

/// Upstream `nextString`: 3 to `max_length - 1` characters, each `special`
/// with probability 1/13 and otherwise a lowercase letter, then trimmed of
/// spaces.
pub fn next_string(rng: &mut SplitMix64, max_length: usize, special: char) -> String {
    let min = MIN_STRING_LENGTH as usize;
    let len = min + rng.next_below((max_length - min) as u64) as usize;
    let mut s = String::with_capacity(len);
    for _ in 0..len {
        if rng.next_below(13) == 0 {
            s.push(special);
        } else {
            s.push(random_letter(rng));
        }
    }
    s.trim_matches(' ').to_string()
}

/// Upstream `nextExactString`: a slice of the shared pool when short enough,
/// otherwise fresh lowercase letters.
pub fn next_exact_string(pool: &str, rng: &mut SplitMix64, length: usize) -> String {
    if length < pool.len() / 2 {
        let offset = rng.next_below((pool.len() - length) as u64) as usize;
        pool[offset..offset + length].to_string()
    } else {
        random_letters(rng, length)
    }
}

/// Upstream `nextExtra`: padding that brings an event's size to
/// `desired_average_size` on average, varying by ±20%.
pub fn next_extra(
    pool: &str,
    rng: &mut SplitMix64,
    current_size: usize,
    desired_average_size: usize,
) -> String {
    if current_size > desired_average_size {
        return String::new();
    }
    let desired = desired_average_size - current_size;
    let delta = (desired as f64 * 0.2).round() as usize;
    let min_size = desired - delta;
    let size = if delta == 0 {
        min_size
    } else {
        min_size + rng.next_below(2 * delta as u64) as usize
    };
    next_exact_string(pool, rng, size)
}

/// Upstream `getBaseUrl`.
pub fn base_url(rng: &mut SplitMix64) -> String {
    let a = next_string(rng, 5, '_');
    let b = next_string(rng, 5, '_');
    let c = next_string(rng, 5, '_');
    format!("https://www.nexmark.com/{a}/{b}/{c}/item.htm?query=1")
}

pub(crate) fn random_letters(rng: &mut SplitMix64, length: usize) -> String {
    (0..length).map(|_| random_letter(rng)).collect()
}

fn random_letter(rng: &mut SplitMix64) -> char {
    (b'a' + rng.next_below(26) as u8) as char
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tables::SharedTables;

    #[test]
    fn next_string_uses_letters_and_special_and_trims() {
        let mut rng = SplitMix64::new(11);
        for _ in 0..1_000 {
            let s = next_string(&mut rng, 20, ' ');
            assert!(s.len() <= 19, "{s:?}");
            assert!(s.chars().all(|c| c.is_ascii_lowercase() || c == ' '));
            assert!(!s.starts_with(' ') && !s.ends_with(' '), "{s:?}");
        }
        for _ in 0..1_000 {
            let s = next_string(&mut rng, 5, '_');
            assert!((3..=4).contains(&s.len()), "{s:?}");
            assert!(s.chars().all(|c| c.is_ascii_lowercase() || c == '_'));
        }
    }

    #[test]
    fn exact_strings_come_from_pool_when_short() {
        let pool = SharedTables::new(0).extra_pool;
        let mut rng = SplitMix64::new(12);
        let short = next_exact_string(&pool, &mut rng, 10);
        assert_eq!(short.len(), 10);
        assert!(pool.contains(&short));
        let long = next_exact_string(&pool, &mut rng, 600_000);
        assert_eq!(long.len(), 600_000);
        assert!(long.bytes().all(|b| b.is_ascii_lowercase()));
    }

    #[test]
    fn bid_extra_lengths_match_upstream() {
        let pool = SharedTables::new(0).extra_pool;
        let mut rng = SplitMix64::new(13);
        let lengths: Vec<usize> = (0..1_000)
            .map(|_| next_extra(&pool, &mut rng, 32, 100).len())
            .collect();
        assert!(lengths.iter().all(|l| (54..=81).contains(l)));
        assert!(lengths.contains(&54) && lengths.contains(&81));
        assert_eq!(next_extra(&pool, &mut rng, 101, 100), "");
    }

    #[test]
    fn base_url_shape() {
        let mut rng = SplitMix64::new(14);
        for _ in 0..100 {
            let url = base_url(&mut rng);
            assert!(url.starts_with("https://www.nexmark.com/"), "{url}");
            assert!(url.ends_with("/item.htm?query=1"), "{url}");
            assert_eq!(url.matches('/').count(), 6, "{url}");
        }
    }
}
