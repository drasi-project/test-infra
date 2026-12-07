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

//! Lookup tables shared by every event, built once from the seed. Ported from
//! nexmark/nexmark `BidGenerator.java` (`HOT_URLS`, `CHANNEL_URL_CACHE`) and
//! `StringsGenerator.java` (`REUSABLE_EXTRA_STRING`). Upstream builds these
//! with an unseeded random source; here they come from the seed.

use crate::config::CHANNELS_NUMBER;
use crate::rng::SplitMix64;
use crate::strings::{base_url, random_letters};

pub const EXTRA_POOL_LEN: usize = 1024 * 1024;
pub const HOT_CHANNELS: [&str; 4] = ["Google", "Facebook", "Baidu", "Apple"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedTables {
    pub hot_urls: [String; 4],
    /// `(channel, url)` for each of the 10,000 non-hot channels.
    pub channels: Vec<(String, String)>,
    /// The pool that `extra` padding is cut from.
    pub extra_pool: String,
}

impl SharedTables {
    pub fn new(seed: u64) -> Self {
        let mut rng = SplitMix64::for_tables(seed);
        let hot_urls = std::array::from_fn(|_| base_url(&mut rng));
        let channels = (0..CHANNELS_NUMBER)
            .map(|i| {
                let mut url = base_url(&mut rng);
                if rng.next_below(10) > 0 {
                    // Java's Math.abs(Integer.reverse(i)), including its
                    // overflow for i = 1.
                    let id = (i as i32).reverse_bits().wrapping_abs();
                    url.push_str(&format!("&channel_id={id}"));
                }
                (format!("channel-{i}"), url)
            })
            .collect();
        let extra_pool = random_letters(&mut rng, EXTRA_POOL_LEN);
        Self {
            hot_urls,
            channels,
            extra_pool,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_are_built_from_the_seed() {
        let t = SharedTables::new(0);
        assert_eq!(t.channels.len(), 10_000);
        assert_eq!(t.extra_pool.len(), 1024 * 1024);
        assert!(t.extra_pool.bytes().all(|b| b.is_ascii_lowercase()));
        for (i, (name, url)) in t.channels.iter().enumerate() {
            assert_eq!(name, &format!("channel-{i}"));
            if let Some((_, id)) = url.split_once("&channel_id=") {
                assert_eq!(id, ((i as i32).reverse_bits().wrapping_abs()).to_string());
            }
        }
        assert_eq!(t, SharedTables::new(0));
        assert_ne!(t, SharedTables::new(1));
    }
}
