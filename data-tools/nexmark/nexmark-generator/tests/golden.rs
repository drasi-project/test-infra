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

//! Lock the generated output. An intentional change to the data means
//! regenerating these fixtures and bumping the crate's minor version.

use nexmark_generator::{GeneratorConfig, NexmarkGenerator};

fn first_100_lines(config: GeneratorConfig) -> String {
    let generator = NexmarkGenerator::new(config).unwrap();
    generator
        .events(0..100)
        .map(|e| serde_json::to_string(&e).unwrap() + "\n")
        .collect()
}

#[test]
fn seed0_first100_matches_fixture() {
    assert_eq!(
        first_100_lines(GeneratorConfig::new(100)),
        include_str!("fixtures/seed0_first100.jsonl")
    );
}

#[test]
fn seed0_gen8_first100_matches_fixture() {
    assert_eq!(
        first_100_lines(GeneratorConfig {
            num_event_generators: 8,
            ..GeneratorConfig::new(10_000)
        }),
        include_str!("fixtures/seed0_gen8_first100.jsonl")
    );
}
