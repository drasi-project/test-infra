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

use std::io::{self, BufWriter, ErrorKind, Write};
use std::process::ExitCode;

use clap::Parser;
use nexmark_generator::config::{DEFAULT_BASE_TIME_MS, DEFAULT_EVENTS_PER_SECOND};
use nexmark_generator::{GeneratorConfig, NexmarkGenerator};

/// Generate repeatable Nexmark events (Person, Auction, Bid) as JSON lines.
#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// Number of events to generate.
    #[arg(long)]
    events: u64,
    /// Seed. The same seed and settings always produce the same events.
    #[arg(long, default_value_t = 0)]
    seed: u64,
    /// Number of generators. 1 gives one stream; Flink's V1 setup uses 8.
    #[arg(long, default_value_t = 1)]
    generators: u64,
    /// Event time of the first event, in epoch milliseconds.
    #[arg(long, default_value_t = DEFAULT_BASE_TIME_MS)]
    base_time_ms: u64,
    /// Event-time rate used to space timestamps. Output is not paced.
    #[arg(long, default_value_t = DEFAULT_EVENTS_PER_SECOND)]
    events_per_second: u64,
}

fn main() -> ExitCode {
    let args = Args::parse();
    let config = GeneratorConfig {
        seed: args.seed,
        num_event_generators: args.generators,
        base_time_ms: args.base_time_ms,
        events_per_second: args.events_per_second,
        ..GeneratorConfig::new(args.events)
    };
    let generator = match NexmarkGenerator::new(config) {
        Ok(generator) => generator,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::FAILURE;
        }
    };
    match write_events(&generator) {
        Ok(()) => ExitCode::SUCCESS,
        // The reader stopped early, e.g. `| head`; that is not a failure.
        Err(error) if error.kind() == ErrorKind::BrokenPipe => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn write_events(generator: &NexmarkGenerator) -> io::Result<()> {
    let mut out = BufWriter::new(io::stdout().lock());
    for event in generator.events(0..generator.num_events()) {
        serde_json::to_writer(&mut out, &event)?;
        out.write_all(b"\n")?;
    }
    out.flush()
}
