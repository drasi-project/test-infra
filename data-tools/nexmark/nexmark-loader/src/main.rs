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

use std::io::{BufWriter, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use nexmark_generator::{GeneratorConfig, NexmarkGenerator};
use nexmark_loader::digest::Cell;
use nexmark_loader::output::write_outputs;
use nexmark_loader::query::{AnswerKey, Query};
use nexmark_loader::run::{run, RunConfig, RunReport, StartSignal};

/// Feeds Nexmark events into Drasi Server over gRPC and times one query.
#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run one query's benchmark against a running Drasi Server.
    Run(RunArgs),
    /// Print the rows a query must return for the events (its final result
    /// set), as JSON lines.
    Expected(EventArgs),
}

#[derive(clap::Args)]
struct EventArgs {
    /// Query: q0, q1, q2, q3, q4 or q8.
    #[arg(long)]
    query: Query,
    /// Number of Nexmark events.
    #[arg(long)]
    events: u64,
    #[arg(long, default_value_t = 0)]
    seed: u64,
    /// Number of Nexmark generators (1 = one stream; Flink V1 uses 8).
    #[arg(long, default_value_t = 1)]
    generators: u64,
}

impl EventArgs {
    fn generator(&self) -> Result<GeneratorConfig, String> {
        let config = GeneratorConfig {
            seed: self.seed,
            num_event_generators: self.generators,
            ..GeneratorConfig::new(self.events)
        };
        config.validate().map_err(|e| e.to_string())?;
        Ok(config)
    }
}

#[derive(clap::Args)]
struct RunArgs {
    #[command(flatten)]
    events: EventArgs,
    /// The query's component UUID; every result call must carry it.
    #[arg(long)]
    query_id: String,
    /// Drasi's gRPC source.
    #[arg(long, default_value = "127.0.0.1:50051")]
    source_addr: String,
    /// Where Drasi's gRPC reaction delivers the query's results.
    #[arg(long, default_value = "127.0.0.1:50052")]
    listen: SocketAddr,
    /// Start once this file exists; without it, start right after READY.
    #[arg(long)]
    start_file: Option<PathBuf>,
    /// Directory for the result files.
    #[arg(long)]
    out: Option<PathBuf>,
    /// Limit for each phase (start signal, probe, sending, results).
    #[arg(long, default_value_t = 600)]
    timeout_secs: u64,
    /// Time results still in flight get after the end marker's result, and the
    /// wait after completion for any unexpected extra result.
    #[arg(long, default_value_t = 2.0)]
    settle_secs: f64,
    /// Drasi's state mode, recorded with the result.
    #[arg(long, default_value = "unspecified")]
    state: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    match Cli::parse().command {
        Command::Run(args) => run_command(args).await,
        Command::Expected(args) => expected_command(&args),
    }
}

async fn run_command(args: RunArgs) -> ExitCode {
    let generator = match args.events.generator() {
        Ok(generator) => generator,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    let config = RunConfig {
        generator,
        query: args.events.query,
        query_id: args.query_id,
        source_addr: args.source_addr,
        listen: args.listen,
        start: args
            .start_file
            .map_or(StartSignal::Immediate, StartSignal::File),
        timeout: Duration::from_secs(args.timeout_secs),
        settle: Duration::from_secs_f64(args.settle_secs.max(0.0)),
        state: args.state,
    };
    let report = match run(config, |addr| {
        // The run script waits for this line before applying the components.
        let mut stdout = std::io::stdout();
        let _ = writeln!(stdout, "READY {addr}");
        let _ = stdout.flush();
    })
    .await
    {
        Ok(report) => report,
        Err(e) => {
            eprintln!("error: {e:#}");
            return ExitCode::FAILURE;
        }
    };
    if let Some(dir) = &args.out {
        if let Err(e) = write_outputs(&report, dir) {
            eprintln!("error: writing results to {}: {e}", dir.display());
            return ExitCode::FAILURE;
        }
    }
    // The reader may have stopped listening after READY; that is not a failure.
    let _ = writeln!(std::io::stdout(), "{}", headline(&report));
    if report.passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// One JSON object per row, keyed by column name, for cross-checking the
/// answer key against upstream's SQL.
fn expected_command(args: &EventArgs) -> ExitCode {
    let result = args.generator().and_then(|config| {
        let generator = NexmarkGenerator::new(config).map_err(|e| e.to_string())?;
        let mut key = AnswerKey::new(args.query, true);
        for event in generator.events(0..generator.num_events()) {
            key.observe(&event);
        }
        let mut out = BufWriter::new(std::io::stdout().lock());
        for row in key.finish().rows {
            let object: serde_json::Map<String, serde_json::Value> = args
                .query
                .columns()
                .iter()
                .zip(row.0)
                .map(|((name, _), cell)| {
                    let value = match cell {
                        Cell::Int(n) => n.into(),
                        Cell::Float(f) => f.into(),
                        Cell::Text(s) => s.into(),
                    };
                    (name.to_string(), value)
                })
                .collect();
            // A reader that stops early (for example `| head`) is not an error.
            if writeln!(out, "{}", serde_json::Value::Object(object)).is_err() {
                return Ok(());
            }
        }
        let _ = out.flush();
        Ok(())
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn headline(r: &RunReport) -> String {
    match (&r.failure, r.timings.elapsed_s, r.throughput_eps) {
        (None, Some(elapsed), Some(eps)) => format!(
            "PASS {} [{}]: {} events ({} results) in {elapsed:.3}s = {eps:.0} events/s; \
             reaction calls {} (avg {:.1} items){}",
            r.query,
            r.state,
            r.events,
            r.results,
            r.delivery.calls,
            r.delivery.items_avg,
            if r.loader.may_be_bottleneck {
                "; WARNING: the loader may have been the bottleneck"
            } else {
                ""
            }
        ),
        (failure, _, _) => format!(
            "FAIL {} [{}]: {}",
            r.query,
            r.state,
            failure.as_deref().unwrap_or("unknown failure")
        ),
    }
}
