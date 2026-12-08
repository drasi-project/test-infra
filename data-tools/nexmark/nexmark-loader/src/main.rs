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

use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use nexmark_generator::GeneratorConfig;
use nexmark_loader::output::write_outputs;
use nexmark_loader::run::{run, RunConfig, RunReport, StartSignal};

/// Feeds Nexmark events into Drasi Server over gRPC and times q0.
#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run one q0 benchmark against a running Drasi Server.
    Run(RunArgs),
}

#[derive(clap::Args)]
struct RunArgs {
    /// Number of Nexmark events to send.
    #[arg(long)]
    events: u64,
    /// q0's component UUID; every result call must carry it.
    #[arg(long)]
    query_id: String,
    #[arg(long, default_value_t = 0)]
    seed: u64,
    /// Number of Nexmark generators (1 = one stream; Flink V1 uses 8).
    #[arg(long, default_value_t = 1)]
    generators: u64,
    /// Drasi's gRPC source.
    #[arg(long, default_value = "127.0.0.1:50051")]
    source_addr: String,
    /// Where Drasi's gRPC reaction delivers q0 results.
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
    /// Wait after completion for any unexpected extra result.
    #[arg(long, default_value_t = 2.0)]
    settle_secs: f64,
    /// Drasi's state mode, recorded with the result.
    #[arg(long, default_value = "unspecified")]
    state: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    let Command::Run(args) = Cli::parse().command;
    let generator = GeneratorConfig {
        seed: args.seed,
        num_event_generators: args.generators,
        ..GeneratorConfig::new(args.events)
    };
    if let Err(e) = generator.validate() {
        eprintln!("error: {e}");
        return ExitCode::FAILURE;
    }
    let config = RunConfig {
        generator,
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

fn headline(r: &RunReport) -> String {
    match (&r.failure, r.timings.elapsed_s, r.throughput_eps) {
        (None, Some(elapsed), Some(eps)) => format!(
            "PASS q0 [{}]: {} events ({} bids) in {elapsed:.3}s = {eps:.0} events/s; \
             reaction calls {} (avg {:.1} items){}",
            r.state,
            r.events,
            r.bids,
            r.delivery.calls,
            r.delivery.items_avg,
            if r.loader.may_be_bottleneck {
                "; WARNING: the loader may have been the bottleneck"
            } else {
                ""
            }
        ),
        (failure, _, _) => format!(
            "FAIL q0 [{}]: {}",
            r.state,
            failure.as_deref().unwrap_or("unknown failure")
        ),
    }
}
