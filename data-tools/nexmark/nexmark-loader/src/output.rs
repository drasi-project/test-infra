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

//! Result files:
//! - `nexmark_v1_result.json`: the full run report;
//! - `performance_metrics/nexmark-<query>.json`: the timed window in the
//!   format `server_metrics/summarize.py` reads, so Drasi's CPU and memory are
//!   summarized over exactly that window.

use std::fs;
use std::path::Path;

use serde_json::json;

use crate::run::RunReport;

pub const RESULT_FILE: &str = "nexmark_v1_result.json";

/// The timed-window file for a query, relative to the output directory.
pub fn window_file(query: &str) -> String {
    format!("performance_metrics/nexmark-{query}.json")
}

pub fn write_outputs(report: &RunReport, dir: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dir)?;
    fs::write(dir.join(RESULT_FILE), serde_json::to_vec_pretty(report)?)?;
    if let (Some(start), Some(end)) = (report.timings.t_start_ns, report.timings.t_end_ns) {
        let window = json!({
            "reaction_id": format!("nexmark-{}", report.query),
            "source": "nexmark-loader",
            "start_time_ns": start,
            "end_time_ns": end,
            // Rows the reaction delivered in the window, the end marker's
            // included, so the count is never zero.
            "record_count": report.results + 1,
        });
        let path = dir.join(window_file(&report.query));
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, serde_json::to_vec_pretty(&window)?)?;
    }
    Ok(())
}
