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

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

const BIN: &str = env!("CARGO_BIN_EXE_nexmark-loader");

#[test]
fn invalid_settings_fail_cleanly() {
    for args in [
        &["run", "--query", "q0", "--events", "0", "--query-id", "q"][..],
        &[
            "run",
            "--query",
            "q1",
            "--events",
            "10",
            "--generators",
            "11",
            "--query-id",
            "q",
        ],
        &["expected", "--query", "q2", "--events", "0"],
    ] {
        let output = Command::new(BIN).args(args).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{args:?}: {stderr}");
        assert!(stderr.contains("error"), "{args:?}: {stderr}");
        assert!(!stderr.contains("panicked"), "{args:?}: {stderr}");
    }
}

#[test]
fn prints_ready_then_fails_when_the_start_file_never_appears() {
    let out = std::env::temp_dir().join(format!("nexmark-loader-cli-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&out);
    let mut child = Command::new(BIN)
        .args([
            "run",
            "--query",
            "q3",
            "--events",
            "100",
            "--query-id",
            "q",
            "--listen",
            "127.0.0.1:0",
        ])
        .args(["--timeout-secs", "1", "--source-addr", "127.0.0.1:1"])
        .arg("--start-file")
        .arg(out.join("never"))
        .arg("--out")
        .arg(&out)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut first = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut first)
        .unwrap();
    assert!(first.starts_with("READY 127.0.0.1:"), "{first}");
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(1));
    let result: serde_json::Value =
        serde_json::from_slice(&std::fs::read(out.join("nexmark_v1_result.json")).unwrap())
            .unwrap();
    assert_eq!(result["passed"], false);
    assert!(result["failure"].as_str().unwrap().contains("start file"));
    std::fs::remove_dir_all(&out).unwrap();
}

#[test]
fn an_unknown_or_missing_query_is_rejected() {
    for args in [
        &["run", "--query", "q9", "--events", "10", "--query-id", "q"][..],
        &["run", "--events", "10", "--query-id", "q"],
    ] {
        let output = Command::new(BIN).args(args).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(!String::from_utf8_lossy(&output.stderr).contains("panicked"));
    }
}

#[test]
fn expected_prints_one_json_row_per_result() {
    let output = Command::new(BIN)
        .args(["expected", "--query", "q3", "--events", "20000"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let rows: Vec<serde_json::Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(!rows.is_empty());
    for row in &rows {
        let keys: Vec<&String> = row.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["city", "id", "name", "state"]);
        assert!(["OR", "ID", "CA"].contains(&row["state"].as_str().unwrap()));
    }
}
