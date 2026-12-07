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

use std::io::{BufRead, BufReader, Read};
use std::process::{Command, Stdio};

use nexmark_generator::{GeneratorConfig, NexmarkGenerator};

const BIN: &str = env!("CARGO_BIN_EXE_nexmark-generator");

#[test]
fn cli_prints_library_output() {
    let output = Command::new(BIN)
        .args(["--events", "100", "--seed", "3"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    let printed: Vec<&str> = stdout.lines().collect();

    let generator = NexmarkGenerator::new(GeneratorConfig {
        seed: 3,
        ..GeneratorConfig::new(100)
    })
    .unwrap();
    let expected: Vec<String> = generator
        .events(0..100)
        .map(|e| serde_json::to_string(&e).unwrap())
        .collect();
    assert_eq!(printed, expected);
}

#[test]
fn cli_rejects_invalid_values() {
    for args in [
        &["--events", "0"][..],
        &["--events", "10", "--generators", "0"],
        &["--events", "10", "--generators", "11"],
        &["--events", "10", "--events-per-second", "0"],
    ] {
        let output = Command::new(BIN).args(args).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{args:?} succeeded");
        assert!(stderr.contains("error"), "{args:?}: {stderr}");
        assert!(!stderr.contains("panicked"), "{args:?}: {stderr}");
    }
}

#[test]
fn cli_exits_cleanly_when_stdout_closes() {
    let mut child = Command::new(BIN)
        .args(["--events", "5000000"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut first_line = String::new();
    {
        let stdout = child.stdout.take().unwrap();
        BufReader::new(stdout).read_line(&mut first_line).unwrap();
    }
    assert!(first_line.starts_with("{\"event_id\":2,"), "{first_line}");
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    let status = child.wait().unwrap();
    assert!(status.success(), "exit {status}: {stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
}
