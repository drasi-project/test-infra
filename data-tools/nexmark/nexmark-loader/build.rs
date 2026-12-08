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

// Compiles the repo's single copy of the Drasi v1 gRPC definitions, the same
// files test-service uses against Drasi Server. Requires `protoc`.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_root = "../../../e2e-test-framework/test-run-host/proto";
    let files = [
        "drasi/v1/common.proto",
        "drasi/v1/source.proto",
        "drasi/v1/reaction.proto",
    ]
    .map(|f| format!("{proto_root}/{f}"));
    for f in &files {
        println!("cargo:rerun-if-changed={f}");
    }
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&files, &[proto_root.to_string()])?;
    Ok(())
}
