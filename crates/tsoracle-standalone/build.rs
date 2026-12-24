//
//  ░▀█▀░█▀▀░█▀█░█▀▄░█▀█░█▀▀░█░░░█▀▀
//  ░░█░░▀▀█░█░█░█▀▄░█▀█░█░░░█░░░█▀▀
//  ░░▀░░▀▀▀░▀▀▀░▀░▀░▀░▀░▀▀▀░▀▀▀░▀▀▀
//
//  tsoracle — Distributed Timestamp Oracle
//  https://www.tsoracle.rs
//
//  Copyright (c) 2026 PrismaRisk Inc.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Watch every proto unconditionally, decoupled from the compile guard below.
    // Cargo only re-runs a build script when a watched path changes; if we only
    // watched the protos we actually compiled, adding a proto after a build where
    // it was absent would NOT re-trigger this script, leaving a stale OUT_DIR with no generated
    // code for the newly-added proto. Watching all of them up front avoids that trap.
    println!("cargo:rerun-if-changed=proto/raft_peer.proto");
    println!("cargo:rerun-if-changed=proto/admin.proto");

    // Compile the openraft protos, but only if each file is present.
    // The `.exists()` guard keeps the script green while the protos are being
    // relocated across tasks; in the finished tree they exist, so nothing is skipped.
    let mut protos: Vec<&str> = Vec::new();
    if std::env::var_os("CARGO_FEATURE_OPENRAFT").is_some()
        && std::path::Path::new("proto/raft_peer.proto").exists()
    {
        protos.push("proto/raft_peer.proto");
    }
    if std::env::var_os("CARGO_FEATURE_OPENRAFT").is_some()
        && std::path::Path::new("proto/admin.proto").exists()
    {
        protos.push("proto/admin.proto");
    }
    if !protos.is_empty() {
        tonic_prost_build::configure()
            .build_server(true)
            .build_client(true)
            .compile_protos(&protos, &["proto"])?;
    }
    Ok(())
}
