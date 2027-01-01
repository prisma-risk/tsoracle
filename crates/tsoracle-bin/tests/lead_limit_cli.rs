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

//! `serve` checks the timestamp lead limit before it opens the state of the node.

#![cfg(feature = "file")]

use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};

/// Run `serve file` with a listener address that is already in use, so the process always ends.
fn serve(state_dir: &Path, settings: &[&str]) -> Output {
    let used = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_tsoracle"));
    command
        .args(["serve", "file", "--state-dir"])
        .arg(state_dir)
        .arg("--listen")
        .arg(used.local_addr().unwrap().to_string())
        .arg("--no-metrics")
        .args(settings);
    let output = command.output().unwrap();
    assert!(!output.status.success(), "the address is in use");
    output
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn a_limit_below_the_window_leaves_no_state() {
    for (limit, window) in [("2s", "3s"), ("2999ms", "3s"), ("0s", "3s"), ("4s", "5s")] {
        let parent = tempfile::tempdir().unwrap();
        let state_dir = parent.path().join("state");
        let settings = ["--window-ahead", window, "--timestamp-lead-limit", limit];
        let message = stderr(&serve(&state_dir, &settings));
        assert!(message.contains("--timestamp-lead-limit"), "{message}");
        assert!(
            message.contains("must not be smaller than window_ahead"),
            "{message}"
        );
        assert!(message.contains(window), "{message}");
        let left: Vec<_> = std::fs::read_dir(parent.path()).unwrap().collect();
        assert!(left.is_empty(), "{left:?}");
    }
}

#[test]
fn a_limit_equal_to_the_window_is_accepted() {
    for limit in ["3s", "3000ms", "1h"] {
        let parent = tempfile::tempdir().unwrap();
        let state_dir = parent.path().join("state");
        let message = stderr(&serve(&state_dir, &["--timestamp-lead-limit", limit]));
        assert!(!message.contains("lead"), "{message}");
        assert!(state_dir.is_dir(), "the node opened its state: {message}");
    }
}
