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

//! End-to-end smoke tests for the stress harness.

use std::net::SocketAddr;
use std::time::Duration;

use stress::config::{ScenarioKind, StressConfig, TopologyKind};
use stress::report::Outcome;

fn base_cfg(scenario: &str, duration_s: u64) -> StressConfig {
    StressConfig {
        topology: TopologyKind::Mem,
        scenario: ScenarioKind::Named(scenario.into()),
        duration: Some(Duration::from_secs(duration_s)),
        ops: None,
        clients: 8,
        batch_size: 1,
        warmup: 100,
        client_threads: 1,
        server_threads: 2,
        liveness_deadline: Duration::from_secs(5),
        grace_mem: Duration::from_millis(100),
        grace_raft: Duration::from_millis(750),
        grace_process: Duration::from_secs(2),
        nodes: 1,
        bind: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        json: false,
        json_stream: false,
        print_interval: Duration::from_secs(1),
        seed: 0,
        schedule_out: None,
        ci_smoke: false,
    }
}

#[test]
fn steady_smoke_completes_clean() {
    let report = stress::run(base_cfg("steady", 5)).unwrap();
    assert!(
        matches!(report.outcome, Outcome::Ok),
        "got: {:?}",
        report.outcome
    );
    assert!(report.violations.is_empty(), "got: {:?}", report.violations);
    assert!(report.recorded.timestamps > 0, "no timestamps issued");
}

#[test]
fn reports_failed_client_tasks_when_no_timestamps_are_issued() {
    let mut cfg = base_cfg("steady", 1);
    cfg.clients = 2;
    cfg.batch_size = u32::MAX;
    let report = stress::run(cfg).unwrap();

    assert_eq!(report.recorded.timestamps, 0);
    assert!(matches!(report.outcome, Outcome::ProgrammerError { .. }));
    let text = report.render_text();
    let json: serde_json::Value = serde_json::from_str(&report.render_json()).unwrap();
    let failures = json["client_errors"].as_array().unwrap();
    assert_eq!(failures.len(), 2);
    for (client_id, failure) in failures.iter().enumerate() {
        assert_eq!(failure["client_id"], client_id);
        let reason = failure["reason"].as_str().unwrap();
        assert!(reason.contains("invalid count"));
        assert!(text.contains(&format!("client {client_id}: {reason}")));
    }
}

#[test]
fn killer_loop_smoke_maintains_invariants() {
    let report = stress::run(base_cfg("killer-loop", 10)).unwrap();
    assert!(
        matches!(report.outcome, Outcome::Ok),
        "outcome: {:?}, violations: {:?}",
        report.outcome,
        report.violations,
    );
    assert!(report.recorded.timestamps > 0);
}

#[test]
fn inject_violation_self_test_exits_with_violation() {
    let report = stress::run_inject_violation(base_cfg("steady", 3)).unwrap();
    assert!(matches!(report.outcome, Outcome::InvariantViolation));
    assert!(!report.violations.is_empty());
}

#[test]
fn raft_steady_smoke_completes_clean() {
    let mut cfg = base_cfg("steady", 5);
    cfg.topology = TopologyKind::Raft;
    cfg.nodes = 3;
    let report = stress::run(cfg).unwrap();
    assert!(
        matches!(report.outcome, Outcome::Ok),
        "got: {:?}",
        report.outcome
    );
    assert!(report.violations.is_empty(), "got: {:?}", report.violations);
    assert!(report.recorded.timestamps > 0, "no timestamps issued");
}

#[test]
fn raft_killer_loop_smoke_maintains_invariants() {
    let mut cfg = base_cfg("killer-loop", 10);
    cfg.topology = TopologyKind::Raft;
    cfg.nodes = 3;
    let report = stress::run(cfg).unwrap();
    assert!(
        matches!(report.outcome, Outcome::Ok),
        "outcome: {:?}, violations: {:?}",
        report.outcome,
        report.violations,
    );
    assert!(report.recorded.timestamps > 0);
}

// ---- process topology --------------------------------------------------
//
// The process tests shell out to the `tsoracle` binary. Cargo builds
// workspace binaries during `cargo test --workspace` but NOT during
// `cargo test -p stress`; in the latter case the operator must run
// `cargo build --bin tsoracle` first or the harness will fail to locate
// it. Gated on `cfg(unix)` because POSIX-signal chaos has no Windows
// analogue.

#[cfg(unix)]
#[test]
fn process_steady_smoke_completes_clean() {
    let mut cfg = base_cfg("steady", 5);
    cfg.topology = TopologyKind::Process;
    cfg.nodes = 1;
    let report = stress::run(cfg).unwrap();
    assert!(
        matches!(report.outcome, Outcome::Ok),
        "got: {:?}, violations: {:?}",
        report.outcome,
        report.violations,
    );
    assert!(report.violations.is_empty(), "got: {:?}", report.violations);
    assert!(report.recorded.timestamps > 0, "no timestamps issued");
}

#[cfg(unix)]
#[test]
fn process_killer_loop_smoke_maintains_invariants() {
    let mut cfg = base_cfg("killer-loop", 10);
    cfg.topology = TopologyKind::Process;
    cfg.nodes = 1;
    let report = stress::run(cfg).unwrap();
    assert!(
        report.recorded.timestamps > 0,
        "no timestamps issued\n{}",
        report.render_text(),
    );
    assert!(
        matches!(report.outcome, Outcome::Ok),
        "{}\nviolations: {:?}",
        report.render_text(),
        report.violations,
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cancelled_pause_resumes_the_server_process() {
    use stress::topology::ChaosController;
    use stress::topology::process::ProcessTopology;

    let controller = ProcessTopology::spawn(1, Duration::ZERO)
        .await
        .unwrap()
        .controller;
    let client = tsoracle_client::Client::connect(controller.endpoints())
        .await
        .unwrap();
    client.get_ts().await.unwrap();

    // The first poll stops the process. The timeout then drops the pause before it can end.
    tokio::time::timeout(
        Duration::from_millis(100),
        controller.pause_leader(Duration::from_secs(60)),
    )
    .await
    .expect_err("the pause must still be active");

    tokio::time::timeout(Duration::from_secs(10), client.get_ts())
        .await
        .expect("the server process is still stopped")
        .unwrap();
    Box::new(controller).shutdown().await;
}
