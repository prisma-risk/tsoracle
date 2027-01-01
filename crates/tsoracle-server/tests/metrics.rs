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

//! Recorder-fake test for the documented metrics catalog.
//!
//! Drives a representative scenario against a `DebuggingRecorder` from
//! `metrics-util` and asserts each documented signal in
//! `docs/operations.md` fires at least once. The recorder is installed as
//! the process-global recorder for this test binary; integration tests in
//! other files run in separate binaries and are unaffected.

use std::{sync::Arc, time::Duration};

use metrics_util::{
    CompositeKey, MetricKind,
    debugging::{DebugValue, DebuggingRecorder, Snapshotter},
};
use tokio::time::sleep;
use tsoracle_core::{Epoch, PeerEndpoint};
use tsoracle_proto::v1::{GetTsRequest, tso_service_client::TsoServiceClient};
use tsoracle_server::test_fakes::{FaultKind, FaultyDriver};
use tsoracle_server::test_support::{
    boot_server, wait_for_grpc_handshake, wait_until, wait_until_serving,
};
use tsoracle_server::{Server, ServingState};

/// Tuple shape produced by `Snapshot::into_vec` in `metrics-util` 0.19.
type RecordedMetric = (
    CompositeKey,
    Option<metrics::Unit>,
    Option<metrics::SharedString>,
    DebugValue,
);

fn install_recorder() -> Snapshotter {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    recorder.install().expect("install metrics recorder");
    snapshotter
}

fn counter_value(snapshot: &[RecordedMetric], name: &str) -> u64 {
    for (composite, _unit, _desc, value) in snapshot {
        if composite.kind() == MetricKind::Counter
            && composite.key().name() == name
            && let DebugValue::Counter(n) = value
        {
            return *n;
        }
    }
    0
}

fn gauge_value(snapshot: &[RecordedMetric], name: &str) -> Option<f64> {
    snapshot
        .iter()
        .find_map(|(composite, _unit, _desc, value)| match value {
            DebugValue::Gauge(gauge) if composite.key().name() == name => Some(gauge.into_inner()),
            _ => None,
        })
}

fn histogram_sample_count(snapshot: &[RecordedMetric], name: &str) -> usize {
    for (composite, _unit, _desc, value) in snapshot {
        if composite.kind() == MetricKind::Histogram
            && composite.key().name() == name
            && let DebugValue::Histogram(samples) = value
        {
            return samples.len();
        }
    }
    0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn emits_documented_signals_end_to_end() {
    let snapshotter = install_recorder();

    let driver = Arc::new(FaultyDriver::new());
    // Two transient persist faults make the initial fence retry twice (driving
    // the fence_transient_retries counter) before succeeding; the queue is empty
    // by the time extend_window persists, so the rest of the scenario is intact.
    driver.fail_next_persists(2, FaultKind::Transient);
    // Small failover_advance so sleeping past it forces a WindowExhausted
    // retry in the GetTs handler, which drives extend_window → the
    // documented window.* signals. The FaultyDriver's persist is in-
    // memory, so the latency sample we record is tiny but nonzero.
    let server = Server::builder()
        .consensus_driver(driver.clone())
        .failover_advance(Duration::from_millis(20))
        .window_ahead(Duration::from_millis(50))
        .build()
        .unwrap();
    let mut booted = boot_server(server).await;

    driver.become_leader(Epoch(1));
    wait_until_serving(&mut booted.state_rx).await;
    wait_for_grpc_handshake(booted.addr, Duration::from_secs(5))
        .await
        .expect("tonic never accepted gRPC handshake");

    let mut client = TsoServiceClient::connect(format!("http://{}", booted.addr))
        .await
        .unwrap();

    // First call lands inside the post-fence window: drives
    // get_ts.requests.total (+1), get_ts.success.total (+1), and
    // get_ts.timestamps_issued (+5).
    let resp = client
        .get_ts(GetTsRequest { count: 5 })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.count, 5);

    // Sleep past failover_advance so the allocator's clock_now exceeds the
    // committed ceiling on the next try_grant: that returns WindowExhausted,
    // and the inner attempt loop reaches extend_window → persist_high_water.
    sleep(Duration::from_millis(60)).await;
    let resp = client
        .get_ts(GetTsRequest { count: 3 })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.count, 3);

    // Drop leadership, then issue one more GetTs to drive a NOT_LEADER
    // rejection through `not_leader_status`.
    driver.become_follower(Some(PeerEndpoint::try_from("10.9.8.7:50551").unwrap()));
    wait_until(&mut booted.state_rx, |s| {
        matches!(
            s,
            ServingState::NotServing {
                leader_endpoint: Some(_),
                ..
            }
        )
    })
    .await;
    let err = client.get_ts(GetTsRequest { count: 1 }).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);

    booted.shutdown().await.unwrap();

    // `Snapshotter::snapshot()` drains histogram samples each call, so take
    // a single snapshot and pass the resulting `Vec` into every helper.
    let snapshot: Vec<RecordedMetric> = snapshotter.snapshot().into_vec();

    // Every documented signal must have fired at least once. Inequalities
    // (not strict equalities) keep the test robust against the initial
    // LeaderState::Unknown the watch channel may surface ahead of Leader.
    // success.total counts only the two successful grants; the trailing
    // NOT_LEADER call returns before the Ok arm and must not bump it.
    assert!(
        counter_value(&snapshot, "tsoracle.get_ts.success.total") >= 2,
        "tsoracle.get_ts.success.total did not increment for both successful GetTs calls"
    );
    // requests.total is the honest offered load: both successes plus the
    // NOT_LEADER rejection, counted at entry before the leader gate.
    let requests_total = counter_value(&snapshot, "tsoracle.get_ts.requests.total");
    assert!(
        requests_total >= 3,
        "tsoracle.get_ts.requests.total did not count all three GetTs RPCs (2 ok + 1 NOT_LEADER), got {requests_total}"
    );
    // The regression this guards: a node failing requests must show offered
    // load climbing above successes, not flat at the success count.
    assert!(
        requests_total > counter_value(&snapshot, "tsoracle.get_ts.success.total"),
        "tsoracle.get_ts.requests.total must exceed success.total when a request is rejected (NOT_LEADER)"
    );
    assert!(
        counter_value(&snapshot, "tsoracle.get_ts.timestamps_issued") >= 8,
        "tsoracle.get_ts.timestamps_issued did not sum counts (expected >= 5 + 3)"
    );
    assert!(
        counter_value(&snapshot, "tsoracle.window.extensions.total") >= 1,
        "tsoracle.window.extensions.total never incremented; extend_window may not have run"
    );
    assert!(
        histogram_sample_count(&snapshot, "tsoracle.window.extension_latency") >= 1,
        "tsoracle.window.extension_latency recorded no samples"
    );
    assert_eq!(
        gauge_value(&snapshot, "tsoracle.window.high_water_lead"),
        Some(0.0),
        "tsoracle.window.high_water_lead must be 0 after the node stopped as leader"
    );
    assert!(
        counter_value(&snapshot, "tsoracle.leader_transition.total") >= 2,
        "tsoracle.leader_transition.total missed at least one of Leader/Follower transitions"
    );
    assert!(
        counter_value(
            &snapshot,
            "tsoracle.leader_transition.fence_transient_retries.total"
        ) >= 1,
        "tsoracle.leader_transition.fence_transient_retries.total never incremented despite injected transient faults"
    );
    assert!(
        histogram_sample_count(&snapshot, "tsoracle.leader_transition.fence_latency") >= 1,
        "tsoracle.leader_transition.fence_latency recorded no samples"
    );
    assert!(
        counter_value(&snapshot, "tsoracle.not_leader.total") >= 1,
        "tsoracle.not_leader.total never incremented despite a NOT_LEADER rejection"
    );
}
