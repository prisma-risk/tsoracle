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

//! A server with no timestamp lead limit: the durable values, the stored bytes and the statuses
//! of a fixed sequence of calls. The literals were recorded on the last version without the
//! limit, and the file uses only the API of that version, so it can run there without a change.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tonic::Status;
use tonic::service::Routes;
use tsoracle_consensus::ConsensusDriver;
use tsoracle_core::{Epoch, PHYSICAL_MS_MAX};
use tsoracle_driver_file::FileDriver;
use tsoracle_proto::v1::{
    AcquireLeaseRequest, GetCurrentMaxSafeRequest, GetSafeFrontierRequest, GetTsRequest,
    ReleaseLeaseRequest, RenewLeaseRequest, tso_service_client::TsoServiceClient,
};
use tsoracle_server::test_fakes::{InMemoryDriver, MockClock};
use tsoracle_server::{Server, ServerBuilder, ServingState, WatchGuard};

const START_MS: u64 = 1_000_000;

/// A serving node whose requests do not go through a socket.
struct Node {
    client: TsoServiceClient<Routes>,
    clock: Arc<MockClock>,
    watch: WatchGuard,
    trace: Vec<String>,
}

impl Node {
    async fn start(builder: ServerBuilder, clock: Arc<MockClock>) -> Self {
        let server = builder.clock(clock.clone()).build().unwrap();
        let mut state = server.subscribe();
        let (routes, watch) = server.into_router().unwrap();
        state
            .wait_for(|state| matches!(state, ServingState::Serving))
            .await
            .unwrap();
        Node {
            client: TsoServiceClient::new(routes),
            clock,
            watch,
            trace: Vec::new(),
        }
    }

    fn note(&mut self, call: &str, outcome: Result<String, Status>) {
        let outcome = outcome.unwrap_or_else(|status| {
            format!(
                "{:?} {:?} trailers={}",
                status.code(),
                status.message(),
                status.metadata().len()
            )
        });
        self.trace.push(format!("{call} -> {outcome}"));
    }

    async fn get_ts(&mut self, count: u32) {
        let outcome = self.client.get_ts(GetTsRequest { count }).await;
        let outcome = outcome.map(|response| {
            let ts = response.into_inner();
            format!("{}+{} x{}", ts.physical_ms, ts.logical_start, ts.count)
        });
        self.note(&format!("get_ts {count}"), outcome);
    }

    async fn acquire(&mut self, holder: &str, holder_epoch: u64, ttl_ms: u64) {
        let request = AcquireLeaseRequest {
            holder: holder.as_bytes().to_vec(),
            holder_epoch,
            ttl_ms,
        };
        let outcome = self.client.acquire_lease(request).await.map(|response| {
            let lease = response.into_inner();
            format!(
                "id {} bound {} expires {}",
                lease.lease_id, lease.ts_upper_bound, lease.expires_at_ms
            )
        });
        self.note(
            &format!("acquire {holder}/{holder_epoch} {ttl_ms}"),
            outcome,
        );
    }

    async fn renew(&mut self, lease_id: u64) {
        let outcome = self.client.renew_lease(RenewLeaseRequest { lease_id });
        let outcome = outcome.await.map(|response| {
            let lease = response.into_inner();
            format!(
                "bound {} expires {}",
                lease.ts_upper_bound, lease.expires_at_ms
            )
        });
        self.note(&format!("renew {lease_id}"), outcome);
    }

    async fn release(&mut self, lease_id: u64) {
        let outcome = self.client.release_lease(ReleaseLeaseRequest { lease_id });
        let outcome = outcome.await.map(|_| "released".to_owned());
        self.note(&format!("release {lease_id}"), outcome);
    }

    async fn safe_points(&mut self) {
        let max_safe = self
            .client
            .get_current_max_safe(GetCurrentMaxSafeRequest {})
            .await
            .unwrap()
            .into_inner()
            .max_safe_physical_ms;
        let frontier = self
            .client
            .get_safe_frontier(GetSafeFrontierRequest {})
            .await
            .unwrap()
            .into_inner()
            .frontier_physical_ms;
        self.note(
            "safe points",
            Ok(format!("max_safe {max_safe} frontier {frontier}")),
        );
    }

    fn durable(&mut self, high_water: u64) {
        self.trace.push(format!("durable high-water {high_water}"));
    }
}

fn hex(path: &Path) -> String {
    let bytes = std::fs::read(path).unwrap();
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn assert_trace(actual: &[String], expected: &[&str]) {
    assert_eq!(
        actual, expected,
        "the trace of a server without a limit changed; the full trace is:\n{actual:#?}"
    );
}

/// Extension, fence, acquire, renewal and release, with a clock that is behind and ahead. The
/// file driver starts again for each leader change, so each window goes through the disk.
#[tokio::test]
async fn windows_leases_and_stored_bytes_are_unchanged_on_the_file_driver() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let clock = Arc::new(MockClock::new(START_MS));
    let mut trace = Vec::new();

    for leader in 0..3u64 {
        let driver = FileDriver::open_or_init(&state).unwrap();
        let builder = Server::builder().consensus_driver(driver.clone());
        let mut node = Node::start(builder, clock.clone()).await;
        node.trace.push(format!("leader {leader}"));
        node.durable(driver.load_high_water().await.unwrap());
        node.get_ts(1).await;
        node.get_ts(262_144).await;
        node.acquire("a", leader + 1, 20_000).await;
        node.durable(driver.load_high_water().await.unwrap());
        node.acquire("b", leader + 1, 300_000).await;
        node.acquire("c", leader + 1, 300_001).await;
        node.acquire("c", leader + 1, 4_999).await;
        node.durable(driver.load_high_water().await.unwrap());
        node.safe_points().await;
        let first = driver.load_leases().await.unwrap()[0].lease_id;
        // A renewal below the high-water, then one that moves it.
        node.clock.advance(1_000);
        node.renew(first).await;
        node.durable(driver.load_high_water().await.unwrap());
        let last = driver.load_leases().await.unwrap().last().unwrap().lease_id;
        node.clock.advance(100_000);
        node.renew(last).await;
        node.release(last).await;
        node.durable(driver.load_high_water().await.unwrap());
        // The clock goes past the high-water, so the next timestamp needs a new window.
        node.clock.advance(3_000_000);
        node.get_ts(7).await;
        node.durable(driver.load_high_water().await.unwrap());
        node.trace
            .push(format!("state bytes {}", hex(&state.join("state"))));
        // The next leader has a clock that is far behind.
        node.clock.set(START_MS - 60_000 * (leader + 1));
        node.get_ts(1).await;
        node.safe_points().await;
        trace.append(&mut node.trace);
        node.watch.shutdown().await.unwrap();
        drop(node.client);
    }
    assert_trace(&trace, FILE_TRACE);
}

/// The errors at the end of the range of timestamps and at the end of `u64`.
#[tokio::test]
async fn overflow_errors_are_unchanged() {
    let mut trace = Vec::new();

    // The normal window leaves the 46-bit range, and then the clock itself does.
    let driver = Arc::new(InMemoryDriver::new());
    driver.become_leader(Epoch(1));
    let clock = Arc::new(MockClock::new(START_MS));
    let mut node = Node::start(Server::builder().consensus_driver(driver.clone()), clock).await;
    for now_ms in [PHYSICAL_MS_MAX - 100, PHYSICAL_MS_MAX + 1, u64::MAX] {
        node.trace.push(format!("clock {now_ms}"));
        node.clock.set(now_ms);
        node.get_ts(1).await;
        node.acquire("a", 1, 5_000).await;
        node.durable(driver.current_high_water());
    }
    trace.append(&mut node.trace);
    node.watch.shutdown().await.unwrap();

    // A window that does not fit in a `u64`.
    let driver = Arc::new(InMemoryDriver::new());
    driver.become_leader(Epoch(1));
    let clock = Arc::new(MockClock::new(START_MS));
    let builder = Server::builder()
        .consensus_driver(driver.clone())
        .window_ahead(Duration::from_millis(u64::MAX))
        .lease_ttl_ceiling(Duration::from_millis(u64::MAX));
    let mut node = Node::start(builder, clock).await;
    node.trace.push("window of u64::MAX".to_owned());
    node.acquire("a", 1, u64::MAX).await;
    node.acquire("a", 1, PHYSICAL_MS_MAX).await;
    node.clock.advance(2_000);
    node.get_ts(1).await;
    node.durable(driver.current_high_water());
    trace.append(&mut node.trace);
    node.watch.shutdown().await.unwrap();

    // A fence that does not fit saturates, and the node does not serve.
    let driver = Arc::new(InMemoryDriver::new());
    driver.become_leader(Epoch(1));
    let server = Server::builder()
        .consensus_driver(driver.clone())
        .clock(Arc::new(MockClock::new(START_MS)))
        .failover_advance(Duration::from_millis(u64::MAX))
        .build()
        .unwrap();
    let (_routes, watch) = server.into_router().unwrap();
    while driver.current_high_water() == 0 {
        tokio::task::yield_now().await;
    }
    trace.push("fence of u64::MAX".to_owned());
    trace.push(format!(
        "durable high-water {}",
        driver.current_high_water()
    ));
    trace.push(format!(
        "{:?}",
        watch.shutdown().await.map_err(|error| error.to_string())
    ));

    assert_trace(&trace, OVERFLOW_TRACE);
}

/// Recorded from a server that has no lead limit setting.
#[rustfmt::skip] // One event for each line.
const FILE_TRACE: &[&str] = &[
    "leader 0",
    "durable high-water 1001000",
    "get_ts 1 -> 1000000+0 x1",
    "get_ts 262144 -> 1000001+0 x262144",
    "acquire a/1 20000 -> id 1021001 bound 1021001 expires 1020000",
    "durable high-water 1021001",
    "acquire b/1 300000 -> id 1321002 bound 1321002 expires 1300000",
    "acquire c/1 300001 -> InvalidArgument \"ttl_ms 300001 outside server bounds [5000, 300000]\" trailers=1",
    "acquire c/1 4999 -> InvalidArgument \"ttl_ms 4999 outside server bounds [5000, 300000]\" trailers=1",
    "durable high-water 1321002",
    "safe points -> max_safe 1318001 frontier 1021001",
    "renew 1021001 -> bound 1321002 expires 1021000",
    "durable high-water 1321002",
    "renew 1321002 -> bound 1401000 expires 1401000",
    "release 1321002 -> released",
    "durable high-water 1401000",
    "get_ts 7 -> 4101000+0 x7",
    "durable high-water 4104000",
    "state bytes 54534f5201409f3e000000000022bd0bd0",
    "get_ts 1 -> 4101000+7 x1",
    "safe points -> max_safe 4100999 frontier 4104000",
    "leader 1",
    "durable high-water 4105001",
    "get_ts 1 -> 4104001+0 x1",
    "get_ts 262144 -> 4104002+0 x262144",
    "acquire a/2 20000 -> id 4125002 bound 4125002 expires 960000",
    "durable high-water 4125002",
    "acquire b/2 300000 -> id 4425003 bound 4425003 expires 1240000",
    "acquire c/2 300001 -> InvalidArgument \"ttl_ms 300001 outside server bounds [5000, 300000]\" trailers=1",
    "acquire c/2 4999 -> InvalidArgument \"ttl_ms 4999 outside server bounds [5000, 300000]\" trailers=1",
    "durable high-water 4425003",
    "safe points -> max_safe 4422002 frontier 4125002",
    "renew 4125002 -> bound 4425003 expires 961000",
    "durable high-water 4425003",
    "renew 4425003 -> bound 4425003 expires 1341000",
    "release 4425003 -> released",
    "durable high-water 4425003",
    "get_ts 7 -> 4104003+0 x7",
    "durable high-water 4425003",
    "state bytes 54534f52012b8543000000000076f73b2a",
    "get_ts 1 -> 4104003+7 x1",
    "safe points -> max_safe 4422002 frontier 4425003",
    "leader 2",
    "durable high-water 4426004",
    "get_ts 1 -> 4425004+0 x1",
    "get_ts 262144 -> 4425005+0 x262144",
    "acquire a/3 20000 -> id 4446005 bound 4446005 expires 900000",
    "durable high-water 4446005",
    "acquire b/3 300000 -> id 4746006 bound 4746006 expires 1180000",
    "acquire c/3 300001 -> InvalidArgument \"ttl_ms 300001 outside server bounds [5000, 300000]\" trailers=1",
    "acquire c/3 4999 -> InvalidArgument \"ttl_ms 4999 outside server bounds [5000, 300000]\" trailers=1",
    "durable high-water 4746006",
    "safe points -> max_safe 4743005 frontier 4446005",
    "renew 4446005 -> bound 4746006 expires 901000",
    "durable high-water 4746006",
    "renew 4746006 -> bound 4746006 expires 1281000",
    "release 4746006 -> released",
    "durable high-water 4746006",
    "get_ts 7 -> 4425006+0 x7",
    "durable high-water 4746006",
    "state bytes 54534f5201166b4800000000002f58a454",
    "get_ts 1 -> 4425006+7 x1",
    "safe points -> max_safe 4743005 frontier 4746006",
];

/// Recorded from a server that has no lead limit setting.
#[rustfmt::skip] // One event for each line.
const OVERFLOW_TRACE: &[&str] = &[
    "clock 70368744177563",
    "get_ts 1 -> OutOfRange \"physical_ms 70368744180563 exceeds 46-bit timestamp field\" trailers=1",
    "acquire a/1 5000 -> OutOfRange \"physical_ms 70368744182563 exceeds 46-bit timestamp field\" trailers=1",
    "durable high-water 1001000",
    "clock 70368744177664",
    "get_ts 1 -> OutOfRange \"physical_ms 70368744177664 exceeds 46-bit timestamp field\" trailers=1",
    "acquire a/1 5000 -> OutOfRange \"physical_ms 70368744177664 exceeds 46-bit timestamp field\" trailers=1",
    "durable high-water 1001000",
    "clock 18446744073709551615",
    "get_ts 1 -> OutOfRange \"physical_ms 18446744073709551615 exceeds 46-bit timestamp field\" trailers=1",
    "acquire a/1 5000 -> OutOfRange \"physical_ms 18446744073709551615 exceeds 46-bit timestamp field\" trailers=1",
    "durable high-water 1001000",
    "window of u64::MAX",
    "acquire a/1 18446744073709551615 -> Internal \"window extension overflow: max(floor 1001001, now_ms 1000000) + ahead_ms 18446744073709551615 exceeds u64::MAX\" trailers=1",
    "acquire a/1 70368744177663 -> OutOfRange \"physical_ms 70368745178664 exceeds 46-bit timestamp field\" trailers=1",
    "get_ts 1 -> Internal \"window extension overflow: max(floor 1001001, now_ms 1002000) + ahead_ms 18446744073709551615 exceeds u64::MAX\" trailers=1",
    "durable high-water 1001000",
    "fence of u64::MAX",
    "durable high-water 18446744073709551615",
    "Err(\"core: physical_ms 18446744073709551615 exceeds 46-bit maximum\")",
];
