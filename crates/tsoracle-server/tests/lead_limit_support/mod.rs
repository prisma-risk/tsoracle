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

//! Test nodes that share one durable state, for the tests of the timestamp lead limit.
//!
//! Requests go to the service without a socket. On a current-thread runtime a request thus runs
//! until it waits for something, so a test can poll it once to prove that it waits.

#![allow(dead_code)] // Each test binary uses a part of this module.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use futures::{Stream, StreamExt, poll};
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;
use tonic::Status;
use tonic::service::Routes;
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::{Epoch, LeaseRecord};
use tsoracle_proto::v1::{
    AcquireLeaseRequest, AcquireLeaseResponse, GetCurrentMaxSafeRequest, GetSafeFrontierRequest,
    GetTsRequest, GetTsResponse, LeaderHintLookup, ReleaseLeaseRequest, ReleaseLeaseResponse,
    RenewLeaseRequest, RenewLeaseResponse, decode_leader_hint,
    tso_service_client::TsoServiceClient,
};
use tsoracle_server::{Clock, Server, ServerBuilder, ServingState, WatchGuard};

pub const START_MS: u64 = 1_000_000;
/// The default `window_ahead` and `failover_advance` of the server.
pub const WINDOW_MS: u64 = 3_000;
pub const FAILOVER_MS: u64 = 1_000;
/// The largest step above the limit.
pub const STEP_MS: u64 = 100;
/// The largest count of one request: all timestamps of one millisecond.
pub const FULL_MS: u32 = 262_144;

/// The state that a consensus group stores. Each node of a group has the same `Durable`.
pub struct Durable {
    high_water: Mutex<u64>,
    leases: Mutex<Vec<LeaseRecord>>,
    writes: AtomicU64,
    /// The writes of the high-water with a number up to this one go on. The first write is 1.
    admitted: watch::Sender<u64>,
    /// A write that waits at the gate already changed the durable value.
    applies_before_gate: AtomicBool,
    /// No write moves the high-water.
    stuck: AtomicBool,
    /// A quorum answers the leadership confirmations.
    quorum: watch::Sender<bool>,
}

impl Durable {
    pub fn new(high_water: u64) -> Arc<Self> {
        Arc::new(Durable {
            high_water: Mutex::new(high_water),
            leases: Mutex::new(Vec::new()),
            writes: AtomicU64::new(0),
            admitted: watch::Sender::new(u64::MAX),
            applies_before_gate: AtomicBool::new(false),
            stuck: AtomicBool::new(false),
            quorum: watch::Sender::new(true),
        })
    }

    pub fn high_water(&self) -> u64 {
        *self.high_water.lock()
    }

    pub fn leases(&self) -> Vec<LeaseRecord> {
        self.leases.lock().clone()
    }

    pub fn lease(&self, lease_id: u64) -> Option<LeaseRecord> {
        let leases = self.leases.lock();
        leases
            .iter()
            .find(|lease| lease.lease_id == lease_id)
            .cloned()
    }

    /// The number of writes of the high-water that started.
    pub fn writes(&self) -> u64 {
        self.writes.load(Ordering::SeqCst)
    }

    /// Make each later write of the high-water wait until [`open_gate`](Self::open_gate).
    pub fn close_gate(&self) {
        self.admitted.send_if_modified(|admitted| {
            let was_open = *admitted == u64::MAX;
            if was_open {
                *admitted = self.writes();
            }
            was_open
        });
    }

    pub fn open_gate(&self) {
        self.admitted.send_replace(u64::MAX);
    }

    /// Let the writes go on that wait at the closed gate. Each later write waits there.
    pub fn admit_waiting_writes(&self) {
        self.admitted.send_replace(self.writes());
    }

    /// Set if a write changes the durable value before it waits at the gate, or after it.
    pub fn apply_before_gate(&self, before: bool) {
        self.applies_before_gate.store(before, Ordering::SeqCst);
    }

    /// Set if the writes of the high-water succeed and move nothing.
    pub fn stick(&self, stuck: bool) {
        self.stuck.store(stuck, Ordering::SeqCst);
    }

    /// Set if a quorum answers. Without it, each leadership confirmation waits.
    pub fn set_quorum(&self, quorum: bool) {
        self.quorum.send_replace(quorum);
    }

    fn apply(&self, at_least: u64) -> u64 {
        let mut high_water = self.high_water.lock();
        if !self.stuck.load(Ordering::SeqCst) {
            *high_water = at_least.max(*high_water);
        }
        *high_water
    }
}

/// More writes than any test needs. A server that extends without an end panics here, and does not
/// stop the test run.
const TOO_MANY_WRITES: u64 = 100_000;

struct NodeDriver {
    durable: Arc<Durable>,
    leadership: watch::Sender<LeaderState>,
}

#[async_trait::async_trait]
impl ConsensusDriver for NodeDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        WatchStream::new(self.leadership.subscribe()).boxed()
    }

    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        Ok(self.durable.high_water())
    }

    // The default goes through the persist call. The tests count its calls and close its gate.
    async fn confirm_leadership(&self, _: Epoch) -> Result<(), ConsensusError> {
        let mut quorum = self.durable.quorum.subscribe();
        quorum
            .wait_for(|quorum| *quorum)
            .await
            .expect("the state exists");
        Ok(())
    }

    async fn persist_high_water(&self, at_least: u64, _: Epoch) -> Result<u64, ConsensusError> {
        let durable = &self.durable;
        let number = durable.writes.fetch_add(1, Ordering::SeqCst) + 1;
        assert!(number < TOO_MANY_WRITES, "the extensions do not end");
        if durable.applies_before_gate.load(Ordering::SeqCst) {
            durable.apply(at_least);
        }
        let mut admitted = durable.admitted.subscribe();
        admitted
            .wait_for(|admitted| number <= *admitted)
            .await
            .expect("the gate exists");
        Ok(durable.apply(at_least))
    }

    async fn load_leases(&self) -> Result<Vec<LeaseRecord>, ConsensusError> {
        Ok(self.durable.leases())
    }

    async fn persist_leases(&self, live: &[LeaseRecord], _: Epoch) -> Result<(), ConsensusError> {
        *self.durable.leases.lock() = live.to_vec();
        Ok(())
    }
}

/// One server of a group.
pub struct Node {
    pub client: TsoServiceClient<Routes>,
    driver: Arc<NodeDriver>,
    state: watch::Receiver<ServingState>,
    watch: WatchGuard,
}

impl Node {
    /// A node that is not yet the leader. `limit_ms` is its timestamp lead limit.
    pub fn new(durable: &Arc<Durable>, clock: Arc<dyn Clock>, limit_ms: Option<u64>) -> Self {
        Self::with(durable, clock, limit_ms, |builder| builder)
    }

    pub fn with(
        durable: &Arc<Durable>,
        clock: Arc<dyn Clock>,
        limit_ms: Option<u64>,
        settings: impl FnOnce(ServerBuilder) -> ServerBuilder,
    ) -> Self {
        let driver = Arc::new(NodeDriver {
            durable: durable.clone(),
            leadership: watch::Sender::new(LeaderState::Unknown),
        });
        let mut builder = settings(Server::builder())
            .consensus_driver(driver.clone())
            .clock(clock);
        if let Some(limit_ms) = limit_ms {
            builder = builder
                .timestamp_lead_limit(Duration::from_millis(limit_ms))
                .unwrap();
        }
        let server = builder.build().unwrap();
        let state = server.subscribe();
        let (routes, watch) = server.into_router().unwrap();
        Node {
            client: TsoServiceClient::new(routes),
            driver,
            state,
            watch,
        }
    }

    /// Tell the node that it is the leader. It serves only after its fence is complete.
    pub fn elect(&self, epoch: u128) {
        self.driver.leadership.send_replace(LeaderState::Leader {
            epoch: Epoch(epoch),
        });
    }

    /// Make the node the leader and wait until it serves in this epoch.
    pub async fn lead(&mut self, epoch: u128) {
        self.elect(epoch);
        self.wait_until_leading(epoch).await;
    }

    /// Wait until the node serves in this epoch.
    pub async fn wait_until_leading(&mut self, epoch: u128) {
        loop {
            self.state.mark_unchanged();
            let response = self
                .client
                .get_current_max_safe(GetCurrentMaxSafeRequest {})
                .await
                .unwrap()
                .into_inner();
            if Epoch::from_wire(response.epoch_hi, response.epoch_lo) == Epoch(epoch)
                && matches!(*self.state.borrow(), ServingState::Serving)
            {
                return;
            }
            self.state.changed().await.expect("the node stopped");
        }
    }

    /// Take the leadership away and wait until the node does not serve.
    pub async fn follow(&mut self) {
        self.driver.leadership.send_replace(LeaderState::Follower {
            leader_endpoint: None,
            leader_epoch: None,
        });
        self.wait_until_not_serving().await;
    }

    pub async fn wait_until_not_serving(&mut self) {
        self.state
            .wait_for(|state| matches!(state, ServingState::NotServing { .. }))
            .await
            .expect("the node stopped");
    }

    pub async fn get_ts(&mut self, count: u32) -> Result<GetTsResponse, Status> {
        let response = self.client.get_ts(GetTsRequest { count }).await?;
        Ok(response.into_inner())
    }

    /// Get one timestamp, and return its physical part.
    pub async fn physical_ms(&mut self) -> u64 {
        self.get_ts(1)
            .await
            .expect("the service must answer")
            .physical_ms
    }

    pub async fn acquire(
        &mut self,
        holder: &str,
        holder_epoch: u64,
        ttl_ms: u64,
    ) -> Result<AcquireLeaseResponse, Status> {
        let request = acquire_request(holder, holder_epoch, ttl_ms);
        Ok(self.client.acquire_lease(request).await?.into_inner())
    }

    pub async fn renew(&mut self, lease_id: u64) -> Result<RenewLeaseResponse, Status> {
        let request = RenewLeaseRequest { lease_id };
        Ok(self.client.renew_lease(request).await?.into_inner())
    }

    pub async fn max_safe(&mut self) -> u64 {
        self.client
            .get_current_max_safe(GetCurrentMaxSafeRequest {})
            .await
            .unwrap()
            .into_inner()
            .max_safe_physical_ms
    }

    pub async fn safe_frontier(&mut self) -> u64 {
        self.client
            .get_safe_frontier(GetSafeFrontierRequest {})
            .await
            .unwrap()
            .into_inner()
            .frontier_physical_ms
    }

    pub async fn stop(self) {
        self.watch.shutdown().await.unwrap();
    }
}

pub fn acquire_request(holder: &str, holder_epoch: u64, ttl_ms: u64) -> AcquireLeaseRequest {
    AcquireLeaseRequest {
        holder: holder.as_bytes().to_vec(),
        holder_epoch,
        ttl_ms,
    }
}

/// Check that a lease call was refused because of the limit. The message names the limit, and no
/// leader hint sends the client to a different node.
pub fn assert_refused_by_limit(status: &Status, code: tonic::Code, limit_ms: u64) {
    assert_eq!(status.code(), code, "{status}");
    assert!(
        status
            .message()
            .contains(&format!("limit of {limit_ms} ms")),
        "the refusal must name the limit: {status}"
    );
    assert!(
        matches!(decode_leader_hint(status), LeaderHintLookup::Absent),
        "the refusal must not look like a change of the leader: {status:?}"
    );
}

/// Check that a call was refused because the node does not lead the epoch of the call. Such a
/// refusal sends the client to the leader.
pub fn assert_refused_as_not_leader(status: &Status) {
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert_eq!(status.message(), "not leader");
    assert!(
        matches!(decode_leader_hint(status), LeaderHintLookup::Decoded(_)),
        "the refusal must have a leader hint: {status:?}"
    );
}

/// A request that the test polls.
pub type Call<T> = Pin<Box<dyn Future<Output = Result<T, Status>> + Send>>;

/// Rounds that take a request past its leadership confirmation, which a different task runs. On a
/// current-thread runtime each yield runs that task until it waits.
const ROUNDS: usize = 10;

/// Run a request until only another request or the durable write can wake it.
pub async fn run_until_it_waits<T>(call: &mut Call<T>) {
    for _ in 0..ROUNDS {
        assert!(poll!(call.as_mut()).is_pending(), "the request must wait");
        tokio::task::yield_now().await;
    }
}

/// Run a request that nothing holds up. The test fails if the request still waits.
pub async fn run_to_its_answer<T>(call: &mut Call<T>) -> Result<T, Status> {
    for _ in 0..ROUNDS {
        if let Poll::Ready(answer) = poll!(call.as_mut()) {
            return answer;
        }
        tokio::task::yield_now().await;
    }
    panic!("the request waits, but nothing holds it up");
}

impl Node {
    /// A `GetTs` request that runs only when the test polls it.
    pub fn get_ts_call(&self, count: u32) -> Call<GetTsResponse> {
        let mut client = self.client.clone();
        Box::pin(async move {
            let response = client.get_ts(GetTsRequest { count }).await?;
            Ok(response.into_inner())
        })
    }

    pub fn acquire_call(
        &self,
        holder: &str,
        holder_epoch: u64,
        ttl_ms: u64,
    ) -> Call<AcquireLeaseResponse> {
        let mut client = self.client.clone();
        let request = acquire_request(holder, holder_epoch, ttl_ms);
        Box::pin(async move { Ok(client.acquire_lease(request).await?.into_inner()) })
    }

    pub fn renew_call(&self, lease_id: u64) -> Call<RenewLeaseResponse> {
        let mut client = self.client.clone();
        Box::pin(async move {
            let response = client.renew_lease(RenewLeaseRequest { lease_id }).await?;
            Ok(response.into_inner())
        })
    }

    pub fn release_call(&self, lease_id: u64) -> Call<ReleaseLeaseResponse> {
        let mut client = self.client.clone();
        Box::pin(async move {
            let request = ReleaseLeaseRequest { lease_id };
            Ok(client.release_lease(request).await?.into_inner())
        })
    }

    /// Take each full millisecond of the window. The next request must extend it. Returns the last
    /// millisecond.
    pub async fn use_up_the_window(&mut self, durable: &Durable) -> u64 {
        let writes = durable.writes();
        loop {
            let given = self.get_ts(FULL_MS).await.expect("the window has room");
            assert_eq!(durable.writes(), writes, "the window has room");
            if given.physical_ms == durable.high_water() {
                return given.physical_ms;
            }
        }
    }
}
