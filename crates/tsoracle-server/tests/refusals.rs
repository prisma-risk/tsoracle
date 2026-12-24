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

//! The refusals of each call in each state of a server: which state gives which code, and when a
//! refusal has a leader hint. Includes a server whose fence fails at each step of its work.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::Stream;
use parking_lot::Mutex;
use tokio::sync::watch;
use tonic::service::Routes;
use tonic::{Code, Status};
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::{Epoch, LeaseRecord, PHYSICAL_MS_MAX, PeerEndpoint, SeqKey};
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;
use tsoracle_proto::v1::{
    AcquireLeaseRequest, EpochWire, GetCurrentMaxSafeRequest, GetSafeFrontierRequest,
    GetSeqBatchRequest, GetSeqRequest, GetTsRequest, LeaderHint, LeaderHintLookup,
    ReleaseLeaseRequest, RenewLeaseRequest, SeqRequestEntry, decode_leader_hint,
};
use tsoracle_server::test_fakes::{InMemoryDriver, MockClock};
use tsoracle_server::test_support::{wait_until_not_serving, wait_until_serving};
use tsoracle_server::{Server, ServingState, WatchGuard};

const START_MS: u64 = 1_800_000_000_000;

/// The leader served until the end of its lease of 30 s, so its window ends there too.
const AFTER_THE_WINDOW_MS: u64 = 60_000;

/// The next result of one operation of the driver.
#[derive(Clone, Copy, Debug)]
enum Fault {
    Transient,
    NotLeader,
    Fenced,
    Permanent,
    OutOfRange,
    DenseNotActivated,
    BatchNotActivated,
    LeasesNotActivated,
    SeqOverflow,
    /// A driver that breaks its contract and reports this high-water.
    HighWater(u64),
    /// No result.
    Hang,
}

impl Fault {
    async fn result(self) -> Result<u64, ConsensusError> {
        let source = || Box::new(std::io::Error::other("injected"));
        Err(match self {
            Self::Transient => ConsensusError::TransientDriver(source()),
            Self::NotLeader => ConsensusError::NotLeader { observed: None },
            Self::Fenced => ConsensusError::Fenced {
                expected: Epoch(1),
                current: Epoch(7),
            },
            Self::Permanent => ConsensusError::PermanentDriver(source()),
            Self::OutOfRange => ConsensusError::AdvanceOutOfRange(u64::MAX),
            Self::DenseNotActivated => ConsensusError::DenseNotActivated {
                required: 5,
                active: 4,
            },
            Self::BatchNotActivated => ConsensusError::DenseBatchNotActivated {
                required: 6,
                active: 5,
            },
            Self::LeasesNotActivated => ConsensusError::LeasesNotActivated {
                required: 7,
                active: 6,
            },
            Self::SeqOverflow => ConsensusError::SeqOverflow,
            Self::HighWater(value) => return Ok(value),
            Self::Hang => std::future::pending().await,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Operation {
    LoadHighWater,
    LoadLeases,
    PersistHighWater,
    PersistLeases,
    AdvanceDense,
    Confirm,
}

/// A driver whose operations fail while the test sets a fault for them.
#[derive(Default)]
struct Driver {
    inner: InMemoryDriver,
    faults: Mutex<BTreeMap<Operation, Fault>>,
}

impl Driver {
    fn fail(&self, operation: Operation, fault: Fault) {
        self.faults.lock().insert(operation, fault);
    }

    fn repair(&self) {
        self.faults.lock().clear();
    }

    async fn fault(&self, operation: Operation) -> Option<Result<u64, ConsensusError>> {
        let fault = self.faults.lock().get(&operation).copied()?;
        Some(fault.result().await)
    }
}

#[async_trait::async_trait]
impl ConsensusDriver for Driver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        self.inner.leadership_events()
    }

    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        match self.fault(Operation::LoadHighWater).await {
            Some(result) => result,
            None => self.inner.load_high_water().await,
        }
    }

    async fn persist_high_water(&self, at_least: u64, epoch: Epoch) -> Result<u64, ConsensusError> {
        match self.fault(Operation::PersistHighWater).await {
            Some(result) => result,
            None => self.inner.persist_high_water(at_least, epoch).await,
        }
    }

    async fn confirm_leadership(&self, _: Epoch) -> Result<(), ConsensusError> {
        match self.fault(Operation::Confirm).await {
            Some(result) => result.map(drop),
            None => Ok(()),
        }
    }

    async fn advance_dense(&self, _: &SeqKey, _: u32, _: Epoch) -> Result<u64, ConsensusError> {
        self.fault(Operation::AdvanceDense).await.unwrap_or(Ok(1))
    }

    async fn advance_dense_batch(
        &self,
        entries: &[(SeqKey, u32)],
        _: Epoch,
    ) -> Result<Vec<u64>, ConsensusError> {
        let start = self.fault(Operation::AdvanceDense).await.unwrap_or(Ok(1))?;
        Ok(vec![start; entries.len()])
    }

    async fn load_leases(&self) -> Result<Vec<LeaseRecord>, ConsensusError> {
        if let Some(result) = self.fault(Operation::LoadLeases).await {
            result?;
        }
        self.inner.load_leases().await
    }

    async fn persist_leases(
        &self,
        live: &[LeaseRecord],
        epoch: Epoch,
    ) -> Result<(), ConsensusError> {
        if let Some(result) = self.fault(Operation::PersistLeases).await {
            result?;
        }
        self.inner.persist_leases(live, epoch).await
    }
}

/// The calls whose refusal can send the client to another server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    GetTs,
    GetSeq,
    GetSeqBatch,
    AcquireLease,
    RenewLease,
    ReleaseLease,
}

const CALLS: [Call; 6] = [
    Call::GetTs,
    Call::GetSeq,
    Call::GetSeqBatch,
    Call::AcquireLease,
    Call::RenewLease,
    Call::ReleaseLease,
];

/// A server without a socket.
struct Node {
    driver: Arc<Driver>,
    clock: Arc<MockClock>,
    client: TsoServiceClient<Routes>,
    state: watch::Receiver<ServingState>,
    lease_id: u64,
    _watch: WatchGuard,
}

impl Node {
    /// A server that does not serve and knows no leader.
    fn start() -> Self {
        let (driver, clock) = (
            Arc::new(Driver::default()),
            Arc::new(MockClock::new(START_MS)),
        );
        let server = Server::builder()
            .consensus_driver(driver.clone())
            .clock(clock.clone())
            .build()
            .expect("build the server");
        let state = server.subscribe();
        let (routes, watch) = server.into_router().expect("assemble the routes");
        Self {
            driver,
            clock,
            client: TsoServiceClient::new(routes),
            state,
            lease_id: 1,
            _watch: watch,
        }
    }

    /// A server that serves epoch 1 and has one lease.
    async fn leader() -> Self {
        let mut node = Self::start();
        node.lead(1).await;
        node.lease_id = node
            .acquire("first")
            .await
            .expect("a healthy leader grants");
        node
    }

    async fn lead(&mut self, epoch: u128) {
        self.driver.inner.become_leader(Epoch(epoch));
        wait_until_serving(&mut self.state).await;
    }

    async fn acquire(&mut self, holder: &str) -> Result<u64, Status> {
        let request = AcquireLeaseRequest {
            holder: holder.as_bytes().to_vec(),
            holder_epoch: 1,
            ttl_ms: 30_000,
        };
        let answer = self.client.acquire_lease(request).await?;
        Ok(answer.into_inner().lease_id)
    }

    async fn call(&mut self, call: Call) -> Result<(), Status> {
        let (key, lease_id) = ("key".to_owned(), self.lease_id);
        match call {
            Call::GetTs => self
                .client
                .get_ts(GetTsRequest { count: 1 })
                .await
                .map(drop),
            Call::GetSeq => self
                .client
                .get_seq(GetSeqRequest { key, count: 1 })
                .await
                .map(drop),
            Call::GetSeqBatch => self
                .client
                .get_seq_batch(GetSeqBatchRequest {
                    entries: vec![SeqRequestEntry { key, count: 1 }],
                })
                .await
                .map(drop),
            Call::AcquireLease => self.acquire("second").await.map(drop),
            Call::RenewLease => self
                .client
                .renew_lease(RenewLeaseRequest { lease_id })
                .await
                .map(drop),
            Call::ReleaseLease => self
                .client
                .release_lease(ReleaseLeaseRequest { lease_id })
                .await
                .map(drop),
        }
    }

    async fn refusal(&mut self, call: Call, state: &str) -> Status {
        match self.call(call).await {
            Ok(()) => panic!("{call:?} got an answer, {state}"),
            Err(status) => status,
        }
    }

    async fn wait_for_the_end_of_the_epoch(&mut self) {
        let end = wait_until_not_serving(&mut self.state);
        // The virtual time passes only when no task can run.
        let end = tokio::time::timeout(Duration::from_secs(60), end).await;
        end.expect("the server does not serve");
    }

    /// Each call gets the refusal of a server that does not lead. `named` is the leader that the
    /// server knows, and `epoch` the epoch that it knows.
    async fn assert_not_leader(&mut self, named: Option<&str>, epoch: Option<u64>, state: &str) {
        for call in CALLS {
            let status = self.refusal(call, state).await;
            assert_eq!(status.code(), Code::FailedPrecondition, "{call:?}, {state}");
            let hint = hint(&status);
            if call == Call::GetTs && named.is_none() {
                assert_eq!(hint, None, "{call:?}, {state}");
                continue;
            }
            let expected = LeaderHint {
                leader_endpoint: named.map(str::to_owned),
                leader_epoch: epoch.map(|lo| EpochWire { hi: 0, lo }),
            };
            assert_eq!(hint, Some(expected), "{call:?}, {state}");
        }
    }

    /// A server that does not serve promises nothing about earlier timestamps.
    async fn assert_no_bound(&mut self, state: &str) {
        let bound = self
            .client
            .get_current_max_safe(GetCurrentMaxSafeRequest {});
        let bound = bound.await.expect("the call has no refusal").into_inner();
        assert_eq!(bound.max_safe_physical_ms, 0, "{state}");
        let frontier = self.client.get_safe_frontier(GetSafeFrontierRequest {});
        let frontier = frontier
            .await
            .expect("the call has no refusal")
            .into_inner();
        assert_eq!(frontier.frontier_physical_ms, 0, "{state}");
    }
}

fn hint(status: &Status) -> Option<LeaderHint> {
    match decode_leader_hint(status) {
        LeaderHintLookup::Absent => None,
        LeaderHintLookup::Decoded(hint) => Some(hint),
        LeaderHintLookup::Malformed => panic!("a malformed hint: {status:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn follower_names_its_leader_for_each_call() {
    let mut node = Node::leader().await;
    let endpoint = PeerEndpoint::try_from("leader:7000").unwrap();
    let driver = node.driver.clone();
    driver
        .inner
        .become_follower_with_epoch(Some(endpoint.clone()), Some(Epoch(3)));
    node.wait_for_the_end_of_the_epoch().await;
    node.assert_not_leader(Some("leader:7000"), Some(3), "a follower")
        .await;
    driver
        .inner
        .become_follower_with_epoch(Some(endpoint), None);
    let has_no_epoch = |state: &ServingState| {
        matches!(
            state,
            ServingState::NotServing {
                leader_epoch: None,
                ..
            }
        )
    };
    node.state.wait_for(has_no_epoch).await.unwrap();
    node.assert_not_leader(Some("leader:7000"), None, "an epoch is not known")
        .await;
}

#[tokio::test(start_paused = true)]
async fn server_that_knows_no_leader_marks_the_refusal_of_a_sequence_or_lease_call() {
    let mut node = Node::start();
    node.assert_not_leader(None, None, "before the first event")
        .await;

    let mut node = Node::leader().await;
    node.driver
        .inner
        .become_follower_with_epoch(None, Some(Epoch(3)));
    node.wait_for_the_end_of_the_epoch().await;
    node.assert_not_leader(None, Some(3), "only the epoch is known")
        .await;

    let mut node = Node::leader().await;
    node.driver.fail(Operation::PersistHighWater, Fault::Hang);
    node.driver.inner.become_leader(Epoch(2));
    node.wait_for_the_end_of_the_epoch().await;
    node.assert_not_leader(None, None, "a fence that runs")
        .await;
}

/// A server can lead for its own view while the driver refuses each operation of its epoch.
#[tokio::test(start_paused = true)]
async fn leader_of_an_old_epoch_refuses_like_a_server_without_a_leader() {
    for fault in [Fault::NotLeader, Fault::Fenced] {
        for call in CALLS {
            let mut node = Node::leader().await;
            if call == Call::GetTs {
                // The window ends, so this call needs an operation of the driver too.
                node.clock.advance(AFTER_THE_WINDOW_MS);
            }
            for operation in [
                Operation::PersistHighWater,
                Operation::PersistLeases,
                Operation::AdvanceDense,
            ] {
                node.driver.fail(operation, fault);
            }
            let state = format!("{call:?}, {fault:?}");
            let status = node.refusal(call, &state).await;
            assert_eq!(status.code(), Code::FailedPrecondition, "{state}");
            let hint = hint(&status);
            assert_eq!(hint.is_some(), call != Call::GetTs, "{state}: {hint:?}");
            assert_eq!(hint.and_then(|hint| hint.leader_endpoint), None, "{state}");
        }
    }
}

/// The refusal is the same while the window lasts and after its end, and each form of a missing
/// quorum gives it.
#[tokio::test(start_paused = true)]
async fn leader_without_a_quorum_gives_one_refusal_before_and_after_the_end_of_its_window() {
    for confirmation in [Fault::Transient, Fault::NotLeader, Fault::Hang] {
        for persist in [Fault::Transient, Fault::Hang] {
            let mut node = Node::leader().await;
            node.driver.fail(Operation::Confirm, confirmation);
            node.driver.fail(Operation::PersistHighWater, persist);
            let state = format!("confirmation {confirmation:?}, persist {persist:?}");
            let before = node.refusal(Call::GetTs, &state).await;
            node.clock.advance(AFTER_THE_WINDOW_MS);
            let after = node.refusal(Call::GetTs, &state).await;
            assert_eq!(before.code(), Code::FailedPrecondition, "{state}");
            assert_eq!(before.code(), after.code(), "{state}: {after:?}");
            assert_eq!(before.message(), after.message(), "{state}");
            assert_eq!((hint(&before), hint(&after)), (None, None), "{state}");
            for call in [Call::AcquireLease, Call::RenewLease, Call::ReleaseLease] {
                let status = node.refusal(call, &state).await;
                assert_eq!(status.code(), Code::FailedPrecondition, "{call:?}, {state}");
                assert!(hint(&status).is_some(), "{call:?}, {state}");
            }
            // The server still leads. It serves again when the quorum returns.
            node.driver.repair();
            node.call(Call::GetTs)
                .await
                .expect("a leader with a quorum");
        }
    }
}

/// The driver itself fails, and a quorum confirms the leader. Another server cannot help.
#[tokio::test(start_paused = true)]
async fn leader_with_a_quorum_and_a_failed_persist_is_unavailable() {
    let mut node = Node::leader().await;
    node.driver
        .fail(Operation::PersistHighWater, Fault::Transient);
    node.call(Call::GetTs)
        .await
        .expect("the window still lasts");
    node.clock.advance(AFTER_THE_WINDOW_MS);
    let status = node.refusal(Call::GetTs, "after the window").await;
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert_eq!(hint(&status), None);
}

/// The other reasons for `FAILED_PRECONDITION`. A trailer would send the client to a wait.
#[tokio::test(start_paused = true)]
async fn refusal_for_another_reason_has_no_trailer() {
    let dense = Operation::AdvanceDense;
    let leases = Operation::PersistLeases;
    let cases = [
        (Call::GetSeq, dense, Fault::DenseNotActivated),
        (Call::GetSeq, dense, Fault::SeqOverflow),
        (Call::GetSeqBatch, dense, Fault::BatchNotActivated),
        (Call::GetSeqBatch, dense, Fault::SeqOverflow),
        (Call::AcquireLease, leases, Fault::LeasesNotActivated),
        (Call::RenewLease, leases, Fault::LeasesNotActivated),
        (Call::ReleaseLease, leases, Fault::LeasesNotActivated),
    ];
    for (call, operation, fault) in cases {
        let mut node = Node::leader().await;
        node.driver.fail(operation, fault);
        let state = format!("{call:?}, {fault:?}");
        let status = node.refusal(call, &state).await;
        assert_eq!(status.code(), Code::FailedPrecondition, "{state}");
        assert_eq!(hint(&status), None, "{state}");
    }
    let mut node = Node::leader().await;
    node.clock.advance(AFTER_THE_WINDOW_MS);
    let status = node.refusal(Call::RenewLease, "an expired lease").await;
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(hint(&status), None);
}

/// A fence of epoch 2 fails at each step after the server served epoch 1. The server then gives
/// nothing of the two epochs. A failure that can go away is followed by an epoch 3 of its own.
#[tokio::test(start_paused = true)]
async fn server_whose_fence_fails_serves_neither_epoch() {
    use Operation::{LoadHighWater, LoadLeases, PersistHighWater};
    // The last value tells whether the server still follows the events after the failure.
    let cases = [
        (LoadHighWater, Fault::Transient, true),
        (LoadHighWater, Fault::NotLeader, true),
        (LoadHighWater, Fault::Permanent, false),
        (LoadHighWater, Fault::HighWater(PHYSICAL_MS_MAX + 1), false),
        (LoadLeases, Fault::Transient, true),
        (LoadLeases, Fault::NotLeader, true),
        (LoadLeases, Fault::Permanent, false),
        (PersistHighWater, Fault::Transient, true),
        (PersistHighWater, Fault::NotLeader, true),
        (PersistHighWater, Fault::Fenced, true),
        (PersistHighWater, Fault::Permanent, false),
        (PersistHighWater, Fault::OutOfRange, false),
        // Below the floor and above the largest timestamp: the last checks of the fence.
        (PersistHighWater, Fault::HighWater(1), false),
        (
            PersistHighWater,
            Fault::HighWater(PHYSICAL_MS_MAX + 1),
            false,
        ),
    ];
    for (operation, fault, continues) in cases {
        let state = format!("{operation:?} fails with {fault:?}");
        let mut node = Node::leader().await;
        node.driver.fail(operation, fault);
        node.driver.inner.become_leader(Epoch(2));
        node.wait_for_the_end_of_the_epoch().await;
        // The virtual time passes when no task can run, so the fence reached its failure.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !matches!(*node.state.borrow(), ServingState::Serving),
            "{state}"
        );
        node.assert_not_leader(None, None, &state).await;
        node.assert_no_bound(&state).await;

        node.driver.repair();
        node.driver.inner.become_leader(Epoch(3));
        if !continues {
            tokio::time::sleep(Duration::from_secs(1)).await;
            node.assert_not_leader(None, None, &state).await;
            node.assert_no_bound(&state).await;
            continue;
        }
        wait_until_serving(&mut node.state).await;
        for call in CALLS {
            let answer = node.call(call).await;
            answer.unwrap_or_else(|status| panic!("{call:?} after {state}: {status:?}"));
        }
        let answer = node.client.get_ts(GetTsRequest { count: 1 }).await;
        let answer = answer.expect("a healthy leader answers").into_inner();
        assert_eq!((answer.epoch_hi, answer.epoch_lo), (0, 3), "{state}");
    }
}
