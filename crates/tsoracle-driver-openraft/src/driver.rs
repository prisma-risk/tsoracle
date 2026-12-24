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

// #[PerformanceCriticalPath]
//! `ConsensusDriver` impl on top of any [`OpenraftHighWaterHost`].
//!
//! [`OpenraftDriver`] is a thin bridge: it owns the trait-surface boilerplate
//! and leadership-event mapping, then delegates storage/submission to the
//! supplied host. The bundled [`crate::StandaloneHost`] gives you the original
//! "owns its own raft cluster" behavior; services that already run an openraft
//! cluster implement [`OpenraftHighWaterHost`] directly against their existing
//! cluster.
//!
//! # Fencing
//!
//! `persist_high_water(_, epoch)` deliberately ignores the `epoch` argument.
//! Monotonicity is enforced inside the state machine's apply path
//! (`max(prev, at_least)`); a stale leader can still submit a write, but the
//! result is either dropped by `client_write`'s `ForwardToLeader` path or
//! absorbed by the apply-time `max`. Both outcomes preserve correctness
//! without a term-based pre-check.
//!
//! `confirm_leadership(epoch)` compares the epoch with the raft term, because an answer from an old
//! term is wrong also when the node leads again: the host proves that a quorum still follows this
//! node in exactly that term.
//!
//! `persist_leases(_, epoch)` is the other exception. It replaces the durable lease set wholesale,
//! so there is no monotone merge to absorb a stale write. The epoch travels in the `SetLeases`
//! entry as the expected raft term, and the state machine applies the set only when the entry's log
//! id carries that term.

use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use futures::{Stream, StreamExt};
use openraft::RaftTypeConfig;
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::Epoch;
use tsoracle_openraft_toolkit::BATCH_WRITE_VERSION;
use tsoracle_openraft_toolkit::DENSE_WRITE_VERSION;
use tsoracle_openraft_toolkit::LEASE_WRITE_VERSION;
use tsoracle_openraft_toolkit::LeadershipState;
use tsoracle_openraft_toolkit::leadership_events_from_metrics;

use crate::host::OpenraftHighWaterHost;
use crate::type_config::ServiceEndpoint;

/// Driver bridging any [`OpenraftHighWaterHost`] to
/// [`tsoracle_consensus::ConsensusDriver`].
///
/// Owns the leadership-mapping and trait-surface boilerplate; delegates the
/// actual high-water storage to the host. The leader's tsoracle service
/// endpoint is read directly from the membership node via the
/// [`ServiceEndpoint`] trait; no static peer map is required.
pub struct OpenraftDriver<H: OpenraftHighWaterHost> {
    host: Arc<H>,
}

impl<H: OpenraftHighWaterHost> OpenraftDriver<H> {
    /// Build a driver from a host value.
    pub fn new(host: H) -> Arc<Self> {
        Arc::new(Self {
            host: Arc::new(host),
        })
    }

    /// Build a driver from a pre-shared `Arc<H>`.
    pub fn from_arc(host: Arc<H>) -> Arc<Self> {
        Arc::new(Self { host })
    }
}

#[async_trait]
impl<H: OpenraftHighWaterHost> ConsensusDriver for OpenraftDriver<H>
where
    <H::Config as RaftTypeConfig>::Node: ServiceEndpoint,
{
    /// Return a stream of [`LeaderState`] transitions.
    ///
    /// Goes through the toolkit's `leadership_events_from_metrics` (the
    /// by-value entry point) rather than `leadership_events(&raft)` to
    /// side-step a Rust 2024 lifetime-over-capture issue: the `&raft` form
    /// would require the returned stream to borrow from `raft`, but we want
    /// `'static`. The cloned host then rides along inside the private
    /// `KeepAlive` stream wrapper so
    /// dropping the outer driver doesn't shut the raft down.
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        let host = Arc::clone(&self.host);
        Box::pin(owned_leadership_stream::<H>(host))
    }

    /// Read the durably-persisted high-water mark via the host.
    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        self.host.current_high_water().await
    }

    /// Prove via the host that a quorum still follows this node in the term behind `epoch`.
    async fn confirm_leadership(&self, epoch: Epoch) -> Result<(), ConsensusError> {
        self.host.confirm_leadership(raft_term(epoch)?).await
    }

    /// Submit a "bump to at_least" proposal via the host.
    ///
    /// The `epoch` arg is intentionally ignored: fencing is the state
    /// machine's monotonicity guarantee (`max(prev, at_least)`), not a
    /// term-based pre-check.
    async fn persist_high_water(
        &self,
        at_least: u64,
        _epoch: Epoch,
    ) -> Result<u64, ConsensusError> {
        // Reject an out-of-range value before it enters the replicated log:
        // the apply path computes an unchecked `max(prev, at_least)`, so a
        // committed poison value can never be served and cannot self-heal.
        tsoracle_consensus::reject_out_of_range_advance(at_least)?;
        self.host.submit_advance(at_least).await
    }

    /// Advance the dense counter for `key` by `count`, gated on format
    /// activation.
    ///
    /// The `_expected_epoch` arg is intentionally ignored, mirroring
    /// `persist_high_water`: openraft's leadership fence rejects a stale
    /// leader's `client_write`, and the per-key fetch-add is linearized by the
    /// committed log.
    async fn advance_dense(
        &self,
        key: &tsoracle_core::SeqKey,
        count: u32,
        _expected_epoch: Epoch,
    ) -> Result<u64, ConsensusError> {
        // Rollout gate: refuse until the dense format is active cluster-wide.
        // Appending an `AdvanceDense` entry before activation could hand an
        // un-upgraded follower an entry it cannot decode.
        let active = self.host.active_write_version();
        if active < DENSE_WRITE_VERSION {
            return Err(ConsensusError::DenseNotActivated {
                required: DENSE_WRITE_VERSION,
                active,
            });
        }
        self.host.submit_advance_dense(key, count).await
    }

    /// Atomic multi-key dense fetch-add, gated on batch-format activation.
    /// `_expected_epoch` is ignored for the same reason as `advance_dense`
    /// (openraft's leadership fence + committed-log linearization).
    async fn advance_dense_batch(
        &self,
        entries: &[(tsoracle_core::SeqKey, u32)],
        _expected_epoch: Epoch,
    ) -> Result<Vec<u64>, ConsensusError> {
        // Rollout gate: refuse until the batch format is active cluster-wide, so
        // no un-upgraded follower is ever handed an AdvanceDenseBatch entry it
        // cannot decode.
        let active = self.host.active_write_version();
        if active < BATCH_WRITE_VERSION {
            return Err(ConsensusError::DenseBatchNotActivated {
                required: BATCH_WRITE_VERSION,
                active,
            });
        }
        self.host.submit_advance_dense_batch(entries).await
    }

    /// Read a key's committed dense counter (0 if absent), linearized.
    async fn load_dense_seq(&self, key: &tsoracle_core::SeqKey) -> Result<u64, ConsensusError> {
        self.host.current_dense_seq(key).await
    }

    /// Read the durable lease set via the host, linearized. Not gated on activation: before it, the committed set is simply empty.
    async fn load_leases(&self) -> Result<Vec<tsoracle_core::LeaseRecord>, ConsensusError> {
        self.host.current_leases().await
    }

    /// Replace the durable lease set, fenced by `epoch`.
    ///
    /// Gated on lease activation like the dense paths. Unlike `persist_high_water`, `epoch` is load-bearing: it is the raft term the server's leadership was established in, and the state machine applies the set only if the entry commits in that same term. A node that lost leadership and won it back appends in a later term, so a set it projected before the flap is refused instead of overwriting leases granted since.
    async fn persist_leases(
        &self,
        live: &[tsoracle_core::LeaseRecord],
        epoch: Epoch,
    ) -> Result<(), ConsensusError> {
        // Rollout gate: refuse until the lease format is active cluster-wide, so no un-upgraded follower is handed a SetLeases entry or a lease-bearing snapshot it cannot decode.
        let active = self.host.active_write_version();
        if active < LEASE_WRITE_VERSION {
            return Err(ConsensusError::LeasesNotActivated {
                required: LEASE_WRITE_VERSION,
                active,
            });
        }
        self.host.submit_set_leases(raft_term(epoch)?, live).await
    }
}

/// The raft term behind an epoch. Epochs that this driver publishes are raft terms widened from
/// `u64`, so it never issued a wider one.
fn raft_term(epoch: Epoch) -> Result<u64, ConsensusError> {
    u64::try_from(epoch.0).map_err(|_| {
        ConsensusError::PermanentDriver(
            format!("epoch {epoch:?} is not a raft term issued by this driver").into(),
        )
    })
}

/// Build a `'static` `Stream<Item = LeaderState>` from an owned host handle.
///
/// The cloned `Arc<H>` rides along inside [`KeepAlive`] so the host (and the
/// raft it owns) outlives the stream's polling.
fn owned_leadership_stream<H: OpenraftHighWaterHost>(
    host: Arc<H>,
) -> impl Stream<Item = LeaderState> + Send + 'static
where
    <H::Config as RaftTypeConfig>::Node: ServiceEndpoint,
{
    let rx = host.metrics();
    let inner: Pin<Box<dyn Stream<Item = LeaderState> + Send>> = Box::pin(
        leadership_events_from_metrics::<H::Config>(rx).map(map_leader_state::<H::Config>),
    );
    KeepAlive { _host: host, inner }
}

/// Stream wrapper that keeps an `Arc<H>` alive for the duration of the inner
/// stream. Without this, the cloned host would drop at the end of
/// `owned_leadership_stream` and shut the raft down once the outer driver
/// lost its other reference.
struct KeepAlive<H: OpenraftHighWaterHost> {
    _host: Arc<H>,
    inner: Pin<Box<dyn Stream<Item = LeaderState> + Send>>,
}

impl<H: OpenraftHighWaterHost> Stream for KeepAlive<H> {
    type Item = LeaderState;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

/// Project a toolkit [`LeadershipState`] into a tsoracle-consensus
/// [`LeaderState`].
///
/// On the follower branch, `leader_epoch` is the follower's term (equal to the
/// leader's term once a leader is accepted) and `leader_endpoint` is read
/// directly from the leader's membership node via [`ServiceEndpoint::service_endpoint`].
/// A node with an empty service endpoint, or the absence of a known leader,
/// yields `leader_endpoint: None`.
fn map_leader_state<C: RaftTypeConfig>(s: LeadershipState<C>) -> LeaderState
where
    C::Node: ServiceEndpoint,
{
    match s {
        LeadershipState::Leader { term } => LeaderState::Leader {
            epoch: Epoch(u128::from(term)),
        },
        LeadershipState::Follower { term, leader } => LeaderState::Follower {
            leader_endpoint: leader.and_then(|(_id, node)| node.service_endpoint()),
            leader_epoch: Some(Epoch(u128::from(term))),
        },
        LeadershipState::Candidate { .. }
        | LeadershipState::Learner
        | LeadershipState::Shutdown => LeaderState::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::map_leader_state;
    use crate::type_config::TypeConfig;
    use tsoracle_consensus::LeaderState;
    use tsoracle_core::{Epoch, PeerEndpoint};
    use tsoracle_openraft_toolkit::LeadershipState;

    #[test]
    fn follower_resolves_endpoint_from_node_service_endpoint() {
        let state = map_leader_state::<TypeConfig>(LeadershipState::Follower {
            term: 4,
            leader: Some((
                2u64,
                crate::type_config::OpenraftPeer {
                    addr: "node-2:50052".into(),
                    service_endpoint: "node-2:50051".into(),
                    admin_endpoint: String::new(),
                },
            )),
        });
        assert_eq!(
            state,
            LeaderState::Follower {
                leader_endpoint: Some(PeerEndpoint::try_from("node-2:50051").unwrap()),
                leader_epoch: Some(Epoch(4)),
            }
        );
    }

    #[test]
    fn follower_with_endpointless_node_has_no_endpoint() {
        let state = map_leader_state::<TypeConfig>(LeadershipState::Follower {
            term: 5,
            leader: Some((
                2u64,
                crate::type_config::OpenraftPeer {
                    addr: "node-2:50052".into(),
                    service_endpoint: String::new(),
                    admin_endpoint: String::new(),
                },
            )),
        });
        assert_eq!(
            state,
            LeaderState::Follower {
                leader_endpoint: None,
                leader_epoch: Some(Epoch(5)),
            }
        );
    }

    #[test]
    fn follower_with_no_leader_maps_to_follower_with_epoch() {
        let state = map_leader_state::<TypeConfig>(LeadershipState::Follower {
            term: 3,
            leader: None,
        });
        assert_eq!(
            state,
            LeaderState::Follower {
                leader_endpoint: None,
                leader_epoch: Some(Epoch(3)),
            }
        );
    }

    #[test]
    fn leader_maps_to_leader_with_epoch() {
        let s = map_leader_state::<TypeConfig>(LeadershipState::Leader { term: 7 });
        assert_eq!(s, LeaderState::Leader { epoch: Epoch(7) });
    }

    #[test]
    fn candidate_maps_to_unknown() {
        let s = map_leader_state::<TypeConfig>(LeadershipState::Candidate { term: 5 });
        assert_eq!(s, LeaderState::Unknown);
    }

    #[test]
    fn learner_maps_to_unknown() {
        let s = map_leader_state::<TypeConfig>(LeadershipState::Learner);
        assert_eq!(s, LeaderState::Unknown);
    }

    #[test]
    fn shutdown_maps_to_unknown() {
        let s = map_leader_state::<TypeConfig>(LeadershipState::Shutdown);
        assert_eq!(s, LeaderState::Unknown);
    }

    /// A host whose `submit_advance` echoes the requested value back as the
    /// persisted high-water. It owns only a metrics watch (the piggy-back
    /// shape), so it boots without a raft cluster. The echo lets a
    /// `persist_high_water` test distinguish "the range guard rejected the
    /// value before submission" from "the value was submitted and persisted":
    /// an out-of-range value that reaches `submit_advance` comes back as
    /// `Ok(at_least)`, so an `Err` proves the guard fired first.
    struct EchoHost {
        rx: openraft::type_config::alias::WatchReceiverOf<
            TypeConfig,
            openraft::RaftMetrics<TypeConfig>,
        >,
    }

    #[async_trait::async_trait]
    impl crate::host::OpenraftHighWaterHost for EchoHost {
        type Config = TypeConfig;

        fn metrics(
            &self,
        ) -> openraft::type_config::alias::WatchReceiverOf<
            Self::Config,
            openraft::RaftMetrics<Self::Config>,
        > {
            self.rx.clone()
        }

        async fn current_high_water(&self) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Ok(0)
        }

        async fn submit_advance(
            &self,
            at_least: u64,
        ) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Ok(at_least)
        }

        fn active_write_version(&self) -> u8 {
            tsoracle_openraft_toolkit::BASELINE_WRITE_VERSION
        }

        async fn submit_advance_dense(
            &self,
            _key: &tsoracle_core::SeqKey,
            _count: u32,
        ) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Err(tsoracle_consensus::ConsensusError::DenseUnsupported)
        }

        async fn submit_advance_dense_batch(
            &self,
            _entries: &[(tsoracle_core::SeqKey, u32)],
        ) -> Result<Vec<u64>, tsoracle_consensus::ConsensusError> {
            Err(tsoracle_consensus::ConsensusError::DenseUnsupported)
        }

        async fn current_dense_seq(
            &self,
            _key: &tsoracle_core::SeqKey,
        ) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Err(tsoracle_consensus::ConsensusError::DenseUnsupported)
        }
    }

    fn echo_driver() -> std::sync::Arc<super::OpenraftDriver<EchoHost>> {
        use openraft::type_config::TypeConfigExt;
        let metrics = openraft::RaftMetrics::<TypeConfig>::new_initial(1u64);
        let (_tx, rx) = <TypeConfig as TypeConfigExt>::watch_channel(metrics);
        super::OpenraftDriver::new(EchoHost { rx })
    }

    /// A host whose `active_write_version` returns a caller-supplied value,
    /// used to test the activation gate at an exact version boundary.
    struct VersionedEchoHost {
        version: u8,
        rx: openraft::type_config::alias::WatchReceiverOf<
            TypeConfig,
            openraft::RaftMetrics<TypeConfig>,
        >,
    }

    #[async_trait::async_trait]
    impl crate::host::OpenraftHighWaterHost for VersionedEchoHost {
        type Config = TypeConfig;

        fn metrics(
            &self,
        ) -> openraft::type_config::alias::WatchReceiverOf<
            Self::Config,
            openraft::RaftMetrics<Self::Config>,
        > {
            self.rx.clone()
        }

        async fn current_high_water(&self) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Ok(0)
        }

        async fn submit_advance(
            &self,
            at_least: u64,
        ) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Ok(at_least)
        }

        fn active_write_version(&self) -> u8 {
            self.version
        }

        async fn submit_advance_dense(
            &self,
            _key: &tsoracle_core::SeqKey,
            _count: u32,
        ) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Err(tsoracle_consensus::ConsensusError::DenseUnsupported)
        }

        async fn submit_advance_dense_batch(
            &self,
            _entries: &[(tsoracle_core::SeqKey, u32)],
        ) -> Result<Vec<u64>, tsoracle_consensus::ConsensusError> {
            Err(tsoracle_consensus::ConsensusError::DenseUnsupported)
        }

        async fn current_dense_seq(
            &self,
            _key: &tsoracle_core::SeqKey,
        ) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Err(tsoracle_consensus::ConsensusError::DenseUnsupported)
        }
    }

    fn versioned_echo_driver(
        version: u8,
    ) -> std::sync::Arc<super::OpenraftDriver<VersionedEchoHost>> {
        use openraft::type_config::TypeConfigExt;
        let metrics = openraft::RaftMetrics::<TypeConfig>::new_initial(1u64);
        let (_tx, rx) = <TypeConfig as TypeConfigExt>::watch_channel(metrics);
        super::OpenraftDriver::new(VersionedEchoHost { version, rx })
    }

    #[tokio::test]
    async fn advance_dense_returns_dense_not_activated_below_dense_write_version() {
        use tsoracle_consensus::ConsensusDriver;
        use tsoracle_openraft_toolkit::BASELINE_WRITE_VERSION;
        use tsoracle_openraft_toolkit::DENSE_WRITE_VERSION;

        let driver = versioned_echo_driver(BASELINE_WRITE_VERSION);
        let key = tsoracle_core::SeqKey::try_new("k").unwrap();
        let err = driver
            .advance_dense(&key, 1, Epoch::ZERO)
            .await
            .expect_err("advance_dense must be rejected when dense is not activated");
        assert!(
            matches!(
                err,
                tsoracle_consensus::ConsensusError::DenseNotActivated { required, active }
                if required == DENSE_WRITE_VERSION && active == BASELINE_WRITE_VERSION
            ),
            "expected DenseNotActivated, got {err:?}"
        );
    }

    /// A host whose `submit_advance_dense_batch` echoes back fixed starts so the
    /// driver's success-delegation path is exercised at BATCH_WRITE_VERSION.
    struct BatchEchoHost {
        version: u8,
        rx: openraft::type_config::alias::WatchReceiverOf<
            TypeConfig,
            openraft::RaftMetrics<TypeConfig>,
        >,
    }

    #[async_trait::async_trait]
    impl crate::host::OpenraftHighWaterHost for BatchEchoHost {
        type Config = TypeConfig;

        fn metrics(
            &self,
        ) -> openraft::type_config::alias::WatchReceiverOf<
            Self::Config,
            openraft::RaftMetrics<Self::Config>,
        > {
            self.rx.clone()
        }

        async fn current_high_water(&self) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Ok(0)
        }

        async fn submit_advance(
            &self,
            at_least: u64,
        ) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Ok(at_least)
        }

        fn active_write_version(&self) -> u8 {
            self.version
        }

        async fn submit_advance_dense(
            &self,
            _key: &tsoracle_core::SeqKey,
            _count: u32,
        ) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Err(tsoracle_consensus::ConsensusError::DenseUnsupported)
        }

        /// Echo fixed starts: entry i gets start = i * 100.
        async fn submit_advance_dense_batch(
            &self,
            entries: &[(tsoracle_core::SeqKey, u32)],
        ) -> Result<Vec<u64>, tsoracle_consensus::ConsensusError> {
            Ok(entries
                .iter()
                .enumerate()
                .map(|(i, _)| i as u64 * 100)
                .collect())
        }

        async fn current_dense_seq(
            &self,
            _key: &tsoracle_core::SeqKey,
        ) -> Result<u64, tsoracle_consensus::ConsensusError> {
            Err(tsoracle_consensus::ConsensusError::DenseUnsupported)
        }
    }

    fn batch_echo_driver(version: u8) -> std::sync::Arc<super::OpenraftDriver<BatchEchoHost>> {
        use openraft::type_config::TypeConfigExt;
        let metrics = openraft::RaftMetrics::<TypeConfig>::new_initial(1u64);
        let (_tx, rx) = <TypeConfig as TypeConfigExt>::watch_channel(metrics);
        super::OpenraftDriver::new(BatchEchoHost { version, rx })
    }

    /// When the active write version is >= BATCH_WRITE_VERSION, `advance_dense_batch`
    /// must delegate to the host's `submit_advance_dense_batch` and return its
    /// starts. Exercises the success-delegation path in the driver.
    #[tokio::test]
    async fn advance_dense_batch_delegates_to_host_when_batch_activated() {
        use tsoracle_consensus::ConsensusDriver;
        use tsoracle_openraft_toolkit::BATCH_WRITE_VERSION;

        let driver = batch_echo_driver(BATCH_WRITE_VERSION);
        let key_a = tsoracle_core::SeqKey::try_new("orders").unwrap();
        let key_b = tsoracle_core::SeqKey::try_new("invoices").unwrap();

        let starts = driver
            .advance_dense_batch(&[(key_a, 5), (key_b, 3)], tsoracle_core::Epoch::ZERO)
            .await
            .expect("advance_dense_batch must succeed when batch format is activated");

        assert_eq!(starts.len(), 2, "one start per entry");
        // BatchEchoHost returns i * 100 for entry i.
        assert_eq!(starts[0], 0, "first entry start = 0");
        assert_eq!(starts[1], 100, "second entry start = 100");
    }

    #[tokio::test]
    async fn advance_dense_batch_returns_dense_batch_not_activated_below_batch_write_version() {
        use tsoracle_consensus::ConsensusDriver;
        use tsoracle_openraft_toolkit::BATCH_WRITE_VERSION;
        use tsoracle_openraft_toolkit::DENSE_WRITE_VERSION;

        // Dense is activated (version == DENSE_WRITE_VERSION) but batch is not yet.
        let driver = versioned_echo_driver(DENSE_WRITE_VERSION);
        let key = tsoracle_core::SeqKey::try_new("k").unwrap();
        let err = driver
            .advance_dense_batch(&[(key, 1)], Epoch::ZERO)
            .await
            .expect_err("advance_dense_batch must be rejected when batch format is not activated");
        assert!(
            matches!(
                err,
                tsoracle_consensus::ConsensusError::DenseBatchNotActivated { required, active }
                if required == BATCH_WRITE_VERSION && active == DENSE_WRITE_VERSION
            ),
            "expected DenseBatchNotActivated, got {err:?}"
        );
    }

    #[tokio::test]
    async fn persist_high_water_rejects_out_of_range_before_submit() {
        use tsoracle_consensus::ConsensusDriver;
        use tsoracle_core::PHYSICAL_MS_MAX;

        let driver = echo_driver();

        // Out-of-range: the guard must reject *before* the value reaches the
        // host's log, so the poison is never durably committed.
        let err = driver
            .persist_high_water(PHYSICAL_MS_MAX + 1, Epoch::ZERO)
            .await
            .expect_err("an out-of-range advance must be rejected, not persisted");
        assert!(
            matches!(err, tsoracle_consensus::ConsensusError::AdvanceOutOfRange(at_least) if at_least == PHYSICAL_MS_MAX + 1),
            "out-of-range advance must surface as AdvanceOutOfRange carrying the offending value, got {err:?}"
        );

        // The boundary value is in range and still delegates to the host,
        // which echoes it back — the guard rejects only what exceeds the cap.
        assert_eq!(
            driver
                .persist_high_water(PHYSICAL_MS_MAX, Epoch::ZERO)
                .await
                .expect("the maximum in-range value must persist"),
            PHYSICAL_MS_MAX
        );
    }

    fn a_lease() -> tsoracle_core::LeaseRecord {
        tsoracle_core::LeaseRecord {
            lease_id: 100,
            holder: b"g1".to_vec(),
            holder_epoch: 1,
            ttl_ms: 20_000,
            ts_upper_bound: 100,
            expires_at_ms: 20_100,
            superseded: false,
        }
    }

    #[tokio::test]
    async fn persist_leases_returns_leases_not_activated_below_lease_write_version() {
        use tsoracle_consensus::ConsensusDriver;
        use tsoracle_openraft_toolkit::{BATCH_WRITE_VERSION, LEASE_WRITE_VERSION};

        // One below the threshold, not only the baseline: v6 clusters have dense and batch but must still refuse leases.
        let driver = versioned_echo_driver(BATCH_WRITE_VERSION);
        let err = driver
            .persist_leases(&[a_lease()], Epoch(1))
            .await
            .expect_err("persist_leases must be rejected before lease activation");
        assert!(
            matches!(
                err,
                tsoracle_consensus::ConsensusError::LeasesNotActivated { required, active }
                if required == LEASE_WRITE_VERSION && active == BATCH_WRITE_VERSION
            ),
            "expected LeasesNotActivated, got {err:?}"
        );
    }

    #[tokio::test]
    async fn persist_leases_at_lease_write_version_reaches_the_host_with_the_term() {
        use tsoracle_consensus::ConsensusDriver;
        use tsoracle_openraft_toolkit::LEASE_WRITE_VERSION;

        // The versioned echo host keeps the trait's default `submit_set_leases`, so reaching it proves the gate let the call through.
        let driver = versioned_echo_driver(LEASE_WRITE_VERSION);
        let err = driver
            .persist_leases(&[a_lease()], Epoch(4))
            .await
            .expect_err("the default host method is unsupported");
        assert!(matches!(
            err,
            tsoracle_consensus::ConsensusError::LeasesUnsupported
        ));
    }

    #[tokio::test]
    async fn persist_leases_refuses_an_epoch_wider_than_a_raft_term() {
        use tsoracle_consensus::ConsensusDriver;
        use tsoracle_openraft_toolkit::LEASE_WRITE_VERSION;

        let driver = versioned_echo_driver(LEASE_WRITE_VERSION);
        let err = driver
            .persist_leases(&[a_lease()], Epoch(u128::from(u64::MAX) + 1))
            .await
            .expect_err("an epoch this driver never issued must be refused");
        assert!(matches!(
            err,
            tsoracle_consensus::ConsensusError::PermanentDriver(_)
        ));
    }

    #[tokio::test]
    async fn load_leases_on_a_host_without_lease_support_is_unsupported() {
        // The server's fence maps this to an empty set, so a piggyback host that does not replicate leases keeps serving timestamps.
        use tsoracle_consensus::ConsensusDriver;
        let driver = echo_driver();
        assert!(matches!(
            driver.load_leases().await,
            Err(tsoracle_consensus::ConsensusError::LeasesUnsupported)
        ));
    }
}
