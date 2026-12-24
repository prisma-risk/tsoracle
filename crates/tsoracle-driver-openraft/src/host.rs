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

//! Host abstraction the openraft-backed `ConsensusDriver` builds on.
//!
//! Implementations decide where the high-water mark is stored and replicated.
//! The bundled [`StandaloneHost`](crate::standalone::StandaloneHost) owns its
//! own raft cluster + state machine. A larger service (e.g. one that already
//! runs an openraft cluster for other state) can implement this trait directly
//! and route TSO commands through its existing log.

use async_trait::async_trait;
use openraft::RaftMetrics;
use openraft::RaftTypeConfig;
use openraft::ServerState;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::{InstantOf, WatchReceiverOf};
use openraft::vote::RaftTerm;
use tsoracle_consensus::ConsensusError;
use tsoracle_core::Epoch;

/// Host that knows how to read and advance the TSO high-water mark via openraft.
///
/// The driver crate handles `ConsensusDriver` trait shape and leadership-event
/// mapping; the host supplies the storage / submission semantics.
#[async_trait]
pub trait OpenraftHighWaterHost: Send + Sync + 'static {
    /// The host's `RaftTypeConfig`. Each host picks its own — the standalone
    /// host uses [`crate::TypeConfig`], a piggy-back host uses whatever
    /// `TypeConfig` its larger raft is built on.
    type Config: RaftTypeConfig;

    /// The metrics watch the driver reads leadership transitions from.
    ///
    /// This is the only window the driver needs onto the host's raft, so the
    /// trait hands out the watch receiver directly rather than a
    /// `&Raft<C, SM>`. A piggy-back host whose raft binds to its own state
    /// machine can satisfy the trait without that state machine having to match
    /// the standalone host's — the trait carries no `StateMachine` type. Hosts
    /// that own a `Raft` implement this as `self.raft.metrics()`.
    fn metrics(&self) -> WatchReceiverOf<Self::Config, RaftMetrics<Self::Config>>;

    /// Read the current high-water mark linearizably. Implementations are
    /// expected to issue an `ensure_linearizable` barrier before reading their
    /// underlying state machine if reads should reflect all committed writes.
    async fn current_high_water(&self) -> Result<u64, ConsensusError>;

    /// Prove that a quorum still followed this node, as the leader of `term`, at some moment after
    /// this call started. Fail if the node leads another term: a newer leader can have answered in
    /// between. See `ConsensusDriver::confirm_leadership` for the full contract.
    ///
    /// The default does a linearizable read, which makes openraft send a new heartbeat round, and
    /// then waits for the metrics to show the acknowledgement. One metrics value holds the role,
    /// the term and the time of the newest heartbeat that a quorum acknowledged. A value that shows
    /// this node as the leader of `term`, with an acknowledged heartbeat that is newer than the
    /// start of the call, is thus a proof by itself, also when the metrics are behind. The default
    /// is correct for each host whose [`metrics`](Self::metrics) come from its raft.
    ///
    /// A host that owns a `Raft` can override this with `Raft::get_read_linearizer` and compare the
    /// term of `noop_log_id()`, as the bundled standalone host does. That needs no metrics update.
    async fn confirm_leadership(&self, term: u64) -> Result<(), ConsensusError> {
        let started = <Self::Config as TypeConfigExt>::now();
        self.current_high_water().await?;
        wait_for_quorum_after::<Self::Config>(self.metrics(), term, started).await
    }

    /// Submit a "bump to at_least" proposal through the host's raft log and
    /// return the new high-water value after apply. The state machine must
    /// enforce monotonicity (`max(prev, at_least)`); the driver does not.
    async fn submit_advance(&self, at_least: u64) -> Result<u64, ConsensusError>;

    /// The active write version (read from the shared `ActiveWriteVersion`
    /// cell). The driver gates `advance_dense` on this being >=
    /// `DENSE_WRITE_VERSION`.
    fn active_write_version(&self) -> u8;

    /// Submit an `AdvanceDense { key, count }` proposal and return the applied
    /// block start. The proposer reads `ApplyOutcome` from the `client_write`
    /// response: `DenseAdvanced { start }` → `Ok(start)`; the two rejection
    /// outcomes map to the corresponding `ConsensusError`.
    async fn submit_advance_dense(
        &self,
        key: &tsoracle_core::SeqKey,
        count: u32,
    ) -> Result<u64, ConsensusError>;

    /// Submit an `AdvanceDenseBatch { entries }` proposal and return the applied
    /// per-key block starts in request order. The proposer reads `ApplyOutcome`
    /// from the `client_write` response: `DenseBatchAdvanced { starts }` →
    /// `Ok(starts)`; the two rejection outcomes map to the corresponding
    /// `ConsensusError`.
    async fn submit_advance_dense_batch(
        &self,
        entries: &[(tsoracle_core::SeqKey, u32)],
    ) -> Result<Vec<u64>, ConsensusError>;

    /// Read a key's durably-committed dense counter (0 if absent),
    /// linearized. Implementations issue the same read barrier as
    /// `current_high_water` before reading the local state machine.
    async fn current_dense_seq(&self, key: &tsoracle_core::SeqKey) -> Result<u64, ConsensusError>;

    /// Read the durably-committed lease set, linearized: issue the same read barrier as `current_high_water` before reading local state. Return an empty set, not an error, while nothing has been persisted, including before lease activation.
    ///
    /// Defaults to `LeasesUnsupported`, which the server's fence treats as an empty set, so a host that does not replicate leases keeps compiling and keeps serving timestamps.
    async fn current_leases(&self) -> Result<Vec<tsoracle_core::LeaseRecord>, ConsensusError> {
        Err(ConsensusError::LeasesUnsupported)
    }

    /// Replace the durable lease set with `leases` through the host's raft log, only if the entry commits in `expected_term`.
    ///
    /// The whole-set replacement cannot be fenced by apply-time monotonicity, so the host must compare `expected_term` with the term of the entry's own log id at apply and leave the set untouched on a mismatch, returning `ConsensusError::Fenced`. The driver has already checked lease activation before calling this.
    ///
    /// Defaults to `LeasesUnsupported`, which the server maps to `UNIMPLEMENTED` for the lease RPCs.
    async fn submit_set_leases(
        &self,
        expected_term: u64,
        leases: &[tsoracle_core::LeaseRecord],
    ) -> Result<(), ConsensusError> {
        let (_, _) = (expected_term, leases);
        Err(ConsensusError::LeasesUnsupported)
    }
}

/// Wait until the metrics show that a quorum acknowledged a heartbeat that this node sent after
/// `started` as the leader of `term`.
async fn wait_for_quorum_after<C: RaftTypeConfig>(
    mut metrics: WatchReceiverOf<C, RaftMetrics<C>>,
    term: u64,
    started: InstantOf<C>,
) -> Result<(), ConsensusError> {
    loop {
        if quorum_acked_after(&metrics.borrow_watched(), term, started)? {
            return Ok(());
        }
        if metrics.changed().await.is_err() {
            return Err(ConsensusError::PermanentDriver(
                "the raft metrics channel is closed".into(),
            ));
        }
    }
}

/// Read one metrics value. An error means that the leadership of `term` is over.
fn quorum_acked_after<C: RaftTypeConfig>(
    metrics: &RaftMetrics<C>,
    term: u64,
    started: InstantOf<C>,
) -> Result<bool, ConsensusError> {
    let current = metrics
        .current_term
        .as_u64()
        .map(|current_term| Epoch(u128::from(current_term)));
    let expected = Epoch(u128::from(term));
    match current {
        Some(current) if current != expected => {
            return Err(ConsensusError::Fenced { expected, current });
        }
        Some(_) if metrics.state == ServerState::Leader => {}
        _ => return Err(ConsensusError::NotLeader { observed: current }),
    }
    // The only voter is a quorum by itself. openraft records no acknowledgement for it.
    if metrics
        .membership_config
        .voter_ids()
        .eq([metrics.id.clone()])
    {
        return Ok(true);
    }
    // An equal time does not prove the order of the send and the start of the call.
    Ok(metrics
        .last_quorum_acked
        .is_some_and(|acked| acked.into_inner() > started))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::type_config::TypeConfig;

    /// A host backed *only* by a metrics watch receiver — it owns no
    /// `Raft<TypeConfig, HighWaterStateMachine>`. This is the piggy-back shape
    /// the narrowed trait must admit: a larger service whose raft binds to its
    /// own state machine can satisfy the trait because the driver only needs a
    /// metrics watch, never a `&Raft<C, SM>`.
    struct MetricsOnlyHost {
        rx: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
    }

    #[async_trait]
    impl OpenraftHighWaterHost for MetricsOnlyHost {
        type Config = TypeConfig;

        fn metrics(&self) -> WatchReceiverOf<Self::Config, RaftMetrics<Self::Config>> {
            self.rx.clone()
        }

        async fn current_high_water(&self) -> Result<u64, ConsensusError> {
            Ok(0)
        }

        async fn submit_advance(&self, _at_least: u64) -> Result<u64, ConsensusError> {
            Ok(0)
        }

        fn active_write_version(&self) -> u8 {
            tsoracle_openraft_toolkit::BASELINE_WRITE_VERSION
        }

        async fn submit_advance_dense(
            &self,
            _key: &tsoracle_core::SeqKey,
            _count: u32,
        ) -> Result<u64, ConsensusError> {
            Err(ConsensusError::DenseUnsupported)
        }

        async fn submit_advance_dense_batch(
            &self,
            _entries: &[(tsoracle_core::SeqKey, u32)],
        ) -> Result<Vec<u64>, ConsensusError> {
            Err(ConsensusError::DenseUnsupported)
        }

        async fn current_dense_seq(
            &self,
            _key: &tsoracle_core::SeqKey,
        ) -> Result<u64, ConsensusError> {
            Err(ConsensusError::DenseUnsupported)
        }
    }

    /// Compile-time proof the trait is satisfiable without a `StateMachine`
    /// associated type or a `&Raft<C, SM>` accessor.
    fn assert_implements_host<H: OpenraftHighWaterHost>() {}

    #[tokio::test]
    async fn metrics_only_host_satisfies_and_drives_trait() {
        assert_implements_host::<MetricsOnlyHost>();

        // The narrowed accessor yields a usable receiver built from a synthetic
        // metrics watch — no raft cluster required.
        let metrics: RaftMetrics<TypeConfig> = RaftMetrics::new_initial(1u64);
        let (_tx, rx) = <TypeConfig as TypeConfigExt>::watch_channel(metrics);
        let host = MetricsOnlyHost { rx };

        // Drive every method on the trait surface, not just `metrics()`, to
        // prove a host owning no `Raft<C, HighWaterStateMachine>` is fully
        // usable through the trait — type-checking alone wouldn't exercise the
        // async read/submit path.
        let _rx = host.metrics();
        assert!(host.current_high_water().await.is_ok());
        assert!(host.submit_advance(7).await.is_ok());
        let _ = host.active_write_version();
        let key = tsoracle_core::SeqKey::try_new("k").unwrap();
        assert!(host.submit_advance_dense(&key, 1).await.is_err());
        assert!(
            host.submit_advance_dense_batch(&[(key.clone(), 1)])
                .await
                .is_err()
        );
        assert!(host.current_dense_seq(&key).await.is_err());
    }

    /// The metrics of node 1 in a cluster of three voters, as the leader of `term`, with `acked` as
    /// the send time of the newest heartbeat that a quorum acknowledged.
    fn leader_metrics(term: u64, acked: Option<InstantOf<TypeConfig>>) -> RaftMetrics<TypeConfig> {
        let voters = std::collections::BTreeSet::from([1u64, 2, 3]);
        let nodes = voters
            .iter()
            .map(|id| (*id, crate::type_config::OpenraftPeer::default()))
            .collect::<std::collections::BTreeMap<_, _>>();
        let mut metrics = RaftMetrics::<TypeConfig>::new_initial(1u64);
        metrics.state = ServerState::Leader;
        metrics.current_term = term;
        metrics.membership_config = std::sync::Arc::new(openraft::StoredMembership::new(
            None,
            openraft::Membership::new(vec![voters], nodes).expect("valid membership"),
        ));
        metrics.last_quorum_acked = acked.map(openraft::metrics::SerdeInstant::new);
        metrics
    }

    #[tokio::test(start_paused = true)]
    async fn default_confirmation_waits_for_a_heartbeat_after_its_start() {
        let started = <TypeConfig as TypeConfigExt>::now();
        let (metrics_tx, rx) =
            <TypeConfig as TypeConfigExt>::watch_channel(leader_metrics(4, Some(started)));
        let host = MetricsOnlyHost { rx };
        let mut confirmation = host.confirm_leadership(4);
        assert!(
            futures::poll!(&mut confirmation).is_pending(),
            "a heartbeat that is not newer than the call proves nothing",
        );

        tokio::time::advance(std::time::Duration::from_millis(1)).await;
        let acked = <TypeConfig as TypeConfigExt>::now();
        openraft::async_runtime::watch::WatchSender::send(
            &metrics_tx,
            leader_metrics(4, Some(acked)),
        )
        .expect("the host holds a receiver");
        confirmation.await.expect("a quorum acknowledged term 4");
    }

    #[tokio::test]
    async fn default_confirmation_refuses_another_term() {
        let (_tx, rx) = <TypeConfig as TypeConfigExt>::watch_channel(leader_metrics(6, None));
        let host = MetricsOnlyHost { rx };
        assert!(matches!(
            host.confirm_leadership(4).await,
            Err(ConsensusError::Fenced { .. })
        ));
    }

    #[tokio::test]
    async fn default_confirmation_refuses_a_follower() {
        let mut metrics = leader_metrics(4, None);
        metrics.state = ServerState::Follower;
        let (_tx, rx) = <TypeConfig as TypeConfigExt>::watch_channel(metrics);
        let host = MetricsOnlyHost { rx };
        assert!(matches!(
            host.confirm_leadership(4).await,
            Err(ConsensusError::NotLeader { .. })
        ));
    }
}
