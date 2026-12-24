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

//! The [`ConsensusDriver`] trait: the single injection point for HA and
//! durable persistence.

use core::pin::Pin;

use futures::Stream;
use tsoracle_core::Epoch;

use crate::error::ConsensusError;
use crate::leadership::LeaderState;

/// The single injection point for HA and durable persistence.
///
/// Implementations own leadership election, peer transport, durable storage,
/// and the topology knowledge needed to populate `LeaderHint` on follower
/// redirects. The library never names peers or opens peer sockets.
///
/// **Contract — cancellation & latency (`load_high_water` / `persist_high_water`):**
/// the server drives these inside its leader-watch fence, which it may stop at
/// any time — most importantly on graceful shutdown. That stop is cooperative
/// and observed only *between* fence steps, never inside an in-flight call, so a
/// method that blocks indefinitely (e.g. waiting out a lost quorum) stalls the
/// fence and, on shutdown, forces the server to abort the watch task once its
/// shutdown grace elapses, dropping the in-flight future. Implementations
/// therefore MUST honour two rules:
///   * **Cancel-safety.** Dropping an in-flight `load_high_water` /
///     `persist_high_water` future MUST NOT corrupt durable state. A
///     `persist_high_water` whose proposal was already submitted MAY still
///     commit after its future is dropped; the monotonic-advance contract on
///     that method makes the late apply safe — it can only raise the
///     high-water, never regress it.
///   * **Latency bound.** Prefer returning [`ConsensusError::TransientDriver`]
///     once a round-trip exceeds a sane internal deadline over blocking
///     forever. The fence's retry loop is cancel-observant: a `TransientDriver`
///     lets it back off, race the leadership stream, and honour a pending stop,
///     whereas an unbounded await can only be broken by a forced abort during
///     shutdown.
#[async_trait::async_trait]
pub trait ConsensusDriver: Send + Sync + 'static {
    /// Stream of leadership transitions. The server holds this for its lifetime.
    ///
    /// **Contract — synchronous first item:** the stream MUST emit the current
    /// `LeaderState` as its first item, available on the first poll without
    /// waiting for an external transition; subsequent items reflect later
    /// transitions. The server's leader-watch task blocks on this first item to
    /// seed its state, so a driver that emits the initial state lazily (e.g.
    /// only once the next transition fires) stalls the fence — a node that is
    /// already leader at subscription time would never seed Serving. When no
    /// leader is known yet, emit `LeaderState::Unknown` rather than withholding.
    /// `tokio::sync::watch` + `tokio_stream::wrappers::WatchStream` satisfy this
    /// because the watch is seeded with an initial value the stream yields
    /// immediately.
    ///
    /// **Contract — `Follower` payload shape:** the `leader_endpoint` and
    /// `leader_epoch` a driver places on [`LeaderState::Follower`] are
    /// load-bearing for client redirects and carry their own rules — a
    /// scheme-less `host:port` endpoint and a per-node non-decreasing epoch.
    /// Violations are silent in production (dropped redirects); see the
    /// `LeaderState::Follower` field docs for the full contract. The server's
    /// leader-watch task `debug_assert!`s both in debug builds, so a
    /// contract-violating driver trips loudly in its own tests.
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>>;

    /// Read the durably-persisted high-water.
    ///
    /// **Contract — linearized:** the returned value must reflect all writes
    /// durably committed before this call started, from any prior leader at
    /// any prior epoch. Consensus-backed implementations satisfy this by
    /// writing a no-op barrier through the consensus log and reading the
    /// state machine after that barrier commits. Single-node implementations
    /// satisfy this trivially.
    async fn load_high_water(&self) -> Result<u64, ConsensusError>;

    /// Durably advance the high-water to **at least** `at_least`. Returns the
    /// actual durably-persisted value, which is `max(stored_value, at_least)`.
    ///
    /// **Contract — monotonic-advance:** a stale or reordered call MUST be
    /// silently absorbed without regression. The trait is "advance to at
    /// least," never "absolute set." For consensus-backed implementations,
    /// the state-machine apply path computes `max(prev, at_least)`.
    ///
    /// **Contract — epoch-fencing (driver's choice of mechanism):** the
    /// `epoch` names the leadership term the caller believed it held when it
    /// issued the write. A consensus-backed driver MAY reject a stale-leader
    /// write through *either* of two trait-compliant mechanisms, and which one
    /// it uses is a driver-internal detail callers must not depend on:
    ///   * **Pre-check** — compare `epoch` against the driver's current term
    ///     before proposing and return [`ConsensusError::Fenced`] on mismatch.
    ///     This avoids wasting a log slot on a write that would be superseded
    ///     downstream anyway.
    ///   * **Apply-time monotonicity + leader-forwarding** — admit the
    ///     proposal and rely on the `max(prev, at_least)` apply (above) plus
    ///     consensus leader-forwarding, which surfaces a superseded leader as
    ///     [`ConsensusError::NotLeader`]. The openraft driver does this and
    ///     ignores `epoch` entirely: a stale write either no-ops under `max`
    ///     or is rejected because the node is no longer leader.
    ///
    /// Both outcomes carry the same meaning to the caller — *this leader is
    /// stale; retry against the new leader* — so callers MUST treat
    /// [`ConsensusError::Fenced`] and [`ConsensusError::NotLeader`]
    /// identically (the server fence collapses them into one step-down arm,
    /// and both map to `FAILED_PRECONDITION` + `LeaderHint`; see
    /// [`ConsensusError`]). Single-node drivers have no term to fence against
    /// and may ignore `epoch`.
    async fn persist_high_water(&self, at_least: u64, epoch: Epoch) -> Result<u64, ConsensusError>;

    /// Prove that this node still led `epoch` at some moment after this call started.
    ///
    /// The server calls this before it lets an answer out: each timestamp, each lease answer and
    /// each safe bound waits for a confirmation that started after its request came. Without it, a
    /// leader that is cut off from its peers keeps answering from its open window while a newer
    /// leader answers with higher timestamps.
    ///
    /// **Contract — quorum evidence:** `Ok(())` means that, after the call started, a quorum still
    /// accepted this node as the leader of `epoch`. A quorum of any later election shares a member
    /// with that quorum, so no later leader existed before the call. Evidence from before the call,
    /// such as a clock-based leader lease, is not enough. A single-node driver whose storage admits
    /// one owner can answer `Ok(())` at once.
    ///
    /// **Contract — epoch binding:** a node that lost its leadership and won it again leads a later
    /// epoch, and a newer leader can have answered in between. Such a call must fail, with
    /// [`ConsensusError::Fenced`] or [`ConsensusError::NotLeader`]. Any error makes the server
    /// refuse the waiting requests as a non-leader does. It never makes the server step down.
    ///
    /// **Contract — cancellation and concurrency:** the server drops the call after about 1.5 s,
    /// and it runs at most one call per epoch at a time. A call can run at the same time as
    /// `persist_high_water`.
    ///
    /// **Default:** a linearized [`load_high_water`](Self::load_high_water), and then an advance to
    /// the loaded value under `epoch`. The advance changes no durable value. The load makes this
    /// node see each leadership change that was complete when the call started, because a new
    /// leader commits its fence before it serves. The advance then goes through the epoch fence of
    /// the driver. The default is thus as strong as that fence: it is correct for each driver that
    /// compares `epoch` in [`persist_high_water`](Self::persist_high_water), and for each
    /// single-node driver. A replicated driver that ignores `epoch` there must override this method
    /// and compare the epoch itself, because the default cannot see that the node lost the
    /// leadership and won it again. The default costs two consensus round trips, so a replicated
    /// driver with a cheaper quorum check should also override it.
    async fn confirm_leadership(&self, epoch: Epoch) -> Result<(), ConsensusError> {
        let stored = self.load_high_water().await?;
        self.persist_high_water(stored, epoch).await.map(|_| ())
    }

    /// Read a key's durably-committed dense counter (0 if absent). Linearized,
    /// like `load_high_water`. Default: unsupported.
    async fn load_dense_seq(&self, key: &tsoracle_core::SeqKey) -> Result<u64, ConsensusError> {
        let _ = key;
        Err(ConsensusError::DenseUnsupported)
    }

    /// Durable, linearized fetch-add for one key. Lazily creates the key at 0 on
    /// first use. Commits `seq[key] += count` and returns the pre-advance value
    /// as the block start. Default: unsupported.
    ///
    /// `expected_epoch` is the epoch that the caller believed it led when it issued the call. It is
    /// not always a fence. A driver can compare it with its current epoch and return
    /// [`ConsensusError::Fenced`], but a caller must not depend on this. The openraft driver
    /// ignores it: the committed log gives each advance its own place, so two blocks of a key never
    /// overlap, and a node that does not lead cannot commit an advance. An advance from an older
    /// epoch thus succeeds when the node leads again. The file driver has one owner, whose epoch
    /// never changes, so it ignores the argument too. A driver whose storage does not refuse the
    /// write of a replaced leader by itself must compare the epoch in the same atomic step as the
    /// advance.
    ///
    /// **Contract — a leadership refusal means "nothing appended":** a driver
    /// MUST return [`ConsensusError::NotLeader`] or [`ConsensusError::Fenced`]
    /// only if it refused the advance before the append, so that the advance
    /// cannot commit later. The server answers both with a leader redirect, and
    /// the client then sends the advance again. If the first one could still
    /// commit, that retry would spend a second block. When an appended advance
    /// has an unknown outcome (for example, a new leader discarded the entry),
    /// return [`ConsensusError::PermanentDriver`]: the client then reports the
    /// uncertainty to its caller and does not retry.
    async fn advance_dense(
        &self,
        key: &tsoracle_core::SeqKey,
        count: u32,
        expected_epoch: Epoch,
    ) -> Result<u64, ConsensusError> {
        let (_, _, _) = (key, count, expected_epoch);
        Err(ConsensusError::DenseUnsupported)
    }

    /// Atomic, linearized multi-key fetch-add: advances each `(key, count)` and
    /// returns the per-key pre-advance block starts in request order. All-or-
    /// nothing — a cardinality or overflow rejection advances no key. Lazily
    /// creates absent keys at 0. `expected_epoch` has the same meaning as in
    /// [`advance_dense`](Self::advance_dense), and a driver can ignore it. The
    /// contract of that method for [`ConsensusError::NotLeader`] and
    /// [`ConsensusError::Fenced`] applies to the complete batch.
    /// Default: unsupported.
    async fn advance_dense_batch(
        &self,
        entries: &[(tsoracle_core::SeqKey, u32)],
        expected_epoch: Epoch,
    ) -> Result<Vec<u64>, ConsensusError> {
        let (_, _) = (entries, expected_epoch);
        Err(ConsensusError::DenseUnsupported)
    }

    /// Read the durably-committed lease set. Linearized, like
    /// [`load_high_water`](Self::load_high_water): the returned set must
    /// reflect every lease write durably committed before this call started,
    /// from any prior leader at any prior epoch. Default: unsupported.
    async fn load_leases(&self) -> Result<Vec<tsoracle_core::LeaseRecord>, ConsensusError> {
        Err(ConsensusError::LeasesUnsupported)
    }

    /// Durably replace the full live lease set, atomically.
    ///
    /// `live` is absolute state, not a delta, so replay is idempotent. The
    /// server serializes lease mutations on its window-extension lock and
    /// supplies `epoch` for stale-proposer fencing under the same mechanisms
    /// documented on [`persist_high_water`](Self::persist_high_water).
    /// Default: unsupported.
    ///
    /// Because the set replaces the durable one wholesale, the apply-time `max` that fences a stale high-water advance does not fence a stale lease write: a write carrying a set projected at an old epoch would overwrite a newer set. A replicated driver must refuse a write whose `epoch` is not the one its log commits the write under, returning [`ConsensusError::Fenced`]. A driver that persists leases only after a format activation returns [`ConsensusError::LeasesNotActivated`] until then.
    async fn persist_leases(
        &self,
        live: &[tsoracle_core::LeaseRecord],
        epoch: Epoch,
    ) -> Result<(), ConsensusError> {
        let (_, _) = (live, epoch);
        Err(ConsensusError::LeasesUnsupported)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use futures::stream;

    /// A driver that leads epoch 2 and fences its writes by epoch.
    struct Fencing;

    #[async_trait::async_trait]
    impl ConsensusDriver for Fencing {
        fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
            Box::pin(stream::once(async {
                LeaderState::Leader { epoch: Epoch(2) }
            }))
        }
        async fn load_high_water(&self) -> Result<u64, ConsensusError> {
            Ok(9)
        }
        async fn persist_high_water(
            &self,
            at_least: u64,
            epoch: Epoch,
        ) -> Result<u64, ConsensusError> {
            assert_eq!(at_least, 9, "the default must not move the high-water");
            if epoch == Epoch(2) {
                Ok(at_least)
            } else {
                Err(ConsensusError::Fenced {
                    expected: epoch,
                    current: Epoch(2),
                })
            }
        }
    }

    #[test]
    fn default_confirmation_is_bound_to_the_epoch() {
        futures::executor::block_on(async {
            assert!(Fencing.confirm_leadership(Epoch(2)).await.is_ok());
            assert!(matches!(
                Fencing.confirm_leadership(Epoch(1)).await,
                Err(ConsensusError::Fenced { .. })
            ));
        });
    }

    struct Dummy;

    #[async_trait::async_trait]
    impl ConsensusDriver for Dummy {
        fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
            // Honour the first-item contract: synchronously emit the current
            // state. `Dummy` never elects, so that state is `Unknown`, with no
            // transitions to follow. `stream::empty()` would model a contract
            // violation that stalls the server's leader-watch task.
            Box::pin(stream::once(async { LeaderState::Unknown }))
        }
        async fn load_high_water(&self) -> Result<u64, ConsensusError> {
            Ok(0)
        }
        async fn persist_high_water(
            &self,
            at_least: u64,
            _epoch: Epoch,
        ) -> Result<u64, ConsensusError> {
            Ok(at_least)
        }
    }

    #[test]
    fn dummy_is_object_safe() {
        let _: Box<dyn ConsensusDriver> = Box::new(Dummy);
    }

    #[test]
    fn dummy_driver_methods_return_documented_defaults() {
        // Calling each method covers the trait-object dispatch path and
        // confirms the Dummy's contract: the stream synchronously emits the
        // current state (`Unknown`) as its first item then ends, zero
        // high-water, monotonic-advance returns the input. Uses futures'
        // built-in executor to keep the crate free of a tokio dev-dependency.
        let driver: Box<dyn ConsensusDriver> = Box::new(Dummy);
        futures::executor::block_on(async {
            let mut events = driver.leadership_events();
            assert_eq!(
                events.next().await,
                Some(LeaderState::Unknown),
                "first item must be the current state, synchronously",
            );
            assert!(events.next().await.is_none(), "no transitions after");
            assert_eq!(driver.load_high_water().await.unwrap(), 0);
            assert_eq!(
                driver.persist_high_water(42, Epoch(7)).await.unwrap(),
                42,
                "persist returns the at_least argument unchanged",
            );
            assert!(
                driver.confirm_leadership(Epoch(7)).await.is_ok(),
                "default confirm_leadership goes through load and persist",
            );
            // The dense methods are not overridden by `Dummy`, so these exercise
            // the trait's default bodies, which report the capability as absent.
            let key = tsoracle_core::SeqKey::try_new("k").unwrap();
            assert!(
                matches!(
                    driver.load_dense_seq(&key).await,
                    Err(ConsensusError::DenseUnsupported)
                ),
                "default load_dense_seq is DenseUnsupported",
            );
            assert!(
                matches!(
                    driver.advance_dense(&key, 1, Epoch(1)).await,
                    Err(ConsensusError::DenseUnsupported)
                ),
                "default advance_dense is DenseUnsupported",
            );
            let entries = vec![(tsoracle_core::SeqKey::try_new("k").unwrap(), 1u32)];
            assert!(
                matches!(
                    driver.advance_dense_batch(&entries, Epoch(1)).await,
                    Err(ConsensusError::DenseUnsupported)
                ),
                "default advance_dense_batch is DenseUnsupported",
            );
            assert!(
                matches!(
                    driver.load_leases().await,
                    Err(ConsensusError::LeasesUnsupported)
                ),
                "default load_leases is LeasesUnsupported",
            );
            let record = tsoracle_core::LeaseRecord {
                lease_id: 1,
                holder: b"g1".to_vec(),
                holder_epoch: 1,
                ttl_ms: 10_000,
                ts_upper_bound: 1,
                expires_at_ms: 10_001,
                superseded: false,
            };
            assert!(
                matches!(
                    driver.persist_leases(&[record], Epoch(1)).await,
                    Err(ConsensusError::LeasesUnsupported)
                ),
                "default persist_leases is LeasesUnsupported",
            );
        });
    }
}
