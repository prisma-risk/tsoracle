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

//! The serving-state + allocator + extension-lock domain, extracted from
//! `Server` so the load-bearing ordering invariants are private and testable.
//!
//! Four invariants used to live as prose spread across `server.rs`,
//! `service.rs`, and `fence.rs`. They now live here:
//!
//! 1. `extension_lock` is acquired before `extension_gate.read()`. Enforced by
//!    construction: the read barrier is [`ExtensionSlot::drain_barrier`], a
//!    method on the guard returned by [`ServingCore::extension_slot`], which
//!    already holds `extension_lock`. There is no other way to reach the read
//!    lock, so the order cannot be inverted.
//! 2. The epoch in the allocator is the serving state. It is the last thing that
//!    a node sets when it begins to serve, and the first thing that it clears
//!    when it stops. A reader that finds an epoch thus knows from this one read
//!    that the lease table and the sequence gate belong to that epoch, and a
//!    `serving` flag that disagrees with the epoch cannot exist. Enforced by
//!    construction: [`ServingCore::begin_serving`] is the only way to set the
//!    epoch, [`ServingCore::step_down`] and [`ServingCore::enter_fencing`] are
//!    the only ways to clear it, and each one bakes in the order. A transition
//!    holds the lock of the lease table from its first step to its last one, so
//!    two transitions cannot interleave. `ServingState` tells observers about
//!    the change after it happened.
//! 3. [`ServingCore::step_down`] does **not** take `extension_gate.write()`.
//!    Doing so would deadlock against in-flight extensions holding the read
//!    lock and awaiting `persist_high_water`.
//! 4. The fence takes `extension_gate.write()` via
//!    [`ServingCore::drain_barrier_write`] and never takes `extension_lock`, so
//!    it cannot close a lock cycle with an extender.

use std::time::Duration;

use parking_lot::{Mutex, MutexGuard};
use tokio::sync::{
    Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
    watch,
};
use tsoracle_core::{
    AcquireDecision, Allocator, CommitOutcome, CoreError, Epoch, LeadLimit, LeaseError,
    LeaseRecord, LeaseTable, PeerEndpoint, PhysicalMs, SeqAllocator, SeqKey, WindowGrant,
};

use crate::server::ServingState;

pub(crate) struct ServingCore {
    allocator: Mutex<Allocator>,
    /// Leadership/epoch gate for the dense-sequence path. Tracks the same
    /// leadership transitions as `allocator` so `get_seq` cannot proceed
    /// during fencing. Held in a `parking_lot::Mutex` to match `allocator`.
    seq_allocator: Mutex<SeqAllocator>,
    lease_table: Mutex<LeaseTable>,
    /// Source of truth for serving state. Mints receivers for `subscribe` and is
    /// read synchronously via `serving_state`; publish sites use `send_replace`
    /// so transitions land even with zero receivers (see #346).
    state_tx: watch::Sender<ServingState>,
    /// Serializes window extensions so a stampeding burst of `WindowExhausted`
    /// requests resolves to a single `persist_high_water` round-trip. Acquired
    /// before `extension_gate` — enforced by the [`ExtensionSlot`] API.
    extension_lock: AsyncMutex<()>,
    /// Read-locked by window-extension calls for their prepare → persist →
    /// commit dance. The fence takes the write lock between clearing serving and
    /// reloading the high-water, draining all in-flight extensions started under
    /// the prior epoch before it proceeds.
    extension_gate: RwLock<()>,
    /// Mirrors `Server::window_ahead`; held here so the safe-point accessor
    /// (`current_max_safe_physical_ms`) does not need a back-reference to
    /// `Server`.
    window_ahead: Duration,
    /// Per-call ceiling on `GetSeq`'s `count`, from
    /// [`ServerBuilder::max_seq_count`](crate::ServerBuilder::max_seq_count)
    /// (default [`tsoracle_core::DEFAULT_MAX_SEQ_COUNT`]). Held here so
    /// `seq_validate` enforces the operator-configured policy without a
    /// back-reference to `Server`.
    max_seq_count: u32,
    /// Cap on the number of `(key, count)` entries accepted in one
    /// `GetSeqBatch` request, from
    /// [`ServerBuilder::max_seq_batch_keys`](crate::ServerBuilder::max_seq_batch_keys)
    /// (default [`tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS`]). Held here so
    /// `max_seq_batch_keys()` can enforce the policy without a back-reference
    /// to `Server`.
    max_seq_batch_keys: u32,
}

impl ServingCore {
    pub(crate) fn new(window_ahead: Duration, max_seq_count: u32, max_seq_batch_keys: u32) -> Self {
        let (state_tx, _) = watch::channel(ServingState::NotServing {
            leader_endpoint: None,
            leader_epoch: None,
        });
        ServingCore {
            allocator: Mutex::new(Allocator::new()),
            seq_allocator: Mutex::new(SeqAllocator::new()),
            lease_table: Mutex::new(LeaseTable::new()),
            state_tx,
            extension_lock: AsyncMutex::new(()),
            extension_gate: RwLock::new(()),
            window_ahead,
            max_seq_count,
            max_seq_batch_keys,
        }
    }

    /// The epoch that this node serves, or `None` when it does not serve
    /// (invariant 2). This is the fast NOT_LEADER gate of every call.
    pub(crate) fn serving_epoch(&self) -> Option<Epoch> {
        self.allocator.lock().epoch()
    }

    /// Make every durable window follow `lead_limit`. The allocator owns the limit.
    pub(crate) fn with_lead_limit(self, lead_limit: LeadLimit) -> Self {
        ServingCore {
            allocator: Mutex::new(Allocator::with_lead_limit(lead_limit)),
            ..self
        }
    }

    pub(crate) fn lead_limit(&self) -> LeadLimit {
        self.allocator.lock().lead_limit()
    }

    /// The lead in seconds: the committed high-water minus `now_ms`. Negative
    /// when the clock passed the high-water, and `None` when not the leader.
    pub(crate) fn high_water_lead_secs(&self, now_ms: u64) -> Option<f64> {
        let (_, high_water) = served_high_water(&self.allocator.lock())?;
        Some((high_water as f64 - now_ms as f64) / 1_000.0)
    }

    /// Current safe-point in physical-millisecond units, matching the
    /// `GetCurrentMaxSafeResponse.max_safe_physical_ms` contract: the highest
    /// physical_ms such that any timestamp issued at or before this physical_ms
    /// is durably backed by the persisted window. Comes with the epoch that it
    /// belongs to, or is `None` when this node does not serve.
    ///
    /// A lead limit only makes a window shorter, so subtracting the full
    /// `window_ahead` stays conservative: the result can be lower than
    /// without the limit, never higher.
    pub(crate) fn current_max_safe_physical_ms(&self) -> Option<(Epoch, u64)> {
        let (epoch, persisted) = served_high_water(&self.allocator.lock())?;
        let window_ms = self.window_ahead.as_millis() as u64;
        Some((epoch, persisted.saturating_sub(window_ms + 1)))
    }

    /// Safe frontier in physical-millisecond units:
    /// `min(min over unexpired lease bounds, committed_high_water)`. Comes with
    /// the epoch that it belongs to, or is `None` when this node does not serve.
    ///
    /// The direct term is the allocator's durable ceiling for direct issuance;
    /// a frozen lease bound stalls the frontier at that bound until expiry,
    /// then the frontier advances past it.
    ///
    /// Reads the epoch and the high-water under the table lock, as
    /// [`lease_table_at`](Self::lease_table_at) does, so the two bounds are from
    /// the same epoch.
    pub(crate) fn safe_frontier_physical_ms(&self, now_ms: u64) -> Option<(Epoch, u64)> {
        let table = self.lease_table.lock();
        let (epoch, high_water) = served_high_water(&self.allocator.lock())?;
        let frontier = match table.min_unexpired_bound(now_ms) {
            Some(bound) => high_water.min(bound),
            None => high_water,
        };
        Some((epoch, frontier))
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<ServingState> {
        self.state_tx.subscribe()
    }

    pub(crate) fn serving_state(&self) -> ServingState {
        self.state_tx.borrow().clone()
    }

    /// Begin to serve `epoch` with the window `[serving_floor, committed_ceiling]`
    /// and the durable `leases`.
    ///
    /// The allocator comes last of the three (invariant 2): from the moment
    /// that a reader finds the epoch, everything else of that epoch is in place.
    /// After an error the node does not serve.
    pub(crate) fn begin_serving(
        &self,
        serving_floor: u64,
        committed_ceiling: u64,
        epoch: Epoch,
        leases: Vec<LeaseRecord>,
        now_ms: u64,
    ) -> Result<(), CoreError> {
        // PhysicalMs wrap at the ServingCore boundary — the per-parameter
        // PHYSICAL_MS_MAX check that used to live inside the allocator now
        // lives in PhysicalMs::try_new and surfaces here.
        let serving_floor = PhysicalMs::try_new(serving_floor)?;
        let committed_ceiling = PhysicalMs::try_new(committed_ceiling)?;
        let mut table = self.lease_table.lock();
        table.seed(leases, now_ms);
        // The dense gate tracks the same epoch as the allocator: `get_seq` and
        // `get_ts` must be fenced in lockstep.
        self.seq_allocator.lock().become_leader(epoch);
        self.allocator
            .lock()
            .become_leader(serving_floor, committed_ceiling, epoch)?;
        self.state_tx.send_replace(ServingState::Serving);
        Ok(())
    }

    /// Step down in response to authoritative evidence the current epoch is no
    /// longer valid (consensus rejection, leader-watch termination).
    ///
    /// Clears the allocator BEFORE publishing `NotServing` (invariant 2) and
    /// deliberately does NOT take `extension_gate.write()` (invariant 3): an
    /// in-flight extension holding the read lock and awaiting `persist_high_water`
    /// would deadlock against a write here. Those in-flights complete cleanly or
    /// fail and reach this method themselves — it is idempotent.
    pub(crate) fn step_down(
        &self,
        leader_endpoint: Option<PeerEndpoint>,
        leader_epoch: Option<Epoch>,
    ) {
        let mut table = self.lease_table.lock();
        self.allocator.lock().step_down();
        self.seq_allocator.lock().step_down();
        table.clear();
        self.state_tx.send_replace(ServingState::NotServing {
            leader_endpoint,
            leader_epoch,
        });
    }

    /// Enter the fencing window at the start of a leadership transition: clear
    /// the allocator and publish `NotServing` (with no leader hint) so a racing
    /// `try_grant` returns NOT_LEADER until the fence republishes `Serving`.
    ///
    /// Shares [`step_down`](Self::step_down)'s clear-before-publish body
    /// (invariant 2); it is named for the leadership-*gain* path, where
    /// `step_down` would read backwards at the call site. Together with
    /// `step_down` these are the *only* ways to clear the allocator: there is no
    /// standalone clear primitive, so a clear can never be published out of
    /// order with `NotServing`.
    pub(crate) fn enter_fencing(&self) {
        self.step_down(None, None);
    }

    pub(crate) fn try_grant(&self, now_ms: u64, count: u32) -> Result<WindowGrant, CoreError> {
        self.allocator.lock().try_grant(now_ms, count)
    }

    /// What an acquire of `holder` would do to the table of `epoch`. Refuses with
    /// `NotLeader` when the node does not serve `epoch`, as do the two decisions
    /// below: a decision from another table is not an answer.
    pub(crate) fn lease_prepare_acquire(
        &self,
        holder: &[u8],
        holder_epoch: u64,
        epoch: Epoch,
        now_ms: u64,
    ) -> Result<Result<AcquireDecision, LeaseError>, CoreError> {
        Ok(self
            .lease_table_at(epoch)?
            .prepare_acquire(holder, holder_epoch, now_ms))
    }

    pub(crate) fn lease_prepare_renew(
        &self,
        lease_id: u64,
        epoch: Epoch,
        now_ms: u64,
    ) -> Result<Result<LeaseRecord, LeaseError>, CoreError> {
        Ok(self.lease_table_at(epoch)?.prepare_renew(lease_id, now_ms))
    }

    pub(crate) fn lease_prepare_release(
        &self,
        lease_id: u64,
        epoch: Epoch,
    ) -> Result<Option<LeaseRecord>, CoreError> {
        Ok(self.lease_table_at(epoch)?.prepare_release(lease_id))
    }

    /// The full live lease set a mutation would leave behind, projected from the table as `epoch` established it. This is the set handed to `persist_leases`, which replaces the durable set wholesale.
    ///
    /// Refuses with `NotLeader` once the allocator no longer serves `epoch`. Without the check, a projection racing a step-down reads the table the step-down just cleared and yields a set holding only this mutation's record. Persisting that set drops every other live lease from durable state, the next fence seeds from it, and the safe frontier can pass a bound its holder is still stamping under. `lease_commit` refusing afterwards does not undo the persist.
    ///
    /// The caller must hold the extension drain barrier. That keeps the fence from re-seeding the table at a new epoch mid-mutation, so observing `epoch` here means no clear has happened since it was seeded.
    pub(crate) fn lease_projected_live_set(
        &self,
        upsert: Option<&LeaseRecord>,
        supersede: Option<u64>,
        remove: Option<u64>,
        epoch: Epoch,
        now_ms: u64,
    ) -> Result<Vec<LeaseRecord>, CoreError> {
        Ok(self
            .lease_table_at(epoch)?
            .projected_live_set(upsert, supersede, remove, now_ms))
    }

    pub(crate) fn lease_commit(
        &self,
        upsert: Option<LeaseRecord>,
        supersede: Option<u64>,
        remove: Option<u64>,
        epoch: Epoch,
        now_ms: u64,
    ) -> Result<(), CoreError> {
        let mut table = self.lease_table_at(epoch)?;
        if let Some(id) = remove {
            table.commit_release(id, now_ms);
        }
        if let Some(record) = upsert {
            if supersede.is_some() || table.prepare_release(record.lease_id).is_none() {
                table.commit_acquire(record, supersede, now_ms);
            } else {
                table.commit_renew(record, now_ms);
            }
        }
        Ok(())
    }

    /// Lock the lease table for a read or mutation that is only valid at `epoch`, refusing with `NotLeader` once the allocator has moved on.
    ///
    /// The epoch check MUST run under the table lock. Checked before the lock, a step-down interleaving between check and use would let a commit re-insert records into the just-cleared follower table, or a projection read that cleared table. Under the lock the guard is airtight because `step_down` and `begin_serving` hold this lock for the whole transition: either the check observes the cleared epoch and refuses, or the caller's work completes first and the step-down's clear follows it. Every path that holds both locks takes the table first and the allocator second, so the order cannot invert.
    fn lease_table_at(&self, epoch: Epoch) -> Result<MutexGuard<'_, LeaseTable>, CoreError> {
        let table = self.lease_table.lock();
        if self.allocator.lock().epoch() != Some(epoch) {
            return Err(CoreError::NotLeader);
        }
        Ok(table)
    }

    /// Validate a dense-sequence request through the leadership/epoch gate.
    /// Returns the validated [`SeqKey`] on success; maps gate errors to
    /// [`CoreError`] for the service layer to translate into gRPC statuses.
    pub(crate) fn seq_validate(&self, key: &str, count: u32) -> Result<SeqKey, CoreError> {
        self.seq_allocator
            .lock()
            .validate_request(key, count, self.max_seq_count)
    }

    /// Operator-configured cap on the number of `(key, count)` entries accepted
    /// in one `GetSeqBatch` request.
    pub(crate) fn max_seq_batch_keys(&self) -> u32 {
        self.max_seq_batch_keys
    }

    pub(crate) fn commit_extension(
        &self,
        actual: u64,
        epoch: Epoch,
    ) -> Result<CommitOutcome, CoreError> {
        let actual = PhysicalMs::try_new(actual)?;
        self.allocator
            .lock()
            .try_commit_window_extension(actual, epoch)
    }

    /// Enter the window-extension single-flight slot, holding `extension_lock`
    /// for the returned guard's lifetime. The read barrier is reachable only
    /// from this guard (see [`ExtensionSlot::drain_barrier`]).
    pub(crate) async fn extension_slot(&self) -> ExtensionSlot<'_> {
        let lock = self.extension_lock.lock().await;
        ExtensionSlot {
            _lock: lock,
            core: self,
        }
    }

    /// The fence's drain barrier (write side). Fence-only: it takes
    /// `extension_gate.write()` and never `extension_lock`, so it cannot close a
    /// lock cycle with an extender (invariant 4). Held by the fence across its
    /// load → persist → seed → publish sequence; in-flight extension readers
    /// drain before it is granted.
    pub(crate) async fn drain_barrier_write(&self) -> RwLockWriteGuard<'_, ()> {
        self.extension_gate.write().await
    }
}

/// The served epoch and its durable high-water, from one lock of the allocator.
fn served_high_water(allocator: &Allocator) -> Option<(Epoch, u64)> {
    Some((allocator.epoch()?, allocator.committed_high_water()?))
}

/// RAII guard holding `extension_lock`. The only way to obtain the extension
/// read barrier, so `extension_lock → extension_gate.read()` ordering is a
/// compile-time guarantee (invariant 1).
pub(crate) struct ExtensionSlot<'a> {
    _lock: AsyncMutexGuard<'a, ()>,
    core: &'a ServingCore,
}

impl<'a> ExtensionSlot<'a> {
    /// Compute the pre-extended ceiling to request from consensus, under a single
    /// allocator lock. Returns `Err(CoreError::NotLeader)` if leadership was lost
    /// (no epoch) between the outer fast gate and here — the caller surfaces that
    /// as a leader redirect. `try_prepare_window_extension` never itself returns
    /// `NotLeader`, so the two error classes stay disjoint.
    pub(crate) fn prepare_extension(
        &self,
        now_ms: u64,
        window_ahead_ms: u64,
    ) -> Result<(u64, Epoch), CoreError> {
        let allocator = self.core.allocator.lock();
        let Some(epoch) = allocator.epoch() else {
            return Err(CoreError::NotLeader);
        };
        let now_ms = PhysicalMs::try_new(now_ms)?;
        let requested = allocator
            .try_prepare_window_extension(now_ms, window_ahead_ms)?
            .get();
        Ok((requested, epoch))
    }

    /// Install a durable window and take `count` timestamps from it, as one step.
    ///
    /// Both parts run under one allocator lock, so no other caller can use the new window first.
    /// The grant succeeds if `actual` is at least the end that
    /// [`prepare_extension`](Self::prepare_extension) returned for the same `now_ms`. Before this
    /// step the next free position is at most the start of the millisecond after the old
    /// high-water, and the prepared end covers both that millisecond and `now_ms`.
    ///
    /// The grant is `NotLeader` when the allocator left `epoch`, and `WindowExhausted` when
    /// `actual` did not move the high-water.
    pub(crate) fn commit_and_grant(
        &self,
        actual: u64,
        epoch: Epoch,
        now_ms: u64,
        count: u32,
    ) -> Result<(CommitOutcome, Result<WindowGrant, CoreError>), CoreError> {
        let actual = PhysicalMs::try_new(actual)?;
        let mut allocator = self.core.allocator.lock();
        let outcome = allocator.try_commit_window_extension(actual, epoch)?;
        let grant = if allocator.epoch() == Some(epoch) {
            allocator.try_grant(now_ms, count)
        } else {
            Err(CoreError::NotLeader)
        };
        Ok((outcome, grant))
    }

    /// Return the existing high-water when a renewal only extends validity.
    pub(crate) fn prepare_lease_renewal(
        &self,
        now_ms: u64,
        ttl_ms: u64,
    ) -> Result<(u64, u64, Epoch), CoreError> {
        let allocator = self.core.allocator.lock();
        let epoch = allocator.epoch().ok_or(CoreError::NotLeader)?;
        let committed = allocator
            .committed_high_water()
            .ok_or(CoreError::NotLeader)?;
        let requested = allocator
            .try_prepare_lease_renewal(PhysicalMs::try_new(now_ms)?, ttl_ms)?
            .get();
        Ok((committed, requested, epoch))
    }

    /// The extension drain barrier (read side). Reachable only through the slot,
    /// so the `extension_lock → extension_gate` order cannot be inverted. The
    /// returned guard's lifetime is the slot's `'a` (not the `&self` borrow), so
    /// the caller can keep using the slot — e.g. call `prepare_extension` —
    /// while holding the barrier.
    pub(crate) async fn drain_barrier(&self) -> RwLockReadGuard<'a, ()> {
        let core = self.core;
        core.extension_gate.read().await
    }
}

#[cfg(test)]
mod stopped_change;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn high_water_lead_is_signed_and_absent_without_leadership() {
        let core = ServingCore::new(Duration::from_secs(3), 10, 10);
        assert_eq!(core.high_water_lead_secs(1_000), None);
        core.begin_serving(1_000, 2_500, Epoch(1), Vec::new(), 1_000)
            .expect("seed");
        assert_eq!(core.high_water_lead_secs(1_000), Some(1.5));
        assert_eq!(core.high_water_lead_secs(3_000), Some(-0.5));
        core.step_down(None, None);
        assert_eq!(core.high_water_lead_secs(3_000), None);
    }

    #[test]
    fn step_down_clears_and_publishes_not_serving_with_hint() {
        // Regression for #346: publish sites use `send_replace`, so a transition
        // lands even when no receiver is subscribed (`receiver_count == 0`). Were
        // a publish site to use `send`, this would be silently dropped and a
        // leaderless-then-leader core could stay NotServing forever.
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        assert_eq!(core.state_tx.receiver_count(), 0);

        let hint = PeerEndpoint::try_from("new-leader:9000").unwrap();
        core.step_down(Some(hint.clone()), Some(Epoch(7)));

        match core.serving_state() {
            ServingState::NotServing {
                leader_endpoint,
                leader_epoch,
            } => {
                assert_eq!(leader_endpoint, Some(hint));
                assert_eq!(leader_epoch, Some(Epoch(7)));
            }
            ServingState::Serving => panic!("expected NotServing after step_down"),
        }
    }

    #[tokio::test]
    async fn step_down_does_not_take_the_gate() {
        // Invariant 3: step_down must NOT acquire `extension_gate.write()`. Hold
        // the read barrier on the current task; if step_down tried to take the
        // write lock it would deadlock here (single-threaded runtime, lock held
        // by us). Reaching the assertion proves it never touches the gate.
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        let slot = core.extension_slot().await;
        let _barrier = slot.drain_barrier().await;

        core.step_down(None, None);

        assert!(matches!(
            core.serving_state(),
            ServingState::NotServing { .. }
        ));
    }

    #[tokio::test]
    async fn write_barrier_excludes_held_read_barrier() {
        // Invariants 1 & 4: the fence's write barrier must wait for in-flight
        // extension readers to drain. `try_write` is a deterministic probe of
        // that exclusion (no timing): it fails while a read barrier is held and
        // succeeds once it is released.
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        let slot = core.extension_slot().await;
        let barrier = slot.drain_barrier().await;

        assert!(
            core.extension_gate.try_write().is_err(),
            "write barrier must be blocked while a read barrier is held"
        );

        drop(barrier);
        drop(slot);
        assert!(
            core.extension_gate.try_write().is_ok(),
            "write barrier must be free once the read barrier drains"
        );
    }

    #[tokio::test]
    async fn prepare_extension_without_leadership_is_not_leader() {
        // A fresh core is NotLeader (no epoch). prepare_extension must surface
        // that as `NotLeader` so the caller emits a redirect.
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        let slot = core.extension_slot().await;
        assert!(matches!(
            slot.prepare_extension(1, 1_000),
            Err(CoreError::NotLeader)
        ));
    }

    const FULL_MS: u32 = tsoracle_core::LOGICAL_MAX + 1;

    #[tokio::test]
    async fn the_extender_is_served_from_each_window_that_it_prepared() {
        const HIGH_WATER: u64 = 5_000;
        const LIMIT_MS: u64 = 1_000;
        let limits = [LeadLimit::UNLIMITED, LeadLimit::at_most_ms(LIMIT_MS)];
        // The last clock before the limit gives a window of one millisecond.
        let clocks = [
            0,
            HIGH_WATER + 1 - LIMIT_MS,
            HIGH_WATER,
            HIGH_WATER + 1,
            HIGH_WATER + 9,
        ];
        for lead_limit in limits {
            for now_ms in clocks {
                for used in [0, 1, FULL_MS] {
                    for ahead_ms in [0, 3_000] {
                        let core =
                            ServingCore::new(Duration::ZERO, 1, 1).with_lead_limit(lead_limit);
                        core.begin_serving(
                            HIGH_WATER,
                            HIGH_WATER,
                            Epoch(3),
                            Vec::new(),
                            HIGH_WATER,
                        )
                        .expect("seed");
                        let slot = core.extension_slot().await;
                        let (requested, epoch) = slot
                            .prepare_extension(now_ms, ahead_ms)
                            .expect("the core leads");
                        // Peers use the old window while the durable write runs.
                        if used > 0 {
                            core.try_grant(0, used).expect("the old window has room");
                        }

                        let (outcome, grant) = slot
                            .commit_and_grant(requested, epoch, now_ms, FULL_MS)
                            .expect("the end is in range");
                        let case = format!("{lead_limit:?}, {now_ms}, {used}, {ahead_ms}");
                        assert!(matches!(outcome, CommitOutcome::Applied { .. }), "{case}");
                        let physical_ms = grant.expect(&case).physical_ms();
                        assert!(physical_ms >= HIGH_WATER + u64::from(used > 0), "{case}");
                        assert!(physical_ms <= requested, "{case}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn an_extension_that_does_not_help_gives_no_grant() {
        let core = ServingCore::new(Duration::ZERO, 1, 1);
        core.begin_serving(5_000, 5_000, Epoch(3), Vec::new(), 5_000)
            .expect("seed");
        let slot = core.extension_slot().await;

        // The driver did not move the high-water.
        let (outcome, grant) = slot
            .commit_and_grant(5_000, Epoch(3), 6_000, 1)
            .expect("in range");
        assert!(matches!(outcome, CommitOutcome::Ignored(_)));
        assert!(matches!(grant, Err(CoreError::WindowExhausted)));

        // The node leads a later epoch. The window of the old one is dropped, and the caller gets
        // no timestamp, although the later epoch has room.
        core.begin_serving(7_000, 9_000, Epoch(4), Vec::new(), 7_000)
            .expect("seed");
        let (outcome, grant) = slot
            .commit_and_grant(8_000, Epoch(3), 7_000, 1)
            .expect("in range");
        assert!(matches!(outcome, CommitOutcome::Ignored(_)));
        assert!(matches!(grant, Err(CoreError::NotLeader)));

        core.step_down(None, None);
        let (_, grant) = slot
            .commit_and_grant(9_500, Epoch(4), 7_000, 1)
            .expect("in range");
        assert!(matches!(grant, Err(CoreError::NotLeader)));
    }

    #[test]
    fn serving_epoch_tracks_state_in_lockstep_with_serving_state() {
        // The hot-path gate reads `serving_epoch` in place of cloning a
        // `ServingState`; it must agree with `serving_state`'s variant across
        // every transition. Fresh core is NotServing -> none; begin_serving
        // -> its epoch; step_down -> none again.
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        assert_eq!(core.serving_epoch(), None, "fresh core is NotServing");
        assert!(matches!(
            core.serving_state(),
            ServingState::NotServing { .. }
        ));

        core.begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 1_000)
            .expect("seed must succeed (ceiling >= floor)");
        assert_eq!(core.serving_epoch(), Some(Epoch(3)));
        assert!(matches!(core.serving_state(), ServingState::Serving));

        core.step_down(
            Some(PeerEndpoint::try_from("leader:9000").unwrap()),
            Some(Epoch(1)),
        );
        assert_eq!(core.serving_epoch(), None, "step_down must end the epoch");
    }

    #[test]
    fn failed_begin_does_not_serve() {
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        core.begin_serving(5_000, 1_000, Epoch(3), vec![lease_record(1_000)], 1_000)
            .expect_err("the ceiling is below the floor");
        assert_eq!(core.serving_epoch(), None);
        assert!(matches!(
            core.serving_state(),
            ServingState::NotServing { .. }
        ));
        assert_eq!(core.safe_frontier_physical_ms(1_000), None);
    }

    /// Epoch 1 has no lease. Each later epoch has one with the bound `epoch * 10`, far below its
    /// high-water `epoch * 1_000`. A frontier that mixes two epochs, or an epoch with a table that
    /// is not seeded yet or cleared already, does not have the value of its own epoch.
    #[test]
    fn safe_bounds_never_mix_two_epochs() {
        const LAST: u64 = 2_000;
        let core = ServingCore::new(
            Duration::ZERO,
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for epoch in 1..=LAST {
                    core.enter_fencing();
                    let leases = (epoch > 1).then(|| LeaseRecord {
                        ts_upper_bound: epoch * 10,
                        ..lease_record(1)
                    });
                    core.begin_serving(
                        epoch * 1_000,
                        epoch * 1_000,
                        Epoch(epoch.into()),
                        leases.into_iter().collect(),
                        1,
                    )
                    .expect("the window is valid");
                }
                done.store(true, std::sync::atomic::Ordering::Relaxed);
            });
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                if let Some((Epoch(epoch), frontier)) = core.safe_frontier_physical_ms(1) {
                    let epoch = epoch as u64;
                    let expected = if epoch == 1 { 1_000 } else { epoch * 10 };
                    assert_eq!(frontier, expected, "the frontier of epoch {epoch}");
                }
                if let Some((Epoch(epoch), safe)) = core.current_max_safe_physical_ms() {
                    assert_eq!(safe, epoch as u64 * 1_000 - 1, "the bound of epoch {epoch}");
                }
            }
        });
        assert_eq!(core.serving_epoch(), Some(Epoch(LAST.into())));
    }

    #[test]
    fn try_grant_without_leadership_is_not_leader() {
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        assert!(matches!(core.try_grant(1, 1), Err(CoreError::NotLeader)));
    }

    #[test]
    fn seed_then_try_grant_succeeds_at_seeded_epoch() {
        // become_leader(floor, ceiling, epoch) seeds a serveable
        // window; a grant at the floor returns timestamps stamped with the
        // seeded epoch.
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        core.begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 1_000)
            .expect("seed must succeed (ceiling >= floor)");
        let grant = core.try_grant(1_000, 1).expect("grant must succeed");
        assert_eq!(grant.epoch(), Epoch(3));
    }

    #[test]
    fn enter_fencing_clears_allocator_then_publishes_not_serving() {
        // The leadership-gain path enters the fence through this single method,
        // so the clear-before-publish order (invariant 2) cannot be inverted at
        // the call site. Seed a serveable window first so the clear is
        // observable, then assert both effects: NotServing with no leader hint,
        // and a now-cleared allocator (try_grant -> NotLeader).
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        core.begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 1_000)
            .expect("seed must succeed (ceiling >= floor)");
        assert!(core.try_grant(1_000, 1).is_ok(), "seeded core must grant");

        core.enter_fencing();

        assert!(
            matches!(
                core.serving_state(),
                ServingState::NotServing {
                    leader_endpoint: None,
                    leader_epoch: None,
                }
            ),
            "enter_fencing must publish NotServing with no leader hint"
        );
        assert!(
            matches!(core.try_grant(1_000, 1), Err(CoreError::NotLeader)),
            "enter_fencing must clear the allocator"
        );
    }

    fn lease_record(now_ms: u64) -> LeaseRecord {
        LeaseRecord {
            lease_id: 1,
            holder: b"g1".to_vec(),
            holder_epoch: 1,
            ttl_ms: 10_000,
            ts_upper_bound: 1,
            expires_at_ms: now_ms + 10_000,
            superseded: false,
        }
    }

    #[test]
    fn lease_commit_at_the_current_epoch_applies() {
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        core.begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 1_000)
            .expect("seed must succeed (ceiling >= floor)");

        core.lease_commit(Some(lease_record(1_000)), None, None, Epoch(3), 1_000)
            .expect("commit at the current epoch must apply");

        assert_eq!(core.lease_table.lock().min_unexpired_bound(1_000), Some(1));
    }

    #[test]
    fn lease_commit_refuses_a_stale_epoch_and_leaves_the_table_untouched() {
        // The guard's observable contract: a commit carrying an epoch the
        // allocator no longer serves is refused without touching the table.
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        core.begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 1_000)
            .expect("seed must succeed (ceiling >= floor)");
        core.step_down(None, None);

        assert!(matches!(
            core.lease_commit(Some(lease_record(1_000)), None, None, Epoch(3), 1_000),
            Err(CoreError::NotLeader)
        ));
        assert_eq!(core.lease_table.lock().min_unexpired_bound(1_000), None);
    }

    #[test]
    fn raced_lease_commit_never_survives_a_step_down() {
        // The interleaving the guard exists for: `lease_commit` racing
        // `step_down`. With the epoch check held under the table lock the
        // outcome is binary in every interleaving — the commit is refused
        // (the step-down's allocator clear won) or its record is wiped (the
        // step-down's table clear runs after the mutation) — so a phantom
        // record can never outlive the race. A regression to the old
        // check-then-lock shape lets some interleavings apply the mutation
        // to the already-cleared table, which the repetition here catches.
        for _ in 0..200 {
            let core = std::sync::Arc::new(ServingCore::new(
                Duration::from_secs(3),
                tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
                tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
            ));
            core.begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 1_000)
                .expect("seed must succeed (ceiling >= floor)");

            let stepper = {
                let core = std::sync::Arc::clone(&core);
                std::thread::spawn(move || core.step_down(None, None))
            };
            let _ = core.lease_commit(Some(lease_record(1_000)), None, None, Epoch(3), 1_000);
            stepper.join().expect("step_down thread must not panic");

            assert_eq!(
                core.lease_table.lock().min_unexpired_bound(1_000),
                None,
                "a lease committed against a raced step-down must not survive it"
            );
        }
    }

    fn other_lease_record(now_ms: u64) -> LeaseRecord {
        LeaseRecord {
            lease_id: 2,
            holder: b"g2".to_vec(),
            ..lease_record(now_ms)
        }
    }

    #[test]
    fn lease_projection_at_the_current_epoch_keeps_every_live_lease() {
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        core.begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 1_000)
            .expect("seed must succeed (ceiling >= floor)");
        core.lease_commit(Some(lease_record(1_000)), None, None, Epoch(3), 1_000)
            .expect("commit at the current epoch must apply");

        let set = core
            .lease_projected_live_set(
                Some(&other_lease_record(1_000)),
                None,
                None,
                Epoch(3),
                1_000,
            )
            .expect("projection at the current epoch must succeed");

        let mut ids: Vec<u64> = set.iter().map(|record| record.lease_id).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2]);
    }

    #[test]
    fn lease_projection_refuses_a_stale_epoch() {
        // After a step-down the table is empty. A projection allowed to read it would hand `persist_leases` a set holding only the new record, wiping every other durable lease.
        let core = ServingCore::new(
            Duration::from_secs(3),
            tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
            tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
        );
        core.begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 1_000)
            .expect("seed must succeed (ceiling >= floor)");
        core.lease_commit(Some(lease_record(1_000)), None, None, Epoch(3), 1_000)
            .expect("commit at the current epoch must apply");
        core.step_down(None, None);

        assert!(matches!(
            core.lease_projected_live_set(
                Some(&other_lease_record(1_000)),
                None,
                None,
                Epoch(3),
                1_000
            ),
            Err(CoreError::NotLeader)
        ));
    }
}
