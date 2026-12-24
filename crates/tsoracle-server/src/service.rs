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

use std::sync::Arc;
use tonic::{Code, Request, Response, Status};
use tsoracle_consensus::ConsensusError;
use tsoracle_core::{CommitOutcome, CoreError, Epoch, PeerEndpoint, WindowGrant};
use tsoracle_proto::v1::{
    AcquireLeaseRequest, AcquireLeaseResponse, EpochWire, GetCurrentMaxSafeRequest,
    GetCurrentMaxSafeResponse, GetSafeFrontierRequest, GetSafeFrontierResponse, GetSeqBatchRequest,
    GetSeqBatchResponse, GetSeqRequest, GetSeqResponse, GetTsRequest, GetTsResponse, LeaderHint,
    ReleaseLeaseRequest, ReleaseLeaseResponse, RenewLeaseRequest, RenewLeaseResponse,
    SeqGrantEntry, tso_service_server::TsoService,
};

use crate::leader_hint::{not_leader_status, redirect_status};
use crate::leadership_gate::Ticket;
use crate::persist_disposition::{PersistDisposition, classify};
use crate::server::{Server, ServingState};

/// Convert an optional leader epoch into the nested wire form carried by
/// `LeaderHint`. Bundling the two 64-bit halves in one `EpochWire` means the
/// epoch is present in full or absent entirely — a half-populated epoch is
/// unrepresentable, so the client never has to reason about a partial pair.
fn wire_epoch(epoch: Option<Epoch>) -> Option<EpochWire> {
    epoch.map(|epoch| {
        let (hi, lo) = epoch.to_wire();
        EpochWire { hi, lo }
    })
}

/// Snapshot the best-available leader hint from the serving-state channel. Used
/// wherever we need to surface a `FAILED_PRECONDITION` "not leader" response
/// from a service-layer code path; matches what the fast NOT_LEADER gate emits.
pub(crate) fn leader_hint_from(server: &Server) -> LeaderHint {
    let (leader_endpoint, leader_epoch) = match server.core.serving_state() {
        ServingState::NotServing {
            leader_endpoint,
            leader_epoch,
        } => (leader_endpoint, leader_epoch),
        ServingState::Serving => (None, None),
    };
    LeaderHint {
        // Wire-format `LeaderHint.leader_endpoint` stays `Option<String>`
        // (prost-generated) — the boundary out of the typed `PeerEndpoint` is
        // here; the boundary back in is in `tsoracle_client::leader_hint`
        // where every wire-supplied hint runs through `PeerEndpoint::try_from`.
        leader_endpoint: leader_endpoint.map(PeerEndpoint::into_inner),
        leader_epoch: wire_epoch(leader_epoch),
    }
}

pub(crate) fn core_status(error: CoreError) -> Status {
    match error {
        CoreError::NotLeader => Status::failed_precondition("not leader"),
        CoreError::WindowExhausted => Status::internal("window exhausted"),
        CoreError::InvalidCount(count) => {
            Status::invalid_argument(format!("invalid count: {count}"))
        }
        CoreError::PhysicalMsOutOfRange(physical_ms) => Status::out_of_range(format!(
            "physical_ms {physical_ms} exceeds 46-bit timestamp field"
        )),
        CoreError::LogicalRangeOutOfRange {
            logical_start,
            count,
        } => Status::out_of_range(format!(
            "logical range [{logical_start}, +{count}) exceeds 18-bit timestamp field"
        )),
        CoreError::InvalidLeadershipWindow {
            fence_floor,
            committed_ceiling,
        } => Status::internal(format!(
            "invalid leadership window: fence_floor {fence_floor} exceeds committed_ceiling {committed_ceiling}"
        )),
        CoreError::WindowExtensionOverflow {
            floor,
            now_ms,
            ahead_ms,
        } => Status::internal(format!(
            "window extension overflow: max(floor {floor}, now_ms {now_ms}) + ahead_ms {ahead_ms} exceeds u64::MAX"
        )),
        CoreError::SeqKeyEmpty
        | CoreError::SeqKeyTooLong { .. }
        | CoreError::SeqCountZero
        | CoreError::SeqCountTooLarge { .. } => Status::invalid_argument(error.to_string()),
        // A block-range overflow is a server-side invariant breach, not a
        // malformed client request — surface it as Internal. Unreachable on the
        // get_ts path (which never builds a SeqGrant); present for exhaustiveness.
        CoreError::SeqBlockOverflow { .. } => Status::internal(error.to_string()),
    }
}

/// The refusal of a node that does not lead, for the sequence and lease calls. These calls use
/// `FAILED_PRECONDITION` also for other reasons, so the trailer is always present and marks this
/// one, also when the node knows no leader.
pub(crate) fn not_leader(server: &Server) -> Status {
    not_leader_status(&server.reporter, leader_hint_from(server))
}

/// The refusal of a node that does not lead, for the calls whose `FAILED_PRECONDITION` has no
/// other meaning. It has a trailer only when the node can name the leader.
fn redirect(server: &Server) -> Status {
    redirect_status(&server.reporter, leader_hint_from(server))
}

/// Wait until a quorum confirmed the leadership that `ticket` names, and give `refusal` otherwise.
///
/// The refusal is the one of a node that does not lead, so a client goes to another endpoint. The
/// node does not step down: a lost quorum does not prove that its epoch is over, and only a
/// leadership event can make it serve again.
pub(crate) async fn await_confirmation(
    server: &Server,
    ticket: Ticket,
    refusal: fn(&Server) -> Status,
) -> Result<(), Status> {
    if ticket.confirmed().await {
        return Ok(());
    }
    server
        .reporter
        .leadership_confirmation_refusals
        .increment(1);
    Err(refusal(server))
}

pub struct TsoServiceImpl {
    pub(crate) server: Arc<Server>,
}

#[tonic::async_trait]
impl TsoService for TsoServiceImpl {
    async fn get_ts(&self, req: Request<GetTsRequest>) -> Result<Response<GetTsResponse>, Status> {
        tsoracle_failpoint::failpoint!("server::service::before_allocate");
        let count = req.into_inner().count;
        if count == 0 {
            return Err(Status::invalid_argument("count must be >= 1"));
        }

        // Offered load: count every well-formed request exactly once, here at
        // entry before the NOT_LEADER gate and the allocator. `success.total`
        // below bumps only on the Ok arm, so `requests.total - success.total`
        // is the failure count — a node rejecting every request shows this
        // total climbing while successes stay flat (vs. flat-at-zero, which is
        // indistinguishable from no traffic). Outside the retry loop, so a
        // single-extend-retry call still counts exactly once.
        self.server.reporter.get_ts_requests.increment(1);

        // Fast NOT_LEADER gate. `serving_epoch` answers the gate without cloning a
        // `ServingState`; only the rejected path re-reads (via `leader_hint_from`)
        // to build the redirect hint. The two reads are not atomic, but the hint
        // is best-effort either way.
        let Some(epoch) = self.server.core.serving_epoch() else {
            return Err(redirect(&self.server));
        };

        // The answer waits for the grant and for a leadership confirmation that starts after this
        // point. The two run at the same time, so a window extension adds no second round trip.
        // The order between them is free: the confirmation proves that no newer leader existed when
        // the request came, and each grant of this epoch is below the floor of every newer leader.
        // A grant whose confirmation fails is dropped here, and its timestamps are never used.
        let ticket = self.server.leadership.enroll(epoch);
        //
        // A failure of the driver is not the answer until the confirmation has its verdict. The
        // usual cause of such a failure is a leader without a quorum whose window ended. The client
        // must then wait for the next leader, as for each other refusal of that leader. Only when a
        // quorum confirms the leadership is the driver itself the cause.
        let allocation = async {
            match self.allocate(count).await {
                Err(failure) if failure.code() == Code::Unavailable => Ok(Err(failure)),
                other => other.map(Ok),
            }
        };
        let (allocation, ()) = tokio::try_join!(
            allocation,
            await_confirmation(&self.server, ticket, redirect)
        )?;
        let grant = allocation?;
        if grant.epoch() != epoch {
            // The node lost its leadership and won it again after the request enrolled. The
            // confirmation does not cover the epoch of this grant.
            return Err(redirect(&self.server));
        }

        self.server.reporter.get_ts_success.increment(1);
        self.server
            .reporter
            .timestamps_issued
            .increment(u64::from(grant.count()));
        let (epoch_hi, epoch_lo) = grant.epoch().to_wire();
        Ok(Response::new(GetTsResponse {
            physical_ms: grant.physical_ms(),
            logical_start: grant.logical_start(),
            count: grant.count(),
            epoch_hi,
            epoch_lo,
        }))
    }

    async fn get_current_max_safe(
        &self,
        _request: Request<GetCurrentMaxSafeRequest>,
    ) -> Result<Response<GetCurrentMaxSafeResponse>, Status> {
        let (max_safe_physical_ms, epoch) = self
            .confirmed_bound(self.server.core.current_max_safe_physical_ms())
            .await?;
        let (epoch_hi, epoch_lo) = epoch.to_wire();
        Ok(Response::new(GetCurrentMaxSafeResponse {
            max_safe_physical_ms,
            epoch_hi,
            epoch_lo,
        }))
    }

    async fn get_seq(
        &self,
        req: Request<GetSeqRequest>,
    ) -> Result<Response<GetSeqResponse>, Status> {
        let GetSeqRequest { key, count } = req.into_inner();

        self.server.reporter.get_seq_requests.increment(1);

        // The epoch lets a driver refuse the advance of a leader that is over by then. A driver
        // that gives each block its place in one log, such as openraft, ignores it on purpose: the
        // order of the log already makes each block unique.
        let Some(epoch) = self.server.core.serving_epoch() else {
            return Err(not_leader(&self.server));
        };

        // Core gate: leadership + key/count validation. NotLeader → redirect.
        let seq_key = match self.server.core.seq_validate(&key, count) {
            Ok(k) => k,
            Err(tsoracle_core::CoreError::NotLeader) => {
                return Err(not_leader_status(
                    &self.server.reporter,
                    leader_hint_from(&self.server),
                ));
            }
            Err(tsoracle_core::CoreError::SeqKeyEmpty)
            | Err(tsoracle_core::CoreError::SeqKeyTooLong { .. }) => {
                return Err(Status::invalid_argument("invalid sequence key"));
            }
            Err(tsoracle_core::CoreError::SeqCountZero)
            | Err(tsoracle_core::CoreError::SeqCountTooLarge { .. }) => {
                return Err(Status::invalid_argument(
                    "count must be between 1 and the maximum",
                ));
            }
            Err(other) => return Err(Status::internal(other.to_string())),
        };

        match self
            .server
            .consensus
            .advance_dense(&seq_key, count, epoch)
            .await
        {
            Ok(start) => {
                self.server.reporter.get_seq_success.increment(1);
                self.server
                    .reporter
                    .seq_values_issued
                    .increment(u64::from(count));
                // Route through the core SeqGrant (spec §7.2) so the response is
                // derived from the validated grant, not assembled ad hoc.
                // try_new only fails on count==0 or a block-range overflow,
                // neither of which can occur here (count is validated 1..=MAX
                // and advance_dense already rejected an overflowing advance), so
                // an Err is a server invariant breach → Internal.
                let grant = tsoracle_core::SeqGrant::try_new(seq_key, start, count, epoch)
                    .map_err(core_status)?;
                let (hi, lo) = grant.epoch().to_wire();
                Ok(Response::new(GetSeqResponse {
                    key: grant.key().as_str().to_string(),
                    start: grant.start(),
                    count: grant.count(),
                    // EpochWire is already imported (used by the leader-hint
                    // path's `wire_epoch` helper).
                    epoch: Some(EpochWire { hi, lo }),
                }))
            }
            Err(ConsensusError::SeqKeyCardinalityExceeded { cap }) => {
                self.server.reporter.seq_cardinality_rejected.increment(1);
                Err(Status::resource_exhausted(format!(
                    "dense key cardinality cap {cap} reached"
                )))
            }
            Err(ConsensusError::SeqOverflow) => {
                Err(Status::failed_precondition("dense counter overflow"))
            }
            Err(ConsensusError::NotLeader { .. }) | Err(ConsensusError::Fenced { .. }) => Err(
                not_leader_status(&self.server.reporter, leader_hint_from(&self.server)),
            ),
            // The driver has no dense support (the default of the driver trait).
            // This is a healthy leader, so masking it as NOT_LEADER would send
            // the client into a pointless election ride-out and inflate
            // not-leader metrics. Surface it plainly so clients/operators can
            // diagnose it at a glance.
            Err(ConsensusError::DenseUnsupported) => Err(Status::unimplemented(
                "dense sequences are not supported by this consensus driver",
            )),
            // The driver supports dense sequences but the cluster has not yet
            // activated write version 5 across all members. Surfaces as
            // FAILED_PRECONDITION (bare — no leader-hint trailer) so the
            // client raises it definitively rather than riding out an election.
            Err(ConsensusError::DenseNotActivated { required, active }) => {
                Err(Status::failed_precondition(format!(
                    "dense sequence format not yet activated (cluster at write version {active}, requires {required})"
                )))
            }
            // A transient driver fault (storage hiccup, momentary quorum loss)
            // is safe to retry → UNAVAILABLE. Everything else reaching here is a
            // permanent fault (PermanentDriver, AdvanceOutOfRange) the client
            // MUST NOT silently retry → INTERNAL, matching the ConsensusError
            // contract and the get_ts extension path's PersistDisposition split.
            Err(ConsensusError::TransientDriver(source)) => {
                Err(Status::unavailable(source.to_string()))
            }
            Err(other) => Err(Status::internal(other.to_string())),
        }
    }

    async fn get_seq_batch(
        &self,
        req: Request<GetSeqBatchRequest>,
    ) -> Result<Response<GetSeqBatchResponse>, Status> {
        let GetSeqBatchRequest { entries } = req.into_inner();

        self.server.reporter.get_seq_batch_requests.increment(1);

        // The epoch lets a driver refuse the advance of a leader that is over by then. A driver
        // that gives each block its place in one log, such as openraft, ignores it on purpose: the
        // order of the log already makes each block unique.
        let Some(epoch) = self.server.core.serving_epoch() else {
            return Err(not_leader(&self.server));
        };

        // Batch-shape validation (pre-commit, all INVALID_ARGUMENT).
        if entries.is_empty() {
            return Err(Status::invalid_argument(
                "batch must contain at least one entry",
            ));
        }
        let max_keys = self.server.core.max_seq_batch_keys();
        if entries.len() as u32 > max_keys {
            return Err(Status::invalid_argument(format!(
                "batch has {} entries; the maximum is {max_keys}",
                entries.len()
            )));
        }
        // Distinct keys. A duplicate is a client bug (the caller coalesces its
        // own counts) and is rejected before any consensus append.
        let mut seen = std::collections::HashSet::with_capacity(entries.len());
        for entry in &entries {
            if !seen.insert(entry.key.as_str()) {
                return Err(Status::invalid_argument(format!(
                    "duplicate key in batch: {}",
                    entry.key
                )));
            }
        }

        // Per-entry leadership/key/count validation, reusing the single-key core
        // gate. Build the validated (SeqKey, count) list in request order.
        let mut validated: Vec<(tsoracle_core::SeqKey, u32)> = Vec::with_capacity(entries.len());
        for entry in &entries {
            match self.server.core.seq_validate(&entry.key, entry.count) {
                Ok(seq_key) => validated.push((seq_key, entry.count)),
                Err(tsoracle_core::CoreError::NotLeader) => {
                    return Err(not_leader_status(
                        &self.server.reporter,
                        leader_hint_from(&self.server),
                    ));
                }
                Err(tsoracle_core::CoreError::SeqKeyEmpty)
                | Err(tsoracle_core::CoreError::SeqKeyTooLong { .. }) => {
                    return Err(Status::invalid_argument("invalid sequence key"));
                }
                Err(tsoracle_core::CoreError::SeqCountZero)
                | Err(tsoracle_core::CoreError::SeqCountTooLarge { .. }) => {
                    return Err(Status::invalid_argument(
                        "count must be between 1 and the maximum",
                    ));
                }
                Err(other) => return Err(Status::internal(other.to_string())),
            }
        }

        match self
            .server
            .consensus
            .advance_dense_batch(&validated, epoch)
            .await
        {
            Ok(starts) => {
                // A conforming driver returns exactly one start per entry, in
                // request order. Guard it: a buggy/custom driver returning too
                // few (or too many) would otherwise let `zip` silently truncate
                // and emit a response with fewer grants than requested,
                // violating the proto's one-grant-per-entry contract. The
                // durable advance already happened, so this is a post-commit
                // server invariant breach -> Internal (not a retry-safe error).
                if starts.len() != validated.len() {
                    return Err(Status::internal(format!(
                        "driver returned {} starts for a {}-entry batch",
                        starts.len(),
                        validated.len()
                    )));
                }
                let (hi, lo) = epoch.to_wire();
                let mut grants = Vec::with_capacity(validated.len());
                let mut total: u64 = 0;
                for ((seq_key, count), start) in validated.iter().zip(starts.iter()) {
                    let grant =
                        tsoracle_core::SeqGrant::try_new(seq_key.clone(), *start, *count, epoch)
                            .map_err(core_status)?;
                    total += u64::from(grant.count());
                    grants.push(SeqGrantEntry {
                        key: grant.key().as_str().to_string(),
                        start: grant.start(),
                        count: grant.count(),
                    });
                }
                self.server.reporter.get_seq_batch_success.increment(1);
                self.server
                    .reporter
                    .seq_batch_keys
                    .record(grants.len() as f64);
                self.server
                    .reporter
                    .seq_batch_values_issued
                    .increment(total);
                Ok(Response::new(GetSeqBatchResponse {
                    grants,
                    epoch: Some(EpochWire { hi, lo }),
                }))
            }
            Err(ConsensusError::SeqKeyCardinalityExceeded { cap }) => {
                self.server
                    .reporter
                    .seq_batch_cardinality_rejected
                    .increment(1);
                Err(Status::resource_exhausted(format!(
                    "dense key cardinality cap {cap} reached"
                )))
            }
            Err(ConsensusError::SeqOverflow) => {
                Err(Status::failed_precondition("dense counter overflow"))
            }
            Err(ConsensusError::NotLeader { .. }) | Err(ConsensusError::Fenced { .. }) => Err(
                not_leader_status(&self.server.reporter, leader_hint_from(&self.server)),
            ),
            Err(ConsensusError::DenseUnsupported) => Err(Status::unimplemented(
                "dense sequences are not supported by this consensus driver",
            )),
            Err(ConsensusError::DenseBatchNotActivated { required, active }) => {
                Err(Status::failed_precondition(format!(
                    "dense batch format not yet activated (cluster at write version {active}, requires {required})"
                )))
            }
            Err(ConsensusError::TransientDriver(source)) => {
                Err(Status::unavailable(source.to_string()))
            }
            Err(other) => Err(Status::internal(other.to_string())),
        }
    }

    async fn acquire_lease(
        &self,
        req: Request<AcquireLeaseRequest>,
    ) -> Result<Response<AcquireLeaseResponse>, Status> {
        crate::lease_flow::acquire_lease(&self.server, req.into_inner())
            .await
            .map(Response::new)
    }

    async fn renew_lease(
        &self,
        req: Request<RenewLeaseRequest>,
    ) -> Result<Response<RenewLeaseResponse>, Status> {
        crate::lease_flow::renew_lease(&self.server, req.into_inner())
            .await
            .map(Response::new)
    }

    async fn release_lease(
        &self,
        req: Request<ReleaseLeaseRequest>,
    ) -> Result<Response<ReleaseLeaseResponse>, Status> {
        crate::lease_flow::release_lease(&self.server, req.into_inner())
            .await
            .map(Response::new)
    }

    async fn get_safe_frontier(
        &self,
        _request: Request<GetSafeFrontierRequest>,
    ) -> Result<Response<GetSafeFrontierResponse>, Status> {
        let now_ms = self.server.clock.now_ms();
        let (frontier_physical_ms, epoch) = self
            .confirmed_bound(self.server.core.safe_frontier_physical_ms(now_ms))
            .await?;
        let (epoch_hi, epoch_lo) = epoch.to_wire();
        Ok(Response::new(GetSafeFrontierResponse {
            frontier_physical_ms,
            epoch_hi,
            epoch_lo,
        }))
    }
}

impl TsoServiceImpl {
    /// Answer with a safe bound under a confirmed leadership. `bound` is the bound with the epoch
    /// that it belongs to, both from one read after the request came.
    ///
    /// A node that does not serve answers `0`, the bound that promises nothing. It needs no
    /// confirmation, because `0` is not above the bound of any leader.
    async fn confirmed_bound(&self, bound: Option<(Epoch, u64)>) -> Result<(u64, Epoch), Status> {
        let Some((epoch, value)) = bound else {
            return Ok((0, Epoch::ZERO));
        };
        // The confirmation starts after the read, so the node still led when it read the bound.
        let ticket = self.server.leadership.enroll(epoch);
        await_confirmation(&self.server, ticket, redirect).await?;
        Ok((value, epoch))
    }

    /// Take `count` timestamps from the window, and extend the window once if it is exhausted.
    async fn allocate(&self, count: u32) -> Result<WindowGrant, Status> {
        // At most two attempts: the first may return WindowExhausted, in which
        // case we extend the window and retry once. Every error other than a
        // first-attempt WindowExhausted — and NotLeader, which needs a metadata
        // trailer core_status cannot attach — routes through the single
        // exhaustive CoreError -> Status mapping in `core_status`, so a new
        // variant compiles and is handled here without editing this match. A
        // second WindowExhausted (the extension did not help — a driver bug)
        // therefore surfaces as `core_status`'s Internal mapping.
        //
        // This is a divergent `loop` (no `break`, only `return`/`continue`) so
        // it has type `!` and needs no trailing expression: the `attempt`
        // counter bounds it to two iterations, and the second iteration's
        // WindowExhausted falls through the guard into the `core_status` arm
        // rather than continuing.
        // Sample the wall clock once for the whole request. The retry's
        // try_grant and the extension's would_grant / try_prepare all observe
        // this single instant, so the would_grant recheck predicts the retry
        // try_grant exactly. Re-reading the clock per call let it advance
        // between the recheck and the retry, exhausting a zero-slack (small
        // window_ahead) window — a timing race that surfaced intermittently as
        // `Internal "window exhausted"`.
        let now_ms = self.server.clock.now_ms();
        let mut attempt = 0;
        loop {
            let outcome = self.server.core.try_grant(now_ms, count);
            match outcome {
                Ok(grant) => return Ok(grant),
                Err(CoreError::NotLeader) => return Err(redirect(&self.server)),
                Err(CoreError::WindowExhausted) if attempt == 0 => {
                    self.extend_window(now_ms, count).await?;
                    attempt += 1;
                    continue;
                }
                Err(other) => return Err(core_status(other)),
            }
        }
    }

    /// Extend the window with single-flight coalescing.
    ///
    /// `extension_lock` (a `tokio::sync::Mutex`) is acquired first so only one
    /// caller in any concurrent burst proceeds into the prepare/persist/commit
    /// sequence. After acquiring, the caller rechecks whether the window has
    /// already been extended enough to satisfy its own `count` — if yes, it
    /// returns without contacting consensus. `count` is the caller's own
    /// request count, used so the recheck mirrors the outer loop's next
    /// `try_grant` exactly (a coarser check could skip an extension that the
    /// outer retry still actually needs).
    ///
    /// `now_ms` is the single wall-clock sample taken by `allocate` for the whole
    /// operation. Both the recheck and the prepare use it (rather than re-reading
    /// the clock) so the would_grant predicate matches the retry try_grant at the
    /// same logical instant — see the sampling comment in `allocate`.
    async fn extend_window(&self, now_ms: u64, count: u32) -> Result<(), Status> {
        // Single-flight gate: serialize peer extenders so consensus is hit once
        // per stampede, not once per stampeder. The slot holds `extension_lock`.
        let slot = self.server.core.extension_slot().await;

        // Recheck-after-acquire: a peer extender may have run prepare → persist →
        // commit while we waited for the slot. If the outer try_grant retry would
        // now succeed, skip the consensus round-trip. Uses allocate's single
        // `now_ms` sample so the predicate matches the retry try_grant.
        if slot.would_grant(now_ms, count) {
            return Ok(());
        }

        // Drain barrier: the fence's write() waits behind this read until our
        // commit applies (or is dropped by the epoch check). Reachable only
        // through the slot, so `extension_lock` → `extension_gate` cannot invert.
        let _gate = slot.drain_barrier().await;
        tsoracle_failpoint::failpoint!("server::service::extension_gate_held");

        let (requested, epoch) =
            match slot.prepare_extension(now_ms, self.server.window_ahead.as_millis() as u64) {
                Ok(prepared) => prepared,
                // Lost leadership between the outer fast-gate check and here.
                Err(CoreError::NotLeader) => return Err(redirect(&self.server)),
                Err(other) => return Err(core_status(other)),
            };
        // Count and time only the consensus round-trip itself: the
        // recheck-after-acquire short-circuit above skips it, and operators
        // tuning `window_ahead` care about how often a stampede actually
        // reached persist + how long that took (success or failure).
        let extension_started_at = std::time::Instant::now();
        let persist_outcome = self
            .server
            .consensus
            .persist_high_water(requested, epoch)
            .await;
        self.server.reporter.window_extensions.increment(1);
        self.server
            .reporter
            .window_extension_latency
            .record(extension_started_at.elapsed().as_secs_f64());
        let actual = match persist_outcome {
            Ok(v) => v,
            // Route the failure through the shared classifier and apply the
            // *extend path's* policy to each disposition. The fence path
            // (`fence::run_leader_watch`) maps the same dispositions
            // differently — that divergence is the whole point of factoring
            // the classification out: it now lives at these two call sites
            // explicitly rather than as two near-identical variant matches.
            Err(error) => match classify(error) {
                // Leadership moved under us — authoritative proof this node's
                // epoch is stale. Step down immediately: letting subsequent
                // try_grant calls keep serving from a fenced epoch, even
                // briefly, is the wrong tradeoff for a TSO. step_down clears
                // the allocator and publishes NotServing under the single
                // transition API. `fenced_by` is the newer epoch — present for
                // Fenced, absent for NotLeader. It names no leader, so the
                // refusal has no hint until a leadership event brings one.
                PersistDisposition::SteppedDown { fenced_by } => {
                    self.server.core.step_down(None, fenced_by);
                    return Err(redirect(&self.server));
                }
                // Transient driver failure: storage hiccup, peer transport
                // flap, quorum momentarily lost. Tell the client it MAY retry;
                // do NOT step down — there is no proof the epoch is stale.
                PersistDisposition::Transient(source) => {
                    return Err(Status::unavailable(format!("persist: {source}")));
                }
                // Permanent driver failure: read-only filesystem, corruption,
                // gone storage device, invariant violation. Surface honestly
                // so clients do not silently retry into a tarpit; do NOT step
                // down — the driver is sick, not fenced.
                PersistDisposition::Permanent(source) => {
                    return Err(Status::internal(format!("persist: {source}")));
                }
                // Proposed advance exceeded the 46-bit physical_ms cap. Same
                // surface policy as Permanent (INTERNAL, no step-down), but the
                // offending value is carried structurally. Reuse the variant's
                // `Display` (a single source of truth in `ConsensusError`) so
                // the message text stays pinned to the consensus crate.
                PersistDisposition::OutOfRange(at_least) => {
                    return Err(Status::internal(format!(
                        "persist: {}",
                        ConsensusError::AdvanceOutOfRange(at_least)
                    )));
                }
            },
        };
        let commit_outcome = self
            .server
            .core
            .commit_extension(actual, epoch)
            .map_err(core_status)?;
        // A dropped commit after a paid-for persist round-trip is benign but
        // worth surfacing: the epoch-fencing / monotonic-bound logic discarded
        // a durably-persisted value, a leading indicator of epoch churn
        // (NotLeader / EpochMismatch) or persist reordering (NotAdvanced).
        if let CommitOutcome::Ignored(_reason) = commit_outcome {
            #[cfg(feature = "tracing")]
            tracing::debug!(reason = ?_reason, "window extension commit ignored after persist");
            self.server
                .reporter
                .ignored_commits
                .for_reason(_reason)
                .increment(1);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_status_maps_each_variant_to_documented_code() {
        // Every CoreError variant has a distinct gRPC status code; if a
        // future edit drops a branch the mapping table here catches it.
        assert_eq!(
            core_status(CoreError::NotLeader).code(),
            tonic::Code::FailedPrecondition,
        );

        assert_eq!(
            core_status(CoreError::WindowExhausted).code(),
            tonic::Code::Internal,
        );

        let invalid = core_status(CoreError::InvalidCount(7));
        assert_eq!(invalid.code(), tonic::Code::InvalidArgument);
        assert!(invalid.message().contains("invalid count: 7"));

        let oor = core_status(CoreError::PhysicalMsOutOfRange(1 << 47));
        assert_eq!(oor.code(), tonic::Code::OutOfRange);
        assert!(oor.message().contains("46-bit"));

        let invalid_window = core_status(CoreError::InvalidLeadershipWindow {
            fence_floor: 9,
            committed_ceiling: 4,
        });
        assert_eq!(invalid_window.code(), tonic::Code::Internal);
        assert!(invalid_window.message().contains("fence_floor 9"));
        assert!(invalid_window.message().contains("committed_ceiling 4"));

        let logical_oor = core_status(CoreError::LogicalRangeOutOfRange {
            logical_start: 5,
            count: 11,
        });
        assert_eq!(logical_oor.code(), tonic::Code::OutOfRange);
        assert!(logical_oor.message().contains("logical range [5, +11)"));
        assert!(logical_oor.message().contains("18-bit"));

        let extension_overflow = core_status(CoreError::WindowExtensionOverflow {
            floor: 7,
            now_ms: 8,
            ahead_ms: u64::MAX,
        });
        assert_eq!(extension_overflow.code(), tonic::Code::Internal);
        assert!(extension_overflow.message().contains("floor 7"));
        assert!(extension_overflow.message().contains("now_ms 8"));
        assert!(
            extension_overflow
                .message()
                .contains(&format!("ahead_ms {}", u64::MAX))
        );

        assert_eq!(
            core_status(CoreError::SeqKeyEmpty).code(),
            tonic::Code::InvalidArgument
        );
        let too_long = core_status(CoreError::SeqKeyTooLong { len: 200, max: 128 });
        assert_eq!(too_long.code(), tonic::Code::InvalidArgument);
        assert!(too_long.message().contains("200"));
        assert_eq!(
            core_status(CoreError::SeqCountZero).code(),
            tonic::Code::InvalidArgument
        );
        let too_large = core_status(CoreError::SeqCountTooLarge {
            count: 70_000,
            max: 65_536,
        });
        assert_eq!(too_large.code(), tonic::Code::InvalidArgument);
        assert!(too_large.message().contains("70000"));
    }

    #[test]
    fn leader_hint_from_returns_endpoint_and_epoch_when_not_serving() {
        let server = Server::builder()
            .consensus_driver(std::sync::Arc::new(crate::test_fakes::InMemoryDriver::new()))
            .clock(std::sync::Arc::new(crate::SystemClock))
            .build()
            .unwrap();
        server.core.step_down(
            Some(PeerEndpoint::try_from("other-node:9000").unwrap()),
            Some(Epoch(7)),
        );
        let hint = leader_hint_from(&server);
        assert_eq!(hint.leader_endpoint.as_deref(), Some("other-node:9000"));
        let (hi, lo) = Epoch(7).to_wire();
        assert_eq!(hint.leader_epoch, Some(EpochWire { hi, lo }));

        // The Serving branch flips endpoint and epoch to None.
        server
            .core
            .begin_serving(1, 1, Epoch(8), Vec::new(), 1)
            .unwrap();
        let hint = leader_hint_from(&server);
        assert!(hint.leader_endpoint.is_none());
        assert!(hint.leader_epoch.is_none());
    }

    #[test]
    fn wire_epoch_bundles_some_and_passes_through_none() {
        // Fits in the low 64 bits (hi == 0).
        let (hi, lo) = Epoch(7).to_wire();
        assert_eq!(wire_epoch(Some(Epoch(7))), Some(EpochWire { hi, lo }));

        // Crosses the 64-bit boundary so hi is non-zero — guards against a
        // hi/lo swap that the all-low-bits case above cannot detect.
        let cross = Epoch((1u128 << 64) | 3);
        let (hi, lo) = cross.to_wire();
        assert_eq!(wire_epoch(Some(cross)), Some(EpochWire { hi, lo }));

        assert_eq!(wire_epoch(None), None);
    }

    /// Leads one epoch, but no quorum answers it.
    struct NoQuorumDriver {
        window_extends: bool,
    }

    #[tonic::async_trait]
    impl tsoracle_consensus::ConsensusDriver for NoQuorumDriver {
        fn leadership_events(
            &self,
        ) -> std::pin::Pin<Box<dyn futures::Stream<Item = tsoracle_consensus::LeaderState> + Send>>
        {
            Box::pin(futures::stream::empty())
        }

        async fn load_high_water(&self) -> Result<u64, ConsensusError> {
            Ok(0)
        }

        async fn persist_high_water(&self, at_least: u64, _: Epoch) -> Result<u64, ConsensusError> {
            if self.window_extends {
                Ok(at_least)
            } else {
                Err(ConsensusError::TransientDriver("no quorum".into()))
            }
        }

        async fn confirm_leadership(&self, _: Epoch) -> Result<(), ConsensusError> {
            Err(ConsensusError::TransientDriver("no quorum".into()))
        }
    }

    /// A leader without a quorum cannot extend its window. The client must wait for the next
    /// leader, as before the end of the window, and not read a driver failure.
    #[tokio::test(start_paused = true)]
    async fn leader_without_a_quorum_refuses_after_the_end_of_its_window() {
        let server = Server::builder()
            .consensus_driver(Arc::new(NoQuorumDriver {
                window_extends: false,
            }))
            .clock(Arc::new(crate::test_fakes::MockClock::new(9_000)))
            .build()
            .unwrap();
        server
            .core
            .begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 9_000)
            .unwrap();
        let service = TsoServiceImpl {
            server: Arc::new(server),
        };

        let refusal = service
            .get_ts(Request::new(GetTsRequest { count: 1 }))
            .await
            .expect_err("the window is over");
        assert_eq!(refusal.code(), Code::FailedPrecondition, "{refusal:?}");
        assert!(crate::leader_hint::decode_leader_hint(&refusal).is_none());
        assert_eq!(service.server.core.serving_epoch(), Some(Epoch(3)));
    }

    #[tokio::test]
    async fn leader_without_a_confirmation_refuses_like_a_follower_and_stays_leader() {
        let server = Server::builder()
            .consensus_driver(Arc::new(NoQuorumDriver {
                window_extends: true,
            }))
            .clock(Arc::new(crate::test_fakes::MockClock::new(1_000)))
            .build()
            .unwrap();
        server
            .core
            .begin_serving(1_000, 5_000, Epoch(3), Vec::new(), 1_000)
            .unwrap();
        let service = TsoServiceImpl {
            server: Arc::new(server),
        };

        let refusals = [
            service
                .get_ts(Request::new(GetTsRequest { count: 1 }))
                .await
                .expect_err("no timestamp without a quorum"),
            service
                .get_current_max_safe(Request::new(GetCurrentMaxSafeRequest {}))
                .await
                .expect_err("no safe point without a quorum"),
            service
                .get_safe_frontier(Request::new(GetSafeFrontierRequest {}))
                .await
                .expect_err("no frontier without a quorum"),
            service
                .release_lease(Request::new(ReleaseLeaseRequest { lease_id: 9 }))
                .await
                .expect_err("an unknown lease is an answer too"),
        ];
        for refusal in &refusals {
            assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
        }
        // Only the lease call needs the trailer to tell this refusal from its other ones.
        let marked = refusals
            .each_ref()
            .map(|refusal| crate::leader_hint::decode_leader_hint(refusal).is_some());
        assert_eq!(marked, [false, false, false, true]);

        let reporter = &service.server.reporter;
        assert_eq!(
            reporter.leadership_confirmation_refusals.snapshot(),
            refusals.len() as u64
        );
        assert_eq!(reporter.get_ts_success.snapshot(), 0);
        assert_eq!(service.server.core.serving_epoch(), Some(Epoch(3)));
    }
}
