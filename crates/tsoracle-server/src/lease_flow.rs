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

//! Serving flow for lease RPCs.
//!
//! Lease grants and renewals allocate their `ts_upper_bound` through the same
//! window-extension prepare → persist → commit sequence as direct timestamp
//! issuance. The extension slot is therefore also the lease-mutation lock:
//! it serializes lease mutations with each other and with window extension.
//! Lease records are persisted before successful RPC responses so a failover
//! can seed the lease table from durable state.
//!
//! Each flow confirms the leadership first and then works in that epoch only. Every outcome after
//! the validation of the request is an answer, also "unknown lease" and "superseded": a leader that
//! is replaced must not give one from its old table. The confirmation comes before the extension
//! slot, so a lost quorum does not block the window extensions.
//!
//! All waits for other calls come before the one clock sample and before the lease table is read.
//! Each decision, on an expiry or on the lead limit, thus uses the state after the waits.

use std::sync::Arc;

use tokio::sync::RwLockReadGuard;
use tonic::Status;
use tsoracle_consensus::ConsensusError;
use tsoracle_core::{
    AcquireDecision, CommitOutcome, CoreError, Epoch, LeadLimitExceeded, LeaseError, LeaseRecord,
    validate_lease_request,
};
use tsoracle_proto::v1::{
    AcquireLeaseRequest, AcquireLeaseResponse, EpochWire, ReleaseLeaseRequest,
    ReleaseLeaseResponse, RenewLeaseRequest, RenewLeaseResponse,
};

use crate::persist_disposition::{PersistDisposition, classify};
use crate::server::Server;
use crate::service::{await_confirmation, core_status, not_leader};
use crate::serving_core::ExtensionSlot;

pub(crate) async fn acquire_lease(
    server: &Arc<Server>,
    req: AcquireLeaseRequest,
) -> Result<AcquireLeaseResponse, Status> {
    server.reporter.lease_acquire_requests.increment(1);
    let epoch = serving_epoch(server)?;
    validate_lease_request(
        &req.holder,
        req.ttl_ms,
        server.lease_ttl_floor.as_millis() as u64,
        server.lease_ttl_ceiling.as_millis() as u64,
    )
    .map_err(lease_status)?;
    check_ttl(server, server.clock.now_ms(), req.ttl_ms)
        .map_err(|exceeded| Status::invalid_argument(lease_above_limit(exceeded)))?;
    confirm_leadership(server, epoch).await?;

    let section = enter_lease_section(server, epoch).await?;
    let now_ms = section.now_ms;
    let decision = server
        .core
        .lease_prepare_acquire(&req.holder, req.holder_epoch, epoch, now_ms)
        .map_err(|error| table_status(server, error))?;
    let supersedes = match decision.map_err(lease_status)? {
        AcquireDecision::Idempotent(live) => {
            server.reporter.lease_acquire_success.increment(1);
            return Ok(AcquireLeaseResponse {
                lease_id: live.lease_id,
                ts_upper_bound: live.ts_upper_bound,
                expires_at_ms: live.expires_at_ms,
                epoch: wire(epoch),
            });
        }
        AcquireDecision::Grant { supersedes } => supersedes,
    };

    let actual = persist_extension_bound(server, &section.slot, now_ms, req.ttl_ms, epoch).await?;
    let record = LeaseRecord {
        lease_id: actual,
        holder: req.holder,
        holder_epoch: req.holder_epoch,
        ttl_ms: req.ttl_ms,
        ts_upper_bound: actual,
        expires_at_ms: now_ms.saturating_add(req.ttl_ms),
        superseded: false,
    };
    // A crash after the high-water advance but before this persist burns a
    // forward range and records no lease. That is safe: timestamps are never
    // reissued, and a retry receives a fresh grant.
    persist_lease_mutation(
        server,
        LeaseMutation {
            upsert: Some(record.clone()),
            supersede: supersedes,
            remove: None,
        },
        epoch,
        now_ms,
    )
    .await?;
    server.reporter.lease_acquire_success.increment(1);
    Ok(AcquireLeaseResponse {
        lease_id: record.lease_id,
        ts_upper_bound: record.ts_upper_bound,
        expires_at_ms: record.expires_at_ms,
        epoch: wire(epoch),
    })
}

pub(crate) async fn renew_lease(
    server: &Arc<Server>,
    req: RenewLeaseRequest,
) -> Result<RenewLeaseResponse, Status> {
    server.reporter.lease_renew_requests.increment(1);
    let epoch = serving_epoch(server)?;
    confirm_leadership(server, epoch).await?;

    let section = enter_lease_section(server, epoch).await?;
    let now_ms = section.now_ms;
    let mut record = server
        .core
        .lease_prepare_renew(req.lease_id, epoch, now_ms)
        .map_err(|error| table_status(server, error))?
        .map_err(lease_status)?;
    // Only a lease from before the limit was set can have a TTL above it.
    check_ttl(server, now_ms, record.ttl_ms)
        .map_err(|exceeded| Status::failed_precondition(lease_above_limit(exceeded)))?;

    let actual = persist_renewal_bound(server, &section.slot, now_ms, record.ttl_ms, epoch).await?;
    record.ts_upper_bound = actual;
    record.expires_at_ms = now_ms.saturating_add(record.ttl_ms);
    persist_lease_mutation(
        server,
        LeaseMutation {
            upsert: Some(record.clone()),
            supersede: None,
            remove: None,
        },
        epoch,
        now_ms,
    )
    .await?;
    server.reporter.lease_renew_success.increment(1);
    Ok(RenewLeaseResponse {
        ts_upper_bound: record.ts_upper_bound,
        expires_at_ms: record.expires_at_ms,
        epoch: wire(epoch),
    })
}

pub(crate) async fn release_lease(
    server: &Arc<Server>,
    req: ReleaseLeaseRequest,
) -> Result<ReleaseLeaseResponse, Status> {
    server.reporter.lease_release_requests.increment(1);
    let epoch = serving_epoch(server)?;
    confirm_leadership(server, epoch).await?;

    let section = enter_lease_section(server, epoch).await?;
    let live = server
        .core
        .lease_prepare_release(req.lease_id, epoch)
        .map_err(|error| table_status(server, error))?;
    if live.is_none() {
        return Ok(ReleaseLeaseResponse {});
    }

    persist_lease_mutation(
        server,
        LeaseMutation {
            upsert: None,
            supersede: None,
            remove: Some(req.lease_id),
        },
        epoch,
        section.now_ms,
    )
    .await?;
    Ok(ReleaseLeaseResponse {})
}

struct LeaseMutation {
    upsert: Option<LeaseRecord>,
    supersede: Option<u64>,
    remove: Option<u64>,
}

fn serving_epoch(server: &Arc<Server>) -> Result<Epoch, Status> {
    server
        .core
        .serving_epoch()
        .ok_or_else(|| not_leader(server))
}

/// Wait for a leadership confirmation of `epoch` that starts after this call.
async fn confirm_leadership(server: &Arc<Server>, epoch: Epoch) -> Result<(), Status> {
    let ticket = server.leadership.enroll(epoch);
    await_confirmation(server, ticket, not_leader).await
}

/// The status of a lease table that the epoch of the request does not own any more. The refusal
/// has the leader hint trailer, because a lease call reads `FAILED_PRECONDITION` without it as
/// "this lease is gone".
fn table_status(server: &Server, error: CoreError) -> Status {
    match error {
        CoreError::NotLeader => not_leader(server),
        other => core_status(other),
    }
}

/// The section in which a lease call reads the lease table, decides and writes.
///
/// The slot excludes every other lease mutation and window extension, and the drain barrier
/// excludes the fence. The table thus changes in this section only through this call or a
/// step-down, which the epoch checks of the table detect.
struct LeaseSection<'a> {
    _drain: RwLockReadGuard<'a, ()>,
    slot: ExtensionSlot<'a>,
    /// The clock sample for every decision of the call.
    now_ms: u64,
}

/// Wait for the other mutations and for a fence, and then sample the clock.
///
/// The sample comes after both waits. An older one can treat a lease that expired during the wait
/// as live, and can refuse a lease that fits the lead limit because a peer moved the high-water in
/// the meantime.
async fn enter_lease_section(
    server: &Arc<Server>,
    epoch: Epoch,
) -> Result<LeaseSection<'_>, Status> {
    let slot = server.core.extension_slot().await;
    // A fence clears the epoch before it closes the barrier. Refuse here, so that a call of the old
    // epoch does not wait for the whole fence.
    if server.core.serving_epoch() != Some(epoch) {
        return Err(not_leader(server));
    }
    let drain = slot.drain_barrier().await;
    Ok(LeaseSection {
        _drain: drain,
        slot,
        now_ms: server.clock.now_ms(),
    })
}

/// Check that a lease of `ttl_ms` that starts now fits the lead limit. The result depends only on
/// the TTL. The clock is for the message.
fn check_ttl(server: &Arc<Server>, now_ms: u64, ttl_ms: u64) -> Result<(), LeadLimitExceeded> {
    server
        .core
        .lead_limit()
        .check_end(now_ms.saturating_add(ttl_ms), now_ms)
}

fn lease_above_limit(exceeded: LeadLimitExceeded) -> String {
    format!("lease refused: {exceeded}")
}

fn lease_status(error: LeaseError) -> Status {
    match error {
        LeaseError::HolderLenOutOfRange(_) | LeaseError::TtlOutOfRange { .. } => {
            Status::invalid_argument(error.to_string())
        }
        LeaseError::HolderEpochStale { .. }
        | LeaseError::LeaseExpired { .. }
        | LeaseError::LeaseSuperseded { .. } => Status::failed_precondition(error.to_string()),
        LeaseError::UnknownLease(_) => Status::not_found(error.to_string()),
    }
}

async fn persist_and_commit_bound(
    server: &Arc<Server>,
    requested: u64,
    epoch: Epoch,
    now_ms: u64,
) -> Result<u64, Status> {
    let actual = match server.consensus.persist_high_water(requested, epoch).await {
        Ok(actual) => actual,
        Err(error) => return Err(persist_error_status(server, "persist", error)),
    };
    if let CommitOutcome::Ignored(_) = server
        .core
        .commit_extension(actual, epoch)
        .map_err(core_status)?
    {
        return Err(not_leader(server));
    }
    server.report_high_water_lead(now_ms);
    Ok(actual)
}

async fn persist_extension_bound(
    server: &Arc<Server>,
    slot: &ExtensionSlot<'_>,
    now_ms: u64,
    ttl_ms: u64,
    epoch: Epoch,
) -> Result<u64, Status> {
    let requested = match slot.prepare_extension(now_ms, ttl_ms) {
        Ok((requested, prepared_epoch)) if prepared_epoch == epoch => requested,
        // The node won a later epoch after the confirmation, which does not cover it.
        Ok(_) => return Err(not_leader(server)),
        Err(CoreError::NotLeader) => return Err(not_leader(server)),
        Err(other) => return Err(core_status(other)),
    };
    // The TTL fits, but the high-water is already at the limit. Refuse before the durable write, so
    // that repeated requests cannot move the high-water further ahead.
    let limit = server.core.lead_limit();
    let check_end = |end| {
        limit
            .check_end(end, now_ms)
            .map_err(|exceeded| Status::failed_precondition(lease_above_limit(exceeded)))
    };
    check_end(requested)?;
    let actual = persist_and_commit_bound(server, requested, epoch, now_ms).await?;
    // A cancelled extension can leave a durable high-water above the one in the allocator.
    // Reconcile it before checking the bound that the acquire would give to its holder.
    check_end(actual)?;
    Ok(actual)
}

async fn persist_renewal_bound(
    server: &Arc<Server>,
    slot: &ExtensionSlot<'_>,
    now_ms: u64,
    ttl_ms: u64,
    epoch: Epoch,
) -> Result<u64, Status> {
    let (committed, requested) = match slot.prepare_lease_renewal(now_ms, ttl_ms) {
        Ok((committed, requested, prepared_epoch)) if prepared_epoch == epoch => {
            (committed, requested)
        }
        Ok(_) => return Err(not_leader(server)),
        Err(CoreError::NotLeader) => return Err(not_leader(server)),
        Err(other) => return Err(core_status(other)),
    };
    if requested == committed {
        return Ok(committed);
    }
    persist_and_commit_bound(server, requested, epoch, now_ms).await
}

async fn persist_lease_mutation(
    server: &Arc<Server>,
    mutation: LeaseMutation,
    epoch: Epoch,
    now_ms: u64,
) -> Result<(), Status> {
    tsoracle_yieldpoint::yieldpoint!("server::lease_flow::before_projection");
    // The projection is epoch-guarded like the commit below. A set projected after a step-down cleared the table would durably drop every other live lease, and a refused commit cannot take that persist back.
    let set = server
        .core
        .lease_projected_live_set(
            mutation.upsert.as_ref(),
            mutation.supersede,
            mutation.remove,
            epoch,
            now_ms,
        )
        .map_err(|error| table_status(server, error))?;
    persist_lease_set(server, &set, epoch).await?;
    server
        .core
        .lease_commit(
            mutation.upsert,
            mutation.supersede,
            mutation.remove,
            epoch,
            now_ms,
        )
        .map_err(|error| table_status(server, error))
}

async fn persist_lease_set(
    server: &Arc<Server>,
    set: &[LeaseRecord],
    epoch: Epoch,
) -> Result<(), Status> {
    match server.consensus.persist_leases(set, epoch).await {
        Ok(()) => Ok(()),
        Err(ConsensusError::LeasesUnsupported) => Err(Status::unimplemented(
            "leases are not supported by this consensus driver",
        )),
        // The driver persists leases but the cluster has not activated the format that carries them. Bare FAILED_PRECONDITION with no leader hint, matching the dense activation path, so a client raises it rather than riding out an election.
        Err(ConsensusError::LeasesNotActivated { required, active }) => {
            Err(Status::failed_precondition(format!(
                "lease format not yet activated (cluster at write version {active}, requires {required})"
            )))
        }
        Err(error) => Err(persist_error_status(server, "persist leases", error)),
    }
}

fn persist_error_status(
    server: &Arc<Server>,
    context: &'static str,
    error: ConsensusError,
) -> Status {
    match classify(error) {
        PersistDisposition::SteppedDown { fenced_by } => {
            server.core.step_down(None, fenced_by);
            not_leader(server)
        }
        PersistDisposition::Transient(source) => {
            Status::unavailable(format!("{context}: {source}"))
        }
        PersistDisposition::Permanent(source) => Status::internal(format!("{context}: {source}")),
        PersistDisposition::OutOfRange(at_least) => Status::internal(format!(
            "{context}: {}",
            ConsensusError::AdvanceOutOfRange(at_least)
        )),
    }
}

fn wire(epoch: Epoch) -> Option<EpochWire> {
    let (hi, lo) = epoch.to_wire();
    Some(EpochWire { hi, lo })
}

#[cfg(test)]
mod tests;
