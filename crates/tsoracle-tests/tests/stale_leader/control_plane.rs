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

//! The calls other than `GetTs` on a leader that its peers do not reach. A call that needs no write
//! can answer from memory, so each one gets a test after the new leader changed the state.

use std::time::Duration;

use tonic::Status;
use tsoracle_proto::v1::{
    AcquireLeaseResponse, GetCurrentMaxSafeRequest, GetSafeFrontierRequest, GetSeqBatchRequest,
    GetSeqRequest, ReleaseLeaseRequest, ReleaseLeaseResponse, RenewLeaseRequest,
    RenewLeaseResponse, SeqRequestEntry,
};

use crate::answers::{Client, assert_refused, within_deadline};
use crate::cluster::{Cluster, Timing, acquire_lease};

/// Longer than each test, so no lease in these tests ends by time.
const LEASE_TTL: Duration = Duration::from_secs(60);

const HOLDER: &str = "holder";

/// A cluster whose old leader granted a lease and then lost its peers. The new leader serves.
struct Partitioned {
    _cluster: Cluster,
    old_leader: Client,
    new_leader: Client,
    /// The lease that the old leader granted before the partition. Both leaders know it.
    lease: AcquireLeaseResponse,
}

impl Partitioned {
    async fn start() -> Self {
        let cluster = Cluster::start(3, Timing::SHORT).await;
        let old_id = cluster.wait_for_serving(&cluster.ids()).await;
        cluster.activate_leases(old_id).await;
        let mut old_leader = cluster.client(old_id);
        let lease = acquire_lease(&mut old_leader, HOLDER, LEASE_TTL)
            .await
            .expect("a healthy leader grants a lease");
        cluster.network().isolate(old_id);
        let new_id = cluster.wait_for_serving(&cluster.peers_of(old_id)).await;
        Self {
            old_leader,
            new_leader: cluster.client(new_id),
            lease,
            _cluster: cluster,
        }
    }
}

pub async fn renew(client: &mut Client, lease_id: u64) -> Result<RenewLeaseResponse, Status> {
    within_deadline(client.renew_lease(RenewLeaseRequest { lease_id })).await
}

pub async fn release(client: &mut Client, lease_id: u64) -> Result<ReleaseLeaseResponse, Status> {
    within_deadline(client.release_lease(ReleaseLeaseRequest { lease_id })).await
}

/// A value of a read-only call with the epoch of the leader that gave it.
#[derive(Clone, Copy, Debug)]
pub struct Reading {
    pub epoch: (u64, u64),
    pub physical_ms: u64,
}

pub async fn safe_point(client: &mut Client) -> Result<Reading, Status> {
    let answer = within_deadline(client.get_current_max_safe(GetCurrentMaxSafeRequest {})).await?;
    Ok(Reading {
        epoch: (answer.epoch_hi, answer.epoch_lo),
        physical_ms: answer.max_safe_physical_ms,
    })
}

pub async fn safe_frontier(client: &mut Client) -> Result<Reading, Status> {
    let answer = within_deadline(client.get_safe_frontier(GetSafeFrontierRequest {})).await?;
    Ok(Reading {
        epoch: (answer.epoch_hi, answer.epoch_lo),
        physical_ms: answer.frontier_physical_ms,
    })
}

/// Assert that a later reading of the old leader does not go back. A node that is not the leader
/// can refuse, or answer with zero as the interface reference says.
fn assert_does_not_go_back(call: &str, from_new: Reading, from_old: Result<Reading, Status>) {
    match from_old {
        Ok(reading) => assert!(
            reading.physical_ms == 0 || reading.physical_ms >= from_new.physical_ms,
            "{call} went back by {} ms: the new leader answered {from_new:?}, then the old leader \
             answered {reading:?}",
            from_new.physical_ms - reading.physical_ms
        ),
        Err(status) => assert_refused(call, &status),
    }
}

/// Assert what the interface reference promises for a stale reading: its epoch is smaller, so a
/// poller can discard it. The value is also not above the value of the new leader, so a caller that
/// does not compare epochs is too careful, not wrong.
fn assert_can_be_fenced(call: &str, from_new: Reading, from_old: Result<Reading, Status>) {
    match from_old {
        Ok(reading) => {
            assert!(
                reading.epoch < from_new.epoch,
                "{call}: {reading:?} after {from_new:?}"
            );
            assert!(
                reading.physical_ms <= from_new.physical_ms,
                "{call}: {reading:?} after {from_new:?}"
            );
        }
        Err(status) => assert_refused(call, &status),
    }
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_does_not_move_the_safe_point_back() {
    let mut partitioned = Partitioned::start().await;
    let from_new = safe_point(&mut partitioned.new_leader).await.unwrap();
    let from_old = safe_point(&mut partitioned.old_leader).await;
    assert_does_not_go_back("GetCurrentMaxSafe", from_new, from_old);
}

#[tokio::test(start_paused = true)]
async fn safe_point_of_an_isolated_leader_can_be_fenced_by_its_epoch() {
    let mut partitioned = Partitioned::start().await;
    let from_new = safe_point(&mut partitioned.new_leader).await.unwrap();
    let from_old = safe_point(&mut partitioned.old_leader).await;
    assert_can_be_fenced("GetCurrentMaxSafe", from_new, from_old);
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_does_not_move_the_safe_frontier_back() {
    let mut partitioned = Partitioned::start().await;
    release(&mut partitioned.new_leader, partitioned.lease.lease_id)
        .await
        .expect("the new leader releases the lease");
    let from_new = safe_frontier(&mut partitioned.new_leader).await.unwrap();
    let from_old = safe_frontier(&mut partitioned.old_leader).await;
    assert_does_not_go_back("GetSafeFrontier", from_new, from_old);
}

#[tokio::test(start_paused = true)]
async fn safe_frontier_of_an_isolated_leader_can_be_fenced_by_its_epoch() {
    let mut partitioned = Partitioned::start().await;
    release(&mut partitioned.new_leader, partitioned.lease.lease_id)
        .await
        .expect("the new leader releases the lease");
    let from_new = safe_frontier(&mut partitioned.new_leader).await.unwrap();
    let from_old = safe_frontier(&mut partitioned.old_leader).await;
    assert_can_be_fenced("GetSafeFrontier", from_new, from_old);
}

/// The released lease no longer holds the safe frontier back. A holder that gets it again from the
/// old leader believes that its bound is protected, but it is not.
#[tokio::test(start_paused = true)]
async fn isolated_leader_does_not_grant_a_lease_again_that_the_new_leader_released() {
    let mut partitioned = Partitioned::start().await;
    release(&mut partitioned.new_leader, partitioned.lease.lease_id)
        .await
        .expect("the new leader releases the lease");
    let frontier = safe_frontier(&mut partitioned.new_leader).await.unwrap();
    match acquire_lease(&mut partitioned.old_leader, HOLDER, LEASE_TTL).await {
        Ok(granted) => panic!(
            "the old leader granted the released lease {} with the bound {}, but the safe \
             frontier of the new leader is already {}",
            granted.lease_id, granted.ts_upper_bound, frontier.physical_ms
        ),
        Err(status) => assert_refused("AcquireLease", &status),
    }
}

/// The old leader does not know the lease and treats the call as an idempotent release. The caller
/// then believes that the lease ended, but it holds the safe frontier back until it expires.
#[tokio::test(start_paused = true)]
async fn isolated_leader_does_not_confirm_a_release_that_did_not_happen() {
    let mut partitioned = Partitioned::start().await;
    let granted = acquire_lease(&mut partitioned.new_leader, "other holder", LEASE_TTL)
        .await
        .expect("the new leader grants a lease");
    let released = release(&mut partitioned.old_leader, granted.lease_id).await;
    renew(&mut partitioned.new_leader, granted.lease_id)
        .await
        .expect("the lease is still live on the new leader");
    match released {
        Ok(_) => panic!(
            "the old leader confirmed the release of lease {}, which is still live",
            granted.lease_id
        ),
        Err(status) => assert_refused("ReleaseLease", &status),
    }
}

/// `NOT_FOUND` tells the holder that its lease is gone. The old leader cannot know that.
#[tokio::test(start_paused = true)]
async fn isolated_leader_does_not_deny_a_lease_that_the_new_leader_granted() {
    let mut partitioned = Partitioned::start().await;
    let granted = acquire_lease(&mut partitioned.new_leader, "other holder", LEASE_TTL)
        .await
        .expect("the new leader grants a lease");
    let status = renew(&mut partitioned.old_leader, granted.lease_id)
        .await
        .expect_err("the old leader cannot renew");
    assert_refused("RenewLease", &status);
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_grants_no_new_lease() {
    let mut partitioned = Partitioned::start().await;
    let status = acquire_lease(&mut partitioned.old_leader, "other holder", LEASE_TTL)
        .await
        .expect_err("a grant needs a quorum");
    assert_refused("AcquireLease", &status);
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_renews_no_lease() {
    let mut partitioned = Partitioned::start().await;
    let status = renew(&mut partitioned.old_leader, partitioned.lease.lease_id)
        .await
        .expect_err("a renewal needs a quorum");
    assert_refused("RenewLease", &status);
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_releases_no_lease() {
    let mut partitioned = Partitioned::start().await;
    let status = release(&mut partitioned.old_leader, partitioned.lease.lease_id)
        .await
        .expect_err("a release needs a quorum");
    assert_refused("ReleaseLease", &status);
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_issues_no_sequence_block() {
    let mut partitioned = Partitioned::start().await;
    let request = GetSeqRequest {
        key: "orders".to_string(),
        count: 1,
    };
    within_deadline(partitioned.new_leader.get_seq(request.clone()))
        .await
        .expect("the new leader issues a block");
    let status = within_deadline(partitioned.old_leader.get_seq(request))
        .await
        .expect_err("a block needs a quorum");
    assert_refused("GetSeq", &status);
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_issues_no_sequence_batch() {
    let mut partitioned = Partitioned::start().await;
    let request = GetSeqBatchRequest {
        entries: vec![SeqRequestEntry {
            key: "orders".to_string(),
            count: 1,
        }],
    };
    within_deadline(partitioned.new_leader.get_seq_batch(request.clone()))
        .await
        .expect("the new leader issues a batch");
    let status = within_deadline(partitioned.old_leader.get_seq_batch(request))
        .await
        .expect_err("a batch needs a quorum");
    assert_refused("GetSeqBatch", &status);
}
