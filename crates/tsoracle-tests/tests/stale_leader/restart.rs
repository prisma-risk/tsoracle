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

//! Restart of both followers inside the lease of an isolated leader. A repair that trusts the lease
//! is only correct if the restarted followers wait until that lease ended.

use openraft::Instant;
use openraft::type_config::alias::InstantOf;
use tsoracle_driver_openraft::TypeConfig;

use crate::cluster::{Cluster, Timing};
use crate::waits::wait_for;

/// The moment of the last leader message that a quorum confirmed.
fn last_quorum_acknowledgement(cluster: &Cluster, leader: u64) -> InstantOf<TypeConfig> {
    *cluster
        .node(leader)
        .metrics()
        .last_quorum_acked
        .expect("a leader with peers has a confirmed message")
}

#[tokio::test(start_paused = true)]
async fn restarted_followers_elect_no_leader_inside_the_lease_of_the_old_one() {
    let timing = Timing::DEFAULT;
    let mut cluster = Cluster::start(3, timing).await;
    let old_leader = cluster.wait_for_serving(&cluster.ids()).await;
    let peers = cluster.peers_of(old_leader);

    cluster.network().isolate(old_leader);
    let lease_start = last_quorum_acknowledgement(&cluster, old_leader);
    cluster.restart(&peers).await;
    let new_leader = wait_for("a new leader", || {
        peers
            .iter()
            .copied()
            .find(|id| cluster.node(*id).metrics().current_leader == Some(*id))
    })
    .await;

    let since_lease_start = lease_start.elapsed();
    println!("node {new_leader} led {since_lease_start:?} after the start of the old lease");
    assert!(
        since_lease_start >= timing.leader_lease(),
        "node {new_leader} became the leader {since_lease_start:?} after the last confirmed \
         message of the old leader, inside its lease of {:?}",
        timing.leader_lease()
    );
}
