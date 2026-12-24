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

//! A planned transfer of the leadership. The old leader still answers its clients while it waits
//! for the new leader, so it must not issue below the answers of the new leader.

use std::time::Duration;

use crate::answers::{StaleAnswers, compare_leaders};
use crate::cluster::{Cluster, Timing};

/// What the network does with the messages of the old leader during the transfer.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Network {
    /// Every message arrives.
    Healthy,
    /// The old leader sends, but no request of a peer reaches it. During a transfer it sends no
    /// heartbeat, so it does not learn from the answers of its peers either.
    OldLeaderHearsNoRequest,
}

/// Transfer the leadership away from a leader with a full window, and compare both leaders.
async fn transfer(network: Network) -> StaleAnswers {
    let cluster = Cluster::start(3, Timing::DEFAULT).await;
    let old_leader = cluster.wait_for_serving(&cluster.ids()).await;
    cluster.fill_window(old_leader).await;
    let peers = cluster.peers_of(old_leader);
    let target = peers[0];

    if network != Network::Healthy {
        for peer in &peers {
            cluster.network().cut_edge(*peer, old_leader);
        }
    }
    let old_raft = cluster.node(old_leader).raft.clone();
    old_raft
        .trigger()
        .transfer_leader(target)
        .await
        .expect("start the transfer");
    let new_leader = cluster.wait_for_serving(&peers).await;
    assert_eq!(new_leader, target, "the chosen peer takes over");

    let stale = compare_leaders(
        &mut cluster.client(new_leader),
        &mut cluster.client(old_leader),
        Duration::from_secs(4),
        Duration::from_millis(1),
    )
    .await;
    println!("transfer, {network:?}: {stale}");
    stale
}

#[tokio::test(start_paused = true)]
async fn transferred_leader_issues_nothing_below_the_new_leader() {
    transfer(Network::Healthy).await.assert_none();
}

#[tokio::test(start_paused = true)]
async fn transferred_leader_that_hears_no_request_issues_nothing_below_the_new_leader() {
    transfer(Network::OldLeaderHearsNoRequest)
        .await
        .assert_none();
}
