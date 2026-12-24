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

//! The number of leadership confirmations under load. The time of a round trip bounds it, and the
//! number of requests does not.

use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::answers::{Client, get_ts};
use crate::cluster::Cluster;
use crate::control_plane::safe_point;
use crate::controls::{Confirmation, ControlSet, Controls};
use crate::failover::Failover;
use crate::single_server::SingleServer;

const ROUND_TRIP: Duration = Duration::from_millis(10);
const LOAD_TIME: Duration = Duration::from_secs(2);

/// Clients that send the next request when the one before it ended, for [`LOAD_TIME`]. Returns the
/// number of answers.
async fn load(client: &Client, clients: usize) -> u64 {
    let end = Instant::now() + LOAD_TIME;
    let mut tasks = JoinSet::new();
    for index in 0..clients {
        let mut client = client.clone();
        tasks.spawn(async move {
            let mut answers = 0;
            while Instant::now() < end {
                if index % 4 == 0 {
                    safe_point(&mut client).await.expect("a healthy leader");
                } else {
                    get_ts(&mut client).await.expect("a healthy leader");
                }
                answers += 1;
            }
            answers
        });
    }
    tasks.join_all().await.into_iter().sum()
}

/// One round trip ends before the next one starts, so a time holds only so many of them. The last
/// requests can start one more confirmation after the end of the load.
async fn assert_bounded(name: &str, client: &Client, controls: &Controls) {
    controls.set(Confirmation::After(ROUND_TRIP));
    let most = (LOAD_TIME.as_millis() / ROUND_TRIP.as_millis()) as u64 + 2;
    for clients in [1, 50, 500] {
        let before = controls.counts().started;
        let answers = load(client, clients).await;
        let confirmations = controls.counts().started - before;
        println!("{name}: {clients} clients, {answers} answers, {confirmations} confirmations");
        assert!(
            confirmations <= most,
            "{confirmations} confirmations in {LOAD_TIME:?}, at most {most} round trips"
        );
        // Each confirmation answers the requests of all clients, so more clients get more answers
        // from the same number of confirmations.
        assert!(answers >= confirmations * clients as u64 / 2);
    }
    assert_eq!(controls.counts().most_at_once, 1);

    // Without requests there is nothing to confirm.
    let before = controls.counts().started;
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(controls.counts().started, before);
}

#[tokio::test(start_paused = true)]
async fn confirmations_of_one_server_are_bounded_by_the_round_trip() {
    let server = SingleServer::start().await;
    assert_bounded("one server", &server.client, &server.controls).await;
}

async fn confirmations_of_a_cluster<F: Failover>(name: &str) {
    let controls = ControlSet::default();
    let cluster = F::start(&controls).await;
    let leader = cluster.leader().await;
    assert_bounded(name, &cluster.client(leader), &controls.of(leader)).await;
}

#[tokio::test(start_paused = true)]
async fn confirmations_of_an_openraft_leader_are_bounded_by_the_round_trip() {
    confirmations_of_a_cluster::<Cluster>("openraft").await;
}
