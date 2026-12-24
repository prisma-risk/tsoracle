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

//! Cases in which a leader must continue to answer. A repair that refuses here trades a wrong
//! answer for an outage.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use tsoracle_driver_file::FileDriver;
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;
use tsoracle_server::Server;
use tsoracle_server::test_support::wait_until_serving;

use crate::answers::{Client, get_ts};
use crate::cluster::{Cluster, SharedClock, Timing};

/// Long enough for several window extensions and leader leases.
const SERVICE_TIME: Duration = Duration::from_secs(10);

/// Pause between two requests of a client.
const REQUEST_PAUSE: Duration = Duration::from_millis(20);

/// Ask for timestamps for `duration`. Each request must get an answer above the one before it.
pub async fn assert_answers(client: &mut Client, duration: Duration) {
    let start = Instant::now();
    let mut previous = get_ts(client).await.expect("the leader answers");
    while start.elapsed() < duration {
        tokio::time::sleep(REQUEST_PAUSE).await;
        let next = get_ts(client).await.unwrap_or_else(|status| {
            panic!(
                "the leader refused {:?} after the start: {status:?}",
                start.elapsed()
            )
        });
        assert!(next > previous, "{next:?} came after {previous:?}");
        previous = next;
    }
}

#[tokio::test(start_paused = true)]
async fn single_node_continues_to_answer() {
    let cluster = Cluster::start(1, Timing::DEFAULT).await;
    assert_answers(&mut cluster.client(1), SERVICE_TIME).await;
}

#[tokio::test(start_paused = true)]
async fn leader_that_lost_one_of_two_peers_continues_to_answer() {
    let cluster = Cluster::start(3, Timing::DEFAULT).await;
    let leader = cluster.wait_for_serving(&cluster.ids()).await;
    cluster.network().isolate(cluster.peers_of(leader)[0]);
    assert_answers(&mut cluster.client(leader), SERVICE_TIME).await;
    assert!(cluster.node(leader).is_serving());
}

/// A request that comes during the pause can wait for the peers, but it must get an answer from
/// the same leader.
#[tokio::test(start_paused = true)]
async fn leader_answers_across_a_pause_of_its_peers_below_the_lease() {
    let timing = Timing::DEFAULT;
    let cluster = Cluster::start(3, timing).await;
    let leader = cluster.wait_for_serving(&cluster.ids()).await;
    cluster.fill_window(leader).await;
    let term = cluster.node(leader).metrics().current_term;

    cluster.network().isolate(leader);
    let mut client = cluster.client(leader);
    let requests = tokio::spawn(async move {
        assert_answers(&mut client, SERVICE_TIME).await;
    });
    tokio::time::sleep(timing.leader_lease() / 2).await;
    cluster.network().heal(leader);

    requests.await.expect("each request got an answer");
    assert_eq!(cluster.node(leader).metrics().current_term, term);
    assert!(cluster.node(leader).is_serving());
}

/// No time passes between the start of the new leader and the request, so its next periodic
/// heartbeat round is still in the future.
#[tokio::test(start_paused = true)]
async fn new_leader_answers_before_its_first_periodic_heartbeat() {
    let cluster = Cluster::start(3, Timing::DEFAULT).await;
    let old_leader = cluster.wait_for_serving(&cluster.ids()).await;
    cluster.network().isolate(old_leader);
    let new_leader = cluster
        .wait_for_serving(&cluster.peers_of(old_leader))
        .await;
    let start = Instant::now();
    get_ts(&mut cluster.client(new_leader))
        .await
        .expect("a new leader answers its first request");
    assert!(
        start.elapsed() < Timing::DEFAULT.heartbeat,
        "the first answer took {:?}",
        start.elapsed()
    );
    assert_answers(&mut cluster.client(new_leader), SERVICE_TIME).await;
}

#[tokio::test(start_paused = true)]
async fn file_driver_continues_to_answer() {
    let disk = tempfile::tempdir().expect("create a disk folder");
    let driver = FileDriver::open_or_init(disk.path()).expect("open the file driver");
    let server = Server::builder()
        .consensus_driver(driver)
        .clock(Arc::new(SharedClock::start()))
        .build()
        .expect("build the server");
    let mut serving = server.subscribe();
    let (routes, _server) = server.into_router().expect("assemble the routes");
    wait_until_serving(&mut serving).await;
    assert_answers(&mut TsoServiceClient::new(routes), SERVICE_TIME).await;
}
