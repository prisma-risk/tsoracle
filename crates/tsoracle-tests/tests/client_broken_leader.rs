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

//! The first call of a client that knows one follower, with the built-in transport and real
//! sockets. The leader that the follower names takes the request and closes the connection.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tsoracle_client::Client;
use tsoracle_core::{Epoch, PeerEndpoint};
use tsoracle_server::Server;
use tsoracle_server::ServingState;
use tsoracle_server::test_fakes::InMemoryDriver;
use tsoracle_server::test_support::{boot_server, wait_until, wait_until_serving};

fn named(endpoint: &str) -> Option<PeerEndpoint> {
    Some(PeerEndpoint::try_from(endpoint).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn first_call_survives_a_leader_that_closes_the_connection() {
    let lost = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lost_endpoint = lost.local_addr().unwrap().to_string();
    let follower_driver = Arc::new(InMemoryDriver::new());
    let follower = Server::builder()
        .consensus_driver(follower_driver.clone())
        .build()
        .unwrap();
    let mut follower = boot_server(follower).await;
    follower_driver.become_follower_with_epoch(named(&lost_endpoint), Some(Epoch(1)));
    wait_until(&mut follower.state_rx, |state| {
        matches!(
            state,
            ServingState::NotServing {
                leader_endpoint: Some(_),
                ..
            }
        )
    })
    .await;
    let next_driver = Arc::new(InMemoryDriver::new());
    let mut next = boot_server(
        Server::builder()
            .consensus_driver(next_driver.clone())
            .build()
            .unwrap(),
    )
    .await;

    let next_endpoint = next.addr.to_string();
    let election = tokio::spawn(async move {
        let (mut connection, _) = lost.accept().await.unwrap();
        // The request is in the first bytes. The process ends with the request in its hands.
        let mut bytes = vec![0; 4_096];
        let first = connection.read(&mut bytes).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let more = connection.try_read(&mut bytes).unwrap_or_default();
        println!("the leader took {} bytes", first + more);
        drop((connection, lost));
        tokio::time::sleep(Duration::from_secs(1)).await;
        next_driver.become_leader(Epoch(2));
        wait_until_serving(&mut next.state_rx).await;
        follower_driver.become_follower_with_epoch(named(&next_endpoint), Some(Epoch(2)));
        next
    });
    let client = Client::connect(vec![follower.addr.to_string()])
        .await
        .unwrap();
    let called_at = Instant::now();
    let answer = client.get_ts().await;
    println!("after {:?}: {answer:?}", called_at.elapsed());
    let _next = election.await.unwrap();
    answer.expect("the new leader answers");
}
