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

//! The complete client against a leader that its peers do not reach. The client still reaches the
//! leader and has it in its cache, so only the refusal of the server sends it to another endpoint.

use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use tsoracle_client::{Client, ClientBuilder};
use tsoracle_server_testkit::{serve, sim_channel};

use crate::answers::{Timestamp, get_ts};
use crate::cluster::{Cluster, HOST, port, service_endpoint};
use crate::controls::{Confirmation, ControlSet};
use crate::failover::Failover;

/// Default of `RetryPolicy::per_attempt_deadline`. A client that waits this long for the isolated
/// leader goes on because of its own limit, not because of the refusal.
const ATTEMPT_LIMIT: Duration = Duration::from_secs(2);

/// Where the test is. The host of the client and the host of the cluster wait for each other.
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
enum Stage {
    Starting,
    /// The leader serves. The client can put it into its cache.
    Serves,
    /// The client has a leader in its cache.
    Cached,
    /// The peers do not reach the old leader, and the new leader gave this answer.
    Replaced(Timestamp),
}

async fn reach(stage: &mut watch::Receiver<Stage>, wanted: impl FnMut(&Stage) -> bool) -> Stage {
    *stage.wait_for(wanted).await.expect("the other host runs")
}

/// Serve three nodes and isolate the leader when the client knows it. `isolated` is what a
/// confirmation of the isolated leader does.
async fn run_cluster(stage: watch::Sender<Stage>, isolated: Confirmation) -> turmoil::Result {
    let controls = ControlSet::default();
    let cluster = <Cluster as Failover>::start(&controls).await;
    for id in cluster.ids() {
        let routes = cluster.node(id).routes.clone();
        tokio::spawn(async move {
            serve(routes, port(id)).await.expect("the listener runs");
        });
    }
    let leader = cluster.leader().await;
    cluster.fill_window(leader).await;
    stage.send_replace(Stage::Serves);
    reach(&mut stage.subscribe(), |stage| *stage >= Stage::Cached).await;

    controls.of(leader).set(isolated);
    cluster.network().isolate(leader);
    let successor = cluster.wait_for_serving(&cluster.peers_of(leader)).await;
    let answer = get_ts(&mut cluster.client(successor)).await?;
    stage.send_replace(Stage::Replaced(answer));
    // The nodes serve until the client is done, which ends the simulation.
    std::future::pending().await
}

async fn start_client() -> Client {
    ClientBuilder::endpoints((1..=3).map(service_endpoint).collect())
        .channel_connector(|endpoint: &str| {
            let channel = sim_channel(endpoint);
            async move { channel.map_err(Into::into) }
        })
        .build()
        .await
        .expect("build the client")
}

/// Call the isolated leader, which is in the cache of the client, after the new leader answered.
/// Returns the time that the call used.
fn call_after_the_change(isolated: Confirmation) -> Duration {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(60))
        .max_message_latency(Duration::from_millis(10))
        .build();
    let stage = watch::Sender::new(Stage::Starting);
    let cluster_stage = stage.clone();
    sim.host(HOST, move || run_cluster(cluster_stage.clone(), isolated));
    let (report, call_time) = std::sync::mpsc::channel();
    sim.client("client", async move {
        let mut progress = stage.subscribe();
        reach(&mut progress, |stage| *stage >= Stage::Serves).await;
        let client = start_client().await;
        client.get_ts().await?;
        let old_leader = client.cached_leader().expect("the client knows its leader");
        stage.send_replace(Stage::Cached);
        let replaced = reach(&mut progress, |stage| matches!(stage, Stage::Replaced(_))).await;

        let called_at = Instant::now();
        let answer = client.get_ts().await?;
        report.send(called_at.elapsed())?;
        assert_ne!(client.cached_leader(), Some(old_leader));
        let answer = Timestamp {
            physical_ms: answer.physical_ms(),
            logical: answer.logical(),
        };
        assert!(
            Stage::Replaced(answer) > replaced,
            "{answer:?} after {replaced:?}"
        );
        // The client does not go back to the old leader.
        let called_at = Instant::now();
        client.get_ts().await?;
        assert!(called_at.elapsed() < Duration::from_millis(500));
        Ok(())
    });
    sim.run().unwrap();
    let elapsed = call_time.recv().expect("the call got an answer");
    println!("the call to the isolated leader ended after {elapsed:?}");
    elapsed
}

#[test]
fn client_leaves_an_isolated_leader_before_its_own_limit() {
    assert!(call_after_the_change(Confirmation::Real) < ATTEMPT_LIMIT);
}

/// The driver gives no verdict, so the refusal comes from the limit of the server. That limit must
/// be below the limit of the client.
#[test]
fn client_leaves_a_leader_whose_confirmation_has_no_end_before_its_own_limit() {
    let elapsed = call_after_the_change(Confirmation::Never);
    assert!(elapsed > Duration::from_secs(1), "the driver answered");
    assert!(elapsed < ATTEMPT_LIMIT);
}

/// No node serves when the call starts. The call has 10 s, and the election needs less than 5 s.
#[test]
fn client_waits_for_the_new_leader_after_the_refusal_of_an_isolated_leader() {
    let mut failed = Vec::new();
    for _ in 0..10 {
        let mut sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_secs(60))
            .max_message_latency(Duration::from_millis(10))
            .build();
        let (known, isolated) = (watch::Sender::new(0), watch::Sender::new(false));
        let (mut progress, partition) = (known.subscribe(), isolated.clone());
        let known_to_client = known.clone();
        sim.host(HOST, move || {
            let (partition, known) = (partition.clone(), known_to_client.clone());
            async move {
                let cluster = Cluster::start(3, crate::cluster::Timing::DEFAULT).await;
                for id in cluster.ids() {
                    let routes = cluster.node(id).routes.clone();
                    tokio::spawn(async move { serve(routes, port(id)).await.expect("listen") });
                }
                let leader = cluster.wait_for_serving(&cluster.ids()).await;
                known.send_replace(1);
                known.subscribe().wait_for(|stage| *stage == 2).await?;
                cluster.fill_window(leader).await;
                cluster.network().isolate(leader);
                partition.send_replace(true);
                std::future::pending().await
            }
        });
        let (report, result) = std::sync::mpsc::channel();
        sim.client("client", async move {
            progress.wait_for(|stage| *stage == 1).await?;
            let client = start_client().await;
            client.get_ts().await?;
            known.send_replace(2);
            isolated.subscribe().wait_for(|isolated| *isolated).await?;
            let called_at = Instant::now();
            let answer = client.get_ts().await;
            report.send((
                called_at.elapsed(),
                answer.map(drop).map_err(|e| format!("{e:?}")),
            ))?;
            isolated.send_replace(false);
            Ok(())
        });
        sim.run().unwrap();
        let (elapsed, answer) = result.recv().unwrap();
        println!(
            "{elapsed:?}: {}",
            answer.as_ref().map_or_else(|e| &e[..90], |()| "answered")
        );
        if answer.is_err() {
            failed.push(elapsed);
        }
    }
    assert!(
        failed.is_empty(),
        "{} of 10 calls failed, after {failed:?}",
        failed.len()
    );
}
