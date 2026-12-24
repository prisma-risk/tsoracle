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

//! Sequence calls through the real server, with a driver that counts each write. The old leader
//! fails before or after the write while the next leader already serves, so a client that sends a
//! call again gets a second block at once.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tonic::Code;
use tsoracle_client::{Client, ClientBuilder, ClientError, RetryPolicy, SeqBlock};
use tsoracle_core::{Epoch, PeerEndpoint};
use tsoracle_server::test_support::{wait_until, wait_until_serving};
use tsoracle_server::{Server, ServingState};
use tsoracle_server_testkit::{into_sim_parts, serve, sim_connect};

#[expect(dead_code, reason = "another test uses the rest of this driver")]
#[path = "../support/counting_driver.rs"]
mod counting_driver;

use counting_driver::{Advance, Blocks, CountingDriver};

const OLD: u16 = 7_000;
const NEXT: u16 = 7_001;

fn endpoint(port: u16) -> String {
    format!("cluster:{port}")
}

/// Two servers of one cluster. The old leader serves epoch 1.
struct Cluster {
    blocks: Arc<Blocks>,
    old: Arc<CountingDriver>,
    next: Arc<CountingDriver>,
    states: [watch::Receiver<ServingState>; 2],
    client: Client,
}

impl Cluster {
    /// Let the next leader serve too. The old one does not know it yet.
    async fn elect(&mut self) {
        self.next.leadership.become_leader(Epoch(2));
        wait_until_serving(&mut self.states[1]).await;
    }

    /// Let the other server name the old leader.
    async fn agree(&mut self) {
        let leader = PeerEndpoint::try_from(endpoint(OLD)).expect("an endpoint");
        let leadership = &self.next.leadership;
        leadership.become_follower_with_epoch(Some(leader), Some(Epoch(1)));
        wait_until(&mut self.states[1], |state| {
            matches!(
                state,
                ServingState::NotServing {
                    leader_endpoint: Some(_),
                    ..
                }
            )
        })
        .await;
    }

    async fn call(&self, batch: bool, key: &str) -> Result<SeqBlock, ClientError> {
        if batch {
            let blocks = self.client.get_seq_batch(&[(key, 1)]).await?;
            Ok(blocks[0])
        } else {
            self.client.get_seq(key, 1).await
        }
    }
}

/// Run `test` with a client whose cached leader is the old one.
fn simulate<F: Future<Output = ()> + 'static>(test: impl FnOnce(Cluster) -> F + 'static) {
    let blocks = Arc::new(Blocks::default());
    let (old, next) = (CountingDriver::new(&blocks), CountingDriver::new(&blocks));
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(120))
        .max_message_latency(Duration::from_millis(5))
        .tcp_capacity(1_024)
        .build();
    let (report, mut states) = watch::channel(None);
    let drivers = [Arc::clone(&old), Arc::clone(&next)];
    sim.host("cluster", move || {
        let (drivers, report) = (drivers.clone(), report.clone());
        async move {
            let [old, next] = drivers.map(|driver| {
                let server = Server::builder().consensus_driver(driver).build();
                into_sim_parts(server.expect("build the server")).expect("assemble the routes")
            });
            let _watches = (old.watch, next.watch);
            report.send_replace(Some([old.state_rx, next.state_rx]));
            let _ = tokio::join!(serve(old.routes, OLD), serve(next.routes, NEXT));
            Ok(())
        }
    });
    let limit = RetryPolicy::default().per_attempt_deadline;
    let test = async move {
        let states = states.wait_for(Option::is_some).await.unwrap().clone();
        let mut states = states.unwrap();
        old.leadership.become_leader(Epoch(1));
        wait_until_serving(&mut states[0]).await;
        let endpoints = [OLD, NEXT].map(endpoint);
        let client = ClientBuilder::endpoints(endpoints.to_vec())
            .channel_connector(move |target: &str| {
                let target = target.to_owned();
                async move { sim_connect(&target, limit).await.map_err(Into::into) }
            })
            .build()
            .await
            .expect("build the client");
        client.get_ts().await.expect("the old leader answers");
        let cluster = Cluster {
            blocks,
            old,
            next,
            states,
            client,
        };
        test(cluster).await;
    };
    sim.client("client", async move {
        test.await;
        Ok(())
    });
    sim.run().expect("the simulation ends");
}

/// The old leader wrote the block, and the caller does not get it. The next leader is not asked.
#[test]
fn failure_after_the_write_leaves_one_block() {
    for advance in [
        Advance::WritesAndFailsForNow,
        Advance::WritesAndFailsForGood,
        Advance::WritesAndHangs,
    ] {
        for batch in [false, true] {
            simulate(move |mut cluster| async move {
                cluster.elect().await;
                cluster.old.next(advance);
                let answer = cluster.call(batch, "key").await;
                assert!(
                    matches!(answer, Err(ClientError::SeqUncertain)),
                    "{advance:?}, batch: {batch}: {answer:?}"
                );
                assert_eq!(cluster.blocks.written("key"), 1, "{advance:?}");
                assert_eq!(
                    (cluster.old.asked(), cluster.next.asked()),
                    (1, 0),
                    "{advance:?}"
                );
            });
        }
    }
}

/// The old leader is over and wrote nothing. The next one writes the block.
#[test]
fn refusal_before_the_write_leads_to_the_next_leader() {
    for advance in [Advance::NotLeader, Advance::Fenced] {
        for batch in [false, true] {
            simulate(move |mut cluster| async move {
                cluster.elect().await;
                cluster.old.next(advance);
                let block = cluster.call(batch, "key").await;
                let block = block.unwrap_or_else(|error| panic!("{advance:?}: {error}"));
                assert_eq!((block.start, block.epoch), (0, 2), "{advance:?}");
                assert_eq!(cluster.blocks.written("key"), 1, "{advance:?}");
                assert_eq!(cluster.next.asked(), 1, "{advance:?}");
            });
        }
    }
}

/// The leader rejects the call itself, and nothing is written. The caller gets the reason, and no
/// other server gets the call.
#[test]
fn rejection_of_the_leader_writes_no_block() {
    for (advance, code) in [
        (Advance::Overflow, Code::FailedPrecondition),
        (Advance::Cardinality, Code::ResourceExhausted),
    ] {
        for batch in [false, true] {
            simulate(move |mut cluster| async move {
                cluster.agree().await;
                cluster.old.next(advance);
                let answer = cluster.call(batch, "key").await;
                assert!(
                    matches!(&answer, Err(ClientError::Rpc(status)) if status.code() == code),
                    "{advance:?}: {answer:?}"
                );
                assert_eq!(cluster.blocks.written("key"), 0, "{advance:?}");
                assert_eq!(cluster.old.asked(), 1, "{advance:?}");
            });
        }
    }
}

/// Two calls run at the same time. One fails after its write, and the other one is refused before
/// the write and goes to the next leader. Each has one block.
#[test]
fn calls_at_the_same_time_write_one_block_each() {
    for advances in [
        [Advance::WritesAndFailsForNow, Advance::NotLeader],
        [Advance::NotLeader, Advance::WritesAndFailsForGood],
        [Advance::WritesAndHangs, Advance::Fenced],
    ] {
        simulate(move |mut cluster| async move {
            cluster.elect().await;
            for advance in advances {
                cluster.old.next(advance);
            }
            let answers = tokio::join!(cluster.call(false, "a"), cluster.call(true, "b"));
            let answers = [answers.0, answers.1];
            let uncertain = answers
                .iter()
                .filter(|answer| matches!(answer, Err(ClientError::SeqUncertain)))
                .count();
            let served = answers.iter().filter(|answer| answer.is_ok()).count();
            assert_eq!((uncertain, served), (1, 1), "{advances:?}: {answers:?}");
            for key in ["a", "b"] {
                assert_eq!(cluster.blocks.written(key), 1, "{advances:?}, {key}");
            }
            assert_eq!((cluster.old.asked(), cluster.next.asked()), (2, 1));
        });
    }
}

/// The request is longer than the limit of the server. No server writes a block for it, and the next
/// call is served.
#[test]
fn request_above_the_limit_of_the_server_writes_no_block() {
    simulate(move |mut cluster| async move {
        cluster.elect().await;
        // The server takes 4 MiB, and a key has at most 128 bytes.
        let keys: Vec<_> = (0..40_000).map(|key| format!("{key:0>120}")).collect();
        let entries: Vec<_> = keys.iter().map(|key| (key.as_str(), 1)).collect();
        let answer = cluster.client.get_seq_batch(&entries).await;
        println!("{:?}", answer.as_ref().map(Vec::len));
        assert!(answer.is_err());
        assert_eq!((cluster.old.asked(), cluster.next.asked()), (0, 0));
        // The connection still works, or the client opens a new one.
        cluster
            .call(false, "key")
            .await
            .expect("a leader answers the next call");
        assert_eq!(cluster.blocks.written("key"), 1);
    });
}
