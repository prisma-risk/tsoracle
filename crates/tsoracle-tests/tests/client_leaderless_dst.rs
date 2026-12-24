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

//! A client call during the time in which a cluster has no leader.
//!
//! Three real servers and the real client run on simulated network and time. The nodes share one
//! durable high water. A test script moves leadership.
//!
//! Opt in: `cargo test -p tsoracle-tests --features dst --test client_leaderless_dst`.

use core::pin::Pin;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::Stream;
use tsoracle_client::{Client, ClientBuilder, ClientError, RetryPolicy};
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::{Epoch, PeerEndpoint, SeqKey};
use tsoracle_server::test_fakes::InMemoryDriver;
use tsoracle_server::{Clock, Server};
use tsoracle_server_testkit::{into_sim_parts, serve, sim_channel};

const PORT: u16 = 9_999;
const NODES: [&str; 3] = ["node-0", "node-1", "node-2"];
const EPOCH_BASE_MS: u64 = 1_700_000_000_000;

/// The first leader stops at this time.
const LEADER_STOPS_AT: Duration = Duration::from_secs(1);
/// The load continues for this time after the next leader starts.
const LOAD_AFTER_ELECTION: Duration = Duration::from_secs(5);
const OVERALL_DEADLINE: Duration = Duration::from_secs(20);

/// The durable sequence counters that all nodes share.
type Counters = Arc<Mutex<BTreeMap<String, u64>>>;

/// One node of a cluster: its own view of leadership over the durable state that all nodes share.
struct NodeDriver {
    durable: Arc<InMemoryDriver>,
    counters: Counters,
    leadership: InMemoryDriver,
}

#[async_trait::async_trait]
impl ConsensusDriver for NodeDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        self.leadership.leadership_events()
    }

    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        self.durable.load_high_water().await
    }

    async fn persist_high_water(&self, at_least: u64, epoch: Epoch) -> Result<u64, ConsensusError> {
        self.durable.persist_high_water(at_least, epoch).await
    }

    async fn advance_dense(
        &self,
        key: &SeqKey,
        count: u32,
        _epoch: Epoch,
    ) -> Result<u64, ConsensusError> {
        let mut counters = self.counters.lock().unwrap();
        let counter = counters.entry(key.as_str().to_string()).or_default();
        let start = *counter;
        *counter += u64::from(count);
        Ok(start)
    }

    async fn advance_dense_batch(
        &self,
        entries: &[(SeqKey, u32)],
        epoch: Epoch,
    ) -> Result<Vec<u64>, ConsensusError> {
        let mut starts = Vec::with_capacity(entries.len());
        for (key, count) in entries {
            starts.push(self.advance_dense(key, *count, epoch).await?);
        }
        Ok(starts)
    }
}

/// The wall clock of all nodes. It follows the simulated time.
struct SimClock;

impl Clock for SimClock {
    fn now_ms(&self) -> u64 {
        let elapsed = turmoil::sim_elapsed().unwrap_or_default();
        EPOCH_BASE_MS + elapsed.as_millis() as u64
    }
}

struct Cluster {
    nodes: Vec<Arc<NodeDriver>>,
    counters: Counters,
}

impl Cluster {
    fn new() -> Self {
        let durable = Arc::new(InMemoryDriver::new());
        let counters = Counters::default();
        let nodes = NODES
            .iter()
            .map(|_| {
                Arc::new(NodeDriver {
                    durable: durable.clone(),
                    counters: counters.clone(),
                    leadership: InMemoryDriver::new(),
                })
            })
            .collect();
        Cluster { nodes, counters }
    }

    /// Run the real server of each node on the simulated network.
    fn start_servers(&self, sim: &mut turmoil::Sim<'_>) {
        for (index, name) in NODES.into_iter().enumerate() {
            let node = self.nodes[index].clone();
            sim.host(name, move || {
                let node = node.clone();
                async move {
                    let server = Server::builder()
                        .consensus_driver(node)
                        .clock(Arc::new(SimClock))
                        .build()
                        .unwrap();
                    let parts = into_sim_parts(server)?;
                    serve(parts.routes, PORT).await
                }
            });
        }
    }

    /// `leader` wins `epoch`, and each other node names it.
    fn elect(&self, leader: usize, epoch: Epoch) {
        let endpoint = PeerEndpoint::try_from(format!("{}:{PORT}", NODES[leader])).unwrap();
        for (index, node) in self.nodes.iter().enumerate() {
            if index == leader {
                node.leadership.become_leader(epoch);
            } else {
                node.leadership
                    .become_follower_with_epoch(Some(endpoint.clone()), Some(epoch));
            }
        }
    }

    /// An election starts at `epoch`. Each node answers, and no node names a leader.
    fn lose_leader(&self, epoch: Epoch) {
        for node in &self.nodes {
            node.leadership
                .become_follower_with_epoch(None, Some(epoch));
        }
    }
}

/// What one sequential caller saw.
#[derive(Debug, Default)]
struct Tally {
    succeeded: u64,
    errors: Vec<String>,
    backward_steps: u64,
    slowest_call: Duration,
}

fn simulation<'a>() -> turmoil::Sim<'a> {
    turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(60))
        .min_message_latency(Duration::from_millis(1))
        .max_message_latency(Duration::from_millis(1))
        .build()
}

async fn sim_client() -> Result<Client, ClientError> {
    ClientBuilder::endpoints(NODES.iter().map(|node| format!("{node}:{PORT}")).collect())
        .retry_policy(RetryPolicy {
            max_attempts: 50,
            overall_deadline: OVERALL_DEADLINE,
            ..RetryPolicy::default()
        })
        .channel_connector(|endpoint: &str| {
            let endpoint = endpoint.to_string();
            async move {
                sim_channel(&endpoint)
                    .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)
            }
        })
        .build()
        .await
}

/// Run one caller across a leader change in which no node leads for `leaderless`.
fn load_across_leader_change(leaderless: Duration) -> Tally {
    let load_until = LEADER_STOPS_AT + leaderless + LOAD_AFTER_ELECTION;
    let cluster = Arc::new(Cluster::new());
    let tally = Arc::new(Mutex::new(Tally::default()));
    let first_calls = Arc::new(AtomicU64::new(0));

    let mut sim = simulation();

    cluster.start_servers(&mut sim);

    let election_calls = first_calls.clone();
    sim.client("election", async move {
        cluster.elect(0, Epoch(1));
        tokio::time::sleep(LEADER_STOPS_AT).await;
        assert!(
            election_calls.load(Ordering::SeqCst) > 0,
            "the load must run before the first leader stops",
        );
        cluster.lose_leader(Epoch(1));
        tokio::time::sleep(leaderless).await;
        cluster.elect(1, Epoch(2));
        Ok(())
    });

    let seen = tally.clone();
    sim.client("caller", async move {
        // Let the listeners bind before the first call.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let client = sim_client().await?;
        let mut last = None;
        while turmoil::sim_elapsed().unwrap() < load_until {
            let started = tokio::time::Instant::now();
            let outcome = client.get_ts().await;
            let mut seen = seen.lock().unwrap();
            seen.slowest_call = seen.slowest_call.max(started.elapsed());
            match outcome {
                Ok(timestamp) => {
                    if last.is_some_and(|last| timestamp <= last) {
                        seen.backward_steps += 1;
                    }
                    last = Some(timestamp);
                    seen.succeeded += 1;
                    first_calls.fetch_add(1, Ordering::SeqCst);
                }
                Err(err) => seen.errors.push(err.to_string()),
            }
        }
        Ok(())
    });

    sim.run().unwrap();
    std::mem::take(&mut *tally.lock().unwrap())
}

/// Assert that a leader change with this gap is a pause for the caller and not an error.
fn assert_change_is_only_a_pause(leaderless: Duration) {
    let tally = load_across_leader_change(leaderless);
    println!(
        "no leader for {leaderless:?}: {} calls succeeded, {} failed, slowest {:?}, first error {:?}",
        tally.succeeded,
        tally.errors.len(),
        tally.slowest_call,
        tally.errors.first(),
    );
    assert_eq!(
        tally.backward_steps, 0,
        "each timestamp must be larger than the one before"
    );
    assert_eq!(
        tally.errors.len(),
        0,
        "a call must wait for the next leader while its deadline has room; first error: {:?}",
        tally.errors.first(),
    );
    // The waiting call starts after the leader stops, at most one short call later.
    assert!(
        tally.slowest_call >= leaderless.saturating_sub(Duration::from_millis(100)),
        "one call must span the {leaderless:?} without a leader; slowest: {:?}",
        tally.slowest_call,
    );
}

#[test]
fn a_call_waits_while_no_node_names_a_leader() {
    assert_change_is_only_a_pause(Duration::from_secs(2));
}

#[test]
fn a_leader_change_without_a_gap_gives_no_error() {
    assert_change_is_only_a_pause(Duration::ZERO);
}

#[derive(Clone, Copy, Debug)]
enum Call {
    Timestamp,
    Sequence,
    Batch,
}

impl Call {
    async fn issue(self, client: &Client) -> Result<(), ClientError> {
        match self {
            Call::Timestamp => client.get_ts().await.map(drop),
            Call::Sequence => client.get_seq("orders", 1).await.map(drop),
            Call::Batch => client
                .get_seq_batch(&[("orders", 1), ("invoices", 2)])
                .await
                .map(drop),
        }
    }
}

/// Issue one call on a cluster that never elects a leader. Give its error and its duration.
fn call_that_never_finds_a_leader(call: Call) -> (ClientError, Duration) {
    let cluster = Cluster::new();
    let mut sim = simulation();
    cluster.start_servers(&mut sim);
    cluster.lose_leader(Epoch(1));

    let ended = Arc::new(Mutex::new(None));
    let result = ended.clone();
    sim.client("caller", async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let client = sim_client().await?;
        let started = tokio::time::Instant::now();
        let error = call
            .issue(&client)
            .await
            .expect_err("no node leads, so no call can succeed");
        *result.lock().unwrap() = Some((error, started.elapsed()));
        Ok(())
    });
    sim.run().unwrap();
    assert!(
        cluster.counters.lock().unwrap().is_empty(),
        "a node that does not lead must not advance a counter",
    );
    ended.lock().unwrap().take().unwrap()
}

/// The caller must learn that no node leads. A timeout, an unreachable pool or an uncertain
/// sequence would each send the caller in the wrong direction.
#[test]
fn a_call_reports_not_leader_at_its_deadline_when_no_leader_comes() {
    // A sequence call starts no attempt that has less time than one full attempt.
    let earliest = OVERALL_DEADLINE - RetryPolicy::default().per_attempt_deadline;
    let latest = OVERALL_DEADLINE + Duration::from_millis(100);
    for call in [Call::Timestamp, Call::Sequence, Call::Batch] {
        let (error, elapsed) = call_that_never_finds_a_leader(call);
        println!("{call:?} without a leader: {elapsed:?}, {error}");
        match error {
            ClientError::Rpc(status) => {
                assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{call:?}");
                assert_eq!(status.message(), "not leader", "{call:?}");
            }
            other => panic!("{call:?} must report that no node leads, got {other:?}"),
        }
        assert!(
            (earliest..=latest).contains(&elapsed),
            "{call:?} must wait until its overall deadline and not longer; it ended at {elapsed:?}",
        );
    }
}

/// Callers that share a client also share a request. The deadline of each one counts from its own
/// arrival: it does not start again when the request of the callers before it ends, and a younger
/// caller in the same request does not move it.
#[test]
fn a_caller_behind_another_one_waits_only_until_its_own_deadline() {
    // The first caller is alone in the first request. The others share the second one.
    const ARRIVALS: [Duration; 3] = [
        Duration::ZERO,
        Duration::from_secs(5),
        Duration::from_secs(12),
    ];
    let cluster = Cluster::new();
    let mut sim = simulation();
    cluster.start_servers(&mut sim);
    cluster.lose_leader(Epoch(1));

    let ended = Arc::new(AtomicU64::new(0));
    let calls = ended.clone();
    sim.client("callers", async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let client = sim_client().await?;
        let call = |arrival| {
            let client = &client;
            let calls = &calls;
            async move {
                tokio::time::sleep(arrival).await;
                let started = tokio::time::Instant::now();
                let error = client.get_ts().await.expect_err("no node leads");
                let elapsed = started.elapsed();
                println!("caller at {arrival:?}: {elapsed:?}, {error}");
                assert!(
                    elapsed.abs_diff(OVERALL_DEADLINE) <= Duration::from_millis(100),
                    "the caller at {arrival:?} must wait until its deadline; it ended at {elapsed:?}",
                );
                match error {
                    ClientError::Rpc(status) => assert_eq!(status.message(), "not leader"),
                    other => panic!("the caller at {arrival:?} must learn that no node leads: {other:?}"),
                }
                calls.fetch_add(1, Ordering::SeqCst);
            }
        };
        futures::future::join_all(ARRIVALS.map(call)).await;
        Ok(())
    });
    sim.run().unwrap();
    assert_eq!(ended.load(Ordering::SeqCst), ARRIVALS.len() as u64);
}

/// Sequence calls wait across a leader change, and no wait spends a second block.
#[test]
fn sequence_calls_wait_for_the_next_leader_and_leave_no_hole() {
    const LEADERLESS: Duration = Duration::from_secs(2);
    const BLOCK: u32 = 3;

    for call in [Call::Sequence, Call::Batch] {
        let cluster = Arc::new(Cluster::new());
        let mut sim = simulation();
        cluster.start_servers(&mut sim);

        let nodes = cluster.clone();
        sim.client("election", async move {
            nodes.elect(0, Epoch(1));
            tokio::time::sleep(LEADER_STOPS_AT).await;
            nodes.lose_leader(Epoch(1));
            tokio::time::sleep(LEADERLESS).await;
            nodes.elect(1, Epoch(2));
            Ok(())
        });

        let issued = Arc::new(Mutex::new((0_u64, Duration::ZERO)));
        let seen = issued.clone();
        sim.client("caller", async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let client = sim_client().await?;
            while turmoil::sim_elapsed().unwrap()
                < LEADER_STOPS_AT + LEADERLESS + LOAD_AFTER_ELECTION
            {
                let started = tokio::time::Instant::now();
                let block = match call {
                    Call::Batch => client.get_seq_batch(&[("orders", BLOCK)]).await?[0],
                    _ => client.get_seq("orders", BLOCK).await?,
                };
                let mut seen = seen.lock().unwrap();
                assert_eq!(block.start, seen.0, "each block must follow the one before");
                seen.0 += u64::from(BLOCK);
                seen.1 = seen.1.max(started.elapsed());
            }
            Ok(())
        });
        sim.run().unwrap();

        let (issued, slowest) = *issued.lock().unwrap();
        println!("{call:?}: {issued} values issued, slowest call {slowest:?}");
        assert!(
            slowest >= LEADERLESS - Duration::from_millis(100),
            "one {call:?} call must span the gap; slowest: {slowest:?}",
        );
        assert_eq!(
            cluster.counters.lock().unwrap().get("orders").copied(),
            Some(issued),
            "the cluster must spend only the blocks that the caller received",
        );
    }
}
