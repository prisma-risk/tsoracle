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

//! The complete client in an election of a real cluster. A leader that serves clients is isolated,
//! killed or hung, or no server reaches another one for a time. A majority is healthy again long
//! before the limit of a call, so no call fails.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tonic::service::Routes;
use tsoracle_client::{Client, ClientBuilder, ClientError};
use tsoracle_core::{SeqKey, Timestamp};
use tsoracle_server_testkit::{serve, sim_channel};
use turmoil::net::{TcpListener, TcpStream};

use crate::cluster::{Cluster, HOST, Timing, port, service_endpoint};
use crate::waits::wait_for;

const NODES: [u64; 3] = [1, 2, 3];

/// Default of `RetryPolicy::overall_deadline`.
const CALL_LIMIT: Duration = Duration::from_secs(10);

/// Time without any quorum in [`Loss::NoQuorum`]. The election that follows needs its own time.
const NO_QUORUM: Duration = Duration::from_secs(2);

/// Times from the loss to the start of a call. The first call starts before a peer sees the loss.
const DELAYS: [Duration; 3] = [
    Duration::ZERO,
    Duration::from_millis(700),
    Duration::from_millis(2_000),
];

#[derive(Clone, Copy, Debug)]
enum Loss {
    /// The peers do not reach the leader. The clients reach it.
    Isolated,
    /// The leader is gone. Its connections end and a dial is refused.
    Killed,
    /// The leader keeps each connection and gives no answer.
    Hung,
    /// No server reaches another one for [`NO_QUORUM`].
    NoQuorum,
}

const LOSSES: [Loss; 4] = [Loss::Isolated, Loss::Killed, Loss::Hung, Loss::NoQuorum];

/// What this test needs from the cluster of a driver.
trait Members: 'static {
    async fn start() -> Self;
    fn routes(&self, id: u64) -> Routes;
    fn isolate(&self, id: u64);
    fn heal(&self);
    fn is_serving(&self, id: u64) -> bool;
}

impl Members for Cluster {
    async fn start() -> Self {
        let cluster = Cluster::start(3, Timing::DEFAULT).await;
        cluster
            .activate_leases(cluster.wait_for_serving(&NODES).await)
            .await;
        cluster
    }

    fn routes(&self, id: u64) -> Routes {
        self.node(id).routes.clone()
    }

    fn isolate(&self, id: u64) {
        self.network().isolate(id);
    }

    fn heal(&self) {
        for id in NODES {
            self.network().heal(id);
        }
    }

    fn is_serving(&self, id: u64) -> bool {
        self.node(id).is_serving()
    }
}

/// The way of the clients to one server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Link {
    Open,
    /// The server gets each request, and no answer comes back.
    Mute,
    Closed,
    Silent,
}

/// A cluster whose servers listen on the simulated network, behind links that a test can change.
struct Service<M> {
    members: M,
    links: BTreeMap<u64, watch::Sender<Link>>,
    _tasks: JoinSet<()>,
}

impl<M: Members> Service<M> {
    async fn start() -> Self {
        let members = M::start().await;
        let mut tasks = JoinSet::new();
        let links = BTreeMap::from(NODES.map(|id| (id, watch::Sender::new(Link::Open))));
        for (id, link) in &links {
            let routes = members.routes(*id);
            let inner = port(*id) + 1_000;
            tasks.spawn(async move { serve(routes, inner).await.expect("listen") });
            tasks.spawn(forward_connections(port(*id), inner, link.subscribe()));
        }
        let service = Self {
            members,
            links,
            _tasks: tasks,
        };
        service.leader_other_than(None).await;
        service
    }

    async fn leader_other_than(&self, old: Option<u64>) -> u64 {
        wait_for("a serving leader", || {
            let mut nodes = NODES.into_iter();
            nodes.find(|id| Some(*id) != old && self.members.is_serving(*id))
        })
        .await
    }

    /// Lose `leader`. Returns when the loss is complete, which is before the election.
    async fn lose(&self, leader: u64, loss: Loss) {
        match loss {
            Loss::Isolated => {}
            Loss::Killed => drop(self.links[&leader].send_replace(Link::Closed)),
            Loss::Hung => drop(self.links[&leader].send_replace(Link::Silent)),
            Loss::NoQuorum => NODES.into_iter().for_each(|id| self.members.isolate(id)),
        }
        self.members.isolate(leader);
    }

    /// What happens after [`lose`](Self::lose). It has no end.
    async fn recover(&self, loss: Loss) {
        if let Loss::NoQuorum = loss {
            tokio::time::sleep(NO_QUORUM).await;
            self.members.heal();
        }
        std::future::pending().await
    }
}

async fn forward_connections(from: u16, to: u16, mut link: watch::Receiver<Link>) {
    let listener = TcpListener::bind(("0.0.0.0", from)).await.expect("bind");
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (inbound, _) = accepted.expect("accept");
                connections.spawn(forward(inbound, to, link.clone()));
            }
            () = reaches(&mut link, Link::Closed) => break,
        }
    }
}

async fn forward(inbound: TcpStream, to: u16, mut link: watch::Receiver<Link>) {
    let outbound = TcpStream::connect(("127.0.0.1", to)).await.expect("dial");
    let (mut from_client, mut to_client) = inbound.into_split();
    let (mut from_server, mut to_server) = outbound.into_split();
    let mut answers_link = link.clone();
    let answers = async {
        tokio::select! {
            _ = tokio::io::copy(&mut from_server, &mut to_client) => {}
            () = is_not_open(&mut answers_link) => std::future::pending().await,
        }
    };
    tokio::select! {
        _ = tokio::io::copy(&mut from_client, &mut to_server) => {}
        () = answers => {}
        () = reaches(&mut link, Link::Silent) => std::future::pending().await,
    }
}

async fn is_not_open(link: &mut watch::Receiver<Link>) {
    let _ = link.wait_for(|link| *link != Link::Open).await;
}

async fn reaches(link: &mut watch::Receiver<Link>, state: Link) {
    let _ = link.wait_for(|link| *link == state).await;
}

async fn client(known: &[u64]) -> Client {
    ClientBuilder::endpoints(known.iter().copied().map(service_endpoint).collect())
        .channel_connector(|endpoint: &str| {
            let channel = sim_channel(endpoint);
            async move { channel.map_err(Into::into) }
        })
        .build()
        .await
        .expect("build the client")
}

fn simulate<F: Future<Output = ()> + 'static>(test: F) {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(120))
        .max_message_latency(Duration::from_millis(5))
        .build();
    sim.client(HOST, async move {
        test.await;
        Ok(())
    });
    sim.run().expect("the simulation ends");
}

/// The servers that a client has in its configuration.
#[derive(Clone, Copy, Debug)]
enum Known {
    All,
    /// A client that calls for the first time in the election.
    OneFollowerFirstCall,
    /// A client that already used the leader, which it knows only from the hint.
    OneFollower,
}

/// One client for each delay calls in one election. Returns the calls that failed.
async fn calls_in_an_election<M: Members>(loss: Loss, known: Known) -> Vec<String> {
    let service = Service::<M>::start().await;
    let leader = service.leader_other_than(None).await;
    let follower = NODES.into_iter().find(|id| *id != leader).unwrap();
    let mut clients = Vec::new();
    for _ in DELAYS {
        let client = match known {
            Known::All => client(&NODES).await,
            Known::OneFollowerFirstCall | Known::OneFollower => client(&[follower]).await,
        };
        let before = match known {
            Known::OneFollowerFirstCall => None,
            Known::All | Known::OneFollower => {
                let answer = client.get_ts().await.expect("a healthy leader answers");
                assert_eq!(client.cached_leader(), Some(service_endpoint(leader)));
                Some(answer)
            }
        };
        clients.push((client, before));
    }
    service.lose(leader, loss).await;
    let calls = clients
        .iter()
        .zip(DELAYS)
        .map(|((client, before), delay)| async move {
            tokio::time::sleep(delay).await;
            let called_at = Instant::now();
            let answer = client.get_ts().await;
            let elapsed = called_at.elapsed();
            assert!(
                elapsed < CALL_LIMIT + Duration::from_millis(100),
                "after {elapsed:?}"
            );
            match answer {
                Ok(answer) => {
                    assert!(before.is_none_or(|before: Timestamp| before < answer));
                    None
                }
                Err(error) => Some(format!(
                    "{loss:?}, {known:?}, call {delay:?} after the loss: failed after {elapsed:?}, \
                 {error}"
                )),
            }
        });
    let results = tokio::select! {
        results = futures::future::join_all(calls) => results,
        () = service.recover(loss) => unreachable!("it has no end"),
    };
    results.into_iter().flatten().collect()
}

fn assert_no_call_fails<M: Members>(known: Known) {
    let (report, failed) = std::sync::mpsc::channel();
    for loss in LOSSES {
        let report = report.clone();
        simulate(async move {
            for failure in calls_in_an_election::<M>(loss, known).await {
                report.send(failure).unwrap();
            }
        });
    }
    drop(report);
    let failed: Vec<String> = failed.iter().collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

#[test]
fn openraft_client_that_knows_each_server_gets_an_answer() {
    assert_no_call_fails::<Cluster>(Known::All);
}

#[test]
fn openraft_client_that_knows_one_follower_gets_an_answer() {
    assert_no_call_fails::<Cluster>(Known::OneFollower);
}

#[test]
fn openraft_first_call_through_one_follower_gets_an_answer() {
    assert_no_call_fails::<Cluster>(Known::OneFollowerFirstCall);
}

/// Pause of a caller of the counter after an answer.
const CALL_PAUSE: Duration = Duration::from_millis(10);

/// Time before a loss in which the old leader persists blocks and its answers are lost. It is long
/// enough for one call of each caller.
const MUTE: Duration = Duration::from_millis(100);

/// What the calls of one counter returned.
#[derive(Clone, Copy, Debug, Default)]
struct Calls {
    blocks: u64,
    /// The client does not know if the cluster persisted the block.
    uncertain: u64,
    refused: u64,
}

/// Clients use one counter while the leader changes. Each call asks for one value, so the counter
/// tells how many blocks the cluster persisted. The old leader persists blocks whose answers are
/// lost. A client that sends such a request again gets a block, and the counter is then larger than
/// the number of calls that can have one.
#[test]
fn openraft_counter_has_no_block_without_a_call() {
    const CLIENTS: usize = 8;
    for loss in LOSSES {
        simulate(async move {
            let service = Service::<Cluster>::start().await;
            let leader = service.leader_other_than(None).await;
            let loses_answers = matches!(loss, Loss::Killed | Loss::Hung);
            let stop = watch::Sender::new(false);
            let received = Arc::new(AtomicU64::new(0));
            let before = AtomicU64::new(u64::MAX);
            let mut callers = JoinSet::new();
            for batch in (0..CLIENTS).map(|index| index % 2 == 1) {
                let mut current = client(&NODES).await;
                let (stop, received) = (stop.subscribe(), Arc::clone(&received));
                callers.spawn(async move {
                    let mut calls = Calls::default();
                    let mut starts = Vec::new();
                    while !*stop.borrow() {
                        let block = if batch {
                            current
                                .get_seq_batch(&[("key", 1)])
                                .await
                                .map(|blocks| blocks[0].start)
                        } else {
                            current.get_seq("key", 1).await.map(|block| block.start)
                        };
                        match block {
                            Ok(start) => {
                                calls.blocks += 1;
                                received.fetch_add(1, Ordering::SeqCst);
                                starts.push(start);
                            }
                            Err(ClientError::SeqUncertain) => {
                                calls.uncertain += 1;
                                // A client keeps its leader after such a result. A caller that
                                // starts again finds the new leader.
                                current = client(&NODES).await;
                                tokio::time::sleep(CALL_PAUSE * 10).await;
                            }
                            Err(_) => calls.refused += 1,
                        }
                        tokio::time::sleep(CALL_PAUSE).await;
                    }
                    (calls, starts)
                });
            }
            let election = async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if loses_answers {
                    service.links[&leader].send_replace(Link::Mute);
                    tokio::time::sleep(MUTE).await;
                }
                service.lose(leader, loss).await;
                // The callers get no block from the old leader after this time.
                tokio::time::sleep(NO_QUORUM).await;
                before.store(received.load(Ordering::SeqCst), Ordering::SeqCst);
                service.recover(loss).await;
            };
            let next = async {
                // The new leader serves clients for a time.
                tokio::time::sleep(Duration::from_secs(12)).await;
                stop.send_replace(true);
                callers.join_all().await
            };
            let results = tokio::select! {
                results = next => results,
                () = election => unreachable!("it has no end"),
            };

            let mut total = Calls::default();
            let mut starts = Vec::new();
            for (calls, blocks) in results {
                total.blocks += calls.blocks;
                total.uncertain += calls.uncertain;
                total.refused += calls.refused;
                starts.extend(blocks);
            }
            let old = (!matches!(loss, Loss::NoQuorum)).then_some(leader);
            let leader = service.leader_other_than(old).await;
            let key = SeqKey::try_new("key").unwrap();
            let counter = service
                .members
                .node(leader)
                .driver
                .load_dense_seq(&key)
                .await;
            let persisted = counter.expect("a leader with a quorum reads the counter");
            println!("{loss:?}: {total:?}, {persisted} blocks");
            starts.sort_unstable();
            starts.dedup();
            assert_eq!(starts.len() as u64, total.blocks, "a block has two owners");
            assert!(
                total.blocks > before.load(Ordering::SeqCst),
                "no block of the new leader"
            );
            let lost = persisted.checked_sub(total.blocks);
            assert!(
                lost.is_some_and(|lost| lost > 0 || !loses_answers),
                "{loss:?}: {total:?}, {persisted} blocks, and the old leader must have persisted \
                 blocks without an answer"
            );
            assert!(
                persisted <= total.blocks + total.uncertain,
                "{loss:?}: {total:?}, {persisted} blocks"
            );
        });
    }
}
