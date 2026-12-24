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

//! The shutdown path of the standalone server over TCP: a leader hands its leadership to a peer and
//! answers its clients until the peer leads. A gate in front of each peer port cuts the network.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;
use tsoracle_server::{Server, ServingState, SystemClock, WatchGuard};
use tsoracle_standalone::{
    MemberAddr, OpenraftConfig, RaftTuning, Standalone, build_openraft_with_listeners,
};

use crate::answers::{Client, StaleAnswers, compare_leaders};
use crate::waits::{WINDOW_AHEAD, fill_window, wait_for};

/// A TCP forwarder in front of the peer port of one node.
struct Gate {
    address: SocketAddr,
    closed: watch::Sender<bool>,
    answers_lost: watch::Sender<()>,
}

impl Gate {
    async fn open(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind a gate");
        let address = listener.local_addr().expect("address of the gate");
        let closed = watch::Sender::new(false);
        let answers_lost = watch::Sender::new(());
        let (gate, answers) = (closed.clone(), answers_lost.clone());
        tokio::spawn(async move {
            while let Ok((peer, _)) = listener.accept().await {
                tokio::spawn(forward(peer, target, gate.subscribe(), answers.subscribe()));
            }
        });
        Self {
            address,
            closed,
            answers_lost,
        }
    }

    /// Stop every request to the node. The connections stay open, as in a network that drops
    /// packets, so a sender learns nothing from a reset.
    fn close(&self) {
        self.closed.send_replace(true);
    }

    /// Lose each later answer of the node on the connections that are open at this time. The
    /// node still receives the requests. A later connection is not affected.
    fn lose_answers(&self) {
        self.answers_lost.send_replace(());
    }
}

async fn forward(
    mut peer: TcpStream,
    target: SocketAddr,
    mut closed: watch::Receiver<bool>,
    mut answers_lost: watch::Receiver<()>,
) {
    let traffic = async {
        let mut node = TcpStream::connect(target).await?;
        peer.set_nodelay(true)?;
        node.set_nodelay(true)?;
        let (mut from_peer, mut to_peer) = peer.split();
        let (mut from_node, mut to_node) = node.split();
        let answers = async {
            tokio::select! {
                biased;
                Ok(()) = answers_lost.changed() => std::future::pending().await,
                ended = tokio::io::copy(&mut from_node, &mut to_peer) => ended,
            }
        };
        tokio::select! {
            ended = tokio::io::copy(&mut from_peer, &mut to_node) => ended,
            ended = answers => ended,
        }
    };
    tokio::select! {
        biased;
        Ok(_) = closed.wait_for(|closed| *closed) => {}
        // Either side ended the connection. Nothing is left to forward.
        _ = traffic => return,
    }
    // The traffic future is gone, but `peer` stays open without an answer.
    std::future::pending::<()>().await;
}

/// One standalone node with its client-facing server.
struct Node {
    standalone: Standalone,
    client: Client,
    serving: watch::Receiver<ServingState>,
    gate: Gate,
    _server: WatchGuard,
    _disk: TempDir,
}

/// Start three nodes that reach each other only through the gates.
async fn start_nodes() -> Vec<Node> {
    let mut listeners = Vec::new();
    let mut members = BTreeMap::new();
    for id in 1..=3_u64 {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind a peer");
        let gate = Gate::open(listener.local_addr().expect("peer address")).await;
        members.insert(
            id,
            MemberAddr {
                raft_addr: gate.address.to_string(),
                service_endpoint: "127.0.0.1:1".to_string(),
                admin_endpoint: "127.0.0.1:2".to_string(),
            },
        );
        listeners.push((id, listener, gate));
    }

    let mut nodes = Vec::new();
    // Node 1 forms the cluster, so it starts after the peers that it calls.
    for (id, listener, gate) in listeners.into_iter().rev() {
        let disk = tempfile::tempdir().expect("create a disk folder");
        let config = OpenraftConfig {
            id,
            raft_addr: listener.local_addr().expect("peer address"),
            raft_dir: disk.path().join("raft"),
            bootstrap: id == 1,
            initial_membership: (id == 1).then(|| members.clone()),
            tuning: RaftTuning::default(),
            peer_tls: None,
            admin_listen: None,
            admin_tls: None,
            allow_insecure_peer: false,
        };
        let standalone = build_openraft_with_listeners(config, listener, None)
            .await
            .expect("build a node");
        let server = Server::builder()
            .consensus_driver(standalone.driver.clone())
            .build()
            .expect("build the server");
        let serving = server.subscribe();
        let (routes, guard) = server.into_router().expect("assemble the routes");
        nodes.push(Node {
            standalone,
            client: TsoServiceClient::new(routes),
            serving,
            gate,
            _server: guard,
            _disk: disk,
        });
    }
    nodes
}

fn serving_index(nodes: &[Node]) -> Option<usize> {
    nodes
        .iter()
        .position(|node| matches!(*node.serving.borrow(), ServingState::Serving))
}

/// Run the drain of the leader and compare it with its successor. With `cut_off`, nothing reaches
/// the old leader during the drain, as when a host stops its inbound network first.
async fn drain_leader(cut_off: bool) -> StaleAnswers {
    let mut nodes = start_nodes().await;
    let leader = wait_for("a serving leader", || serving_index(&nodes)).await;
    let mut old_leader = nodes.remove(leader);
    let mut peers = nodes;
    fill_window(
        &mut old_leader.client,
        &*old_leader.standalone.driver,
        &SystemClock,
    )
    .await;

    // Only the leader calls its peers, so the open connections of the peers are those of the old
    // leader. It hears no answer on them and no request at its own gate. The peers hear all.
    if cut_off {
        for peer in &peers {
            peer.gate.lose_answers();
        }
        old_leader.gate.close();
    }
    let drain = old_leader
        .standalone
        .take_drain()
        .expect("the openraft node has a drain step");
    let drain = tokio::spawn(drain);
    let successor = wait_for("a successor", || serving_index(&peers)).await;

    let stale = compare_leaders(
        &mut peers[successor].client,
        &mut old_leader.client,
        WINDOW_AHEAD,
        Duration::from_millis(1),
    )
    .await;
    println!("drain, cut off {cut_off}: {stale}");
    drain.await.expect("the drain ends");
    stale
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn draining_leader_issues_nothing_below_its_successor() {
    drain_leader(false).await.assert_none();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn draining_leader_that_is_cut_off_issues_nothing_below_its_successor() {
    drain_leader(true).await.assert_none();
}
