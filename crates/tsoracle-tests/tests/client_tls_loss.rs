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

//! Calls that lose their leader below a TLS connection: a server that is no TLS server, that has a
//! wrong certificate or that wants one from the client, and a connection that ends after the
//! request left. Real sockets and servers, and each written block is counted.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tonic::Code;
use tonic::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};
use tsoracle_client::{Client, ClientBuilder, ClientError, RetryPolicy};
use tsoracle_core::{Epoch, PeerEndpoint};
use tsoracle_server::test_support::{BootedServer, boot_server, wait_until, wait_until_serving};
use tsoracle_server::{Server, ServingState};

#[expect(dead_code, reason = "another test uses the rest of this driver")]
#[path = "support/counting_driver.rs"]
mod counting_driver;

use counting_driver::{Advance, Blocks, CountingDriver};

const KEY: &str = "key";

/// A certificate that signs itself, with its key.
struct Pair {
    certificate: String,
    key: String,
}

impl Pair {
    fn mint() -> Self {
        Self::with_name("localhost")
    }

    fn with_name(name: &str) -> Self {
        let names = vec![name.to_owned()];
        let minted = rcgen::generate_simple_self_signed(names).expect("a certificate");
        Self {
            certificate: minted.cert.pem(),
            key: minted.key_pair.serialize_pem(),
        }
    }

    fn server(&self) -> ServerTlsConfig {
        let identity = Identity::from_pem(&self.certificate, &self.key);
        ServerTlsConfig::new().identity(identity)
    }

    fn client(&self) -> ClientTlsConfig {
        ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(&self.certificate))
            .domain_name("localhost")
    }
}

struct Node {
    driver: Arc<CountingDriver>,
    server: BootedServer,
}

impl Node {
    async fn start(blocks: &Arc<Blocks>, tls: Option<ServerTlsConfig>) -> Self {
        let driver = CountingDriver::new(blocks);
        let mut server = Server::builder().consensus_driver(driver.clone());
        if let Some(tls) = tls {
            server = server.tls_config(tls);
        }
        let server = boot_server(server.build().expect("build a server")).await;
        Self { driver, server }
    }

    async fn lead(&mut self, epoch: u64) {
        self.driver.leadership.become_leader(Epoch(epoch.into()));
        wait_until_serving(&mut self.server.state_rx).await;
    }

    /// Refuse each call and name `leader`.
    async fn follow(&mut self, leader: impl ToString, epoch: u64) {
        let leader = PeerEndpoint::try_from(leader.to_string()).expect("an endpoint");
        let named = Some(leader.clone());
        let epoch = Some(Epoch(epoch.into()));
        let leadership = &self.driver.leadership;
        leadership.become_follower_with_epoch(named.clone(), epoch);
        wait_until(&mut self.server.state_rx, |state| {
            matches!(state, ServingState::NotServing { leader_endpoint, .. }
                if *leader_endpoint == named)
        })
        .await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Flow {
    Open,
    /// Requests go on, and answers do not.
    HoldsAnswers,
    /// Each connection is closed, and a new one is refused.
    Cut,
}

/// A TCP connection to a server, under the control of the test.
struct Link {
    address: SocketAddr,
    flow: watch::Sender<Flow>,
    /// Number of the reads from the clients.
    sent: watch::Sender<usize>,
    _task: JoinSet<()>,
}

impl Link {
    async fn to(server: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("an address");
        let flow = watch::Sender::new(Flow::Open);
        let sent = watch::Sender::new(0);
        let mut task = JoinSet::new();
        let (state, count) = (flow.clone(), sent.clone());
        task.spawn(async move {
            let mut connections = JoinSet::new();
            let mut cut = state.subscribe();
            loop {
                tokio::select! {
                    _ = cut.wait_for(|flow| *flow == Flow::Cut) => return,
                    accepted = listener.accept() => {
                        let (client, _) = accepted.expect("accept");
                        connections.spawn(carry(client, server, state.clone(), count.clone()));
                    }
                }
            }
        });
        Self {
            address,
            flow,
            sent,
            _task: task,
        }
    }

    /// Wait until a client sent more than `before`.
    async fn wait_until_used(&self, before: usize) {
        let mut sent = self.sent.subscribe();
        let used = sent.wait_for(|sent| *sent > before).await;
        drop(used.expect("the link lives"));
    }

    fn set(&self, flow: Flow) {
        self.flow.send_replace(flow);
    }
}

async fn carry(
    client: TcpStream,
    server: SocketAddr,
    flow: watch::Sender<Flow>,
    sent: watch::Sender<usize>,
) {
    let server = TcpStream::connect(server).await.expect("the server lives");
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let requests = async {
        let mut bytes = vec![0; 16_384];
        while let Ok(length @ 1..) = from_client.read(&mut bytes).await {
            if to_server.write_all(&bytes[..length]).await.is_err() {
                break;
            }
            sent.send_modify(|sent| *sent += 1);
        }
    };
    let mut open = flow.subscribe();
    let answers = async {
        let mut bytes = vec![0; 16_384];
        while let Ok(length @ 1..) = from_server.read(&mut bytes).await {
            drop(open.wait_for(|flow| *flow == Flow::Open).await);
            if to_client.write_all(&bytes[..length]).await.is_err() {
                break;
            }
        }
    };
    let mut cut = flow.subscribe();
    tokio::select! {
        () = requests => {}
        () = answers => {}
        _ = cut.wait_for(|flow| *flow == Flow::Cut) => {}
    }
}

/// A client that knows only `follower`. A call has a minute, so a slow computer does not end it.
async fn client_of(follower: &Node, pair: &Pair) -> Client {
    let policy = RetryPolicy {
        overall_deadline: Duration::from_secs(60),
        per_attempt_deadline: Duration::from_secs(20),
        ..RetryPolicy::default()
    };
    client_with(follower, pair.client(), policy).await
}

async fn client_with(follower: &Node, tls: ClientTlsConfig, policy: RetryPolicy) -> Client {
    ClientBuilder::endpoints(vec![follower.server.addr.to_string()])
        .retry_policy(policy)
        .tls_config(tls)
        .build()
        .await
        .expect("build the client")
}

/// A leader that no client can reach with `tls`, and then the next leader. The call goes on to it.
/// Returns the answer of a sequence call.
async fn call_across_a_failed_handshake(
    pair: &Pair,
    tls: Option<ServerTlsConfig>,
) -> Result<(), ClientError> {
    let (unreachable, blocks) = (Arc::default(), Arc::default());
    let mut lost = Node::start(&unreachable, tls).await;
    lost.lead(1).await;
    let mut next = Node::start(&blocks, Some(pair.server())).await;
    next.lead(2).await;

    let mut answers = Vec::new();
    for is_sequence in [false, true] {
        let link = Link::to(lost.server.addr).await;
        let mut follower = Node::start(&blocks, Some(pair.server())).await;
        follower.follow(link.address, 1).await;
        let client = client_of(&follower, pair).await;
        let call = async {
            if is_sequence {
                client.get_seq(KEY, 1).await.map(drop)
            } else {
                client.get_ts().await.map(drop)
            }
        };
        let election = async {
            link.wait_until_used(0).await;
            follower.follow(next.server.addr, 2).await;
        };
        let (answer, ()) = tokio::join!(call, election);
        answers.push(answer);
    }
    let sequence = answers.pop().expect("two answers");
    let timestamp = answers.pop().expect("two answers");
    timestamp.expect("the next leader answers");
    assert_eq!(unreachable.written(KEY), 0);
    assert_eq!(blocks.written(KEY), usize::from(sequence.is_ok()));
    sequence
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_handshake_is_a_lost_leader() {
    let pair = Pair::mint();
    // No request leaves the client before the end of the handshake.
    for tls in [None, Some(Pair::mint().server())] {
        let answer = call_across_a_failed_handshake(&pair, tls).await;
        answer.expect("the next leader answers");
    }
}

/// The server rejects the client after the client completed its part of the handshake, so the
/// request can be on its way.
#[tokio::test(flavor = "multi_thread")]
async fn rejected_client_certificate_is_a_lost_leader() {
    let pair = Pair::mint();
    let clients = Certificate::from_pem(&pair.certificate);
    let tls = pair.server().client_ca_root(clients);
    let answer = call_across_a_failed_handshake(&pair, Some(tls)).await;
    println!("sequence call: {answer:?}");
    assert!(
        matches!(answer, Ok(()) | Err(ClientError::SeqUncertain)),
        "{answer:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn connection_that_ends_after_the_write_leaves_one_block() {
    let pair = Pair::mint();
    let blocks = Arc::default();
    let mut leader = Node::start(&blocks, Some(pair.server())).await;
    leader.lead(1).await;
    leader.driver.next(Advance::WritesAndHangs);
    let link = Link::to(leader.server.addr).await;
    let mut follower = Node::start(&blocks, Some(pair.server())).await;
    follower.follow(link.address, 1).await;
    let mut next = Node::start(&blocks, Some(pair.server())).await;
    next.lead(2).await;

    let client = client_of(&follower, &pair).await;
    let election = async {
        blocks.wait_until_written(KEY).await;
        follower.follow(next.server.addr, 2).await;
        link.set(Flow::Cut);
    };
    let (answer, ()) = tokio::join!(client.get_seq(KEY, 1), election);
    let error = answer.expect_err("the answer is lost");
    assert!(matches!(error, ClientError::SeqUncertain), "{error}");
    assert_eq!(blocks.written(KEY), 1);
    assert_eq!((leader.driver.asked(), next.driver.asked()), (1, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn timestamp_call_goes_on_after_the_end_of_its_connection() {
    let pair = Pair::mint();
    let blocks = Arc::default();
    let mut leader = Node::start(&blocks, Some(pair.server())).await;
    leader.lead(1).await;
    let link = Link::to(leader.server.addr).await;
    let mut follower = Node::start(&blocks, Some(pair.server())).await;
    follower.follow(link.address, 1).await;
    let mut next = Node::start(&blocks, Some(pair.server())).await;
    next.lead(2).await;

    let client = client_of(&follower, &pair).await;
    client.get_ts().await.expect("the first leader answers");
    link.set(Flow::HoldsAnswers);
    let before = *link.sent.borrow();
    let election = async {
        link.wait_until_used(before).await;
        follower.follow(next.server.addr, 2).await;
        link.set(Flow::Cut);
    };
    let (answer, ()) = tokio::join!(client.get_ts(), election);
    answer.expect("the next leader answers");
}

/// The peer names a leader that no handshake reaches. The error of the call has the name of the
/// leader and the reason. A sequence call starts no attempt that its limit cuts, so each handshake
/// has 10 s.
#[tokio::test(flavor = "multi_thread")]
async fn error_of_a_call_has_the_cause_of_the_failed_connection() {
    let pair = Pair::mint();
    let elsewhere = Pair::with_name("elsewhere");
    let blocks = Arc::default();
    // A part of a host name has at most 63 bytes, so no name server gets this one.
    let no_host = format!("{}.invalid:1", "a".repeat(64));
    let mut cases = vec![(no_host, "dns error")];
    let mut leaders = Vec::new();
    for (tls, cause) in [
        (None, "InvalidContentType"),
        (Some(Pair::mint().server()), "invalid peer certificate"),
        (Some(elsewhere.server()), "not valid for name"),
    ] {
        let mut leader = Node::start(&blocks, tls).await;
        leader.lead(1).await;
        cases.push((leader.server.addr.to_string(), cause));
        leaders.push(leader);
    }
    for (leader, cause) in cases {
        let mut follower = Node::start(&blocks, Some(pair.server())).await;
        follower.follow(&leader, 1).await;
        let policy = RetryPolicy {
            overall_deadline: Duration::from_secs(11),
            per_attempt_deadline: Duration::from_secs(10),
            ..RetryPolicy::default()
        };
        // The client trusts the certificate with the wrong name.
        let trusted = Certificate::from_pem(&elsewhere.certificate);
        let tls = pair.client().ca_certificate(trusted);
        let client = client_with(&follower, tls, policy).await;
        let error = client.get_seq(KEY, 1).await.expect_err("no leader");
        let ClientError::Rpc(status) = &error else {
            panic!("{leader}: {error:?}");
        };
        println!("{status}");
        assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
        let text = status.message();
        assert!(text.contains(&leader) && text.contains(cause), "{text}");
    }
    assert_eq!(blocks.written(KEY), 0);
}
