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

//! Servers of a test that speak HTTP/2 frame by frame. A test sets what a server does with each
//! request, also what no gRPC library does: a reset stream, a connection that ends in the middle of
//! an answer, or the answer of a proxy. Each request and each written block is counted. The network
//! is a simulated one, or one in memory that takes no time.

use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use h2::Reason;
use h2::server::SendResponse;
use hyper_util::rt::TokioIo;
use prost::Message;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinSet, LocalSet};
use tonic::codegen::{Bytes, http};
use tonic::metadata::{BinaryMetadataKey, BinaryMetadataValue};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};
use tsoracle_client::{Client, ClientBuilder, ClientError, RetryPolicy};
use tsoracle_proto::v1::*;
use tsoracle_server_testkit::sim_connect;
use turmoil::net::TcpListener;

use crate::pipe::{Pipe, Rest, Valve};
use crate::script::{Content, Script, status};

const HOST: &str = "peers";

/// Ports of this number and above have no server.
pub const PEERS: usize = 6;

/// Time in which each message on its way arrives. The clock is virtual.
pub const TICKS: Duration = Duration::from_millis(50);

#[expect(
    clippy::enum_variant_names,
    reason = "these are the names of the service"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Call {
    GetTs,
    GetSeq,
    GetSeqBatch,
}

pub const CALLS: [Call; 3] = [Call::GetTs, Call::GetSeq, Call::GetSeqBatch];
pub const SEQUENCE_CALLS: [Call; 2] = [Call::GetSeq, Call::GetSeqBatch];

impl Call {
    /// Call `client`. The servers count the written blocks of each `key`.
    pub async fn send(self, client: &Client, key: &str) -> Result<(), ClientError> {
        match self {
            Self::GetTs => client.get_ts().await.map(drop),
            Self::GetSeq => client.get_seq(key, 1).await.map(drop),
            Self::GetSeqBatch => client.get_seq_batch(&[(key, 1)]).await.map(drop),
        }
    }
}

/// A test opens it one time. Whatever waits for it then continues.
#[derive(Clone, Debug)]
pub struct Gate(Arc<watch::Sender<bool>>);

impl Gate {
    pub fn new() -> Self {
        Self(Arc::new(watch::Sender::new(false)))
    }

    pub fn open(&self) {
        self.0.send_replace(true);
    }

    async fn is_open(&self) {
        let mut state = self.0.subscribe();
        state.wait_for(|open| *open).await.expect("the gate lives");
    }
}

/// How much of a correct answer a server sent before the end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sent {
    Nothing,
    Headers,
    HalfOfTheMessage,
    /// The complete message, without the status that follows it.
    Message,
}

pub const SENT: [Sent; 4] = [
    Sent::Nothing,
    Sent::Headers,
    Sent::HalfOfTheMessage,
    Sent::Message,
];

/// How an answer ends before its status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// The connection closes.
    Close,
    /// The server resets the stream of the request and keeps the connection.
    Reset(Reason),
    /// The server tells that it ends the connection, and closes it.
    GoAway(Reason),
    /// The stream ends without a status, as from a proxy that cut the answer.
    Truncate,
}

/// An answer that no correct server gives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Broken {
    Ends(Sent, End),
    /// An HTTP status without a gRPC status.
    Http(u16),
    /// A correct answer with this value of the header `grpc-encoding`.
    Encoded(&'static str),
    /// A message whose length is above the limit of the client.
    TooLong,
    /// A message that does not decode.
    Garbage,
    /// These frames.
    Script(Box<Script>),
}

/// What a server does with one request.
#[derive(Clone, Debug)]
pub enum Act {
    /// Write the block of a sequence call, and answer as the leader of `epoch`.
    Serves { epoch: u64 },
    /// Refuse as a server that does not lead, and name the leader.
    Names { peer: usize, epoch: Option<u64> },
    /// Refuse as a server that does not lead and knows no leader.
    KnowsNoLeader,
    /// Answer with an error before anything is written.
    Fails(Code),
    /// Write the block of a sequence call, and answer with an error.
    WritesAndFails(Code),
    /// Write the block of a sequence call, and give a broken answer.
    WritesAndBreaks(Broken),
    /// Give a broken answer before anything is written.
    Breaks(Broken),
    /// Wait for the gate, and act then.
    Waits(Gate, Box<Act>),
    /// Act, but only the next `after` bytes of the connection arrive.
    IsCut {
        after: usize,
        rest: Rest,
        act: Box<Act>,
    },
}

#[derive(Default)]
struct Peer {
    /// The acts for the next requests, before `rest`.
    next: VecDeque<Act>,
    rest: Option<Act>,
}

pub struct Peers {
    peers: [Mutex<Peer>; PEERS],
    is_in_memory: bool,
    /// The servers in the order of the complete requests that they got.
    asked: watch::Sender<Vec<usize>>,
    /// Number of written blocks for each key.
    writes: Mutex<BTreeMap<String, usize>>,
    /// Number of connections to each server.
    connections: [AtomicUsize; PEERS],
    /// The bytes that a server wrote since the last [`Act::IsCut`].
    offered: Arc<AtomicUsize>,
}

impl Peers {
    /// Servers that know no leader, in a simulated network.
    pub fn new() -> Arc<Self> {
        Self::in_network(false)
    }

    /// Servers that know no leader. A message takes no time, so only the waits of a client move the
    /// clock, and a call without a wait never comes to its limit.
    pub fn in_memory() -> Arc<Self> {
        Self::in_network(true)
    }

    fn in_network(is_in_memory: bool) -> Arc<Self> {
        Arc::new(Self {
            peers: Default::default(),
            is_in_memory,
            asked: watch::Sender::new(Vec::new()),
            writes: Mutex::default(),
            connections: Default::default(),
            offered: Arc::default(),
        })
    }

    /// Set the act for each request to `peer` that has no act of its own.
    pub fn set(&self, peer: usize, act: Act) {
        self.peers[peer].lock().unwrap().rest = Some(act);
    }

    /// Set the act for the next request to `peer`. A second call sets the act of the request after
    /// that one.
    pub fn next(&self, peer: usize, act: Act) {
        self.peers[peer].lock().unwrap().next.push_back(act);
    }

    /// Let `leader` serve `epoch` and let the first `count` servers name it.
    pub fn elect(&self, leader: usize, epoch: u64, count: usize) {
        for peer in 0..count {
            self.set(
                peer,
                Act::Names {
                    peer: leader,
                    epoch: Some(epoch),
                },
            );
        }
        self.set(leader, Act::Serves { epoch });
    }

    pub fn asked(&self) -> Vec<usize> {
        self.asked.borrow().clone()
    }

    pub fn asked_at(&self, peer: usize) -> usize {
        self.asked.borrow().iter().filter(|at| **at == peer).count()
    }

    /// Wait until the servers got `count` requests together.
    pub async fn wait_until_asked_in_total(&self, count: usize) {
        let mut asked = self.asked.subscribe();
        let is_reached = asked.wait_for(|asked| asked.len() >= count).await;
        drop(is_reached.expect("the servers run"));
    }

    /// Wait until `peer` got `count` requests.
    pub async fn wait_until_asked(&self, peer: usize, count: usize) {
        let mut asked = self.asked.subscribe();
        asked
            .wait_for(|asked| asked.iter().filter(|at| **at == peer).count() >= count)
            .await
            .expect("the servers run");
    }

    pub fn writes(&self, key: &str) -> usize {
        self.writes.lock().unwrap().get(key).copied().unwrap_or(0)
    }

    pub fn connections(&self, peer: usize) -> usize {
        self.connections[peer].load(Ordering::SeqCst)
    }

    /// The bytes that a server wrote since the last [`Act::IsCut`], with the ones that were lost.
    pub fn offered(&self) -> usize {
        self.offered.load(Ordering::SeqCst)
    }

    /// Run `test` as a client of the servers.
    pub fn run<F>(self: &Arc<Self>, test: impl FnOnce(Arc<Self>) -> F)
    where
        F: Future<Output = ()> + 'static,
    {
        let test = test(Arc::clone(self));
        if self.is_in_memory {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .expect("build the runtime");
            return LocalSet::new().block_on(&runtime, test);
        }
        let mut sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_secs(300))
            .max_message_latency(Duration::from_millis(5))
            .tcp_capacity(1_024)
            .build();
        let servers = Arc::clone(self);
        sim.host(HOST, move || {
            let servers = Arc::clone(&servers);
            async move {
                let mut tasks = JoinSet::new();
                for peer in 0..PEERS {
                    tasks.spawn(Arc::clone(&servers).listen(peer));
                }
                std::future::pending().await
            }
        });
        sim.client("client", async move {
            // The listeners open in the first ticks.
            tokio::time::sleep(TICKS).await;
            test.await;
            Ok(())
        });
        sim.run().expect("the simulation ends");
    }

    /// A client that knows `known`. The connection is open before a request leaves the client.
    pub async fn client(self: &Arc<Self>, known: &[usize]) -> Client {
        let policy = RetryPolicy::default();
        let limit = policy.per_attempt_deadline;
        self.client_with(known, policy, limit).await
    }

    /// As [`Self::client`], and `limit` is the limit of the transport for a dial and for a call.
    pub async fn client_with(
        self: &Arc<Self>,
        known: &[usize],
        policy: RetryPolicy,
        limit: Duration,
    ) -> Client {
        let peers = Arc::clone(self);
        ClientBuilder::endpoints(known.iter().copied().map(endpoint).collect())
            .retry_policy(policy)
            .channel_connector(move |target: &str| {
                let (peers, target) = (Arc::clone(&peers), target.to_owned());
                async move {
                    let channel = if peers.is_in_memory {
                        peers.connect(target, limit).await
                    } else {
                        sim_connect(&target, limit).await
                    };
                    channel.map_err(Into::into)
                }
            })
            .build()
            .await
            .expect("build the client")
    }

    /// Dial `target` in memory. The runtime of the test owns the task of the server, and ends it.
    async fn connect(
        self: Arc<Self>,
        target: String,
        limit: Duration,
    ) -> Result<Channel, tonic::transport::Error> {
        let peer = (0..PEERS).find(|peer| endpoint(*peer) == target);
        let dial = tower::service_fn(move |_: http::Uri| {
            let peers = Arc::clone(&self);
            async move {
                let peer = peer.ok_or(io::ErrorKind::ConnectionRefused)?;
                let (client, server) = tokio::io::duplex(1 << 20);
                tokio::spawn(peers.connection(peer, server));
                Ok::<_, io::Error>(TokioIo::new(client))
            }
        });
        Endpoint::new(format!("http://{target}"))?
            .connect_timeout(limit)
            .timeout(limit)
            .connect_with_connector(dial)
            .await
    }

    async fn listen(self: Arc<Self>, peer: usize) {
        let listener = TcpListener::bind(("0.0.0.0", port(peer))).await;
        let listener = listener.expect("bind");
        let mut connections = JoinSet::new();
        loop {
            let (socket, _) = listener.accept().await.expect("accept");
            connections.spawn(Arc::clone(&self).connection(peer, socket));
        }
    }

    async fn connection(
        self: Arc<Self>,
        peer: usize,
        socket: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
    ) {
        self.connections[peer].fetch_add(1, Ordering::SeqCst);
        let valve = Valve::new(&self.offered);
        let pipe = Pipe {
            socket,
            valve: valve.clone(),
        };
        let Ok(mut connection) = h2::server::handshake(pipe).await else {
            return;
        };
        let (end, mut ended) = mpsc::unbounded_channel();
        let mut answers = JoinSet::new();
        loop {
            tokio::select! {
                request = connection.accept() => {
                    let Some(Ok((request, respond))) = request else { return };
                    let line = Line { valve: valve.clone(), end: end.clone() };
                    answers.spawn(Arc::clone(&self).answer(peer, request, respond, line));
                }
                Some(reason) = ended.recv() => {
                    if let Some(reason) = reason {
                        connection.abrupt_shutdown(reason);
                        let _ = poll_fn(|cx| connection.poll_closed(cx)).await;
                    }
                    return;
                }
            }
        }
    }

    /// Read one complete request, and do what the test set.
    async fn answer(
        self: Arc<Self>,
        peer: usize,
        request: http::Request<h2::RecvStream>,
        mut respond: SendResponse<Bytes>,
        line: Line,
    ) {
        let method = request.uri().path().rsplit('/').next().unwrap_or_default();
        let method = method.to_owned();
        let mut body = request.into_body();
        let mut bytes = Vec::new();
        while let Some(Ok(part)) = body.data().await {
            let _ = body.flow_control().release_capacity(part.len());
            bytes.extend_from_slice(&part);
        }
        self.asked.send_modify(|asked| asked.push(peer));
        // A gRPC message has five bytes before it.
        let request = bytes.split_off(5);

        let mut act = {
            let mut peer = self.peers[peer].lock().unwrap();
            let next = peer.next.pop_front();
            next.or_else(|| peer.rest.clone())
                .unwrap_or(Act::KnowsNoLeader)
        };
        loop {
            act = match act {
                Act::Waits(gate, then) => {
                    gate.is_open().await;
                    *then
                }
                Act::IsCut { after, rest, act } => {
                    line.valve.cut(after, rest);
                    *act
                }
                act => break self.act(act, &method, &request, &mut respond, line).await,
            };
        }
    }

    /// Do `act`, which has no condition.
    async fn act(
        &self,
        act: Act,
        method: &str,
        request: &[u8],
        respond: &mut SendResponse<Bytes>,
        line: Line,
    ) {
        let is_write = matches!(
            act,
            Act::Serves { .. } | Act::WritesAndFails(_) | Act::WritesAndBreaks(_)
        );
        if is_write && let Some(key) = sequence_key(method, request) {
            *self.writes.lock().unwrap().entry(key).or_default() += 1;
        }
        let refusal = match act {
            Act::Serves { epoch } => {
                return Script::answer().play(framed(&message(method, request, epoch)), respond);
            }
            Act::WritesAndBreaks(broken) | Act::Breaks(broken) => {
                let answer = framed(&message(method, request, 1));
                return break_answer(broken, answer, respond, line).await;
            }
            Act::Names { peer, epoch } => refusal(peer, epoch),
            Act::KnowsNoLeader => hint(&LeaderHint {
                leader_endpoint: None,
                leader_epoch: None,
            }),
            Act::Fails(code) | Act::WritesAndFails(code) => status(code),
            Act::Waits(..) | Act::IsCut { .. } => unreachable!("the caller takes these"),
        };
        // This is how each gRPC server, and each interceptor of one, sends an error.
        Script::error(refusal).play(Vec::new(), respond);
    }
}

/// What an answer can do to its connection.
struct Line {
    valve: Valve,
    /// A message ends the connection, with this reason in a GOAWAY frame.
    end: mpsc::UnboundedSender<Option<Reason>>,
}

async fn break_answer(
    broken: Broken,
    answer: Vec<u8>,
    respond: &mut SendResponse<Bytes>,
    line: Line,
) {
    let (sent, how) = match broken {
        Broken::Ends(sent, how) => (sent, how),
        Broken::Http(http) => {
            let page = Script::page(http, 0).with_content(Content::Nothing);
            return page.play(answer, respond);
        }
        Broken::Encoded(encoding) => {
            let encoded = Script::answer().with_header("grpc-encoding", encoding);
            return encoded.play(answer, respond);
        }
        Broken::TooLong => {
            let mut header = vec![0];
            header.extend_from_slice(&(64_u32 << 20).to_be_bytes());
            return Script::answer().play(header, respond);
        }
        Broken::Garbage => return Script::answer().play(framed(&[0xff; 9]), respond),
        Broken::Script(script) => return script.play(answer, respond),
    };
    let part = match sent {
        Sent::Nothing | Sent::Headers => 0,
        Sent::HalfOfTheMessage => answer.len() / 2,
        Sent::Message => answer.len(),
    };
    let mut stream = None;
    if sent != Sent::Nothing {
        let mut body = respond
            .send_response(headers(), false)
            .expect("send the headers");
        if part > 0 {
            let _ = body.send_data(Bytes::copy_from_slice(&answer[..part]), false);
        }
        stream = Some(body);
        // The frames leave before the end.
        tokio::time::sleep(TICKS).await;
    }
    match how {
        End::Close => drop(line.end.send(None)),
        End::GoAway(reason) => drop(line.end.send(Some(reason))),
        End::Reset(reason) => match &mut stream {
            Some(body) => body.send_reset(reason),
            None => respond.send_reset(reason),
        },
        End::Truncate => match &mut stream {
            Some(body) => drop(body.send_data(Bytes::new(), true)),
            None => drop(respond.send_response(headers(), true)),
        },
    }
    // The drop of a stream resets it, so keep it until the client saw the end.
    tokio::time::sleep(TICKS).await;
}

fn headers() -> http::Response<()> {
    let response = http::Response::builder().header("content-type", "application/grpc");
    response.body(()).expect("a response")
}

fn framed(message: &[u8]) -> Vec<u8> {
    let mut frame = vec![0];
    frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
    frame.extend_from_slice(message);
    frame
}

fn sequence_key(method: &str, request: &[u8]) -> Option<String> {
    match method {
        "GetSeq" => Some(GetSeqRequest::decode(request).expect("a request").key),
        "GetSeqBatch" => {
            let batch = GetSeqBatchRequest::decode(request).expect("a request");
            batch.entries.into_iter().next().map(|entry| entry.key)
        }
        _ => None,
    }
}

/// The correct answer of the leader of `epoch`.
fn message(method: &str, request: &[u8], epoch: u64) -> Vec<u8> {
    let wire = Some(EpochWire { hi: 0, lo: epoch });
    match method {
        "GetTs" => GetTsResponse {
            physical_ms: 1_800_000_000_000,
            logical_start: 0,
            count: GetTsRequest::decode(request).expect("a request").count,
            epoch_hi: 0,
            epoch_lo: epoch,
        }
        .encode_to_vec(),
        "GetSeq" => {
            let GetSeqRequest { key, count } = GetSeqRequest::decode(request).expect("a request");
            GetSeqResponse {
                key,
                start: 1,
                count,
                epoch: wire,
            }
            .encode_to_vec()
        }
        "GetSeqBatch" => {
            let batch = GetSeqBatchRequest::decode(request).expect("a request");
            let grant = |SeqRequestEntry { key, count }| SeqGrantEntry {
                key,
                start: 1,
                count,
            };
            GetSeqBatchResponse {
                grants: batch.entries.into_iter().map(grant).collect(),
                epoch: wire,
            }
            .encode_to_vec()
        }
        "GetCurrentMaxSafe" => GetCurrentMaxSafeResponse {
            max_safe_physical_ms: 1,
            epoch_hi: 0,
            epoch_lo: epoch,
        }
        .encode_to_vec(),
        "RenewLease" => RenewLeaseResponse {
            ts_upper_bound: 1,
            expires_at_ms: 1,
            epoch: wire,
        }
        .encode_to_vec(),
        other => panic!("no test lets a leader serve {other}"),
    }
}

pub fn refusal(leader: usize, epoch: Option<u64>) -> Status {
    hint(&LeaderHint {
        leader_endpoint: Some(endpoint(leader)),
        leader_epoch: epoch.map(|lo| EpochWire { hi: 0, lo }),
    })
}

pub fn hint(hint: &LeaderHint) -> Status {
    let mut status = Status::failed_precondition("not leader");
    let key = BinaryMetadataKey::from_bytes(LEADER_HINT_TRAILER_KEY.as_bytes()).expect("a key");
    let value = BinaryMetadataValue::from_bytes(&hint.encode_to_vec());
    status.metadata_mut().insert_bin(key, value);
    status
}

fn port(peer: usize) -> u16 {
    7_000 + peer as u16
}

pub fn endpoint(peer: usize) -> String {
    format!("{HOST}:{}", port(peer))
}
