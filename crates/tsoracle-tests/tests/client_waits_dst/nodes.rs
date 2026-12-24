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

//! Three scripted servers behind connections that a test can end. A test sets what each server does
//! with a request, and reads which request reached which server and when.

use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use prost::Message;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tonic::metadata::{BinaryMetadataKey, BinaryMetadataValue};
use tonic::service::Routes;
use tonic::{Code, Request, Response, Status};
use tsoracle_client::{Client, ClientBuilder, ClientError, RetryPolicy};
use tsoracle_proto::v1::tso_service_server::{TsoService, TsoServiceServer};
use tsoracle_proto::v1::*;
use tsoracle_server_testkit::{serve, sim_channel, sim_connect};
use turmoil::net::{TcpListener, TcpStream};

const HOST: &str = "cluster";

/// The servers. A test uses these numbers.
pub const NODES: [usize; 3] = [0, 1, 2];

/// Default of `RetryPolicy::overall_deadline`.
pub const CALL_LIMIT: Duration = Duration::from_secs(10);

/// Tolerance of a virtual time: some ticks of the simulation and the way of a message.
pub const TICKS: Duration = Duration::from_millis(50);

/// The leader hint of a refusal.
#[derive(Clone, Copy, Debug)]
pub enum Trailer {
    /// No trailer.
    Absent,
    /// A trailer that names no leader.
    Unnamed { epoch: Option<u64> },
    /// A trailer that names the leader.
    Names { node: usize, epoch: Option<u64> },
    /// Bytes that are not a hint.
    Malformed,
}

/// What a server does with a request.
#[derive(Clone, Copy, Debug)]
pub enum Answer {
    /// Answer as the leader of `epoch`. A sequence call persists its block.
    Serves { epoch: u64 },
    /// Refuse as a node that does not lead.
    Refuses(Trailer),
    /// Take the request and give no answer.
    Holds,
    /// Persist the block of a sequence call, and then give no answer.
    PersistsAndHolds,
    /// Persist the block of a sequence call, and then answer with an error.
    PersistsAndFails(Code),
    /// Answer with an error, and change nothing.
    Fails(Code),
}

/// The way to a server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Link {
    Open,
    /// Each connection ends, and a dial is refused, as after the end of a process.
    Closed,
    /// Connections stay open and a dial works, but no byte arrives.
    Silent,
}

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

impl Call {
    /// Call `client` for one value.
    pub async fn send(self, client: &Client) -> Result<(), ClientError> {
        match self {
            Self::GetTs => client.get_ts().await.map(drop),
            Self::GetSeq => client.get_seq("key", 1).await.map(drop),
            Self::GetSeqBatch => client.get_seq_batch(&[("key", 1)]).await.map(drop),
        }
    }
}

/// One request that reached a server.
#[derive(Clone, Copy, Debug)]
pub struct Arrival {
    pub at: Duration,
    pub node: usize,
}

struct Node {
    answer: watch::Sender<Answer>,
    link: watch::Sender<Link>,
    /// Changes when each open connection of the server must end.
    cuts: watch::Sender<u64>,
    persisted: AtomicU64,
    dials: AtomicUsize,
}

pub struct Nodes {
    nodes: [Node; 3],
    arrivals: watch::Sender<Vec<Arrival>>,
}

impl Nodes {
    /// Servers that know no leader.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            nodes: NODES.map(|_| Node {
                answer: watch::Sender::new(Answer::Refuses(Trailer::Absent)),
                link: watch::Sender::new(Link::Open),
                cuts: watch::Sender::new(0),
                persisted: AtomicU64::new(0),
                dials: AtomicUsize::new(0),
            }),
            arrivals: watch::Sender::new(Vec::new()),
        })
    }

    pub fn set(&self, node: usize, answer: Answer) {
        self.nodes[node].answer.send_replace(answer);
    }

    /// Let `leader` serve `epoch` and let the other servers name it.
    pub fn elect(&self, leader: usize, epoch: u64) {
        for node in NODES {
            self.set(
                node,
                if node == leader {
                    Answer::Serves { epoch }
                } else {
                    Answer::Refuses(Trailer::Names {
                        node: leader,
                        epoch: Some(epoch),
                    })
                },
            );
        }
    }

    pub fn link(&self, node: usize, link: Link) {
        self.nodes[node].link.send_replace(link);
    }

    /// End each open connection of `node`. The server takes new ones.
    pub fn cut(&self, node: usize) {
        self.nodes[node].cuts.send_modify(|cuts| *cuts += 1);
    }

    pub fn arrivals(&self) -> Vec<Arrival> {
        self.arrivals.borrow().clone()
    }

    /// Number of requests that reached `node`.
    pub fn arrivals_at(&self, node: usize) -> usize {
        let arrivals = self.arrivals.borrow();
        arrivals.iter().filter(|seen| seen.node == node).count()
    }

    /// Wait until `count` requests reached `node`.
    pub async fn wait_for_arrivals(&self, node: usize, count: usize) {
        let reached = |seen: &Vec<Arrival>| {
            seen.iter().filter(|arrival| arrival.node == node).count() >= count
        };
        let mut arrivals = self.arrivals.subscribe();
        arrivals.wait_for(reached).await.expect("the servers run");
    }

    /// Number of dials to `node`.
    pub fn dials(&self, node: usize) -> usize {
        self.nodes[node].dials.load(Ordering::SeqCst)
    }

    /// Number of sequence calls whose blocks the servers persisted.
    pub fn persisted(&self) -> u64 {
        let persisted = |node: &Node| node.persisted.load(Ordering::SeqCst);
        self.nodes.iter().map(persisted).sum()
    }

    /// Run `test` as a client of the servers.
    pub fn run<F>(self: &Arc<Self>, test: impl FnOnce(Arc<Self>) -> F)
    where
        F: Future<Output = ()> + 'static,
    {
        let mut sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_secs(120))
            .max_message_latency(Duration::from_millis(5))
            .tcp_capacity(1_024)
            .build();
        let servers = Arc::clone(self);
        sim.host(HOST, move || Arc::clone(&servers).serve_all());
        let test = test(Arc::clone(self));
        sim.client("client", async move {
            // The listeners open in the first ticks.
            tokio::time::sleep(TICKS).await;
            test.await;
            Ok(())
        });
        sim.run().expect("the simulation ends");
    }

    async fn serve_all(self: Arc<Self>) -> turmoil::Result {
        let mut tasks = JoinSet::new();
        for node in NODES {
            let routes = Routes::new(TsoServiceServer::new(Script {
                node,
                nodes: Arc::clone(&self),
            }));
            tasks.spawn(async move { serve(routes, inner_port(node)).await.expect("listen") });
            tasks.spawn(Arc::clone(&self).forward_to(node));
        }
        pending().await
    }

    /// Accept the connections of clients to `node` and forward them while its link allows it.
    async fn forward_to(self: Arc<Self>, node: usize) {
        let Node { link, cuts, .. } = &self.nodes[node];
        let (mut link, mut cuts) = (link.subscribe(), cuts.subscribe());
        loop {
            let is_reachable = |link: &Link| *link != Link::Closed;
            link.wait_for(is_reachable).await.expect("the servers run");
            let listener = TcpListener::bind(("0.0.0.0", port(node)))
                .await
                .expect("bind");
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (inbound, _) = accepted.expect("accept");
                        let link = self.nodes[node].link.subscribe();
                        connections.spawn(forward(inbound, node, link));
                    }
                    () = reaches(&mut link, Link::Closed) => break,
                    _ = cuts.changed() => connections.shutdown().await,
                }
            }
        }
    }
}

async fn reaches(link: &mut watch::Receiver<Link>, state: Link) {
    let _ = link.wait_for(|link| *link == state).await;
}

async fn forward(mut inbound: TcpStream, node: usize, mut link: watch::Receiver<Link>) {
    let address = ("127.0.0.1", inner_port(node));
    let mut outbound = TcpStream::connect(address).await.expect("dial the server");
    loop {
        tokio::select! {
            _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => return,
            () = reaches(&mut link, Link::Silent) => {}
        }
        let _ = link.wait_for(|link| *link != Link::Silent).await.map(drop);
    }
}

fn port(node: usize) -> u16 {
    7_000 + node as u16
}

fn inner_port(node: usize) -> u16 {
    8_000 + node as u16
}

pub fn endpoint(node: usize) -> String {
    format!("{HOST}:{}", port(node))
}

/// How a client gets a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dial {
    /// The first request dials. A refused dial is then `UNAVAILABLE`.
    WithRequest,
    /// The connection is open before the first request. A refused dial is then known to be before
    /// the request.
    BeforeRequest,
}

impl Nodes {
    /// A client that knows `known` and uses the default limits.
    pub async fn client(self: &Arc<Self>, known: &[usize]) -> Client {
        self.client_with(known, RetryPolicy::default(), Dial::WithRequest)
            .await
    }

    pub async fn client_with(
        self: &Arc<Self>,
        known: &[usize],
        policy: RetryPolicy,
        dial: Dial,
    ) -> Client {
        let limit = policy.per_attempt_deadline;
        let nodes = Arc::clone(self);
        ClientBuilder::endpoints(known.iter().copied().map(endpoint).collect())
            .retry_policy(policy)
            .channel_connector(move |target: &str| {
                let target = target.to_owned();
                let node = NODES.into_iter().find(|node| endpoint(*node) == target);
                let node = node.expect("the client dials only the servers");
                nodes.nodes[node].dials.fetch_add(1, Ordering::SeqCst);
                async move {
                    match dial {
                        Dial::WithRequest => sim_channel(&target),
                        Dial::BeforeRequest => sim_connect(&target, limit).await,
                    }
                    .map_err(Into::into)
                }
            })
            .build()
            .await
            .expect("build the client")
    }
}

/// The service of one scripted server.
struct Script {
    node: usize,
    nodes: Arc<Nodes>,
}

impl Script {
    /// Record the request and do what the test set. Returns the epoch of a server that serves.
    async fn take(&self, call: Call) -> Result<EpochWire, Status> {
        let at = turmoil::sim_elapsed().expect("in a simulation");
        let node = self.node;
        self.nodes
            .arrivals
            .send_modify(|arrivals| arrivals.push(Arrival { at, node }));
        let persist = || {
            if call != Call::GetTs {
                self.nodes.nodes[node]
                    .persisted
                    .fetch_add(1, Ordering::SeqCst);
            }
        };
        let answer = *self.nodes.nodes[node].answer.borrow();
        match answer {
            Answer::Serves { epoch } => {
                persist();
                Ok(EpochWire { hi: 0, lo: epoch })
            }
            Answer::Refuses(trailer) => Err(refusal(trailer)),
            Answer::Holds => pending().await,
            Answer::PersistsAndHolds => {
                persist();
                pending().await
            }
            Answer::PersistsAndFails(code) => {
                persist();
                Err(Status::new(code, "after the persist"))
            }
            Answer::Fails(code) => Err(Status::new(code, "before the persist")),
        }
    }
}

fn refusal(trailer: Trailer) -> Status {
    let mut status = Status::failed_precondition("not leader");
    let wire = |epoch: Option<u64>| epoch.map(|lo| EpochWire { hi: 0, lo });
    let hint = match trailer {
        Trailer::Absent => return status,
        Trailer::Unnamed { epoch } => LeaderHint {
            leader_endpoint: None,
            leader_epoch: wire(epoch),
        }
        .encode_to_vec(),
        Trailer::Names { node, epoch } => LeaderHint {
            leader_endpoint: Some(endpoint(node)),
            leader_epoch: wire(epoch),
        }
        .encode_to_vec(),
        Trailer::Malformed => vec![0xff; 7],
    };
    let key = BinaryMetadataKey::from_bytes(LEADER_HINT_TRAILER_KEY.as_bytes()).expect("a key");
    let value = BinaryMetadataValue::from_bytes(&hint);
    status.metadata_mut().insert_bin(key, value);
    status
}

#[tonic::async_trait]
impl TsoService for Script {
    async fn get_ts(
        &self,
        request: Request<GetTsRequest>,
    ) -> Result<Response<GetTsResponse>, Status> {
        let epoch = self.take(Call::GetTs).await?;
        Ok(Response::new(GetTsResponse {
            physical_ms: 1_800_000_000_000,
            logical_start: 0,
            count: request.into_inner().count,
            epoch_hi: epoch.hi,
            epoch_lo: epoch.lo,
        }))
    }

    async fn get_seq(
        &self,
        request: Request<GetSeqRequest>,
    ) -> Result<Response<GetSeqResponse>, Status> {
        let epoch = self.take(Call::GetSeq).await?;
        let GetSeqRequest { key, count } = request.into_inner();
        Ok(Response::new(GetSeqResponse {
            key,
            start: 1,
            count,
            epoch: Some(epoch),
        }))
    }

    async fn get_seq_batch(
        &self,
        request: Request<GetSeqBatchRequest>,
    ) -> Result<Response<GetSeqBatchResponse>, Status> {
        let epoch = self.take(Call::GetSeqBatch).await?;
        let grant = |SeqRequestEntry { key, count }| SeqGrantEntry {
            key,
            start: 1,
            count,
        };
        Ok(Response::new(GetSeqBatchResponse {
            grants: request
                .into_inner()
                .entries
                .into_iter()
                .map(grant)
                .collect(),
            epoch: Some(epoch),
        }))
    }

    async fn get_current_max_safe(
        &self,
        _: Request<GetCurrentMaxSafeRequest>,
    ) -> Result<Response<GetCurrentMaxSafeResponse>, Status> {
        Err(Status::unimplemented("not a part of these tests"))
    }

    async fn acquire_lease(
        &self,
        _: Request<AcquireLeaseRequest>,
    ) -> Result<Response<AcquireLeaseResponse>, Status> {
        Err(Status::unimplemented("not a part of these tests"))
    }

    async fn renew_lease(
        &self,
        _: Request<RenewLeaseRequest>,
    ) -> Result<Response<RenewLeaseResponse>, Status> {
        Err(Status::unimplemented("not a part of these tests"))
    }

    async fn release_lease(
        &self,
        _: Request<ReleaseLeaseRequest>,
    ) -> Result<Response<ReleaseLeaseResponse>, Status> {
        Err(Status::unimplemented("not a part of these tests"))
    }

    async fn get_safe_frontier(
        &self,
        _: Request<GetSafeFrontierRequest>,
    ) -> Result<Response<GetSafeFrontierResponse>, Status> {
        Err(Status::unimplemented("not a part of these tests"))
    }
}
