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
//! Tests of the limits of a peer call: the dial, the connection and the snapshot stream.
//!
//! The peers are real loopback sockets, and most tests stop the clock of the runtime. The clock
//! then moves only when a test advances it, so no test waits for a limit in real time and a slow
//! machine cannot make a limit elapse. [`REAL_LIMIT`] only ends a test that would hang.

use std::cell::Cell;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use futures::stream::FuturesUnordered;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::ServerTlsConfig;

use super::peer_dial::*;
use super::peer_lookup::*;
use super::tls_tests::{mint, node_material};
use super::*;
use crate::peer_tls::PeerTlsMaterial;

mod stop;

/// Simulated time between two looks at a call.
const STEP: Duration = Duration::from_millis(50);

/// Simulated time after which a call has no limit. It is longer than each limit of the transport.
const NO_LIMIT: Duration = Duration::from_secs(120);

/// Real time after which a test that makes no progress fails.
const REAL_LIMIT: Duration = Duration::from_secs(60);

const HEARTBEAT: Duration = Duration::from_millis(250);

// ---------------------------------------------------------------------------
// Clock.
// ---------------------------------------------------------------------------

/// Keeps the clock of the runtime stopped. A stopped tokio clock normally jumps to the next timer
/// when the runtime is idle, and it does not see that socket data is on its way. It does not jump
/// while a blocking task runs, so this value holds one.
struct StoppedClock {
    _held: std::sync::mpsc::Sender<()>,
}

fn stop_clock() -> StoppedClock {
    let (held, dropped) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || dropped.recv());
    tokio::time::pause();
    StoppedClock { _held: held }
}

/// Gives the sockets some real time. The clock of the runtime does not move.
async fn real_pause() {
    tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_millis(5)))
        .await
        .unwrap();
}

/// Wait in real time until `condition` is true.
async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let begun = std::time::Instant::now();
    while !condition() {
        assert!(begun.elapsed() < REAL_LIMIT, "no progress: {what}");
        real_pause().await;
    }
}

/// Run `call` to its end. Before each step of the clock, the sockets get some real time. The clock
/// waits while `may_advance` is false, so a test can stop it until the network has done its part.
/// Returns the output and the simulated time.
async fn run_clock<T>(
    call: impl Future<Output = T>,
    step: Duration,
    may_advance: impl Fn() -> bool,
) -> (T, Duration) {
    let from = Instant::now();
    let mut progress = std::time::Instant::now();
    let mut call = pin!(call);
    loop {
        // Not biased: a call that is always ready must not hide the pause, or the test would hang.
        tokio::select! {
            output = &mut call => return (output, from.elapsed()),
            () = real_pause() => {}
        }
        if may_advance() {
            tokio::time::advance(step).await;
            progress = std::time::Instant::now();
        }
        assert!(progress.elapsed() < REAL_LIMIT, "no progress in the call");
        assert!(from.elapsed() < NO_LIMIT, "the call has no limit");
    }
}

/// Run `call` with the clock stopped. Only the network can end it, and not a limit.
async fn without_time<T>(call: impl Future<Output = T>) -> T {
    run_clock(call, Duration::ZERO, || false).await.0
}

fn assert_limit(took: Duration, limit: Duration) {
    assert!(
        limit <= took && took <= limit + 3 * STEP,
        "the call took {took:?}, its limit is {limit:?}"
    );
}

// ---------------------------------------------------------------------------
// Peers.
// ---------------------------------------------------------------------------

/// A listener with a full accept queue. The kernel drops each further SYN.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
struct SilentAddress {
    addr: SocketAddr,
    listener: TcpListener,
    queued: Vec<TcpStream>,
}

/// Call this before [`stop_clock`].
async fn silent_address(on: &str) -> SilentAddress {
    silent_listener(on, 0).await
}

/// Call this before [`stop_clock`].
async fn silent_listener(on: &str, backlog: u32) -> SilentAddress {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind(on.parse().unwrap()).unwrap();
    let addr = socket.local_addr().unwrap();
    let listener = socket.listen(backlog).unwrap();
    let mut queued = Vec::new();
    while let Ok(stream) = timeout(Duration::from_secs(3), TcpStream::connect(addr)).await {
        queued.push(stream.unwrap());
    }
    SilentAddress {
        addr,
        listener,
        queued,
    }
}

/// A peer that completes the TCP connect, reads and never answers. A TLS handshake with it hangs.
/// It runs as one task, whatever the number of connections.
struct TarPit {
    addr: SocketAddr,
    accepted: Arc<AtomicUsize>,
    /// Connections that sent at least one byte.
    greeted: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

async fn tar_pit() -> TarPit {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let greeted = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let count = accepted.clone();
    let counters = (greeted.clone(), closed.clone());
    tokio::spawn(async move {
        let mut connections = FuturesUnordered::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (mut stream, _) = accepted.unwrap();
                    count.fetch_add(1, Ordering::SeqCst);
                    let (greeted, closed) = counters.clone();
                    connections.push(async move {
                        let mut buffer = [0; 1024];
                        let mut first = true;
                        while matches!(stream.read(&mut buffer).await, Ok(count) if count > 0) {
                            if std::mem::take(&mut first) {
                                greeted.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        closed.fetch_add(1, Ordering::SeqCst);
                    });
                }
                Some(()) = connections.next() => {}
            }
        }
    });
    TarPit {
        addr,
        accepted,
        greeted,
        closed,
    }
}

impl TarPit {
    /// Connections that the client did not close.
    fn open(&self) -> usize {
        self.accepted.load(Ordering::SeqCst) - self.closed()
    }

    fn greeted(&self) -> usize {
        self.greeted.load(Ordering::SeqCst)
    }

    fn closed(&self) -> usize {
        self.closed.load(Ordering::SeqCst)
    }
}

/// A peer that answers appends and snapshots, but only while `answers` is true.
#[derive(Clone)]
struct Peer {
    calls: Arc<AtomicUsize>,
    snapshot_bytes: Arc<AtomicUsize>,
    answers: watch::Sender<bool>,
}

impl Peer {
    async fn serve(tls: Option<ServerTlsConfig>) -> (Self, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        (Self::serve_on(listener, tls), addr)
    }

    fn serve_on(listener: TcpListener, tls: Option<ServerTlsConfig>) -> Self {
        let peer = Peer {
            calls: Arc::new(AtomicUsize::new(0)),
            snapshot_bytes: Arc::new(AtomicUsize::new(0)),
            answers: watch::Sender::new(true),
        };
        let mut builder = tonic::transport::Server::builder();
        if let Some(tls) = tls {
            builder = builder.tls_config(tls).unwrap();
        }
        let router = builder.add_service(RaftPeerServiceServer::new(peer.clone()));
        tokio::spawn(router.serve_with_incoming(TcpListenerStream::new(listener)));
        peer
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    async fn answer(
        &self,
        payload: Vec<u8>,
    ) -> Result<tonic::Response<RaftMessage>, tonic::Status> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.answers
            .subscribe()
            .wait_for(|answers| *answers)
            .await
            .map_err(|_closed| tonic::Status::cancelled("the test ended"))?;
        Ok(tonic::Response::new(RaftMessage {
            payload,
            format_version: 0,
        }))
    }
}

#[tonic::async_trait]
impl RaftPeerService for Peer {
    async fn append_entries(
        &self,
        _: tonic::Request<RaftMessage>,
    ) -> Result<tonic::Response<RaftMessage>, tonic::Status> {
        self.answer(encode_append_reply(Ok(None)).unwrap()).await
    }

    async fn vote(
        &self,
        _: tonic::Request<RaftMessage>,
    ) -> Result<tonic::Response<RaftMessage>, tonic::Status> {
        let reply = VoteResponse::<TypeConfig>::new(leader_vote(), None, true);
        self.answer(postcard::to_stdvec(&reply).unwrap()).await
    }

    async fn transfer_leader(
        &self,
        _: tonic::Request<RaftMessage>,
    ) -> Result<tonic::Response<RaftMessage>, tonic::Status> {
        Err(tonic::Status::unimplemented("not used"))
    }

    async fn capabilities(
        &self,
        _: tonic::Request<RaftMessage>,
    ) -> Result<tonic::Response<RaftMessage>, tonic::Status> {
        Err(tonic::Status::unimplemented("not used"))
    }

    /// Reads the stream only when it may answer, so a held snapshot stays in the middle of its
    /// transfer if it is larger than the flow control window.
    async fn snapshot(
        &self,
        request: tonic::Request<tonic::Streaming<SnapshotChunk>>,
    ) -> Result<tonic::Response<RaftMessage>, tonic::Status> {
        let reply = self
            .answer(
                postcard::to_stdvec(&SnapshotResponse::<TypeConfig> {
                    vote: leader_vote(),
                })
                .unwrap(),
            )
            .await?;
        let assembled = reassemble_snapshot(request.into_inner(), MAX_SNAPSHOT_BYTES).await?;
        self.snapshot_bytes
            .fetch_add(assembled.data.len(), Ordering::SeqCst);
        Ok(reply)
    }
}

/// A TCP relay in front of a [`Peer`]. It can hold the bytes of each connection, which makes a
/// handshake slow, and it can stop all existing connections without a FIN or an RST.
struct Relay {
    addr: SocketAddr,
    accepted: Arc<AtomicUsize>,
    /// Connections that the client closed.
    closed: Arc<AtomicUsize>,
    greeted: Arc<AtomicUsize>,
    traffic: Arc<Traffic>,
    /// Connections with a smaller number are not held.
    open_below: watch::Sender<usize>,
    /// Connections with a smaller number are silent.
    silent_below: watch::Sender<usize>,
}

struct Traffic {
    /// Bytes that the client sent, and this number at the time of the last answer.
    sent: AtomicUsize,
    answered: AtomicUsize,
    last: StdMutex<std::time::Instant>,
}

impl Relay {
    async fn to(peer: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay = Relay {
            addr: listener.local_addr().unwrap(),
            accepted: Arc::new(AtomicUsize::new(0)),
            closed: Arc::new(AtomicUsize::new(0)),
            greeted: Arc::new(AtomicUsize::new(0)),
            traffic: Arc::new(Traffic {
                sent: AtomicUsize::new(0),
                answered: AtomicUsize::new(0),
                last: StdMutex::new(std::time::Instant::now()),
            }),
            open_below: watch::Sender::new(usize::MAX),
            silent_below: watch::Sender::new(0),
        };
        let accepted = relay.accepted.clone();
        let closed = relay.closed.clone();
        let greeted = relay.greeted.clone();
        let traffic = relay.traffic.clone();
        let open_below = relay.open_below.subscribe();
        let silent = relay.silent_below.subscribe();
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                let number = accepted.fetch_add(1, Ordering::SeqCst);
                let closed = closed.clone();
                let greeted = greeted.clone();
                let traffic = traffic.clone();
                let mut open_below = open_below.clone();
                let mut silent = silent.clone();
                tokio::spawn(async move {
                    client.readable().await.unwrap();
                    greeted.fetch_add(1, Ordering::SeqCst);
                    let mut held = Vec::new();
                    loop {
                        tokio::select! {
                            opened = open_below.wait_for(|below| number < *below) => {
                                if opened.is_err() {
                                    return;
                                }
                                break;
                            }
                            read = client.read_buf(&mut held) => {
                                if !matches!(read, Ok(count) if count > 0) {
                                    closed.fetch_add(1, Ordering::SeqCst);
                                    return;
                                }
                            }
                        }
                    }
                    let mut peer = TcpStream::connect(peer).await.unwrap();
                    peer.write_all(&held).await.unwrap();
                    let (mut from_client, mut to_client) = client.into_split();
                    let (mut from_peer, mut to_peer) = peer.into_split();
                    let up = relay_bytes(&mut from_client, &mut to_peer, |count| {
                        traffic.sent.fetch_add(count, Ordering::SeqCst);
                        *traffic.last.lock().unwrap() = std::time::Instant::now();
                    });
                    let down = relay_bytes(&mut from_peer, &mut to_client, |_count| {
                        let sent = traffic.sent.load(Ordering::SeqCst);
                        traffic.answered.store(sent, Ordering::SeqCst);
                    });
                    let is_silent = tokio::select! {
                        () = up => {
                            closed.fetch_add(1, Ordering::SeqCst);
                            false
                        }
                        () = down => false,
                        stopped = silent.wait_for(|below| number < *below) => stopped.is_ok(),
                    };
                    if is_silent {
                        // Keep both sockets open, so that no side sees the end.
                        std::future::pending::<()>().await;
                    }
                });
            }
        });
        relay
    }

    /// The number of connections on which the client sent its first bytes.
    fn greeted(&self) -> usize {
        self.greeted.load(Ordering::SeqCst)
    }

    /// The number of connections that the client did not close.
    fn open_connections(&self) -> usize {
        self.accepted.load(Ordering::SeqCst) - self.closed.load(Ordering::SeqCst)
    }

    /// Keep the bytes of each connection that is not open yet.
    fn hold(&self) {
        self.open_below(self.accepted.load(Ordering::SeqCst));
    }

    fn open(&self) {
        self.open_below(usize::MAX);
    }

    /// Pass the bytes of the connections with a smaller number. The first one has the number 0.
    fn open_below(&self, number: usize) {
        self.open_below.send_replace(number);
    }

    /// Stop each existing connection. A later connection works.
    fn silence(&self) {
        self.silent_below.send_replace(self.greeted());
    }

    /// False while an answer to the last bytes of the client can still be on its way. The peer does
    /// not answer all bytes, so this is true again after 2 s of real time.
    fn is_quiet(&self) -> bool {
        self.traffic.sent.load(Ordering::SeqCst) == self.traffic.answered.load(Ordering::SeqCst)
            || self.traffic.last.lock().unwrap().elapsed() > Duration::from_secs(2)
    }
}

async fn relay_bytes(
    from: &mut tokio::net::tcp::OwnedReadHalf,
    to: &mut tokio::net::tcp::OwnedWriteHalf,
    relayed: impl Fn(usize),
) {
    let mut buffer = vec![0; 64 * 1024];
    while let Ok(count) = from.read(&mut buffer).await {
        if count == 0 || to.write_all(&buffer[..count]).await.is_err() {
            return;
        }
        relayed(count);
    }
}

// ---------------------------------------------------------------------------
// Calls.
// ---------------------------------------------------------------------------

fn tls() -> PeerTlsMaterial {
    let dir = tempfile::tempdir().unwrap();
    node_material(&mint(), dir.path())
}

fn factory(tls: Option<ClientTlsConfig>) -> PeerFactory {
    PeerFactory::new(tls, Arc::new(|| BASELINE_WRITE_VERSION))
}

async fn network(factory: &mut PeerFactory, target: NodeId, addr: impl ToString) -> PeerNetwork {
    let node = Node {
        addr: addr.to_string(),
        service_endpoint: String::new(),
        admin_endpoint: String::new(),
    };
    factory.new_client(target, &node).await
}

/// A network with a pool of its own.
async fn lone_network(tls: Option<ClientTlsConfig>, addr: SocketAddr) -> PeerNetwork {
    network(&mut factory(tls), 2, addr).await
}

fn leader_vote() -> VoteOf<TypeConfig> {
    openraft::Vote::new_committed(2, 3)
}

async fn heartbeat(network: &mut PeerNetwork, ttl: Duration) -> Result<(), RPCError<TypeConfig>> {
    let request = AppendEntriesRequest {
        vote: leader_vote(),
        prev_log_id: None,
        leader_commit: None,
        entries: vec![],
    };
    let reply = RaftNetworkV2::append_entries(network, request, RPCOption::new(ttl)).await?;
    assert!(reply.is_ok(), "the peer accepts each append: {reply:?}");
    Ok(())
}

async fn vote(network: &mut PeerNetwork, ttl: Duration) -> Result<(), RPCError<TypeConfig>> {
    let request = VoteRequest::new(openraft::Vote::new(4, 1), None);
    let reply = RaftNetworkV2::vote(network, request, RPCOption::new(ttl)).await?;
    assert!(reply.vote_granted);
    Ok(())
}

async fn snapshot(
    network: &mut PeerNetwork,
    bytes: usize,
    cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
    let snapshot = openraft::storage::Snapshot {
        meta: Default::default(),
        snapshot: Cursor::new(vec![7; bytes]),
    };
    // The TTL of openraft is not a limit of the transfer.
    let option = RPCOption::new(Duration::from_millis(200));
    RaftNetworkV2::full_snapshot(network, leader_vote(), snapshot, cancel, option).await
}

fn never() -> futures::future::Pending<ReplicationClosed> {
    futures::future::pending()
}

/// Make `count` short calls that each start one more dial, while no dial connects. `reached` is the
/// number of dials that got to the point where they hang.
async fn hanging_dials(net: &mut PeerNetwork, count: usize, reached: impl Fn() -> usize) {
    let before = reached();
    for number in 1..=count {
        let may_advance = || reached() == before + number;
        let (result, _) = run_clock(heartbeat(net, HEARTBEAT), STEP, may_advance).await;
        assert_unreachable(result);
        tokio::time::advance(Duration::from_millis(900)).await;
    }
}

#[track_caller]
fn assert_unreachable<T: std::fmt::Debug>(result: Result<T, RPCError<TypeConfig>>) {
    assert!(
        matches!(result, Err(RPCError::Unreachable(_))),
        "{result:?}"
    );
}

#[track_caller]
fn assert_snapshot_unreachable(
    result: Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>>,
) {
    assert!(
        matches!(result, Err(StreamingError::Unreachable(_))),
        "{result:?}"
    );
}

fn alive_tasks() -> usize {
    tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
}

// ---------------------------------------------------------------------------
// The limit of each call.
// ---------------------------------------------------------------------------

/// Each call to an address that answers no SYN ends at its own limit. A call that can wait longer
/// ends when the connect attempt does, after [`PEER_CONNECT_TIMEOUT`].
#[tokio::test]
async fn each_call_to_an_address_that_answers_no_syn_ends_at_its_own_limit() {
    let silent = silent_address("127.0.0.1:0").await;
    let _clock = stop_clock();

    for (ttl, limit) in [
        (HEARTBEAT, HEARTBEAT),
        (Duration::from_secs(20), PEER_CONNECT_TIMEOUT),
    ] {
        let mut net = lone_network(None, silent.addr).await;
        let (result, took) = run_clock(heartbeat(&mut net, ttl), STEP, || true).await;
        assert_unreachable(result);
        assert_limit(took, limit);
    }

    let mut net = lone_network(None, silent.addr).await;
    let request = VoteRequest::new(openraft::Vote::new(2, 3), None);
    let option = RPCOption::new(Duration::from_millis(400));
    let call = RaftNetworkV2::vote(&mut net, request, option);
    let (result, took) = run_clock(call, STEP, || true).await;
    assert_unreachable(result);
    assert_limit(took, Duration::from_millis(400));

    let mut net = lone_network(None, silent.addr).await;
    let request = TransferLeaderRequest::new(leader_vote(), 2, None);
    let option = RPCOption::new(Duration::from_millis(300));
    let call = RaftNetworkV2::transfer_leader(&mut net, request, option);
    let (result, took) = run_clock(call, STEP, || true).await;
    assert_unreachable(result);
    assert_limit(took, Duration::from_millis(300));

    let net = lone_network(None, silent.addr).await;
    let call = net.capabilities(Duration::from_millis(600));
    let (result, took) = run_clock(call, STEP, || true).await;
    assert_unreachable(result);
    assert_limit(took, Duration::from_millis(600));

    let net = lone_network(None, silent.addr).await;
    let call = net.capabilities(CAPABILITY_QUERY_TIMEOUT);
    let (result, took) = run_clock(call, STEP, || true).await;
    assert_unreachable(result);
    assert_limit(took, PEER_CONNECT_TIMEOUT);

    let mut net = lone_network(None, silent.addr).await;
    let (result, took) = run_clock(snapshot(&mut net, 100, never()), STEP, || true).await;
    assert_snapshot_unreachable(result);
    assert_limit(took, PEER_CONNECT_TIMEOUT);
}

/// A TLS handshake that gets no answer does not end by itself. The calls end at their limits, and
/// each dial ends 30 s after its start, so the number of open sockets does not grow.
#[tokio::test]
async fn a_tls_handshake_without_an_answer_ends_at_the_dial_limit() {
    let tls = tls();
    let _clock = stop_clock();

    let pit = tar_pit().await;
    let net = lone_network(Some(tls.client.clone()), pit.addr).await;
    let call = net.capabilities(CAPABILITY_QUERY_TIMEOUT);
    let (result, took) = run_clock(call, STEP, || pit.greeted() >= 1).await;
    assert_unreachable(result);
    assert_limit(took, CAPABILITY_QUERY_TIMEOUT);

    let pit = tar_pit().await;
    let mut net = lone_network(Some(tls.client.clone()), pit.addr).await;
    let call = snapshot(&mut net, 100, never());
    let (result, took) = run_clock(call, STEP, || pit.greeted() >= 1).await;
    assert_snapshot_unreachable(result);
    assert_limit(took, SNAPSHOT_DIAL_TIMEOUT);

    let pit = tar_pit().await;
    let mut net = lone_network(Some(tls.client.clone()), pit.addr).await;
    let from = Instant::now();
    while from.elapsed() < Duration::from_secs(90) {
        // Each call starts one dial, at least 1150 ms after the one before it. That is 27 dials in
        // 30 s, and the last one to end can wait for the next call.
        hanging_dials(&mut net, 1, || pit.greeted()).await;
        wait_until("the end of the old dials", || pit.open() <= 28).await;
        assert!(
            pit.closed() == 0 || from.elapsed() >= Duration::from_secs(30),
            "a dial ended before its limit"
        );
    }
}

/// A snapshot waits [`SNAPSHOT_DIAL_TIMEOUT`] for a connection in total, also when it joins an
/// older dial and starts others beside it.
#[tokio::test]
async fn a_snapshot_that_joins_an_older_dial_has_one_limit_for_all_dials() {
    let tls = tls();
    let pit = tar_pit().await;
    let mut net = lone_network(Some(tls.client), pit.addr).await;
    let _clock = stop_clock();
    let from = Instant::now();
    let call = heartbeat(&mut net, HEARTBEAT);
    let (result, _) = run_clock(call, STEP, || pit.greeted() == 1).await;
    assert_unreachable(result);

    let call = snapshot(&mut net, 100, never());
    // The clock waits for the sockets: there is more than one dial for each second.
    let may_advance = || pit.greeted() as f64 >= from.elapsed().as_secs_f64();
    let (result, took) = run_clock(call, STEP, may_advance).await;
    assert_snapshot_unreachable(result);
    assert_limit(took, SNAPSHOT_DIAL_TIMEOUT);
    assert!(pit.greeted() >= 10, "the snapshot dials each 0.9 s");
}

/// A dial makes progress only while a call waits for it. When no call came for a long time, the
/// next one must not wait for the old dial.
#[tokio::test]
async fn a_dial_that_no_call_waited_for_does_not_stop_a_later_call() {
    let tls = tls();
    let pit = tar_pit().await;
    let mut net = lone_network(Some(tls.client), pit.addr).await;
    let _clock = stop_clock();
    let call = heartbeat(&mut net, HEARTBEAT);
    let (result, _) = run_clock(call, STEP, || pit.greeted() == 1).await;
    assert_unreachable(result);

    tokio::time::advance(Duration::from_secs(3600)).await;
    tokio::select! {
        result = heartbeat(&mut net, HEARTBEAT) => panic!("no peer answers: {result:?}"),
        () = wait_until("a new dial", || pit.greeted() == 2) => {}
    }
}

// ---------------------------------------------------------------------------
// The shared dial.
// ---------------------------------------------------------------------------

/// On a link with a handshake that takes longer than a heartbeat deadline, the heartbeats together
/// complete one dial.
#[tokio::test]
async fn a_dial_that_outlasts_its_call_is_continued_by_the_next_call() {
    let tls = tls();
    let (peer, addr) = Peer::serve(Some(tls.server)).await;
    let relay = Relay::to(addr).await;
    relay.hold();
    let mut net = lone_network(Some(tls.client), relay.addr).await;
    let _clock = stop_clock();

    for _ in 0..2 {
        let call = heartbeat(&mut net, HEARTBEAT);
        let (result, took) = run_clock(call, STEP, || relay.greeted() == 1).await;
        assert_unreachable(result);
        assert_limit(took, HEARTBEAT);
    }
    assert_eq!(peer.calls(), 0);

    relay.open();
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(peer.calls(), 1);
    assert_eq!(relay.greeted(), 1, "each heartbeat continued the same dial");
}

/// The same for a handshake of some seconds. The later calls start more dials, but the first one
/// stays and connects. The dials that lose leave no socket and no task.
#[tokio::test]
async fn a_slow_handshake_completes_although_later_dials_started() {
    let tls = tls();
    let (peer, addr) = Peer::serve(Some(tls.server)).await;
    let relay = Relay::to(addr).await;
    let mut factory = factory(Some(tls.client));
    let mut other = network(&mut factory, 3, relay.addr).await;
    let mut net = network(&mut factory, 2, relay.addr).await;
    let _clock = stop_clock();
    let before = alive_tasks();
    without_time(heartbeat(&mut other, HEARTBEAT))
        .await
        .unwrap();
    let of_one_connection = alive_tasks() - before;

    relay.hold();
    let from = Instant::now();
    hanging_dials(&mut net, 5, || relay.greeted() - 1).await;
    assert!(from.elapsed() > Duration::from_secs(5));
    assert_eq!(relay.open_connections(), 6);

    // Only the oldest dial of this peer can go on.
    relay.open_below(2);
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(peer.calls(), 2);
    wait_until("the end of the other dials", || {
        relay.open_connections() == 2
    })
    .await;
    wait_until("the end of their tasks", || {
        alive_tasks() <= before + 2 * of_one_connection
    })
    .await;
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(peer.calls(), 3);
}

/// Calls at one time share a dial, also when the call that started it stops before the others.
#[tokio::test]
async fn concurrent_calls_share_one_dial() {
    let tls = tls();
    let (peer, addr) = Peer::serve(Some(tls.server)).await;
    let relay = Relay::to(addr).await;
    relay.hold();
    let mut factory = factory(Some(tls.client));
    let mut first = network(&mut factory, 2, relay.addr).await;
    let mut others = Vec::new();
    for _ in 0..8 {
        others.push(network(&mut factory, 2, relay.addr).await);
    }
    let _clock = stop_clock();

    let stops_early = async {
        let result = heartbeat(&mut first, HEARTBEAT).await;
        relay.open();
        result
    };
    let stay = futures::future::join_all(
        others
            .iter_mut()
            .map(|net| heartbeat(net, Duration::from_secs(20))),
    );
    let calls = async { tokio::join!(stops_early, stay) };
    let may_advance = || relay.greeted() == 1 && *relay.open_below.borrow() == 0;
    let ((stopped, stayed), _) = run_clock(calls, STEP, may_advance).await;
    assert_unreachable(stopped);
    for result in stayed {
        result.unwrap();
    }
    assert_eq!(peer.calls(), 8);
    assert_eq!(relay.greeted(), 1);
}

/// An RPC that times out after it waited for the dial had the connection for a part of its
/// deadline only. That does not prove a dead connection, so the connection stays.
#[tokio::test]
async fn a_call_that_used_its_time_for_the_dial_keeps_the_connection() {
    let tls = tls();
    let (peer, addr) = Peer::serve(Some(tls.server)).await;
    peer.answers.send_replace(false);
    let relay = Relay::to(addr).await;
    relay.hold();
    let mut net = lone_network(Some(tls.client), relay.addr).await;
    let _clock = stop_clock();

    let used_by_the_dial = Cell::new(false);
    let may_advance = || {
        if !used_by_the_dial.get() {
            // The first step is for the dial. The next one waits until the peer has the call.
            used_by_the_dial.set(relay.greeted() == 1);
            return relay.greeted() == 1;
        }
        relay.open();
        peer.calls() == 1
    };
    let (result, took) = run_clock(heartbeat(&mut net, HEARTBEAT), STEP, may_advance).await;
    assert_unreachable(result);
    assert_limit(took, HEARTBEAT);

    let (before, _) = net.connected().await.expect("the first call connected");
    tokio::time::advance(Duration::from_secs(31)).await;
    let (after, _) = net
        .connected()
        .await
        .expect("the connection outlives its dial");
    assert!(after.dial.ptr_eq(&before.dial));
    peer.answers.send_replace(true);
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(relay.greeted(), 1, "the second call uses the connection");
}

/// A caller can finish polling a dial after it was evicted. Its success cannot change the pool.
#[tokio::test(start_paused = true)]
async fn an_evicted_dial_that_connects_keeps_the_new_dials_and_connection() {
    for connected in [false, true] {
        let net = lone_network(None, "127.0.0.1:1".parse().unwrap()).await;
        let key = net.pool_key();
        let client = PeerClient::new(
            tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy(),
        );
        let (finish, pending) = tokio::sync::oneshot::channel::<PeerClient>();
        let old = async { Ok(pending.await.unwrap()) }.boxed().shared();
        let mut peer = PeerDials::new(net.target);
        peer.add(old.clone());
        net.pool.lock().await.insert(key.clone(), peer);

        let mut call = pin!(net.client());
        assert!(futures::poll!(&mut call).is_pending());
        PooledDial {
            pool: net.pool.clone(),
            key: key.clone(),
            dial: old.clone(),
        }
        .evict()
        .await;
        assert!(net.pool.lock().await.is_empty());

        let mut peer = PeerDials::new(net.target);
        let newer: Vec<PeerDial> = if connected {
            let dial = futures::future::ready(Ok(client.clone())).boxed().shared();
            dial.clone().await.unwrap();
            vec![dial]
        } else {
            (0..2)
                .map(|_| futures::future::pending().boxed().shared())
                .collect()
        };
        for dial in &newer {
            peer.add(dial.clone());
        }
        net.pool.lock().await.insert(key.clone(), peer);

        finish.send(client).unwrap();
        let (entry, _) = call.await.unwrap();
        assert!(entry.dial.ptr_eq(&old));
        {
            let pool = net.pool.lock().await;
            let peer = &pool[&key];
            assert_eq!(peer.dial_count(), newer.len());
            assert!(newer.iter().all(|dial| peer.holds(dial)));
        }
        if connected {
            let (entry, _) = net.connected().await.expect("the new connection stays");
            assert!(entry.dial.ptr_eq(&newer[0]));
        }
    }
}

// ---------------------------------------------------------------------------
// A dial that fails.
// ---------------------------------------------------------------------------

/// A dial that fails is not kept: the next call dials again.
#[tokio::test]
async fn the_call_after_a_failed_dial_dials_again() {
    // A socket that is bound and does not listen refuses each connect.
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let mut net = lone_network(None, socket.local_addr().unwrap()).await;
    let _clock = stop_clock();
    assert_unreachable(without_time(heartbeat(&mut net, HEARTBEAT)).await);
    assert!(net.pool.lock().await.is_empty());

    let peer = Peer::serve_on(socket.listen(16).unwrap(), None);
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(peer.calls(), 1);
}

/// A call that joined a dial of a different call does not fail with it: it dials again. The calls
/// that joined share the new dial, so none of them removes it from the pool.
#[tokio::test]
async fn calls_that_joined_a_failed_dial_share_a_new_one() {
    let (_peer, addr) = Peer::serve(None).await;
    let relay = Relay::to(addr).await;
    let mut factory = factory(None);
    let mut nets = Vec::new();
    for _ in 0..4 {
        nets.push(network(&mut factory, 2, relay.addr).await);
    }
    let (fail, failed) = tokio::sync::oneshot::channel::<()>();
    let old: PeerDial = async move {
        let _ = failed.await;
        Err(timed_out("old dial", Duration::ZERO))
    }
    .boxed()
    .shared();
    let key = nets[0].pool_key();
    // Stop the clock first, or the old dial can already be so old that the calls start a new one.
    let _clock = stop_clock();
    let mut dials = PeerDials::new(2);
    dials.add(old);
    factory.pool.lock().await.insert(key, dials);

    let mut calls = pin!(futures::future::join_all(
        nets.iter_mut().map(|net| heartbeat(net, HEARTBEAT))
    ));
    tokio::select! {
        biased;
        results = &mut calls => panic!("the old dial did not end: {results:?}"),
        () = real_pause() => {}
    }
    fail.send(()).unwrap();
    for result in without_time(calls).await {
        result.unwrap();
    }
    assert_eq!(relay.greeted(), 1);
}

/// A peer that restarts can come back with a new address behind the same name. The first dial still
/// goes to the old address, which answers no SYN. The dial after it resolves the name again.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_peer_with_a_new_address_is_reached_by_the_dial_after_the_failed_one() {
    let old = silent_address("127.0.0.2:0").await;
    let port = old.addr.port();
    let listener = TcpListener::bind(("127.0.0.3", port)).await.unwrap();
    let peer = Peer::serve_on(listener, None);
    let addr = format!("{}:{port}", moving_name::NAME);
    let mut net = network(&mut factory(None), 2, addr).await;
    let _clock = stop_clock();

    moving_name::point_to("127.0.0.2");
    let from = Instant::now();
    let call = heartbeat(&mut net, HEARTBEAT);
    let (result, _) = run_clock(call, STEP, || moving_name::lookups() == 1).await;
    assert_unreachable(result);

    moving_name::point_to("127.0.0.3");
    loop {
        // After the second lookup the clock stops, so the new dial has all the time it needs.
        let call = heartbeat(&mut net, HEARTBEAT);
        let (result, _) = run_clock(call, STEP, || moving_name::lookups() == 1).await;
        if result.is_ok() {
            break;
        }
        assert_unreachable(result);
        assert!(
            from.elapsed() < PEER_CONNECT_TIMEOUT + Duration::from_secs(4),
            "no dial went to the new address"
        );
    }
    assert_eq!(moving_name::lookups(), 2);
    assert_eq!(peer.calls(), 1);
}

/// A host name that a test can point to a different address, without a name server.
///
/// The name lookup of the dial ends in the C function `getaddrinfo`. The definition here is in the
/// test binary, so the linker prefers it to the one of the C library. It passes each other name on.
#[cfg(target_os = "linux")]
mod moving_name {
    use std::ffi::{CStr, CString, c_char, c_int, c_void};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub(super) const NAME: &str = "moving-peer.test";

    static ADDRESS: Mutex<Option<CString>> = Mutex::new(None);
    static LOOKUPS: AtomicUsize = AtomicUsize::new(0);

    pub(super) fn point_to(address: &str) {
        *ADDRESS.lock().unwrap() = Some(CString::new(address).unwrap());
    }

    /// The number of lookups of [`NAME`] that are complete.
    pub(super) fn lookups() -> usize {
        LOOKUPS.load(Ordering::SeqCst)
    }

    type GetAddrInfo = unsafe extern "C" fn(
        *const c_char,
        *const c_char,
        *const c_void,
        *mut *mut c_void,
    ) -> c_int;

    unsafe extern "C" {
        fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    }

    /// `RTLD_NEXT` of glibc and musl.
    const NEXT_LIBRARY: *mut c_void = -1_isize as *mut c_void;

    // SAFETY: the signature is the one of the C library, with opaque pointers for the two structs
    // that this function only passes on.
    #[unsafe(no_mangle)]
    unsafe extern "C" fn getaddrinfo(
        node: *const c_char,
        service: *const c_char,
        hints: *const c_void,
        result: *mut *mut c_void,
    ) -> c_int {
        // SAFETY: both arguments are valid for `dlsym`.
        let next = unsafe { dlsym(NEXT_LIBRARY, c"getaddrinfo".as_ptr()) };
        assert!(!next.is_null(), "the C library has no getaddrinfo");
        // SAFETY: the symbol has this type in each C library.
        let next = unsafe { std::mem::transmute::<*mut c_void, GetAddrInfo>(next) };
        // SAFETY: the caller gives a null pointer or a C string.
        let is_moving_name =
            !node.is_null() && unsafe { CStr::from_ptr(node) }.to_bytes() == NAME.as_bytes();
        if !is_moving_name {
            // SAFETY: the arguments are those of the caller.
            return unsafe { next(node, service, hints, result) };
        }
        let address = ADDRESS
            .lock()
            .unwrap()
            .clone()
            .expect("the name has an address");
        // SAFETY: as above, and `address` lives until the call returns.
        let status = unsafe { next(address.as_ptr(), service, hints, result) };
        LOOKUPS.fetch_add(1, Ordering::SeqCst);
        status
    }
}

// ---------------------------------------------------------------------------
// Two peers.
// ---------------------------------------------------------------------------

/// While a dial to one peer waits, a call to a different peer completes. The clock does not move,
/// so the second call gets no help from a limit of the first one.
#[tokio::test]
async fn a_silent_peer_does_not_delay_a_call_to_a_different_peer() {
    let tls = tls();
    let pit = tar_pit().await;
    let (peer, addr) = Peer::serve(Some(tls.server)).await;
    let mut factory = factory(Some(tls.client));
    let mut to_silent = network(&mut factory, 2, pit.addr).await;
    let mut to_live = network(&mut factory, 3, addr).await;
    let _clock = stop_clock();

    let live = async {
        wait_until("a dial to the silent peer", || pit.greeted() == 1).await;
        for _ in 0..3 {
            heartbeat(&mut to_live, HEARTBEAT).await.unwrap();
        }
    };
    let both = async {
        tokio::select! {
            result = heartbeat(&mut to_silent, HEARTBEAT) => panic!("no peer answers: {result:?}"),
            () = live => {}
        }
    };
    without_time(both).await;
    assert_eq!(peer.calls(), 3);
}

/// A peer that gets a new address in the membership has a new connection. The calls to the new
/// address must not use the connection to the old one.
#[tokio::test]
async fn a_peer_with_a_changed_address_gets_its_own_connection() {
    let (old, old_addr) = Peer::serve(None).await;
    let (new, new_addr) = Peer::serve(None).await;
    let mut factory = factory(None);
    let mut to_old = network(&mut factory, 2, old_addr).await;
    let mut to_new = network(&mut factory, 2, new_addr).await;
    let _clock = stop_clock();

    without_time(heartbeat(&mut to_old, HEARTBEAT))
        .await
        .unwrap();
    without_time(heartbeat(&mut to_new, HEARTBEAT))
        .await
        .unwrap();
    assert_eq!((old.calls(), new.calls()), (1, 1));
}

// ---------------------------------------------------------------------------
// A connection that goes silent.
// ---------------------------------------------------------------------------

/// A peer that goes away without a FIN or an RST: the call ends at its deadline and the next call
/// dials. The connection to a different peer stays in the pool.
#[tokio::test]
async fn a_call_on_a_dead_connection_ends_and_the_next_call_dials() {
    let (_peer, addr) = Peer::serve(None).await;
    let relay = Relay::to(addr).await;
    let other_relay = Relay::to(addr).await;
    let mut factory = factory(None);
    let mut net = network(&mut factory, 2, relay.addr).await;
    let mut other = network(&mut factory, 3, other_relay.addr).await;
    let _clock = stop_clock();
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    without_time(heartbeat(&mut other, HEARTBEAT))
        .await
        .unwrap();

    relay.silence();
    let (result, took) = run_clock(heartbeat(&mut net, HEARTBEAT), STEP, || true).await;
    assert_unreachable(result);
    assert_limit(took, HEARTBEAT);

    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(relay.greeted(), 2, "the next call dials");
    without_time(heartbeat(&mut other, HEARTBEAT))
        .await
        .unwrap();
    assert_eq!(
        other_relay.greeted(),
        1,
        "the other peer keeps its connection"
    );
}

/// The keepalive ends a snapshot on a dead connection long before [`SNAPSHOT_SEND_TIMEOUT`].
#[tokio::test]
async fn a_snapshot_on_a_dead_connection_ends_by_the_keepalive() {
    let (peer, addr) = Peer::serve(None).await;
    peer.answers.send_replace(false);
    let relay = Relay::to(addr).await;
    let mut net = lone_network(None, relay.addr).await;
    let _clock = stop_clock();

    let silent = Cell::new(false);
    let may_advance = || {
        if peer.calls() == 1 && !silent.replace(true) {
            relay.silence();
        }
        silent.get()
    };
    let call = snapshot(&mut net, 100, never());
    let (result, took) = run_clock(call, STEP, may_advance).await;
    assert!(
        matches!(result, Err(StreamingError::Network(_))),
        "{result:?}"
    );
    let limit = PEER_KEEPALIVE_INTERVAL + PEER_KEEPALIVE_TIMEOUT;
    assert!(
        took <= limit + Duration::from_secs(1),
        "the snapshot took {took:?}, the keepalive needs {limit:?}"
    );
    assert!(net.pool.lock().await.is_empty());

    peer.answers.send_replace(true);
    without_time(snapshot(&mut net, 100, never()))
        .await
        .unwrap();
    assert_eq!(relay.greeted(), 2, "the next snapshot dials");
}

/// A receiver that reads slowly but answers the keepalive gets the time it needs. The snapshot is
/// larger than the flow control window, so it is in the middle of the transfer for 60 s.
#[tokio::test]
async fn the_keepalive_does_not_end_a_slow_snapshot() {
    const BYTES: usize = 3 * SNAPSHOT_CHUNK_SIZE + 1;
    // Two times the time after which the keepalive ends a dead connection.
    let slow = 2 * (PEER_KEEPALIVE_INTERVAL + PEER_KEEPALIVE_TIMEOUT);
    let (peer, addr) = Peer::serve(None).await;
    peer.answers.send_replace(false);
    let relay = Relay::to(addr).await;
    let mut net = lone_network(None, relay.addr).await;
    let _clock = stop_clock();

    let from = Instant::now();
    let may_advance = || {
        let slow_enough = from.elapsed() >= slow;
        if slow_enough {
            peer.answers.send_replace(true);
        }
        peer.calls() == 1 && !slow_enough && relay.is_quiet()
    };
    let call = snapshot(&mut net, BYTES, never());
    let (result, took) = run_clock(call, 5 * STEP, may_advance).await;
    assert_eq!(result.unwrap().vote, leader_vote());
    assert!(took >= slow);
    assert_eq!(peer.snapshot_bytes.load(Ordering::SeqCst), BYTES);
    assert_eq!(relay.greeted(), 1);
}

/// A receiver that answers the keepalive and never the snapshot does not hold the sender for longer
/// than [`SNAPSHOT_SEND_TIMEOUT`].
#[tokio::test]
async fn a_snapshot_that_gets_no_answer_ends_at_its_limit() {
    let (peer, addr) = Peer::serve(None).await;
    peer.answers.send_replace(false);
    let relay = Relay::to(addr).await;
    let mut net = lone_network(None, relay.addr).await;
    let _clock = stop_clock();

    let step = Duration::from_millis(500);
    let call = snapshot(&mut net, 100, never());
    let may_advance = || peer.calls() == 1 && relay.is_quiet();
    let (result, took) = run_clock(call, step, may_advance).await;
    assert_snapshot_unreachable(result);
    assert!(
        SNAPSHOT_SEND_TIMEOUT <= took && took <= SNAPSHOT_SEND_TIMEOUT + 3 * step,
        "the snapshot took {took:?}"
    );
    assert!(net.pool.lock().await.is_empty());
}

// ---------------------------------------------------------------------------
// The end of a call and of a node.
// ---------------------------------------------------------------------------

/// A dial has no task of its own. A call that is dropped during its dial leaves only the socket in
/// the pool. The sockets of all dials close with the pool.
#[tokio::test]
async fn a_call_dropped_during_the_dial_leaves_no_task() {
    let tls = tls();
    let pit = tar_pit().await;
    let mut factory = factory(Some(tls.client));
    let mut net = network(&mut factory, 2, pit.addr).await;
    let _clock = stop_clock();
    let before = alive_tasks();
    tokio::select! {
        result = heartbeat(&mut net, HEARTBEAT) => panic!("no peer answers: {result:?}"),
        () = wait_until("a dial", || pit.greeted() == 1) => {}
    }
    assert_eq!(alive_tasks(), before);
    tokio::time::advance(PEER_NEXT_DIAL_AFTER).await;
    hanging_dials(&mut net, 3, || pit.greeted()).await;
    assert_eq!(pit.open(), 4);
    assert_eq!(alive_tasks(), before);
    drop((net, factory));
    wait_until("the end of the dials", || pit.open() == 0).await;
    assert_eq!(alive_tasks(), before);
}

/// The same for a call that is dropped while it waits for the answer. The connection has a task,
/// which ends with the pool.
#[tokio::test]
async fn the_task_of_a_connection_ends_with_the_pool() {
    let pit = tar_pit().await;
    let mut factory = factory(None);
    let mut net = network(&mut factory, 2, pit.addr).await;
    let _clock = stop_clock();
    let before = alive_tasks();
    tokio::select! {
        result = heartbeat(&mut net, HEARTBEAT) => panic!("no peer answers: {result:?}"),
        () = wait_until("a connection", || pit.greeted() == 1) => {}
    }
    assert!(alive_tasks() > before);
    drop((net, factory));
    wait_until("the end of the connection", || pit.closed() == 1).await;
    wait_until("the end of its tasks", || alive_tasks() == before).await;
}

/// A leader that steps down cancels its snapshots. That must not wait for a dial.
#[tokio::test]
async fn the_cancel_of_a_snapshot_ends_its_dial() {
    let tls = tls();
    let pit = tar_pit().await;
    let mut net = lone_network(Some(tls.client), pit.addr).await;
    let _clock = stop_clock();
    let before = alive_tasks();
    let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
    let cancelled = async move {
        let _ = cancelled.await;
        ReplicationClosed::new("the leader stepped down")
    };
    let call = snapshot(&mut net, 100, cancelled);
    let stop = async {
        wait_until("a dial", || pit.greeted() == 1).await;
        cancel.send(()).unwrap();
    };
    let (result, ()) = without_time(async { tokio::join!(call, stop) }).await;
    assert!(
        matches!(result, Err(StreamingError::Closed(_))),
        "{result:?}"
    );
    assert_eq!(alive_tasks(), before);
}

/// A node that shuts down with more than one dial to each peer leaves no task and no socket. The
/// clock runs.
#[tokio::test]
async fn a_node_that_shuts_down_during_a_dial_leaves_no_task() {
    use crate::config::{MemberAddr, OpenraftConfig, PeerTlsConfig, RaftTuning};

    let certs = tempfile::tempdir().unwrap();
    node_material(&mint(), certs.path());
    let data = tempfile::tempdir().unwrap();
    let pit = tar_pit().await;
    let before = alive_tasks();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raft_addr = listener.local_addr().unwrap();
    let member = |addr: SocketAddr| MemberAddr {
        raft_addr: addr.to_string(),
        service_endpoint: "127.0.0.1:1".to_string(),
        admin_endpoint: "127.0.0.1:1".to_string(),
    };
    let config = OpenraftConfig {
        id: 1,
        raft_addr,
        raft_dir: data.path().join("raft"),
        bootstrap: true,
        initial_membership: Some(
            [
                (1, member(raft_addr)),
                (2, member(pit.addr)),
                (3, member(pit.addr)),
            ]
            .into(),
        ),
        tuning: RaftTuning::default(),
        peer_tls: Some(PeerTlsConfig {
            cert: certs.path().join("n.crt"),
            key: certs.path().join("n.key"),
            ca: certs.path().join("ca.crt"),
        }),
        admin_listen: None,
        admin_tls: None,
        allow_insecure_peer: false,
    };
    let node = crate::build_openraft_with_listeners(config, listener, None)
        .await
        .unwrap();
    wait_until("three elections", || pit.greeted() >= 6).await;

    timeout(REAL_LIMIT, node.shutdown()).await.unwrap();
    wait_until("the end of each dial", || pit.open() == 0).await;
    wait_until("the end of each task", || alive_tasks() == before).await;
}

// ---------------------------------------------------------------------------
// A late failure on an old connection, and a slow link.
// ---------------------------------------------------------------------------

/// An old call that fails after a new connection is in the pool must not remove the new one.
#[tokio::test]
async fn a_late_failure_of_an_old_call_keeps_the_new_connection() {
    let (_peer, addr) = Peer::serve(None).await;
    let relay = Relay::to(addr).await;
    let mut factory = factory(None);
    let mut net = network(&mut factory, 2, relay.addr).await;
    let old = network(&mut factory, 2, relay.addr).await;
    let _clock = stop_clock();
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();

    let (fail, failed) = tokio::sync::oneshot::channel::<()>();
    let mut old_call = pin!(old.unary(Duration::from_secs(20), |_client| async {
        let _ = failed.await;
        Err(tonic::Status::unavailable("the old connection broke"))
    }));
    tokio::select! {
        biased;
        result = &mut old_call => panic!("too early: {result:?}"),
        () = real_pause() => {}
    }
    relay.silence();
    let (result, _) = run_clock(heartbeat(&mut net, HEARTBEAT), STEP, || true).await;
    assert_unreachable(result);
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(relay.greeted(), 2);

    fail.send(()).unwrap();
    without_time(old_call).await.unwrap_err();
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(relay.greeted(), 2, "the new connection was removed");
}

/// The same with real calls only: the keepalive ends the snapshot 30 s after the heartbeats have a
/// new connection.
#[tokio::test]
async fn a_snapshot_on_the_old_connection_keeps_the_new_connection() {
    let (peer, addr) = Peer::serve(None).await;
    let relay = Relay::to(addr).await;
    let mut factory = factory(None);
    let mut net = network(&mut factory, 2, relay.addr).await;
    let mut sender = network(&mut factory, 2, relay.addr).await;
    let _clock = stop_clock();
    peer.answers.send_replace(false);
    let mut call = pin!(snapshot(&mut sender, 100, never()));
    tokio::select! {
        result = &mut call => panic!("too early: {result:?}"),
        () = wait_until("the snapshot", || peer.calls() == 1) => {}
    }
    relay.silence();
    peer.answers.send_replace(true);
    let beats = async {
        assert_unreachable(heartbeat(&mut net, HEARTBEAT).await);
        heartbeat(&mut net, Duration::from_secs(5)).await.unwrap();
    };
    let both = async {
        tokio::select! {
            result = &mut call => panic!("too early: {result:?}"),
            () = beats => {}
        }
    };
    run_clock(both, STEP, || relay.greeted() == 1).await;
    assert_eq!(relay.greeted(), 2);
    let (result, _) = run_clock(&mut call, STEP, || true).await;
    result.unwrap_err();
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(relay.greeted(), 2, "the new connection was removed");
}

/// The same for a new dial that is not complete: it starts from zero, so a link with a slow
/// handshake loses the time that the dial already used.
#[tokio::test]
async fn a_late_failure_of_an_old_call_keeps_the_new_dial() {
    let tls = tls();
    let (_peer, addr) = Peer::serve(Some(tls.server)).await;
    let relay = Relay::to(addr).await;
    let mut factory = factory(Some(tls.client));
    let mut net = network(&mut factory, 2, relay.addr).await;
    let old = network(&mut factory, 2, relay.addr).await;
    let _clock = stop_clock();
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    let (fail, failed) = tokio::sync::oneshot::channel::<()>();
    let mut old_call = pin!(old.unary(Duration::from_secs(20), |_client| async {
        let _ = failed.await;
        Err(tonic::Status::unavailable("the old connection broke"))
    }));
    tokio::select! {
        biased;
        result = &mut old_call => panic!("too early: {result:?}"),
        () = real_pause() => {}
    }
    relay.silence();
    relay.hold();
    let (result, _) = run_clock(heartbeat(&mut net, HEARTBEAT), STEP, || true).await;
    assert_unreachable(result);
    let call = heartbeat(&mut net, HEARTBEAT);
    let (result, _) = run_clock(call, STEP, || relay.greeted() == 2).await;
    assert_unreachable(result);

    fail.send(()).unwrap();
    without_time(old_call).await.unwrap_err();
    relay.open();
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(relay.greeted(), 2, "the dial in progress was removed");
}

/// A link that is slow but alive: how fast must it be, so that the keepalive does not end a
/// snapshot of `BYTES`? The ping waits behind the data that is already on its way.
#[tokio::test]
async fn a_slow_link_can_carry_a_snapshot() {
    const BYTES: usize = 2_700_000;
    let mut cut = Vec::new();
    for kib_per_second in [50, 100, 150, 200, 250, 300, 400, 800] {
        let rate = kib_per_second * 1024;
        let (_peer, addr) = Peer::serve(None).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let via = listener.local_addr().unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(0));
        let allowed = permits.clone();
        tokio::spawn(async move {
            let (client, _) = listener.accept().await.unwrap();
            let peer = TcpStream::connect(addr).await.unwrap();
            let (mut from_client, mut to_client) = client.into_split();
            let (mut from_peer, mut to_peer) = peer.into_split();
            let up = async {
                let mut buffer = vec![0; 4096];
                while let Ok(count) = from_client.read(&mut buffer).await {
                    if count == 0 {
                        return;
                    }
                    allowed.acquire_many(count as u32).await.unwrap().forget();
                    to_peer.write_all(&buffer[..count]).await.unwrap();
                }
            };
            tokio::select! {
                () = up => {}
                () = relay_bytes(&mut from_peer, &mut to_client, |_| {}) => {}
            }
        });
        let mut net = lone_network(None, via).await;
        let clock = stop_clock();
        let may_advance = || {
            if permits.available_permits() < rate / 4 {
                permits.add_permits(rate / 20);
            }
            true
        };
        let call = snapshot(&mut net, BYTES, never());
        let (result, _) = run_clock(call, STEP, may_advance).await;
        if result.is_err() {
            cut.push(kib_per_second);
        }
        drop(clock);
        tokio::time::resume();
    }
    assert!(cut.is_empty(), "cut at these rates in KiB/s: {cut:?}");
}

// ---------------------------------------------------------------------------
// A dial that hangs in the name lookup or in the TLS handshake.
// ---------------------------------------------------------------------------

/// A name server under the control of the test. While it is away, a lookup hangs until the test
/// releases it. Drop it before the runtime, which waits for the threads of the lookups.
struct NameServer {
    state: Arc<(StdMutex<NameServerState>, std::sync::Condvar)>,
}

struct NameServerState {
    addr: SocketAddr,
    away: bool,
    asked: usize,
    hanging: usize,
    /// A lookup with a smaller number does not hang.
    released: usize,
    /// One more lookup that does not hang.
    also_released: Option<usize>,
}

impl NameServer {
    /// The name. It is in the certificates of the tests and is not an address.
    const NAME: &str = "localhost";

    /// Real time for each step of the clock while a test waits for a new lookup. Two seconds of the
    /// clock thus give the thread of the lookup two seconds of real time.
    const THREAD_START: Duration = Duration::from_millis(50);

    fn at(addr: SocketAddr, away: bool) -> Self {
        let state = NameServerState {
            addr,
            away,
            asked: 0,
            hanging: 0,
            released: 0,
            also_released: None,
        };
        NameServer {
            state: Arc::new((StdMutex::new(state), std::sync::Condvar::new())),
        }
    }

    fn change(&self, change: impl FnOnce(&mut NameServerState)) {
        change(&mut self.state.0.lock().unwrap());
        self.state.1.notify_all();
    }

    fn asked(&self) -> usize {
        self.state.0.lock().unwrap().asked
    }

    fn hanging(&self) -> usize {
        self.state.0.lock().unwrap().hanging
    }

    /// False after a lookup that did not hang. Before each look, the thread of a new lookup has
    /// time to start.
    fn no_answer_yet(&self) -> bool {
        std::thread::sleep(Self::THREAD_START);
        let state = self.state.0.lock().unwrap();
        state.asked == state.hanging
    }

    fn factory(&self, tls: Option<ClientTlsConfig>) -> PeerFactory {
        let shared = self.state.clone();
        let mut factory = factory(tls);
        factory.lookup = Arc::new(move |name| {
            assert_eq!(name, NameServer::NAME);
            let mut state = shared.0.lock().unwrap();
            let number = state.asked;
            state.asked += 1;
            if state.away {
                state.hanging += 1;
                state = shared
                    .1
                    .wait_while(state, |state| {
                        state.released <= number && state.also_released != Some(number)
                    })
                    .unwrap();
                state.hanging -= 1;
            }
            Ok(vec![state.addr])
        });
        factory
    }

    async fn network(&self, tls: Option<ClientTlsConfig>, port: u16) -> PeerNetwork {
        let addr = format!("{}:{port}", NameServer::NAME);
        network(&mut self.factory(tls), 2, addr).await
    }
}

impl Drop for NameServer {
    fn drop(&mut self) {
        self.change(|state| state.released = usize::MAX);
    }
}

/// The deadline of a vote and the mean time between two elections, with the default times.
const VOTE: Duration = Duration::from_secs(1);
const ELECTION: Duration = Duration::from_millis(1500);

async fn lookup_state(net: &PeerNetwork) -> Arc<PeerLookups> {
    net.pool.lock().await[&net.pool_key()]
        .lookup_state()
        .clone()
}

/// A resolver error and a panic on the blocking thread must each release the lookup place.
#[tokio::test]
async fn forty_failed_or_panicking_lookups_leave_room_to_connect() {
    let (peer, addr) = Peer::serve(None).await;
    let _clock = stop_clock();
    for panic in [false, true] {
        let asked = Arc::new(AtomicUsize::new(0));
        let mut factory = factory(None);
        factory.lookup = {
            let asked = asked.clone();
            Arc::new(move |_| {
                if asked.fetch_add(1, Ordering::SeqCst) < 40 {
                    assert!(!panic, "injected lookup panic");
                    return Err(std::io::Error::other("injected lookup error"));
                }
                Ok(vec![addr])
            })
        };
        let mut net = network(&mut factory, 2, format!("localhost:{}", addr.port())).await;
        for _ in 0..40 {
            assert_unreachable(without_time(heartbeat(&mut net, HEARTBEAT)).await);
            assert!(net.pool.lock().await.is_empty(), "a lookup kept its place");
        }
        without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
        assert_eq!(asked.load(Ordering::SeqCst), 41);
    }
    assert_eq!(peer.calls(), 2);
}

/// Call the peer as a node without a leader does, until it answers. Returns the simulated time.
/// `may_advance` gets this time before each step of the clock. It stops the clock when the network
/// has all that a connection needs, so a slow machine does not make the time longer.
async fn time_to_an_answer(
    net: &mut PeerNetwork,
    may_advance: impl Fn(Duration) -> bool,
) -> Duration {
    let from = Instant::now();
    loop {
        let election = Instant::now();
        let may_advance = || may_advance(from.elapsed());
        let (result, _) = run_clock(heartbeat(net, VOTE), STEP, may_advance).await;
        if result.is_ok() {
            return from.elapsed();
        }
        assert!(from.elapsed() < NO_LIMIT, "the peer never gets a call");
        tokio::time::advance((election + ELECTION).saturating_duration_since(Instant::now())).await;
    }
}

/// The first lookup hangs and never ends. The next election must not wait for it.
#[tokio::test]
async fn an_election_does_not_wait_for_a_lookup_that_hangs() {
    let (_peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut net = names.network(None, addr.port()).await;
    let _clock = stop_clock();
    let took = time_to_an_answer(&mut net, |_| {
        if names.asked() == 1 {
            names.change(|state| state.away = false);
        }
        names.no_answer_yet()
    })
    .await;
    assert!(took < 2 * ELECTION, "the peer got its call after {took:?}");
    assert_eq!(names.hanging(), 1);
}

/// All lookups hang while the name server is away, also after it is back. The first election after
/// that has a new lookup, whatever the number of the older ones.
#[tokio::test]
async fn an_election_after_the_name_server_is_back_reaches_the_peer() {
    const AWAY: Duration = Duration::from_secs(20);
    let (_peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut net = names.network(None, addr.port()).await;
    let _clock = stop_clock();
    let took = time_to_an_answer(&mut net, |elapsed| {
        names.change(|state| state.away = elapsed < AWAY);
        elapsed < AWAY || names.no_answer_yet()
    })
    .await;
    assert!(
        AWAY <= took && took < AWAY + 2 * ELECTION,
        "the peer got its call after {took:?}"
    );
    assert!(names.hanging() >= 10, "the older lookups still hang");
}

/// When each lookup is slow, the oldest dial must stay until it is complete. Here only the first
/// lookup gets its answer, after 12 s.
#[tokio::test]
async fn a_slow_lookup_connects_although_later_dials_started() {
    const SLOW: Duration = Duration::from_secs(12);
    let (_peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut net = names.network(None, addr.port()).await;
    let _clock = stop_clock();
    let took = time_to_an_answer(&mut net, |elapsed| {
        if elapsed >= SLOW {
            names.change(|state| state.released = 1);
        }
        elapsed < SLOW
    })
    .await;
    assert!(
        SLOW <= took && took < SLOW + 2 * ELECTION,
        "the peer got its call after {took:?}"
    );
    assert!(names.asked() > 1);
}

/// Nothing can stop a lookup that hangs, so their number has a limit. It also counts the lookups of
/// dials that already ended.
#[tokio::test]
async fn the_lookups_that_hang_have_a_limit() {
    let (_peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut net = names.network(None, addr.port()).await;
    let _clock = stop_clock();
    let from = Instant::now();
    while from.elapsed() < 5 * PEER_DIAL_TIMEOUT {
        let (result, _) = run_clock(heartbeat(&mut net, VOTE), 5 * STEP, || true).await;
        assert_unreachable(result);
    }
    wait_until("all lookups", || names.hanging() >= PEER_MAX_LOOKUPS).await;
    assert_eq!(names.asked(), PEER_MAX_LOOKUPS);

    names.change(|state| (state.away, state.released) = (false, usize::MAX));
    without_time(heartbeat(&mut net, VOTE)).await.unwrap();
}

/// While no dial connects, a call that waits starts one more dial each time that the newest one is
/// 0.9 s old, and not earlier.
#[tokio::test]
async fn a_call_starts_one_more_dial_each_900_ms() {
    let (_peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut net = names.network(None, addr.port()).await;
    let _clock = stop_clock();
    let mut call = pin!(heartbeat(&mut net, Duration::from_secs(20)));
    for number in 1..=5 {
        let more = async {
            wait_until("one more lookup", || names.asked() == number).await;
            tokio::time::advance(Duration::from_millis(890)).await;
            for _ in 0..10 {
                real_pause().await;
            }
            assert_eq!(names.asked(), number, "a dial started too early");
            // One timer tick more than 0.9 s after the start of the newest dial.
            tokio::time::advance(Duration::from_millis(11)).await;
        };
        tokio::select! {
            result = &mut call => panic!("no lookup ends: {result:?}"),
            () = more => {}
        }
    }
}

/// Each vote has its own deadline while the first lookup runs. If that dial expires before the
/// lookup finishes, the next dial uses its answer.
#[tokio::test]
async fn a_lookup_that_outlasts_its_dial_still_connects() {
    for (answer_at, expired) in [(28, false), (33, true), (56, true)] {
        let (peer, addr) = Peer::serve(None).await;
        let names = NameServer::at(addr, true);
        let mut net = names.network(None, addr.port()).await;
        let clock = stop_clock();
        let from = Instant::now();

        for ttl in [250, 450, 700].map(Duration::from_millis) {
            let asked = names.asked();
            let (result, took) =
                run_clock(vote(&mut net, ttl), STEP, || names.asked() > asked).await;
            assert_unreachable(result);
            assert_limit(took, ttl);
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        let lookups = lookup_state(&net).await;
        assert_eq!(lookups.running_count(), 3);
        assert_eq!(peer.calls(), 0);

        tokio::time::advance(Duration::from_secs(answer_at) - from.elapsed()).await;
        assert!(net.connected().await.is_none());
        let remaining_dials = if expired { 0 } else { 3 };
        assert_eq!(
            net.pool.lock().await[&net.pool_key()].dial_count(),
            remaining_dials
        );
        names.change(|state| state.released = 1);
        if expired {
            wait_until("the first lookup to finish", || {
                lookups.running_count() == 2
            })
            .await;
            assert!(lookups.has_late_answer());
        }

        without_time(vote(&mut net, VOTE)).await.unwrap();
        assert!(!lookups.has_late_answer());
        if expired {
            assert_eq!(names.asked(), 3);
        }
        assert_eq!(peer.calls(), 1);
        drop(net);
        drop(names);
        drop(clock);
        tokio::time::resume();
    }
}

/// When the late answer fails to connect, the next dial resolves the changed address.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_failed_late_answer_requires_a_fresh_lookup() {
    let old = TcpSocket::new_v4().unwrap();
    old.bind("127.0.0.2:0".parse().unwrap()).unwrap();
    let old_addr = old.local_addr().unwrap();
    let listener = TcpListener::bind(("127.0.0.3", old_addr.port()))
        .await
        .unwrap();
    let new_addr = listener.local_addr().unwrap();
    let peer = Peer::serve_on(listener, None);
    let names = NameServer::at(old_addr, true);
    let mut net = names.network(None, old_addr.port()).await;
    let _clock = stop_clock();
    hanging_dials(&mut net, 1, || names.hanging()).await;
    let lookups = lookup_state(&net).await;
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(net.connected().await.is_none());
    names.change(|state| state.released = 1);
    wait_until("the lookup to finish", || lookups.running_count() == 0).await;
    assert!(lookups.has_late_answer());

    names.change(|state| (state.addr, state.away) = (new_addr, false));
    assert_unreachable(without_time(heartbeat(&mut net, HEARTBEAT)).await);
    assert_eq!(names.asked(), 1, "the failed dial used the cached address");
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    assert_eq!(names.asked(), 2);
    assert_eq!(peer.calls(), 1);
}

/// Two expired dials give different addresses. The older lookup answers last.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn an_older_late_answer_opens_no_socket_at_the_old_address() {
    let old = TcpListener::bind("127.0.0.2:0").await.unwrap();
    let old_addr = old.local_addr().unwrap();
    let listener = TcpListener::bind(("127.0.0.3", old_addr.port()))
        .await
        .unwrap();
    let new_addr = listener.local_addr().unwrap();
    let peer = Peer::serve_on(listener, None);
    let names = NameServer::at(old_addr, true);
    let mut net = names.network(None, old_addr.port()).await;
    let _clock = stop_clock();
    hanging_dials(&mut net, 2, || names.hanging()).await;
    let lookups = lookup_state(&net).await;
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(net.connected().await.is_none());

    names.change(|state| (state.addr, state.also_released) = (new_addr, Some(1)));
    wait_until("the newer lookup to finish", || {
        lookups.running_count() == 1
    })
    .await;
    names.change(|state| (state.addr, state.released) = (old_addr, 1));
    wait_until("the older lookup to finish", || {
        lookups.running_count() == 0
    })
    .await;

    let mut old_socket = pin!(old.accept());
    tokio::select! {
        biased;
        socket = &mut old_socket => panic!("a dial went to the old address: {socket:?}"),
        result = without_time(heartbeat(&mut net, HEARTBEAT)) => result.unwrap(),
    }
    assert!(futures::poll!(&mut old_socket).is_pending());
    assert_eq!(names.asked(), 2);
    assert_eq!(peer.calls(), 1);
}

/// The first dial that connects is the connection of all calls. The lookups of the other dials end
/// later, and they must not lead to a second connection.
#[tokio::test]
async fn a_lookup_that_ends_after_the_connect_opens_no_socket() {
    let (peer, addr) = Peer::serve(None).await;
    let relay = Relay::to(addr).await;
    let names = NameServer::at(relay.addr, true);
    let mut net = names.network(None, relay.addr.port()).await;
    let _clock = stop_clock();
    hanging_dials(&mut net, 3, || names.hanging()).await;
    names.change(|state| state.away = false);
    without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
    let tasks = alive_tasks();

    names.change(|state| state.released = usize::MAX);
    wait_until("the end of the lookups", || names.hanging() == 0).await;
    for _ in 0..10 {
        without_time(heartbeat(&mut net, HEARTBEAT)).await.unwrap();
        real_pause().await;
    }
    assert_eq!(peer.calls(), 11);
    assert_eq!(names.asked(), 4);
    assert_eq!(relay.accepted.load(Ordering::SeqCst), 1);
    wait_until("no more tasks", || alive_tasks() <= tasks).await;
}

/// The transport stops while lookups hang. It leaves no task, and a lookup that ends after that
/// opens no socket.
#[tokio::test]
async fn a_lookup_that_ends_after_the_shutdown_opens_no_socket() {
    let (_peer, addr) = Peer::serve(None).await;
    let relay = Relay::to(addr).await;
    let names = NameServer::at(relay.addr, true);
    let mut net = names.network(None, relay.addr.port()).await;
    let _clock = stop_clock();
    let before = alive_tasks();
    hanging_dials(&mut net, 3, || names.hanging()).await;
    assert_eq!(alive_tasks(), before);
    let pool = Arc::downgrade(&net.pool);
    let lookups = Arc::downgrade(&lookup_state(&net).await);

    drop(net);
    assert!(pool.upgrade().is_none());
    names.change(|state| state.released = usize::MAX);
    wait_until("the last lookup to release its state", || {
        lookups.upgrade().is_none()
    })
    .await;
    assert_eq!(names.hanging(), 0);
    assert_eq!(relay.accepted.load(Ordering::SeqCst), 0);
    assert_eq!(alive_tasks(), before);
}

/// All 24 fast places for lookups of a peer are in use, one more lookup started, and no lookup
/// ends. Until the next one can start, each vote to the peer ends at its deadline. A different peer
/// has its own places. When fewer than 24 lookups hang, the next vote reaches the peer.
#[tokio::test]
async fn a_peer_with_all_lookups_in_use_costs_a_vote_its_deadline_only() {
    let (peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut factory = names.factory(None);
    let name = format!("{}:{}", NameServer::NAME, addr.port());
    let mut net = network(&mut factory, 2, &name).await;
    let mut other = network(&mut factory, 3, &name).await;
    let _clock = stop_clock();
    hanging_dials(&mut net, 25, || names.hanging()).await;

    names.change(|state| state.away = false);
    for _ in 0..3 {
        let (result, took) = run_clock(heartbeat(&mut net, VOTE), STEP, || true).await;
        assert_unreachable(result);
        assert_limit(took, VOTE);
    }
    assert_eq!(names.asked(), 25);
    without_time(heartbeat(&mut other, VOTE)).await.unwrap();
    assert_eq!((names.asked(), peer.calls()), (26, 1));

    names.change(|state| state.released = 2);
    without_time(heartbeat(&mut net, VOTE)).await.unwrap();
    assert_eq!(peer.calls(), 2);
}

/// The name server is away for 28 s and the lookups that started in that time never end. After it
/// is back, the next election must reach the peer.
#[tokio::test]
async fn a_peer_is_reached_again_although_no_old_lookup_ends() {
    let (_peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut net = names.network(None, addr.port()).await;
    let _clock = stop_clock();
    hanging_dials(&mut net, 24, || names.hanging()).await;
    names.change(|state| state.away = false);
    let took = time_to_an_answer(&mut net, |_| names.no_answer_yet()).await;
    assert!(took < 2 * ELECTION, "the peer got its call after {took:?}");
}

/// While 24 or more lookups hang, one more starts each 5 s and not earlier. The peer thus gets a
/// call at most 5 s after the name server is back.
#[tokio::test]
async fn one_more_lookup_starts_each_5_s_while_all_hang() {
    let (_peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut net = names.network(None, addr.port()).await;
    let _clock = stop_clock();
    hanging_dials(&mut net, 24, || names.hanging()).await;
    let mut call = pin!(heartbeat(&mut net, Duration::from_secs(40)));
    for number in 25..=27 {
        let more = async {
            wait_until("one more lookup", || names.asked() == number).await;
            tokio::time::advance(Duration::from_millis(4990)).await;
            for _ in 0..10 {
                real_pause().await;
            }
            assert_eq!(names.asked(), number, "a lookup started too early");
            // One timer tick more than 5 s after the start of the newest lookup.
            tokio::time::advance(Duration::from_millis(11)).await;
        };
        tokio::select! {
            result = &mut call => panic!("no lookup ends: {result:?}"),
            () = more => {}
        }
    }
    // The next one just started and also hangs.
    tokio::select! {
        result = &mut call => panic!("no lookup ends: {result:?}"),
        () = wait_until("the last lookup", || names.hanging() == 28) => {}
    }
    names.change(|state| state.away = false);
    let (result, took) = run_clock(&mut call, STEP, || names.no_answer_yet()).await;
    result.unwrap();
    assert!(
        took <= Duration::from_secs(5) + STEP,
        "the peer got its call after {took:?}"
    );
}

/// When all fast places are in use, many dials wait for one more lookup. The newest one gets it. An
/// old one would end before a lookup of some seconds, and such a peer would never connect.
#[tokio::test]
async fn one_more_lookup_goes_to_the_newest_dial() {
    let (peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut net = names.network(None, addr.port()).await;
    let _clock = stop_clock();
    hanging_dials(&mut net, 24, || names.hanging()).await;
    // The dials that wait must be older than 26 s, or they could also use an answer after 4 s.
    while names.asked() < 33 {
        let (result, _) = run_clock(heartbeat(&mut net, VOTE), 2 * STEP, || true).await;
        assert_unreachable(result);
    }
    let from = Instant::now();
    while from.elapsed() < Duration::from_secs(4) {
        let (result, _) = run_clock(heartbeat(&mut net, VOTE), 2 * STEP, || true).await;
        assert_unreachable(result);
    }
    names.change(|state| state.also_released = Some(32));
    without_time(heartbeat(&mut net, VOTE)).await.unwrap();
    assert_eq!(peer.calls(), 1);
}

/// The pool keeps the entry of a removed peer while one of its lookups hangs, because the entry has
/// the limit for them. It goes when the last answer expires.
#[tokio::test]
async fn a_removed_peer_leaves_the_pool_with_its_last_lookup() {
    let (_peer, addr) = Peer::serve(None).await;
    let names = NameServer::at(addr, true);
    let mut factory = names.factory(None);
    let name = format!("{}:{}", NameServer::NAME, addr.port());
    let mut removed = network(&mut factory, 2, name).await;
    let mut other = network(&mut factory, 3, addr).await;
    let _clock = stop_clock();
    hanging_dials(&mut removed, 3, || names.hanging()).await;
    let key = removed.pool_key();
    let lookups = lookup_state(&removed).await;
    drop(removed);
    tokio::time::advance(Duration::from_secs(31)).await;
    without_time(heartbeat(&mut other, HEARTBEAT))
        .await
        .unwrap();
    assert_eq!(factory.pool.lock().await[&key].dial_count(), 0);
    assert_eq!(lookups.running_count(), 3);

    names.change(|state| state.released = usize::MAX);
    wait_until("the last lookup to finish", || lookups.running_count() == 0).await;
    assert!(lookups.has_late_answer());
    tokio::time::advance(Duration::from_secs(5)).await;
    without_time(heartbeat(&mut other, HEARTBEAT))
        .await
        .unwrap();
    assert!(!lookups.has_late_answer());
    assert!(!factory.pool.lock().await.contains_key(&key));
    let weak = Arc::downgrade(&lookups);
    drop(lookups);
    wait_until("the lookup state to drop", || weak.upgrade().is_none()).await;
}

/// A frozen peer completes TCP and not TLS. When it comes back at a new address, the next election
/// reaches it, although the older handshake still hangs.
///
/// Only on Linux: the test needs a second loopback address with the same port.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn an_election_does_not_wait_for_a_handshake_that_hangs() {
    let tls = tls();
    let old = TcpListener::bind("127.0.0.2:0").await.unwrap();
    let port = old.local_addr().unwrap().port();
    let listener = TcpListener::bind(("127.0.0.3", port)).await.unwrap();
    let new_addr = listener.local_addr().unwrap();
    let _peer = Peer::serve_on(listener, Some(tls.server));
    let names = NameServer::at(old.local_addr().unwrap(), false);
    let mut net = names.network(Some(tls.client), port).await;
    let _clock = stop_clock();
    let took = time_to_an_answer(&mut net, |_| {
        if names.asked() == 1 {
            names.change(|state| state.addr = new_addr);
        }
        std::thread::sleep(NameServer::THREAD_START);
        names.asked() < 2
    })
    .await;
    assert!(took < 2 * ELECTION, "the peer got its call after {took:?}");

    // The first dial that connects ends the others, so the old handshake leaves no socket.
    let end = async {
        let (mut stream, _) = old.accept().await.unwrap();
        tokio::io::copy(&mut stream, &mut tokio::io::sink()).await
    };
    without_time(end).await.unwrap();
}

/// A pooled connection ends, and the TLS handshake of the reconnect gets no answer. The call ends
/// at its deadline, and the reconnect at the limit of a dial: it leaves no socket.
#[tokio::test]
async fn a_reconnect_that_hangs_ends_at_the_dial_limit() {
    let tls = tls();
    let (_peer, addr) = Peer::serve(Some(tls.server)).await;
    let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut net = lone_network(Some(tls.client), front.local_addr().unwrap()).await;
    let _clock = stop_clock();

    let first = async {
        let (mut client, _) = front.accept().await.unwrap();
        let mut peer = TcpStream::connect(addr).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut client, &mut peer).await;
    };
    let connected = tokio::select! {
        () = first => panic!("the connection ended"),
        result = without_time(heartbeat(&mut net, HEARTBEAT)) => {
            result.unwrap();
            alive_tasks()
        }
    };
    // The first connection is closed. Its tasks at both ends must see that, or the call would fail
    // with it and not start a reconnect. The next connection is accepted and gets no answer.
    wait_until("the end of the connection", || {
        alive_tasks() <= connected - 2
    })
    .await;
    let hangs = async {
        let (mut client, _) = front.accept().await.unwrap();
        let mut buffer = [0; 1024];
        while matches!(client.read(&mut buffer).await, Ok(count) if count > 0) {}
    };
    let mut hangs = pin!(hangs);
    let call = async {
        tokio::select! {
            () = &mut hangs => panic!("the reconnect ended with the call"),
            result = heartbeat(&mut net, HEARTBEAT) => result.unwrap_err(),
        }
    };
    let (_, took) = run_clock(call, STEP, || true).await;
    assert_limit(took, HEARTBEAT);
    assert!(net.pool.lock().await.is_empty());
    let ((), took) = run_clock(hangs, 10 * STEP, || true).await;
    assert!(
        took <= PEER_DIAL_TIMEOUT + Duration::from_secs(1),
        "the reconnect ended after {took:?}"
    );
}

/// A peer that leaves the membership during its dials gets no more calls. The next call to a
/// different peer, after the limit of the dials, frees their sockets.
#[tokio::test]
async fn the_dials_of_a_removed_peer_do_not_stay_in_the_pool() {
    let tls = tls();
    let pit = tar_pit().await;
    let (_peer, addr) = Peer::serve(Some(tls.server)).await;
    let mut factory = factory(Some(tls.client));
    let mut removed = network(&mut factory, 2, pit.addr).await;
    let mut other = network(&mut factory, 3, addr).await;
    let _clock = stop_clock();
    hanging_dials(&mut removed, 3, || pit.greeted()).await;
    assert_eq!(pit.open(), 3);

    tokio::time::advance(PEER_DIAL_TIMEOUT).await;
    without_time(heartbeat(&mut other, HEARTBEAT))
        .await
        .unwrap();
    wait_until("the end of the dials", || pit.open() == 0).await;
    assert_eq!(factory.pool.lock().await.len(), 1);
}
