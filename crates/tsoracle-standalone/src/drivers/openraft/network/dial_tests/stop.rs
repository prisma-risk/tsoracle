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
//! Tests of the stop of a node whose peer server still has connections: one of a dial that no call
//! waits for any more, one of a client that sends nothing, and one with a call that is not complete.
//! One more test stops a node whose storage the caller still holds.
//!
//! The clock is stopped, as in the parent module, so the limit of the stop takes no real time and a
//! slow machine cannot reach it. Real time passes only while a test waits for the sockets.

use std::path::Path;

use openraft::async_runtime::watch::WatchReceiver;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tracing::Dispatch;
use tracing::subscriber::{DefaultGuard, NoSubscriber};

use super::super::proto::raft_peer_service_client::RaftPeerServiceClient;
use super::*;
use crate::Standalone;
use crate::config::{MemberAddr, OpenraftConfig, RaftTuning};
use crate::drivers::openraft::open_rocksdb;

/// Time that the stop gives to the open connections. `docs/operations.md` promises it.
const STOP_GRACE: Duration = Duration::from_secs(5);

/// Time that the stop then waits for the storage. `docs/operations.md` promises it too.
const STORAGE_GRACE: Duration = Duration::from_secs(3);

// ---------------------------------------------------------------------------
// The node.
// ---------------------------------------------------------------------------

/// A node without peer TLS that is the only member of its cluster.
async fn node_on(listener: TcpListener) -> (Standalone, TempDir) {
    let data = tempfile::tempdir().unwrap();
    let raft_addr = listener.local_addr().unwrap();
    let member = MemberAddr {
        raft_addr: raft_addr.to_string(),
        service_endpoint: "127.0.0.1:1".to_string(),
        admin_endpoint: "127.0.0.1:1".to_string(),
    };
    let config = OpenraftConfig {
        id: 2,
        raft_addr,
        raft_dir: data.path().to_path_buf(),
        bootstrap: true,
        initial_membership: Some([(2, member)].into()),
        tuning: RaftTuning::default(),
        peer_tls: None,
        admin_listen: None,
        admin_tls: None,
        allow_insecure_peer: false,
    };
    let node = crate::build_openraft_with_listeners(config, listener, None)
        .await
        .unwrap();
    (node, data)
}

async fn node() -> (Standalone, SocketAddr, TempDir) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (node, data) = node_on(listener).await;
    (node, addr, data)
}

/// Stop `node` and return the simulated time that it took. A stop without a limit fails the test.
async fn stop(node: Standalone) -> Duration {
    let ((), took) = run_clock(node.shutdown(), STEP, || true).await;
    took
}

fn assert_stop_has_ended_in_time(took: Duration) {
    assert!(
        took <= STOP_GRACE + 3 * STEP,
        "the stop took {took:?}, its limit is {STOP_GRACE:?}"
    );
}

/// RocksDB locks its directory for as long as one handle of the store is open, so a new open
/// proves that all of them are released.
async fn wait_for_the_storage(data: &Path) {
    wait_until("the release of the storage", || open_rocksdb(data).is_ok()).await;
}

// ---------------------------------------------------------------------------
// The log.
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct Log(Arc<StdMutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The warnings and errors of this thread, which is the one that runs the node.
struct Warnings {
    log: Log,
    _reads: DefaultGuard,
    _second: Dispatch,
}

/// Call this after the start of the node and before its stop.
///
/// While a process has only one subscriber, `tracing` asks the thread that first reaches a log
/// statement whether anyone reads it, and keeps the answer. A different test without a subscriber
/// could then turn off the warning of the stop. The second subscriber prevents that, and its
/// registration drops the answers that `tracing` already has.
fn read_warnings() -> Warnings {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    Warnings {
        log,
        _reads: tracing::subscriber::set_default(subscriber),
        _second: Dispatch::new(NoSubscriber::default()),
    }
}

impl Warnings {
    /// The lines about the peer server. The log of openraft is not part of them.
    fn of_the_peer_server(&self) -> Vec<String> {
        self.with("raft peer server")
    }

    /// The lines that contain `text`.
    fn with(&self, text: &str) -> Vec<String> {
        let log = String::from_utf8(self.log.0.lock().unwrap().clone()).unwrap();
        log.lines()
            .filter(|line| line.contains(text))
            .map(str::to_string)
            .collect()
    }
}

// ---------------------------------------------------------------------------
// A connection without a call.
// ---------------------------------------------------------------------------

/// The state and the number of unread bytes of each socket of this machine that connects to `peer`.
#[cfg(target_os = "linux")]
fn sockets_to(peer: SocketAddr) -> Vec<(String, u64)> {
    let std::net::IpAddr::V4(ip) = peer.ip() else {
        panic!("the table has IPv4 sockets only");
    };
    let peer = format!(
        "{:08X}:{:04X}",
        u32::from_ne_bytes(ip.octets()),
        peer.port()
    );
    let table = std::fs::read_to_string("/proc/self/net/tcp").unwrap();
    table
        .lines()
        .skip(1)
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let (_, unread) = fields[4].split_once(':').unwrap();
            (fields[2] == peer).then(|| {
                let unread = u64::from_str_radix(unread, 16).unwrap();
                (fields[3].to_string(), unread)
            })
        })
        .collect()
}

/// A call to a peer ends before its TCP connect is complete, and no call follows. The kernel then
/// completes the connect, but nobody polls the dial, so the peer gets a socket that never sends the
/// HTTP/2 preface. The peer must still stop in time.
///
/// The accept queue of the peer is full until the call is over, and the kernel drops each SYN to a
/// full queue. The connect thus cannot be complete too early. The kernel repeats the SYN on its own
/// real timer, and the test waits for the result and not for a time.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_peer_stops_in_time_although_an_abandoned_dial_connected_to_it() {
    const SYN_SENT: &str = "02";
    const ESTABLISHED: &str = "01";

    let peer = silent_listener("127.0.0.1:0", 1).await;
    let addr = peer.addr;
    let mut factory = factory(None);
    let mut net = network(&mut factory, 2, addr).await;
    let _clock = stop_clock();
    let (result, _) = run_clock(vote(&mut net, HEARTBEAT), STEP, || true).await;
    assert_unreachable(result);
    let dials = sockets_to(addr)
        .iter()
        .filter(|(state, _)| state == SYN_SENT)
        .count();
    assert_eq!(dials, 1, "the call left one connect that is not complete");

    let (node, _data) = node_on(peer.listener).await;
    let fatal = node.fatal_signal();
    drop(peer.queued);
    // The peer has the socket: it sent its HTTP/2 settings. The dial does not read them.
    wait_until("the connect of the abandoned dial", || {
        sockets_to(addr)
            .iter()
            .any(|(state, unread)| state == ESTABLISHED && *unread > 0)
    })
    .await;

    assert_stop_has_ended_in_time(stop(node).await);
    assert_eq!(fatal.check(), None);
    // The pool of the caller, which owns the dial, lived until here.
    drop((net, factory));
}

/// After the stop nothing of the server is left, although the client keeps its silent connection:
/// the port and the storage are free for the next start of the node.
#[tokio::test]
async fn the_stop_with_a_silent_client_frees_the_port_and_the_storage() {
    let (node, addr, data) = node().await;
    let fatal = node.fatal_signal();
    let mut client = TcpStream::connect(addr).await.unwrap();
    let _clock = stop_clock();
    // The server sends its settings when it has accepted the connection.
    without_time(client.read_u8()).await.unwrap();

    assert_stop_has_ended_in_time(stop(node).await);
    drop(TcpListener::bind(addr).await.unwrap());
    wait_for_the_storage(data.path()).await;
    assert_eq!(fatal.check(), None);
    drop(client);
}

/// A client that sends part of the HTTP/2 preface keeps its socket open through the grace.
/// The storage must be available as soon as shutdown returns.
#[tokio::test]
async fn the_limit_of_the_stop_closes_a_partial_preface_and_frees_the_storage() {
    let (node, addr, data) = node().await;
    let fatal = node.fatal_signal();
    let mut client = TcpStream::connect(addr).await.unwrap();
    let _clock = stop_clock();
    without_time(client.write_all(b"PRI")).await.unwrap();
    without_time(client.read_u8()).await.unwrap();

    assert_limit(stop(node).await, STOP_GRACE);
    drop(open_rocksdb(data.path()).expect("shutdown released the storage"));
    drop(TcpListener::bind(addr).await.unwrap());
    without_time(client.read_to_end(&mut Vec::new()))
        .await
        .unwrap();
    assert_eq!(fatal.check(), None);
}

// ---------------------------------------------------------------------------
// A caller that keeps the storage.
// ---------------------------------------------------------------------------

/// A leadership stream that the caller keeps and does not poll owns the storage. The stop waits for
/// it until its limit, logs that one time and returns. The storage closes with the stream.
#[tokio::test]
async fn a_leadership_stream_that_nobody_polls_holds_the_stop_until_its_limit() {
    let (node, _addr, data) = node().await;
    let fatal = node.fatal_signal();
    let stream = node.driver.leadership_events();
    let raft = node.storage_shutdown.as_ref().unwrap().raft.metrics();
    let _clock = stop_clock();
    let warnings = read_warnings();

    // The clock waits for the end of the raft core, so all the simulated time is the wait for the
    // storage.
    let raft_has_stopped = || raft.borrow_watched().running_state.is_err();
    let ((), took) = run_clock(node.shutdown(), STEP, raft_has_stopped).await;
    assert_limit(took, STORAGE_GRACE);
    let warnings = warnings.with("database");
    assert!(
        matches!(&warnings[..], [line] if line.contains("WARN") && line.contains("stream")),
        "{warnings:?}"
    );
    let refused = open_rocksdb(data.path()).expect_err("the stream keeps the database open");
    assert!(format!("{refused:?}").contains("LOCK"), "{refused:?}");

    drop(stream);
    wait_for_the_storage(data.path()).await;
    assert_eq!(fatal.check(), None);
}

// ---------------------------------------------------------------------------
// A connection with a call.
// ---------------------------------------------------------------------------

/// A snapshot call that the peer reads and that ends only when the test ends its stream.
struct OpenCall {
    stream: mpsc::Sender<SnapshotChunk>,
    reply: JoinHandle<Result<tonic::Response<RaftMessage>, tonic::Status>>,
}

async fn open_call(addr: SocketAddr) -> OpenCall {
    let mut client = RaftPeerServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let (stream, chunks) = mpsc::channel(1);
    let reply = tokio::spawn(async move { client.snapshot(ReceiverStream::new(chunks)).await });
    let header = SnapshotHeader {
        // It is older than the vote of the peer, which then refuses the snapshot with a reply and
        // does not read its data.
        vote: postcard::to_stdvec::<VoteOf<TypeConfig>>(&openraft::Vote::new(0, 1)).unwrap(),
        meta: postcard::to_stdvec(
            &openraft::type_config::alias::SnapshotMetaOf::<TypeConfig> {
                last_log_id: None,
                last_membership: Default::default(),
            },
        )
        .unwrap(),
        format_version: wire::stamp(BASELINE_WRITE_VERSION),
    };
    let header = ChunkKind::Header(header);
    // The buffers and the flow control windows on the way hold less than half of this data. When
    // the last chunk has left, the handler of the peer is thus reading the stream.
    let data = || ChunkKind::Data(vec![7; SNAPSHOT_CHUNK_SIZE]);
    for kind in std::iter::once(header).chain(std::iter::repeat_with(data).take(8)) {
        let chunk = SnapshotChunk { kind: Some(kind) };
        timeout(REAL_LIMIT, stream.send(chunk))
            .await
            .expect("the peer reads the stream")
            .unwrap();
    }
    OpenCall { stream, reply }
}

/// A call that ends within the grace gets its answer, and the stop ends with it.
#[tokio::test]
async fn a_call_that_ends_during_the_stop_gets_its_answer() {
    let (node, addr, _data) = node().await;
    let fatal = node.fatal_signal();
    let call = open_call(addr).await;
    let _clock = stop_clock();
    let warnings = read_warnings();

    let mut stop = pin!(node.shutdown());
    let (ended, _) = run_clock(timeout(STOP_GRACE / 2, &mut stop), STEP, || true).await;
    assert!(ended.is_err(), "the stop did not wait for the call");
    drop(call.stream);
    without_time(call.reply).await.unwrap().unwrap();
    without_time(stop).await;
    assert_eq!(warnings.of_the_peer_server(), Vec::<String>::new());
    assert_eq!(fatal.check(), None);
}

/// A call that does not end holds the stop until its limit and no longer. The node logs that one
/// time, and it is not a failure of the server.
#[tokio::test]
async fn a_call_that_does_not_end_holds_the_stop_until_its_limit() {
    let (node, addr, _data) = node().await;
    let fatal = node.fatal_signal();
    let call = open_call(addr).await;
    let _clock = stop_clock();
    let warnings = read_warnings();

    assert_limit(stop(node).await, STOP_GRACE);
    let warnings = warnings.of_the_peer_server();
    assert!(
        matches!(&warnings[..], [line] if line.contains("WARN") && line.contains("grace")),
        "{warnings:?}"
    );
    assert_eq!(fatal.check(), None);
    drop(call);
}

/// The limit of the stop also ends the call: the caller gets an error, and the storage that the
/// handler of the call uses is free.
#[tokio::test]
async fn the_limit_of_the_stop_ends_a_call_that_does_not_end() {
    let (node, addr, data) = node().await;
    let call = open_call(addr).await;
    let _clock = stop_clock();

    assert_stop_has_ended_in_time(stop(node).await);
    wait_until("the end of the call", || call.reply.is_finished()).await;
    call.reply.await.unwrap().unwrap_err();
    wait_for_the_storage(data.path()).await;
    drop(call.stream);
}
