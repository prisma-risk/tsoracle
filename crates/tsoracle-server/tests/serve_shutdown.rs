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

//! Coverage for listener binding, in-flight RPCs during shutdown, and the leader-watch lifecycle.
//!
//! Tests that need to connect use `serve_with_listener` with a pre-bound listener.

use core::pin::Pin;
use std::io::ErrorKind;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::Stream;
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::{Epoch, LeaseRecord};
use tsoracle_proto::v1::{
    AcquireLeaseRequest, GetTsRequest, GetTsResponse, tso_service_client::TsoServiceClient,
};
use tsoracle_server::{
    Server, ServerError, ServingState, SystemClock,
    test_fakes::{InMemoryDriver, MockClock, StallableDriver},
};

const CLIENT_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const TEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Spin until the leader-watch fence has entered `persist_high_water` (and, with
/// the driver stalled from call index 0, is now parked there). Polling the
/// driver's call counter makes the "watch task is wedged mid-fence" precondition
/// deterministic rather than timing-dependent.
async fn wait_until_persist_started(driver: &StallableDriver) {
    for _ in 0..2_000 {
        if driver.persist_call_count() >= 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("fence never reached persist_high_water within the polling window");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_with_listener_returns_ok_when_user_shutdown_fires() {
    // Bind a listener, hand it to `serve_with_listener`, then trigger the
    // user-shutdown future. Asserts the function returns Ok and the spawned
    // task drops the watch handle cleanly.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let driver = Arc::new(InMemoryDriver::new());
    driver.become_leader(Epoch(1));

    let server = Server::builder()
        .consensus_driver(driver.clone())
        .clock(Arc::new(SystemClock))
        .build()
        .unwrap();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve_task = tokio::spawn(async move {
        server
            .serve_with_listener(listener, async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // Give the server a moment to start accepting, then trigger user shutdown.
    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown_tx.send(()).unwrap();

    let outcome = tokio::time::timeout(Duration::from_secs(5), serve_task)
        .await
        .expect("serve_with_listener must return after user shutdown")
        .expect("spawned task panicked");
    assert!(outcome.is_ok(), "expected Ok, got {outcome:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_with_listener_resolves_when_watch_task_terminates() {
    // With a never-resolving user-shutdown future, the only exit path is the
    // watch task — the same configuration `Server::serve` sets up internally.
    // Use a driver whose leadership stream closes immediately (no leader ever
    // published) to drive that exit deterministically.
    //
    // Per #72, an EOF on the leadership stream is anomalous: the watch task
    // poisons serving state and returns `ServerError::WatchStreamClosed`,
    // which the serve loop forwards verbatim.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let driver: Arc<dyn ConsensusDriver> = Arc::new(ClosedStreamDriver);

    let server = Server::builder()
        .consensus_driver(driver)
        .clock(Arc::new(SystemClock))
        .build()
        .unwrap();

    let serve_task = tokio::spawn(async move {
        server
            .serve_with_listener(listener, futures::future::pending())
            .await
    });
    let outcome = tokio::time::timeout(Duration::from_secs(5), serve_task)
        .await
        .expect("serve must return after watch stream closes")
        .expect("spawned task panicked");
    match outcome {
        Err(ServerError::WatchStreamClosed) => {}
        other => panic!("expected WatchStreamClosed, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_binds_addr_and_resolves_when_watch_task_terminates() {
    // `Server::serve(addr)` is the addr-binding convenience over
    // `serve_with_shutdown(addr, pending())`: it owns the bind and wires a
    // never-resolving shutdown future, so the watch task is its only exit path.
    // A leadership stream that closes immediately drives that exit
    // deterministically, proving `serve` forwards the watch outcome verbatim
    // like the listener variant above.
    //
    // Reserve a loopback port and release it so `serve` can bind it itself; the
    // watch stream closes regardless of the bind, so the race window is benign.
    let addr = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();

    let driver: Arc<dyn ConsensusDriver> = Arc::new(ClosedStreamDriver);

    let server = Server::builder()
        .consensus_driver(driver)
        .clock(Arc::new(SystemClock))
        .build()
        .unwrap();

    let serve_task = tokio::spawn(async move { server.serve(addr).await });
    let outcome = tokio::time::timeout(Duration::from_secs(5), serve_task)
        .await
        .expect("serve must return after the watch stream closes")
        .expect("spawned task panicked");
    match outcome {
        Err(ServerError::WatchStreamClosed) => {}
        other => panic!("expected WatchStreamClosed, got {other:?}"),
    }
}

#[tokio::test]
async fn serve_with_shutdown_reports_the_occupied_address_and_bind_cause() {
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = occupied.local_addr().unwrap();
    let server = Server::builder()
        .consensus_driver(Arc::new(InMemoryDriver::new()))
        .clock(Arc::new(SystemClock))
        .build()
        .unwrap();

    match server
        .serve_with_shutdown(addr, futures::future::pending())
        .await
    {
        Err(ServerError::Bind {
            addr: failed,
            source,
        }) => {
            assert_eq!(failed, addr);
            assert_eq!(source.kind(), ErrorKind::AddrInUse);
        }
        other => panic!("expected a bind error for {addr}, got {other:?}"),
    }
    drop(occupied);
}

#[tokio::test]
async fn client_call_released_during_shutdown_gets_its_answer() {
    let ClientCall {
        mut serving,
        stop,
        release,
        mut reply,
        ..
    } = client_call_in_progress().await;
    tokio::time::pause();
    let stopping = Instant::now();
    stop.send(()).unwrap();
    assert!(
        timeout(CLIENT_SHUTDOWN_GRACE / 2, &mut serving)
            .await
            .is_err()
    );
    assert!(!reply.is_finished());

    // Keep virtual time at the halfway point while the reply travels over TCP.
    let (hold_clock, held) = std::sync::mpsc::channel::<()>();
    let clock_guard = tokio::task::spawn_blocking(move || held.recv_timeout(TEST_TIMEOUT));
    release.send(()).expect("the request is still in flight");
    let answer = timeout(CLIENT_SHUTDOWN_GRACE / 2, &mut reply)
        .await
        .expect("the released request did not get its reply within the grace")
        .unwrap()
        .unwrap();
    assert_eq!(answer.count, 1);
    timeout(CLIENT_SHUTDOWN_GRACE / 2, serving)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(stopping.elapsed() < CLIENT_SHUTDOWN_GRACE);
    drop(hold_clock);
    assert_eq!(
        clock_guard.await.unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
    );
}

#[tokio::test]
async fn client_call_still_in_flight_at_the_shutdown_limit_is_cancelled() {
    let ClientCall {
        mut serving,
        stop,
        release,
        reply,
        driver,
        mut client,
    } = client_call_in_progress().await;
    let high_water = driver.inner.current_high_water();
    timeout(TEST_TIMEOUT, driver.confirmed.notified())
        .await
        .expect("the timestamp request must reach leadership confirmation");
    let lease = tokio::spawn(async move {
        client
            .acquire_lease(AcquireLeaseRequest {
                holder: b"waiting".to_vec(),
                holder_epoch: 1,
                ttl_ms: 5_000,
            })
            .await
    });
    // This TTL fits the limit. Once confirmed, the acquire waits for the extension slot
    // held by GetTs, so shutdown must cancel it before it can prepare and persist a bound.
    timeout(TEST_TIMEOUT, driver.confirmed.notified())
        .await
        .expect("the acquire must reach leadership confirmation");
    tokio::time::pause();
    let stopping = Instant::now();
    stop.send(()).unwrap();
    assert!(
        timeout(CLIENT_SHUTDOWN_GRACE / 2, &mut serving)
            .await
            .is_err()
    );
    assert!(!reply.is_finished());
    assert!(!lease.is_finished());
    assert!(!release.is_closed());

    timeout(CLIENT_SHUTDOWN_GRACE / 2 + Duration::from_secs(1), serving)
        .await
        .expect("the blocked request must not extend the shutdown grace")
        .unwrap()
        .unwrap();
    // Tokio's timer can round up by one millisecond.
    let elapsed = stopping.elapsed();
    assert!(
        (CLIENT_SHUTDOWN_GRACE..=CLIENT_SHUTDOWN_GRACE + Duration::from_millis(1))
            .contains(&elapsed),
        "public server shutdown took {elapsed:?}"
    );
    assert!(
        release.is_closed(),
        "shutdown returned before dropping the request"
    );
    assert_eq!(driver.inner.current_high_water(), high_water);
    assert!(driver.inner.current_leases().is_empty());
    tokio::time::resume();
    timeout(TEST_TIMEOUT, reply)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    timeout(TEST_TIMEOUT, lease)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
}

struct ClientCall {
    serving: JoinHandle<Result<(), ServerError>>,
    stop: oneshot::Sender<()>,
    release: oneshot::Sender<()>,
    reply: JoinHandle<Result<GetTsResponse, tonic::Status>>,
    driver: Arc<GatedPersist>,
    client: TsoServiceClient<tonic::transport::Channel>,
}

async fn client_call_in_progress() -> ClientCall {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let driver = Arc::new(GatedPersist::default());
    driver.inner.become_leader(Epoch(1));
    let clock = Arc::new(MockClock::new(1_000));
    let server = Server::builder()
        .consensus_driver(driver.clone())
        .clock(clock.clone())
        .window_ahead(Duration::from_secs(1))
        .timestamp_lead_limit(Duration::from_secs(5))
        .unwrap()
        .build()
        .unwrap();
    let mut state = server.subscribe();
    let (stop, shutdown) = oneshot::channel();
    let serving = tokio::spawn(server.serve_with_listener(listener, async {
        shutdown.await.unwrap();
    }));
    let client = timeout(TEST_TIMEOUT, async {
        state
            .wait_for(|state| matches!(state, ServingState::Serving))
            .await
            .unwrap();
        TsoServiceClient::connect(format!("http://{addr}"))
            .await
            .unwrap()
    })
    .await
    .expect("the server did not become ready");

    let (started, entered) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *driver.gate.lock().unwrap() = Some(PersistGate { started, released });
    // Move past the initial window so GetTs has to persist an extension.
    clock.advance(2_000);
    let mut timestamp_client = client.clone();
    let reply = tokio::spawn(async move {
        timestamp_client
            .get_ts(GetTsRequest { count: 1 })
            .await
            .map(tonic::Response::into_inner)
    });
    timeout(TEST_TIMEOUT, entered)
        .await
        .expect("the request did not reach persist_high_water")
        .unwrap();
    ClientCall {
        serving,
        stop,
        release,
        reply,
        driver,
        client,
    }
}

struct PersistGate {
    started: oneshot::Sender<()>,
    released: oneshot::Receiver<()>,
}

#[derive(Default)]
struct GatedPersist {
    inner: InMemoryDriver,
    gate: Mutex<Option<PersistGate>>,
    confirmed: Notify,
}

#[async_trait::async_trait]
impl ConsensusDriver for GatedPersist {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        self.inner.leadership_events()
    }

    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        self.inner.load_high_water().await
    }

    async fn confirm_leadership(&self, _epoch: Epoch) -> Result<(), ConsensusError> {
        self.confirmed.notify_one();
        Ok(())
    }

    async fn persist_high_water(&self, at_least: u64, epoch: Epoch) -> Result<u64, ConsensusError> {
        let gate = self.gate.lock().unwrap().take();
        if let Some(PersistGate { started, released }) = gate {
            started.send(()).unwrap();
            released.await.unwrap();
        }
        self.inner.persist_high_water(at_least, epoch).await
    }

    async fn load_leases(&self) -> Result<Vec<LeaseRecord>, ConsensusError> {
        self.inner.load_leases().await
    }

    async fn persist_leases(
        &self,
        live: &[LeaseRecord],
        epoch: Epoch,
    ) -> Result<(), ConsensusError> {
        self.inner.persist_leases(live, epoch).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_with_listener_translates_watch_panic_to_server_error() {
    // A driver whose `leadership_events()` panics on first poll triggers
    // `catch_unwind` in `into_router`, which republishes NotServing and
    // re-raises. The outer serve loop then surfaces it as
    // `ServerError::WatchPanic`. This path exercises the catch_unwind
    // branch in `into_router`, `panic_payload_to_string`, and the
    // join-handle error mapping in `join_to_server_result`.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let driver: Arc<dyn ConsensusDriver> = Arc::new(PanickingDriver);

    let server = Server::builder()
        .consensus_driver(driver)
        .clock(Arc::new(SystemClock))
        .build()
        .unwrap();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve_task = tokio::spawn(async move {
        server
            .serve_with_listener(listener, async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let outcome = tokio::time::timeout(Duration::from_secs(5), serve_task)
        .await
        .expect("serve_with_listener must return after watch panic")
        .expect("spawned task panicked");
    let _ = shutdown_tx; // unused; the watch arm exits first

    match outcome {
        Err(ServerError::WatchPanic { payload, .. }) => {
            assert!(payload.contains("watch boom"), "got {payload}");
        }
        other => panic!("expected WatchPanic, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_returns_within_grace_when_a_driver_call_hangs() {
    // Regression for the shutdown-stall hazard: the leader-watch fence observes
    // its cooperative-cancel signal only at `select!` boundaries, never inside a
    // fence attempt. A `persist_high_water` that never returns (the driver trait
    // places no latency bound) therefore parks the watch task upstream of any
    // cancel-observing await, so dropping the cancel sender cannot stop it. Left
    // unbounded, `serve_inner` would block process exit until the kubelet
    // escalates to SIGKILL. With a configured `shutdown_grace`, the serve path
    // must abort the wedged task once the grace elapses and return promptly.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let driver = Arc::new(StallableDriver::new());
    // Stall every persist from call index 0: the fence's own persist wedges.
    driver.stall_from(0);
    driver.become_leader(Epoch(1));

    let server = Server::builder()
        .consensus_driver(driver.clone())
        .clock(Arc::new(SystemClock))
        .shutdown_grace(Duration::from_millis(200))
        .build()
        .unwrap();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serve_task = tokio::spawn(async move {
        server
            .serve_with_listener(listener, async {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // The fence must be parked in the stalled persist before we ask to stop, so
    // the cancel genuinely arrives while a driver call is in flight.
    wait_until_persist_started(&driver).await;
    shutdown_tx.send(()).unwrap();

    let outcome = tokio::time::timeout(Duration::from_secs(3), serve_task)
        .await
        .expect("serve must return after the grace elapses even though the driver is wedged")
        .expect("spawned task panicked");
    assert!(
        outcome.is_ok(),
        "a shutdown that forcibly aborts a wedged watch task reports Ok, got {outcome:?}"
    );

    // Release the held persist so the (now-aborted) future tears down cleanly.
    driver.release();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_guard_shutdown_returns_within_grace_when_a_driver_call_hangs() {
    // The embedder-facing analogue: `WatchGuard::shutdown` awaits the same watch
    // task. A wedged `persist_high_water` must not block an embedder's shutdown
    // either — the grace bounds the cooperative wait, then the task is aborted.
    let driver = Arc::new(StallableDriver::new());
    driver.stall_from(0);
    driver.become_leader(Epoch(1));

    let server = Server::builder()
        .consensus_driver(driver.clone())
        .clock(Arc::new(SystemClock))
        .shutdown_grace(Duration::from_millis(200))
        .build()
        .unwrap();

    let (_routes, guard) = server.into_router().expect("into_router must succeed");

    wait_until_persist_started(&driver).await;

    let outcome = tokio::time::timeout(Duration::from_secs(3), guard.shutdown())
        .await
        .expect("WatchGuard::shutdown must return after the grace elapses even when wedged");
    assert!(
        outcome.is_ok(),
        "a forced abort on shutdown reports Ok (the stop was requested), got {outcome:?}"
    );

    driver.release();
}

/// Driver whose `leadership_events()` stream resolves to `None` immediately,
/// modelling a driver that shut down before publishing any state.
struct ClosedStreamDriver;

#[async_trait::async_trait]
impl ConsensusDriver for ClosedStreamDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        Box::pin(futures::stream::empty())
    }
    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        Ok(0)
    }
    async fn persist_high_water(
        &self,
        _at_least: u64,
        _epoch: Epoch,
    ) -> Result<u64, ConsensusError> {
        Ok(0)
    }
}

/// Driver whose `leadership_events()` panics on construction — exercises the
/// `catch_unwind` arm in the leader-watch task. The panic message is the
/// `&'static str` form, hitting the matching branch in
/// `panic_payload_to_string`.
struct PanickingDriver;

#[async_trait::async_trait]
impl ConsensusDriver for PanickingDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        panic!("watch boom");
    }
    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        Ok(0)
    }
    async fn persist_high_water(
        &self,
        _at_least: u64,
        _epoch: Epoch,
    ) -> Result<u64, ConsensusError> {
        Ok(0)
    }
}
