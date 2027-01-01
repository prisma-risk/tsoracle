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

//! A server with no timestamp lead limit: the number of durable writes under load. The literals
//! were recorded on the last version in which a caller extended the window for all callers and then
//! tried again. The file uses only the API of that version, so it can run there without a change.

use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use futures::future::join_all;
use futures::{Stream, StreamExt, poll};
use tokio::runtime::Builder;
use tokio::sync::{Barrier, watch};
use tonic::Status;
use tonic::service::Routes;
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::Epoch;
use tsoracle_proto::v1::{GetTsRequest, GetTsResponse, tso_service_client::TsoServiceClient};
use tsoracle_server::test_fakes::MockClock;
use tsoracle_server::{Clock, Server, ServingState, WatchGuard};

const START_MS: u64 = 1_000_000;
/// All timestamps of one millisecond.
const FULL_MS: u32 = 262_144;
const FAILOVER_MS: u64 = 1_000;

/// Leads epoch 1, and counts the writes of the high-water.
struct CountingDriver {
    high_water: AtomicU64,
    writes: AtomicU64,
    gate_is_open: watch::Sender<bool>,
}

impl CountingDriver {
    fn writes(&self) -> u64 {
        self.writes.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl ConsensusDriver for CountingDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        let leader = LeaderState::Leader { epoch: Epoch(1) };
        futures::stream::iter([leader])
            .chain(futures::stream::pending())
            .boxed()
    }

    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        Ok(self.high_water.load(Ordering::SeqCst))
    }

    // The default goes through the persist call, which this driver counts.
    async fn confirm_leadership(&self, _: Epoch) -> Result<(), ConsensusError> {
        Ok(())
    }

    async fn persist_high_water(&self, at_least: u64, _: Epoch) -> Result<u64, ConsensusError> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        let mut open = self.gate_is_open.subscribe();
        open.wait_for(|open| *open).await.expect("the gate exists");
        let before = self.high_water.fetch_max(at_least, Ordering::SeqCst);
        Ok(before.max(at_least))
    }
}

struct Node {
    driver: Arc<CountingDriver>,
    client: TsoServiceClient<Routes>,
    watch: WatchGuard,
}

impl Node {
    /// A node that serves. Its fence made the first write.
    async fn start(clock: Arc<dyn Clock>, window_ahead_ms: u64) -> Self {
        let driver = Arc::new(CountingDriver {
            high_water: AtomicU64::new(START_MS),
            writes: AtomicU64::new(0),
            gate_is_open: watch::Sender::new(true),
        });
        let server = Server::builder()
            .consensus_driver(driver.clone())
            .clock(clock)
            .window_ahead(Duration::from_millis(window_ahead_ms))
            .failover_advance(Duration::from_millis(FAILOVER_MS))
            .build()
            .unwrap();
        let mut state = server.subscribe();
        let (routes, watch) = server.into_router().unwrap();
        state
            .wait_for(|state| matches!(state, ServingState::Serving))
            .await
            .unwrap();
        Node {
            driver,
            client: TsoServiceClient::new(routes),
            watch,
        }
    }
}

async fn get_ts(
    client: &mut TsoServiceClient<Routes>,
    count: u32,
) -> Result<GetTsResponse, Status> {
    Ok(client.get_ts(GetTsRequest { count }).await?.into_inner())
}

/// What the callers of one run got.
#[derive(Default)]
struct Run {
    writes: u64,
    given: Vec<GetTsResponse>,
    refused: Vec<Status>,
}

/// Run `callers` callers on `THREADS` threads. Each caller sends `calls` requests in sequence.
///
/// Each thread has its own runtime, whose time stands still. The server gives a request a limited
/// time, so the speed of the host can otherwise change the result.
fn run(callers: usize, calls: usize, count: u32, window_ahead_ms: u64, advance_ms: u64) -> Run {
    const THREADS: usize = 8;
    let server_runtime = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let clock = Arc::new(MockClock::new(START_MS));
    let node = server_runtime.block_on(Node::start(clock.clone(), window_ahead_ms));
    clock.advance(advance_ms);
    let writes = node.driver.writes();

    // A confirmation of the leadership runs on the runtime of one of its requests, so no runtime
    // ends before all callers have their answers.
    let all_done = Barrier::new(THREADS);
    let on_one_thread = || {
        let runtime = Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            // Paused time goes to the next timer when a runtime is idle, except while a blocking
            // task runs.
            let (stop, stopped) = mpsc::channel::<()>();
            let hold = tokio::task::spawn_blocking(move || stopped.recv().is_err());
            let callers = (0..callers / THREADS).map(|_| {
                let mut client = node.client.clone();
                tokio::spawn(async move {
                    let mut answers = Vec::with_capacity(calls);
                    for _ in 0..calls {
                        answers.push(get_ts(&mut client, count).await);
                    }
                    answers
                })
            });
            let answers = join_all(callers).await;
            all_done.wait().await;
            drop(stop);
            hold.await.unwrap();
            answers
        })
    };
    let answers: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS).map(|_| scope.spawn(on_one_thread)).collect();
        threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .flat_map(Result::unwrap)
            .collect()
    });

    let mut run = Run {
        writes: node.driver.writes() - writes,
        ..Run::default()
    };
    for answer in answers {
        match answer {
            Ok(given) => run.given.push(given),
            Err(status) => run.refused.push(status),
        }
    }
    let Node { client, watch, .. } = node;
    drop(client);
    server_runtime.block_on(watch.shutdown()).unwrap();
    run
}

#[test]
fn callers_with_full_counts_are_all_served_with_the_recorded_number_of_writes() {
    const CALLERS: usize = 512;
    const CALLS: usize = 20;
    const RUNS: usize = 10;
    // The fence gives 1,001 ms, and each write gives one millisecond more than the window ahead.
    // With windows of one millisecond, the older version refused calls, and each of them saved the
    // write that it needed. That literal is the sum of its writes and its refused calls.
    let loads = [(3_000, 4), (20, 440), (0, 9_239)].map(|(window_ahead_ms, recorded_writes)| {
        let runs: Vec<_> = (0..RUNS)
            .map(|_| run(CALLERS, CALLS, FULL_MS, window_ahead_ms, 0))
            .collect();
        let writes: Vec<_> = runs.iter().map(|run| run.writes).collect();
        let refused: Vec<_> = runs.iter().map(|run| run.refused.len()).collect();
        println!("window {window_ahead_ms} ms: writes {writes:?}, refused {refused:?}");
        (runs, writes, recorded_writes)
    });
    for (runs, writes, recorded_writes) in loads {
        for run in &runs {
            assert!(
                run.refused.is_empty(),
                "a healthy leader refused {} calls: {:?}",
                run.refused.len(),
                run.refused.first()
            );
            let given: HashSet<_> = run.given.iter().map(|given| given.physical_ms).collect();
            assert_eq!(
                given.len(),
                CALLERS * CALLS,
                "each millisecond is given once"
            );
            assert_eq!(
                given.iter().max(),
                Some(&(START_MS + (CALLERS * CALLS) as u64))
            );
        }
        assert_eq!(writes, [recorded_writes; RUNS]);
    }
}

#[test]
fn a_burst_after_an_idle_time_needs_one_write() {
    const CALLERS: usize = 4_096;
    for window_ahead_ms in [0, 3_000] {
        for _ in 0..10 {
            let run = run(CALLERS, 1, 1, window_ahead_ms, 100_000);
            assert!(run.refused.is_empty(), "{:?}", run.refused.first());
            let given: HashSet<_> = run
                .given
                .iter()
                .map(|given| (given.physical_ms, given.logical_start))
                .collect();
            assert_eq!(given.len(), CALLERS, "each timestamp is given once");
            assert_eq!(run.writes, 1, "window {window_ahead_ms} ms");
        }
    }
}

/// A clock that moves 1 ms at each read.
struct TickingClock(AtomicU64);

impl Clock for TickingClock {
    fn now_ms(&self) -> u64 {
        self.0.fetch_add(1, Ordering::SeqCst)
    }
}

/// The callers wait together behind one durable write, and each one has its own clock sample. The
/// window is shorter than the time between the first and the last sample. The end of a window comes
/// from a sample after the wait, so the number of writes can be lower than the recorded one.
#[tokio::test(start_paused = true)]
async fn a_burst_with_short_windows_and_a_moving_clock_needs_no_more_writes_than_before() {
    const CALLERS: usize = 200;
    for (window_ahead_ms, recorded_writes) in [(0, 200), (1, 100), (10, 19), (100, 2)] {
        let clock = Arc::new(TickingClock(AtomicU64::new(START_MS)));
        let node = Node::start(clock.clone(), window_ahead_ms).await;
        clock.0.fetch_add(10_000, Ordering::SeqCst);
        let writes = node.driver.writes();
        node.driver.gate_is_open.send_replace(false);

        let mut burst: Vec<_> = (0..CALLERS)
            .map(|_| {
                let mut client = node.client.clone();
                Box::pin(async move { get_ts(&mut client, 1).await })
            })
            .collect();
        // The first rounds take the requests past their leadership confirmation.
        for _ in 0..10 {
            for call in &mut burst {
                assert!(poll!(call.as_mut()).is_pending());
                tokio::task::yield_now().await;
            }
        }
        assert_eq!(node.driver.writes(), writes + 1, "the others wait");
        node.driver.gate_is_open.send_replace(true);
        for given in join_all(burst).await {
            given.expect("a healthy leader serves each call");
        }
        let writes = node.driver.writes() - writes;
        println!("window {window_ahead_ms} ms: {writes} writes, recorded {recorded_writes}");
        assert!(
            writes <= recorded_writes,
            "window {window_ahead_ms} ms: {writes} writes, recorded {recorded_writes}"
        );
        node.watch.shutdown().await.unwrap();
    }
}
