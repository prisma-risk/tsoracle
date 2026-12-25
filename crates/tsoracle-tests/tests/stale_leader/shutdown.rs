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

//! What happens to the requests that wait for a leadership confirmation when the server, the caller
//! or the driver ends. Every request ends, and no task stays behind.

use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::FutureExt;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tonic::{Code, Status};
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;
use tsoracle_server::test_fakes::InMemoryDriver;

use crate::answers::{Client, assert_refused, get_ts};
use crate::cluster::SharedClock;
use crate::control_plane::{safe_frontier, safe_point};
use crate::controls::{Confirmation, Controls};
use crate::single_server::{SingleServer, build_server};
use crate::waits::wait_for;

/// Longest wait of a request for its confirmation, with some time for the tasks to run.
const REFUSAL_LIMIT: Duration = Duration::from_millis(1_600);

const REQUESTS_PER_ROUND: u64 = 10;

fn alive_tasks() -> usize {
    tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
}

/// Requests of each kind that waits for a confirmation. Each one ends before [`REFUSAL_LIMIT`].
fn send_requests(client: &Client) -> JoinSet<Result<(), Status>> {
    let mut requests = JoinSet::new();
    for index in 0..REQUESTS_PER_ROUND {
        let mut client = client.clone();
        requests.spawn(async move {
            let start = Instant::now();
            let outcome = match index % 3 {
                0 => get_ts(&mut client).await.map(drop),
                1 => safe_point(&mut client).await.map(drop),
                _ => safe_frontier(&mut client).await.map(drop),
            };
            assert!(start.elapsed() < REFUSAL_LIMIT, "{:?}", start.elapsed());
            outcome
        });
    }
    requests
}

/// Requests in both rounds of the server: some wait for the confirmation that runs, and some for
/// the next one.
async fn fill_both_rounds(client: &Client, controls: &Controls) -> JoinSet<Result<(), Status>> {
    let started = controls.counts().started;
    let mut requests = send_requests(client);
    wait_for("a confirmation that runs", || {
        (controls.counts().started > started).then_some(())
    })
    .await;
    let mut later = send_requests(client);
    tokio::time::sleep(Duration::from_millis(1)).await;
    requests.spawn(async move {
        while let Some(outcome) = later.join_next().await {
            outcome.expect("no request panics")?;
        }
        Ok(())
    });
    assert_eq!(controls.counts().running, 1, "one confirmation at a time");
    requests
}

async fn assert_each_is_refused(requests: JoinSet<Result<(), Status>>) {
    for outcome in requests.join_all().await {
        assert_refused("a request", &outcome.expect_err("no quorum confirmed it"));
    }
}

async fn wait_for_the_end_of_the_server(driver: &Weak<InMemoryDriver>, tasks_before: usize) {
    wait_for("the end of each task", || {
        (driver.strong_count() == 0 && alive_tasks() <= tasks_before).then_some(())
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn requests_end_when_the_server_stops() {
    let tasks_before = alive_tasks();
    let server = SingleServer::start().await;
    server.controls.set(Confirmation::Never);
    let requests = fill_both_rounds(&server.client, &server.controls).await;

    let start = Instant::now();
    let SingleServer {
        client,
        guard,
        controls,
        driver,
        ..
    } = server;
    guard.shutdown().await.expect("the server stops");
    assert!(start.elapsed() < REFUSAL_LIMIT, "the stop waits for nobody");
    drop(client);
    assert_each_is_refused(requests).await;
    assert!(start.elapsed() < REFUSAL_LIMIT, "{:?}", start.elapsed());
    wait_for_the_end_of_the_server(&driver, tasks_before).await;
    assert_eq!(controls.counts().running, 0);
}

/// The confirmation has no end by itself, so only the drop of the server stops it.
#[tokio::test(start_paused = true)]
async fn drop_of_the_server_and_its_callers_stops_the_confirmation_at_once() {
    let tasks_before = alive_tasks();
    let server = SingleServer::start().await;
    server.controls.set(Confirmation::Never);
    let requests = fill_both_rounds(&server.client, &server.controls).await;

    let start = Instant::now();
    drop(requests);
    let (controls, driver) = (server.controls.clone(), server.driver.clone());
    drop(server);
    wait_for_the_end_of_the_server(&driver, tasks_before).await;
    assert_eq!(controls.counts().running, 0);
    assert!(
        start.elapsed() < Duration::from_millis(100),
        "the task lived for {:?}",
        start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn cancelled_caller_takes_no_answer_from_the_others() {
    let server = SingleServer::start().await;
    let hold = server.controls.hold_next_confirmation();
    let mut first = server.client.clone();
    let started = server.controls.counts().started;
    let cancelled = tokio::spawn(async move { get_ts(&mut first).await });
    wait_for("a confirmation that runs", || {
        (server.controls.counts().started > started).then_some(())
    })
    .await;
    let others = send_requests(&server.client);
    let also_cancelled = send_requests(&server.client);
    tokio::time::sleep(Duration::from_millis(1)).await;

    // The first caller started the confirmation that the others wait for.
    cancelled.abort();
    drop(also_cancelled);
    tokio::time::sleep(Duration::from_millis(1)).await;
    hold.release();
    for outcome in others.join_all().await {
        outcome.expect("a quorum confirmed it");
    }
}

/// The confirmations end when no caller needs them, and the server is ready for the next one.
#[tokio::test(start_paused = true)]
async fn driver_that_never_answers_refuses_each_request_in_time() {
    let server = SingleServer::start().await;
    get_ts(&mut server.client.clone()).await.expect("a leader");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let tasks_before = alive_tasks();

    server.controls.set(Confirmation::Never);
    for _ in 0..3 {
        let requests = fill_both_rounds(&server.client, &server.controls).await;
        assert_each_is_refused(requests).await;
    }
    wait_for("the end of the last confirmation", || {
        (server.controls.counts().running == 0 && alive_tasks() <= tasks_before).then_some(())
    })
    .await;

    server.controls.set(Confirmation::Real);
    assert!(server.is_serving(), "a refusal does not end the leadership");
    get_ts(&mut server.client.clone()).await.expect("a leader");
}

#[tokio::test(start_paused = true)]
async fn driver_that_panics_refuses_and_the_next_request_gets_an_answer() {
    let server = SingleServer::start().await;
    server.controls.set(Confirmation::Panic);
    let start = Instant::now();
    assert_each_is_refused(send_requests(&server.client)).await;
    assert!(
        start.elapsed() < Duration::from_millis(100),
        "a panic is an answer, the requests need not wait for the limit"
    );
    assert_eq!(server.controls.counts().running, 0);

    server.controls.set(Confirmation::Real);
    get_ts(&mut server.client.clone()).await.expect("a leader");
}

/// The same over TCP, where the server waits for the requests that it already has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_stop_over_tcp_ends_each_waiting_request() {
    let controls = Controls::default();
    let leadership = InMemoryDriver::new();
    let (server, driver) = build_server(&controls, &leadership, Arc::new(SharedClock::start()));
    leadership.become_leader(tsoracle_core::Epoch(1));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = tokio::spawn(server.serve_with_listener(listener, async {
        let _ = stopped.await;
    }));

    let mut client = TsoServiceClient::connect(format!("http://{address}"))
        .await
        .expect("connect");
    let limit = Instant::now() + Duration::from_secs(30);
    while client.get_ts(one_timestamp()).await.is_err() {
        assert!(Instant::now() < limit, "the server never served");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    controls.set(Confirmation::Never);
    let started = controls.counts().started;
    let mut requests = JoinSet::new();
    for _ in 0..REQUESTS_PER_ROUND {
        let mut client = client.clone();
        let mut request = async move { client.get_ts(one_timestamp()).await }.boxed();
        // The first poll puts the request in the queue of the connection.
        assert!((&mut request).now_or_never().is_none());
        requests.spawn(request);
    }
    wait_for("a confirmation that runs", || {
        (controls.counts().started > started).then_some(())
    })
    .await;
    // A request that the server does not have when it stops gets the end of the connection and not
    // an answer. The connection keeps the order of the requests, so the answer to this last one,
    // which needs no confirmation, shows that the server has each request before it.
    let last = client
        .get_ts(tsoracle_proto::v1::GetTsRequest { count: 0 })
        .await;
    assert_eq!(last.unwrap_err().code(), Code::InvalidArgument);
    stop.send(()).unwrap();

    let ended = tokio::time::timeout(Duration::from_secs(30), async {
        for outcome in requests.join_all().await {
            let status = outcome.expect_err("no quorum confirmed it");
            assert!(
                matches!(
                    status.code(),
                    Code::FailedPrecondition | Code::Unavailable | Code::Cancelled | Code::Unknown
                ),
                "{status:?}"
            );
        }
        serving.await.expect("no panic").expect("a clean stop");
    })
    .await;
    assert!(ended.is_ok(), "the stop waits for a request without an end");
    wait_for("the end of the driver", || {
        (driver.strong_count() == 0).then_some(())
    })
    .await;
    assert_eq!(controls.counts().running, 0);
}

fn one_timestamp() -> tsoracle_proto::v1::GetTsRequest {
    tsoracle_proto::v1::GetTsRequest { count: 1 }
}
