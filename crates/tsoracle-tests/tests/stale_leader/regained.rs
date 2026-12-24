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

//! A leader that is replaced and wins again while a request waits. The request belongs to the first
//! leadership, and the second one must not answer it.

use std::time::Duration;

use tokio::task::JoinHandle;
use tokio::time::Instant;
use tonic::Status;

use crate::answers::{Client, Timestamp, assert_refused, get_ts};
use crate::cluster::{Cluster, acquire_lease};
use crate::control_plane::{release, renew, safe_frontier};
use crate::controls::{ControlSet, Controls};
use crate::failover::Failover;
use crate::waits::{WINDOW_AHEAD, wait_for};

/// The server refuses a request without a confirmation after this time. A refusal before it comes
/// from a check, not from the clock.
const CONFIRMATION_LIMIT: Duration = Duration::from_millis(1_500);

/// Longer than each test, so no lease in these tests ends by time.
const LEASE_TTL: Duration = Duration::from_secs(60);

fn request(client: Client) -> JoinHandle<Result<Timestamp, Status>> {
    tokio::spawn(async move { get_ts(&mut client.clone()).await })
}

async fn answer(mut client: Client) -> Timestamp {
    get_ts(&mut client).await.expect("a healthy leader answers")
}

async fn wait_for_confirmations(controls: &Controls, started: u64) {
    wait_for("a confirmation", || {
        (controls.counts().started >= started).then_some(())
    })
    .await;
}

/// Wait until every confirmation that started is over, and until its waiters took the verdict.
async fn wait_for_verdicts(controls: &Controls) {
    wait_for("the end of the confirmations", || {
        (controls.counts().running == 0).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(5)).await;
}

/// The confirmation of the first leadership reaches the driver when the node leads again. The
/// driver is asked for an epoch that is over, on a node that has a quorum.
pub async fn late_confirmation<F: Failover>() {
    let controls = ControlSet::default();
    let cluster = F::start(&controls).await;
    let leader = cluster.leader().await;
    answer(cluster.client(leader)).await;

    let before = controls.of(leader).counts();
    let hold = controls.of(leader).hold_next_confirmation();
    let started_at = Instant::now();
    let waiting = request(cluster.client(leader));
    wait_for_confirmations(&controls.of(leader), before.started + 1).await;

    let successor = cluster.depose(leader).await;
    let from_successor = answer(cluster.client(successor)).await;
    cluster.elect(leader, successor).await;
    wait_for("the node serves again", || {
        cluster.is_serving(leader).then_some(())
    })
    .await;
    assert!(!waiting.is_finished(), "the request still waits");
    hold.release();
    let status = waiting
        .await
        .unwrap()
        .expect_err("the first leadership is over");
    assert_refused("GetTs", &status);
    assert!(
        started_at.elapsed() < CONFIRMATION_LIMIT,
        "the refusal came from the clock after {:?}",
        started_at.elapsed()
    );
    assert_eq!(
        controls.of(leader).counts().confirmed,
        before.confirmed,
        "the driver confirmed a leadership that is over"
    );

    let again = answer(cluster.client(leader)).await;
    assert!(again > from_successor, "{again:?} after {from_successor:?}");
}

#[tokio::test(start_paused = true)]
async fn openraft_refuses_a_late_confirmation_of_the_first_leadership() {
    late_confirmation::<Cluster>().await;
}

/// The confirmation is in the consensus of the lost leader, and the lead changes twice around it.
pub async fn confirmation_in_flight<F: Failover>(lose: impl Fn(&F, u64)) {
    let controls = ControlSet::default();
    let cluster = F::start(&controls).await;
    let leader = cluster.leader().await;
    answer(cluster.client(leader)).await;

    let before = controls.of(leader).counts();
    lose(&cluster, leader);
    let waiting = request(cluster.client(leader));
    wait_for_confirmations(&controls.of(leader), before.started + 1).await;
    assert_eq!(controls.of(leader).counts().running, 1, "it has no quorum");

    let successor = cluster.depose(leader).await;
    let from_successor = answer(cluster.client(successor)).await;
    cluster.elect(leader, successor).await;
    wait_for("the node serves again", || {
        cluster.is_serving(leader).then_some(())
    })
    .await;
    let again = answer(cluster.client(leader)).await;
    assert!(again > from_successor, "{again:?} after {from_successor:?}");

    let status = waiting
        .await
        .unwrap()
        .expect_err("the first leadership is over");
    assert_refused("GetTs", &status);
}

#[tokio::test(start_paused = true)]
async fn openraft_refuses_a_request_whose_confirmation_was_in_flight() {
    confirmation_in_flight::<Cluster>(|cluster, id| cluster.network().isolate(id)).await;
}

/// A confirmation of the first leadership that has no end does not stop the second one. The first
/// request of the second leadership also ends the wait of the old request.
async fn stuck_confirmation<F: Failover>() {
    let controls = ControlSet::default();
    let cluster = F::start(&controls).await;
    let leader = cluster.leader().await;
    answer(cluster.client(leader)).await;

    let started = controls.of(leader).counts().started;
    let _stuck = controls.of(leader).hold_next_confirmation();
    let started_at = Instant::now();
    let running = request(cluster.client(leader));
    wait_for_confirmations(&controls.of(leader), started + 1).await;
    let collecting = request(cluster.client(leader));

    let successor = cluster.depose(leader).await;
    let from_successor = answer(cluster.client(successor)).await;
    cluster.elect(leader, successor).await;
    wait_for("the node serves again", || {
        cluster.is_serving(leader).then_some(())
    })
    .await;
    let again = answer(cluster.client(leader)).await;
    assert!(again > from_successor, "{again:?} after {from_successor:?}");
    for old in [running, collecting] {
        let status = old
            .await
            .unwrap()
            .expect_err("the first leadership is over");
        assert_refused("GetTs", &status);
    }
    assert!(
        started_at.elapsed() < CONFIRMATION_LIMIT,
        "the old requests waited for the clock: {:?}",
        started_at.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn openraft_answers_while_an_old_confirmation_has_no_end() {
    stuck_confirmation::<Cluster>().await;
}

/// The confirmation of a request ended in the first leadership, and its grant comes from the second
/// one. The confirmation does not cover that grant.
///
/// One request extends the window and holds the slot. The other one waits for the slot, so it takes
/// its grant from the window of the second leadership.
async fn grant_of_the_second_leadership<F: Failover>() {
    let controls = ControlSet::default();
    let cluster = F::start(&controls).await;
    let leader = cluster.leader().await;
    answer(cluster.client(leader)).await;
    tokio::time::sleep(WINDOW_AHEAD + Duration::from_secs(1)).await;

    let persists = controls.of(leader).persists();
    let hold = controls.of(leader).hold_next_persist();
    let extends = request(cluster.client(leader));
    let waits = request(cluster.client(leader));
    wait_for("the extension of the window", || {
        (controls.of(leader).persists() > persists).then_some(())
    })
    .await;
    wait_for_verdicts(&controls.of(leader)).await;
    let confirmed = controls.of(leader).counts();

    let successor = cluster.depose(leader).await;
    let from_successor = answer(cluster.client(successor)).await;
    cluster.elect(leader, successor).await;
    assert_eq!(
        controls.of(leader).counts().started,
        confirmed.started,
        "the requests use the confirmation of the first leadership"
    );
    assert!(!extends.is_finished() && !waits.is_finished());
    hold.release();
    for old in [extends, waits] {
        let status = old
            .await
            .unwrap()
            .expect_err("no confirmation covers this grant");
        assert_refused("GetTs", &status);
    }

    wait_for("the node serves again", || {
        cluster.is_serving(leader).then_some(())
    })
    .await;
    let again = answer(cluster.client(leader)).await;
    assert!(again > from_successor, "{again:?} after {from_successor:?}");
}

#[tokio::test(start_paused = true)]
async fn openraft_refuses_a_grant_of_the_second_leadership() {
    grant_of_the_second_leadership::<Cluster>().await;
}

/// The peers reach the first leader again in the moment in which its successor is lost. Only the
/// third node can tell it that its leadership is over. The first node wins again after that.
///
/// The third node always leads in between: it has log entries of the successor that the first node
/// does not have, so it refuses its vote to the first node.
#[tokio::test(start_paused = true)]
async fn openraft_leader_that_returns_when_its_successor_is_lost_does_not_go_back() {
    let controls = ControlSet::default();
    let cluster = <Cluster as Failover>::start(&controls).await;
    let first = Failover::leader(&cluster).await;
    let mut client = cluster.client(first);
    get_ts(&mut client).await.expect("a healthy leader answers");

    cluster.network().isolate(first);
    let peers = cluster.peers_of(first);
    let successor = cluster.wait_for_serving(&peers).await;
    let from_successor = answer(cluster.client(successor)).await;
    let third = peers.into_iter().find(|id| *id != successor).unwrap();

    cluster.network().isolate(successor);
    cluster.network().heal(first);
    let limit = Instant::now() + Duration::from_secs(60);
    while !cluster.is_serving(third) {
        assert!(Instant::now() < limit, "node {third} does not lead");
        if let Ok(answer) = get_ts(&mut client).await {
            assert!(
                answer > from_successor,
                "{answer:?} after {from_successor:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    let from_third = answer(cluster.client(third)).await;
    assert!(
        from_third > from_successor,
        "{from_third:?} after {from_successor:?}"
    );
    cluster.elect(first, third).await;
    wait_for("the node serves again", || {
        cluster.is_serving(first).then_some(())
    })
    .await;
    let again = answer(client).await;
    assert!(again > from_third, "{again:?} after {from_third:?}");
}

/// Which node leads when the lease calls read the lease table.
#[derive(Clone, Copy, Debug, PartialEq)]
enum LeadAtTheRead {
    /// Another node. The table of this one is empty.
    Successor,
    /// The same node in a later epoch. Its table holds what its successor wrote.
    SameNodeAgain,
}

/// Three lease calls have their confirmation and wait for the slot when the leadership ends. The
/// successor releases the lease, so each answer of the first leadership is wrong.
async fn lease_calls_across_a_change(lead: LeadAtTheRead) {
    let controls = ControlSet::default();
    let cluster = <Cluster as Failover>::start(&controls).await;
    let leader = Failover::leader(&cluster).await;
    cluster.activate_leases(leader).await;
    let lease = acquire_lease(&mut cluster.client(leader), "holder", LEASE_TTL)
        .await
        .expect("a healthy leader grants a lease");

    let persists = controls.of(leader).persists();
    let hold = controls.of(leader).hold_next_persist();
    let mut client = cluster.client(leader);
    let blocker =
        tokio::spawn(async move { acquire_lease(&mut client, "blocker", LEASE_TTL).await });
    wait_for("the grant that holds the slot", || {
        (controls.of(leader).persists() > persists).then_some(())
    })
    .await;

    let confirmed = controls.of(leader).counts().confirmed;
    let mut client = cluster.client(leader);
    let acquire = tokio::spawn(async move {
        acquire_lease(&mut client, "holder", LEASE_TTL)
            .await
            .map(|answer| format!("{answer:?}"))
    });
    let mut client = cluster.client(leader);
    let renewal = tokio::spawn(async move {
        renew(&mut client, lease.lease_id)
            .await
            .map(|answer| format!("{answer:?}"))
    });
    let mut client = cluster.client(leader);
    let end = tokio::spawn(async move {
        release(&mut client, lease.lease_id)
            .await
            .map(|answer| format!("{answer:?}"))
    });
    wait_for("the confirmation of the lease calls", || {
        (controls.of(leader).counts().confirmed > confirmed).then_some(())
    })
    .await;
    wait_for_verdicts(&controls.of(leader)).await;
    let confirmed = controls.of(leader).counts();

    let successor = cluster.depose(leader).await;
    release(&mut cluster.client(successor), lease.lease_id)
        .await
        .expect("the successor releases the lease");
    let frontier = safe_frontier(&mut cluster.client(successor))
        .await
        .expect("the successor serves");
    if lead == LeadAtTheRead::SameNodeAgain {
        cluster.elect(leader, successor).await;
    }
    assert_eq!(
        controls.of(leader).counts().started,
        confirmed.started,
        "the lease calls use the confirmation of the first leadership"
    );
    for call in [&acquire, &renewal, &end] {
        assert!(!call.is_finished(), "the call waits for the slot");
    }
    hold.release();

    for (name, call) in [
        ("AcquireLease", acquire),
        ("RenewLease", renewal),
        ("ReleaseLease", end),
    ] {
        match call.await.unwrap() {
            Ok(answer) => panic!("{name} answered {answer} after the leadership ended"),
            Err(status) => assert_refused(name, &status),
        }
    }
    let blocked = blocker.await.unwrap().expect_err("the leadership ended");
    assert_refused("AcquireLease", &blocked);

    // No refused call changed the table.
    let now = match lead {
        LeadAtTheRead::Successor => successor,
        LeadAtTheRead::SameNodeAgain => cluster.wait_for_serving(&[leader]).await,
    };
    let after = safe_frontier(&mut cluster.client(now))
        .await
        .expect("the leader serves");
    assert!(
        after.physical_ms >= frontier.physical_ms,
        "the frontier went back from {frontier:?} to {after:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn lease_calls_get_no_answer_from_the_table_of_a_leader_that_ended() {
    lease_calls_across_a_change(LeadAtTheRead::Successor).await;
}

#[tokio::test(start_paused = true)]
async fn lease_calls_get_no_answer_from_the_table_of_a_later_leadership() {
    lease_calls_across_a_change(LeadAtTheRead::SameNodeAgain).await;
}
