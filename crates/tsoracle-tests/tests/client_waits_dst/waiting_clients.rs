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

//! Many clients that lose their leader in the same moment, wait, and then find the next one.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::nodes::{Answer, Arrival, NODES, Nodes, Trailer};

const CLIENTS: usize = 1_000;

/// Time without a leader. It is long enough for the longest waits and short enough that the end of
/// the calls has no effect on them.
const ELECTION: Duration = Duration::from_secs(5);

/// Time after the election in which the test counts requests. It ends before the last seconds of
/// the calls, in which each call that still waits moves its last pass to a random moment. The test
/// `waiting_clients_do_not_ask_at_the_same_moment` observes the whole calls.
const OBSERVED: Duration = Duration::from_millis(2_400);

/// Length of the intervals in which the test counts requests.
const INTERVAL: Duration = Duration::from_millis(100);

/// Requests that a server gets in one interval from clients that wait for [`ELECTION`].
///
/// The wait after pass `p`, counted from zero, is random between zero and `50 ms * 2^p`, with a
/// maximum of 5 s. The first six waits come to 3.15 s at most, so the wait that ends near 5 s has a
/// maximum of 3.2 s or of 5 s. Less than `e` waits of the second kind begin in 5 s on average. A
/// client thus makes at most `0.1 s * (1 / 3.2 s + e / 5 s) = 0.086` passes in an interval on
/// average, and a pass asks each server one time. More than 200 of 1,000 independent clients ask in
/// one interval with a probability below `exp(-2 * 114^2 / 1,000)`, which is less than `1e-11`.
const MOST_PER_INTERVAL: usize = 200;

/// Mean number of requests of one client before the leader serves. A pass follows each wait: seven
/// waits below the maximum and less than `e` waits with the maximum begin in 5 s. With the first
/// pass these are at most 11 passes, and a pass asks three servers.
const MOST_PER_CLIENT: usize = 33;

/// Call with each client at the same time and elect a leader after [`ELECTION`]. Returns the
/// requests from the start of the calls.
fn crowd() -> Vec<Arrival> {
    let (report, outcome) = std::sync::mpsc::channel();
    Nodes::new().run(|nodes| async move {
        for node in NODES {
            nodes.set(node, Answer::Refuses(Trailer::Unnamed { epoch: Some(1) }));
        }
        let start = Instant::now() + Duration::from_secs(1);
        let mut calls = JoinSet::new();
        for _ in 0..CLIENTS {
            let client = nodes.client(&NODES).await;
            calls.spawn(async move {
                tokio::time::sleep_until(start).await;
                client.get_ts().await.map(drop)
            });
        }
        let election = Arc::clone(&nodes);
        calls.spawn(async move {
            tokio::time::sleep_until(start + ELECTION).await;
            election.elect(2, 2);
            Ok(())
        });
        tokio::time::sleep_until(start).await;
        let start = turmoil::sim_elapsed().expect("in a simulation");
        for answer in calls.join_all().await {
            answer.expect("the new leader answers");
        }
        let mut arrivals = nodes.arrivals();
        for arrival in &mut arrivals {
            arrival.at -= start;
        }
        report.send(arrivals).unwrap();
    });
    outcome.recv().unwrap()
}

#[test]
fn new_leader_gets_no_storm_from_the_clients_that_waited() {
    let arrivals = crowd();
    let mut intervals = BTreeMap::<_, usize>::new();
    let observed = ELECTION..ELECTION + OBSERVED;
    for arrival in arrivals
        .iter()
        .filter(|arrival| observed.contains(&arrival.at))
    {
        let interval = (arrival.at - ELECTION).as_millis() / INTERVAL.as_millis();
        *intervals.entry((interval, arrival.node)).or_default() += 1;
    }
    let first = intervals.get(&(0, 2)).copied().unwrap_or_default();
    let most = intervals.values().copied().max().unwrap_or_default();
    println!("the new leader gets {first} requests in its first interval, and at most {most}");
    assert!(most <= MOST_PER_INTERVAL, "{intervals:?}");

    let before = arrivals
        .iter()
        .filter(|arrival| arrival.at < ELECTION)
        .count();
    println!("{CLIENTS} clients sent {before} requests in {ELECTION:?} without a leader");
    assert!(before <= MOST_PER_CLIENT * CLIENTS);
}

/// Time after which the clients of a test without a leader are apart. The first six waits of a call
/// end after 3.15 s at most, and each later one has a maximum of 3.2 s or of 5 s.
const APART: Duration = Duration::from_millis(3_200);

/// Requests that a server gets in one interval after [`APART`] from 1,000 clients whose waits are
/// random.
///
/// One wait has a maximum of 3.2 s. Less than `10 s / 2.5 s + 2 / 3` waits with the maximum of 5 s
/// begin in a call on average. The start of a pass that ends such a wait is equally probable at each
/// moment of the wait, so a client makes at most `0.1 s * (1 / 3.2 s + 4.67 / 5 s) = 0.125` of
/// these passes in an interval on average. The late pass of a call has a random moment in one
/// second, which adds 0.1. The mean is thus at most 225 requests, and more than 400 arrive in one
/// interval with a probability below `exp(-2 * 175^2 / 1,000)`, which is less than `1e-26`. Clients
/// that come together again send 1,000 requests in one interval, or more.
const MOST_WITHOUT_A_LEADER: usize = 400;

/// 1,000 clients call at the same time and no server leads. Their waits are random, so they must not
/// come together again.
#[test]
fn waiting_clients_do_not_ask_at_the_same_moment() {
    let (report, outcome) = std::sync::mpsc::channel();
    Nodes::new().run(|nodes| async move {
        for node in NODES {
            nodes.set(node, Answer::Refuses(Trailer::Absent));
        }
        let start = Instant::now() + Duration::from_secs(1);
        let mut calls = JoinSet::new();
        for _ in 0..1_000 {
            let client = nodes.client(&NODES).await;
            calls.spawn(async move {
                tokio::time::sleep_until(start).await;
                drop(client.get_ts().await);
            });
        }
        tokio::time::sleep_until(start).await;
        let start = turmoil::sim_elapsed().unwrap();
        calls.join_all().await;
        let mut intervals = BTreeMap::<u128, usize>::new();
        for arrival in nodes.arrivals().iter().filter(|arrival| arrival.node == 0) {
            *intervals
                .entry((arrival.at - start).as_millis() / 100 * 100)
                .or_default() += 1;
        }
        report.send(intervals).unwrap();
    });
    let intervals = outcome.recv().unwrap();
    println!("requests at one server, by the start of the interval in ms: {intervals:?}");
    let storms: Vec<_> = intervals
        .iter()
        .filter(|(at, count)| **at >= APART.as_millis() && **count > MOST_WITHOUT_A_LEADER)
        .collect();
    assert!(
        storms.is_empty(),
        "more than {MOST_WITHOUT_A_LEADER} requests in 100 ms at {storms:?}"
    );
}
