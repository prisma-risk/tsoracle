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

//! One call that meets a leader which stops while it has the request. A new leader serves later,
//! and until then the followers still name the old one.

use std::time::Duration;

use tokio::time::Instant;
use tsoracle_client::ClientError;

use crate::nodes::{Answer, CALL_LIMIT, Link, NODES, Nodes, TICKS, Trailer, endpoint};

const OLD: usize = 0;
const FOLLOWER: usize = 1;
const NEW: usize = 2;

/// How the old leader stops.
#[derive(Clone, Copy, Debug)]
pub enum Loss {
    /// The process ends. Its connections end and a dial is refused.
    Killed,
    /// Its connections end and it takes new ones, but it gives no answer.
    ConnectionsCut,
    /// It keeps each connection and gives no answer.
    Hung,
    /// It lost its peers and refuses.
    Isolated,
}

pub const LOSSES: [Loss; 4] = [
    Loss::Killed,
    Loss::ConnectionsCut,
    Loss::Hung,
    Loss::Isolated,
];

/// Times from the loss of the old leader to the first answer of the new one. The last one leaves
/// the time for one attempt at a hung leader.
pub const ELECTIONS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(4),
    Duration::from_secs(7),
];

/// What a client knows when it calls.
#[derive(Clone, Copy, Debug)]
pub struct Knowledge {
    /// The servers of its configuration.
    pub known: &'static [usize],
    /// An earlier call put the leader into the cache.
    pub cached: bool,
    /// The hints of the followers have an epoch.
    pub epochs: bool,
}

pub const ONLY_A_FOLLOWER: &[usize] = &[FOLLOWER];

/// Lose the leader while it has the request, and return the time and the result of the call.
pub fn call_across(
    loss: Loss,
    election: Duration,
    knowledge: Knowledge,
) -> (Duration, Result<(), ClientError>) {
    let Knowledge {
        known,
        cached,
        epochs,
    } = knowledge;
    let (report, outcome) = std::sync::mpsc::channel();
    Nodes::new().run(|nodes| async move {
        let names = |node, epoch| {
            Answer::Refuses(Trailer::Names {
                node,
                epoch: epochs.then_some(epoch),
            })
        };
        let client = nodes.client(known).await;
        nodes.set(FOLLOWER, names(OLD, 1));
        nodes.set(NEW, names(OLD, 1));
        if cached {
            nodes.set(OLD, Answer::Serves { epoch: 1 });
            client.get_ts().await.expect("a healthy leader answers");
        }
        let earlier = nodes.arrivals_at(OLD);
        nodes.set(OLD, Answer::Holds);

        let called_at = Instant::now();
        let change = async {
            nodes.wait_for_arrivals(OLD, earlier + 1).await;
            match loss {
                Loss::Killed => nodes.link(OLD, Link::Closed),
                Loss::ConnectionsCut => nodes.cut(OLD),
                Loss::Hung => nodes.link(OLD, Link::Silent),
                Loss::Isolated => {
                    nodes.set(OLD, Answer::Refuses(Trailer::Absent));
                    nodes.cut(OLD);
                }
            }
            tokio::time::sleep(election).await;
            nodes.set(NEW, Answer::Serves { epoch: 2 });
            nodes.set(FOLLOWER, names(NEW, 2));
            std::future::pending::<()>().await
        };
        let answer = tokio::select! {
            answer = client.get_ts() => answer,
            () = change => unreachable!("the change has no end"),
        };
        report
            .send((called_at.elapsed(), answer.map(drop)))
            .unwrap();
    });
    outcome.recv().unwrap()
}

/// Call for each loss and each length of the election.
pub fn assert_calls_get_an_answer(knowledge: Knowledge) {
    for loss in LOSSES {
        for election in ELECTIONS {
            let (elapsed, answer) = call_across(loss, election, knowledge);
            let case = format!("{loss:?}, {election:?}, {knowledge:?}, after {elapsed:?}");
            answer.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert!(election <= elapsed && elapsed < CALL_LIMIT, "{case}");
        }
    }
}

#[test]
fn call_gets_the_answer_of_the_next_leader() {
    for cached in [false, true] {
        for epochs in [false, true] {
            assert_calls_get_an_answer(Knowledge {
                known: &NODES,
                cached,
                epochs,
            });
        }
    }
}

/// The follower is the only server that the client can ask after the loss.
#[test]
fn call_with_one_known_follower_gets_the_answer_of_the_next_leader() {
    assert_calls_get_an_answer(Knowledge {
        known: ONLY_A_FOLLOWER,
        cached: true,
        epochs: true,
    });
}

/// The leader is lost before the call, and the follower that the client knows still names it.
#[test]
fn hint_to_a_lost_leader_starts_a_wait() {
    for link in [Link::Closed, Link::Silent] {
        Nodes::new().run(|nodes| async move {
            nodes.elect(OLD, 1);
            nodes.link(OLD, link);
            tokio::time::sleep(TICKS).await;
            let client = nodes.client(ONLY_A_FOLLOWER).await;
            let election = async {
                tokio::time::sleep(ELECTIONS[1]).await;
                nodes.elect(NEW, 2);
            };
            let (answer, ()) = tokio::join!(client.get_ts(), election);
            answer.unwrap_or_else(|error| panic!("{link:?}: {error}"));
            assert_eq!(client.cached_leader(), Some(endpoint(NEW)));
        });
    }
}

/// The first call of a client that knows one follower. The connection to the named leader breaks.
#[test]
fn first_call_through_a_follower_survives_a_broken_connection_to_the_leader() {
    assert_calls_get_an_answer(Knowledge {
        known: ONLY_A_FOLLOWER,
        cached: false,
        epochs: true,
    });
}

/// The hints have no epoch, as from a driver that does not know it, and the new leader is not in
/// the configuration of the client.
#[test]
fn hint_without_an_epoch_leads_to_the_new_leader() {
    assert_calls_get_an_answer(Knowledge {
        known: ONLY_A_FOLLOWER,
        cached: true,
        epochs: false,
    });
}
