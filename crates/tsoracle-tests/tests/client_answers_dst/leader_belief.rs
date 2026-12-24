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

//! Which server the client asks first when calls run at the same time and learn different things
//! about the leader. The sequence calls go to the servers one by one, so a test can hold one call
//! and let another one go on.

use std::sync::Arc;
use std::time::Duration;

use tonic::Code;
use tsoracle_client::{Client, ClientError};

use crate::peers::{Act, CALLS, Call, Gate, Peers, SEQUENCE_CALLS, TICKS, endpoint};

const LEADER: usize = 0;
const FOLLOWERS: [usize; 2] = [1, 2];
const KNOWN: [usize; 3] = [0, 1, 2];

/// Wait for `gate`, and do `act` then.
fn after(gate: &Gate, act: Act) -> Act {
    Act::Waits(gate.clone(), Box::new(act))
}

fn names(peer: usize, epoch: Option<u64>) -> Act {
    Act::Names { peer, epoch }
}

/// A client whose cached leader serves epoch 1.
async fn client_of_a_leader(peers: &Arc<Peers>) -> Client {
    peers.elect(LEADER, 1, KNOWN.len());
    let client = peers.client(&KNOWN).await;
    client.get_ts().await.expect("the leader answers");
    assert_eq!(client.cached_leader(), Some(endpoint(LEADER)));
    client
}

/// The servers that one more call asks, in this order.
async fn asked_by_one_call(peers: &Arc<Peers>, client: &Client, call: Call) -> Vec<usize> {
    let before = peers.asked().len();
    call.send(client, "one more")
        .await
        .expect("a leader serves");
    peers.asked().split_off(before)
}

/// Two sequence calls are at the leader, and it answers them at different times.
struct TwoCalls {
    /// Opens for the call that came first.
    first: Gate,
    second: Gate,
}

impl TwoCalls {
    /// Send the two calls, one after the other.
    async fn send(
        peers: &Arc<Peers>,
        client: &Client,
        first: Act,
        second: Act,
        change: impl AsyncFnOnce(&Self),
    ) -> [Result<(), ClientError>; 2] {
        let calls = Self {
            first: Gate::new(),
            second: Gate::new(),
        };
        let asked = peers.asked_at(LEADER);
        peers.next(LEADER, after(&calls.first, first));
        peers.next(LEADER, after(&calls.second, second));
        let later = async {
            peers.wait_until_asked(LEADER, asked + 1).await;
            // The clock of the client moves between the two requests.
            tokio::time::sleep(TICKS).await;
            Call::GetSeqBatch.send(client, "second").await
        };
        let change = async {
            peers.wait_until_asked(LEADER, asked + 2).await;
            change(&calls).await;
        };
        let (first, second, ()) = tokio::join!(Call::GetSeq.send(client, "first"), later, change);
        [first, second]
    }
}

fn assert_uncertain(answer: &Result<(), ClientError>) {
    assert!(
        matches!(answer, Err(ClientError::SeqUncertain)),
        "{answer:?}"
    );
}

/// A late failure of the older request does not say anything about a leader that answered a newer
/// one.
#[test]
fn late_failure_of_an_older_call_does_not_move_a_leader_that_serves() {
    Peers::new().run(|peers| async move {
        let client = client_of_a_leader(&peers).await;
        let [older, newer] = TwoCalls::send(
            &peers,
            &client,
            Act::Fails(Code::Unavailable),
            Act::Serves { epoch: 1 },
            async |calls| {
                calls.second.open();
                tokio::time::sleep(TICKS).await;
                calls.first.open();
            },
        )
        .await;
        assert_uncertain(&older);
        newer.expect("the leader answers");
        for call in CALLS {
            assert_eq!(asked_by_one_call(&peers, &client, call).await, [LEADER]);
        }
    });
}

/// The newer request fails, and the older one fails too. The leader is lost, and a peer that only
/// repeats its name does not bring it back.
#[test]
fn leader_that_two_calls_lost_is_asked_last() {
    for older_first in [false, true] {
        for call in CALLS {
            Peers::new().run(|peers| async move {
                let client = client_of_a_leader(&peers).await;
                let lost = Act::Fails(Code::Unavailable);
                let answers = TwoCalls::send(&peers, &client, lost.clone(), lost, async |calls| {
                    let mut gates = [&calls.first, &calls.second];
                    if !older_first {
                        gates.reverse();
                    }
                    gates[0].open();
                    tokio::time::sleep(TICKS).await;
                    gates[1].open();
                })
                .await;
                answers.iter().for_each(assert_uncertain);

                let mut asked = asked_by_one_call(&peers, &client, call).await;
                assert_eq!(asked.pop(), Some(LEADER), "{call:?}");
                asked.sort_unstable();
                assert_eq!(asked, FOLLOWERS, "{call:?}");
                // The leader answered, so it is the first one again.
                assert_eq!(asked_by_one_call(&peers, &client, call).await, [LEADER]);
            });
        }
    }
}

/// One call sees the loss of the leader. The other one is still at the leader and gets its answer
/// after that.
#[test]
fn answer_to_one_call_brings_back_the_leader_that_another_call_lost() {
    Peers::new().run(|peers| async move {
        let client = client_of_a_leader(&peers).await;
        let [first, second] = TwoCalls::send(
            &peers,
            &client,
            Act::Fails(Code::Unavailable),
            Act::Serves { epoch: 1 },
            async |calls| {
                calls.first.open();
                tokio::time::sleep(TICKS).await;
                calls.second.open();
            },
        )
        .await;
        assert_uncertain(&first);
        second.expect("the leader answers");
        assert_eq!(
            asked_by_one_call(&peers, &client, Call::GetSeq).await,
            [LEADER]
        );
    });
}

/// The peers name the lost leader at a newer epoch: it won an election after the loss.
#[test]
fn newer_epoch_brings_back_a_lost_leader() {
    for call in CALLS {
        Peers::new().run(|peers| async move {
            let client = client_of_a_leader(&peers).await;
            peers.next(LEADER, Act::Fails(Code::Unavailable));
            assert_uncertain(&Call::GetSeq.send(&client, "lost").await);
            peers.elect(LEADER, 2, KNOWN.len());
            let asked = asked_by_one_call(&peers, &client, call).await;
            assert_eq!(asked.len(), 2, "{call:?}: {asked:?}");
            assert_eq!(asked[1], LEADER, "{call:?}: {asked:?}");
        });
    }
}

/// Two calls lose the leader at the same time while another one serves. Each call that can go on
/// asks the lost leader at most one time in a pass, and the next call asks the new leader first.
#[test]
fn calls_that_lose_the_leader_together_meet_the_next_one() {
    const NEXT: usize = 2;
    for epoch in [None, Some(2)] {
        Peers::new().run(|peers| async move {
            let client = client_of_a_leader(&peers).await;
            let gate = Gate::new();
            for _ in 0..3 {
                peers.next(LEADER, after(&gate, Act::Fails(Code::Unavailable)));
            }
            let change = async {
                peers.wait_until_asked(LEADER, 4).await;
                peers.elect(NEXT, 2, KNOWN.len());
                for peer in [LEADER, 1] {
                    peers.set(peer, names(NEXT, epoch));
                }
                gate.open();
            };
            let (timestamp, block, batch, ()) = tokio::join!(
                Call::GetTs.send(&client, "-"),
                Call::GetSeq.send(&client, "block"),
                Call::GetSeqBatch.send(&client, "batch"),
                change
            );
            timestamp.expect("the next leader answers");
            assert_uncertain(&block);
            assert_uncertain(&batch);
            assert_eq!(peers.asked_at(LEADER), 4, "{epoch:?}: {:?}", peers.asked());
            for call in SEQUENCE_CALLS {
                let asked = asked_by_one_call(&peers, &client, call).await;
                assert_eq!(asked, [NEXT], "{epoch:?}, {call:?}");
            }
        });
    }
}

const FOLLOWER: usize = 1;
const OLD: usize = 3;

/// One call learns the leader, of epoch 5, while another one is at a follower that then names an
/// old leader at `epoch`. Returns how often the calls asked the old leader, and the cached leader.
fn late_hint(known: &'static [usize], epoch: Option<u64>) -> (usize, Option<String>) {
    let (report, outcome) = std::sync::mpsc::channel();
    Peers::new().run(|peers| async move {
        let gate = Gate::new();
        peers.set(LEADER, Act::Serves { epoch: 5 });
        peers.set(OLD, names(LEADER, Some(5)));
        peers.set(FOLLOWER, after(&gate, names(OLD, epoch)));
        let client = peers.client(known).await;
        let change = async {
            peers.wait_until_asked(LEADER, 1).await;
            peers.wait_until_asked(FOLLOWER, 1).await;
            tokio::time::sleep(TICKS).await;
            assert_eq!(client.cached_leader(), Some(endpoint(LEADER)));
            gate.open();
        };
        // Without a cached leader, the client starts each call at the next one of its servers.
        let (a, b, c, ()) = tokio::join!(
            Call::GetSeq.send(&client, "a"),
            Call::GetSeqBatch.send(&client, "b"),
            Call::GetSeq.send(&client, "c"),
            change
        );
        for answer in [a, b, c] {
            answer.expect("the leader answers");
        }
        report
            .send((peers.asked_at(OLD), client.cached_leader()))
            .unwrap();
    });
    outcome.recv().unwrap()
}

/// The configuration of the client does not have the old leader. A hint that has no epoch, or a
/// lower one, does not lead to it while another leader serves.
#[test]
fn late_hint_does_not_lead_to_an_unknown_server() {
    for epoch in [None, Some(4)] {
        let (asked, cached) = late_hint(&[FOLLOWER, LEADER], epoch);
        assert_eq!(asked, 0, "{epoch:?}");
        assert_eq!(cached, Some(endpoint(LEADER)), "{epoch:?}");
    }
}

/// The configuration has the old leader, and one call starts there. Only a hint without an epoch
/// sends a second call to it. The old leader names the one that serves, so no call fails.
#[test]
fn late_hint_leads_to_a_configured_server_only_without_an_epoch() {
    for (epoch, expected) in [(None, 2), (Some(4), 1)] {
        let (asked, cached) = late_hint(&[FOLLOWER, LEADER, OLD], epoch);
        assert_eq!(asked, expected, "{epoch:?}");
        assert_eq!(cached, Some(endpoint(LEADER)), "{epoch:?}");
    }
}

/// Four followers name each other as the leader. A call asks each server one time in each pass, and
/// one block is written after the election.
#[test]
fn followers_that_name_each_other_send_no_call_in_a_circle() {
    const RING: usize = 4;
    const NEW: usize = 4;
    let epochs: [fn(usize) -> Option<u64>; 3] =
        [|_| None, |_| Some(3), |peer| Some(peer as u64 + 1)];
    for call in CALLS {
        for (case, epoch) in epochs.into_iter().enumerate() {
            Peers::new().run(|peers| async move {
                for peer in 0..RING {
                    peers.set(peer, names((peer + 1) % RING, epoch(peer)));
                }
                let client = peers.client(&[0, 1, 2, 3]).await;
                let election = async {
                    tokio::time::sleep(Duration::from_secs(4)).await;
                    let asked: Vec<_> = (0..RING).map(|peer| peers.asked_at(peer)).collect();
                    let most = asked.iter().max().unwrap();
                    let least = asked.iter().min().unwrap();
                    println!("{call:?}, case {case}: {asked:?} requests before the election");
                    // The call waits, and the last pass can be incomplete.
                    assert!(*least > 1, "{call:?}, case {case}: {asked:?}");
                    assert!(most - least <= 1, "{call:?}, case {case}: {asked:?}");
                    peers.elect(NEW, 9, RING);
                };
                let (answer, ()) = tokio::join!(call.send(&client, "key"), election);
                answer.unwrap_or_else(|error| panic!("{call:?}, case {case}: {error}"));
                assert_eq!(peers.asked_at(NEW), 1, "{call:?}, case {case}");
                let blocks = usize::from(call != Call::GetTs);
                assert_eq!(peers.writes("key"), blocks, "{call:?}, case {case}");
            });
        }
    }
}
