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

//! A final answer of the leader together with what its peer says, in each order in which a call can
//! ask the two. The answer ends the call, except when the peer knows no leader.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use tonic::Code;
use tsoracle_client::ClientError;

use crate::peers::{Act, CALLS, Call, PEERS, Peers};

const LEADER: usize = 0;
const PEER: usize = 1;
const NEXT: usize = 2;

/// Codes that end each call.
fn final_errors(call: Call) -> &'static [Code] {
    if call == Call::GetTs {
        &[Code::Internal, Code::Unknown, Code::ResourceExhausted]
    } else {
        &[Code::ResourceExhausted, Code::InvalidArgument]
    }
}

/// Send `call` one time to the leader first and one time to the peer first. A client without a
/// cached leader starts each call at the next one of its servers.
async fn in_each_order(peers: &Arc<Peers>, call: Call, check: impl Fn(&ClientError, &[usize])) {
    let client = peers.client(&[LEADER, PEER]).await;
    let mut first = Vec::new();
    for _ in 0..2 {
        let before = peers.asked().len();
        let called_at = Instant::now();
        let error = call.send(&client, "key").await.expect_err("no answer");
        assert!(
            called_at.elapsed() < Duration::from_secs(1),
            "{call:?} waited: {error}"
        );
        let asked = peers.asked().split_off(before);
        check(&error, &asked);
        first.push(asked[0]);
    }
    first.sort_unstable();
    assert_eq!(first, [LEADER, PEER], "{call:?}");
}

/// The hint has no epoch and thus moves no cached leader, so both orders occur.
#[test]
fn final_answer_ends_the_call_in_each_order() {
    for call in CALLS {
        for code in final_errors(call) {
            Peers::new().run(|peers| async move {
                peers.set(LEADER, Act::Fails(*code));
                peers.set(
                    PEER,
                    Act::Names {
                        peer: LEADER,
                        epoch: None,
                    },
                );
                let client = peers.client(&[PEER]).await;
                for expected in [[PEER, LEADER], [LEADER, PEER]] {
                    let before = peers.asked().len();
                    let called_at = Instant::now();
                    let error = call.send(&client, "key").await.expect_err("an error");
                    let is_kept =
                        matches!(&error, ClientError::Rpc(status) if status.code() == *code);
                    assert!(is_kept, "{call:?}, {code:?}: {error}");
                    assert!(called_at.elapsed() < Duration::from_secs(1), "{error}");
                    // The hint of the first call puts the leader into the cache.
                    assert_eq!(peers.asked().split_off(before), expected, "{call:?}");
                }
            });
        }
    }
}

/// The peer gives no usable answer, or it names a leader that is gone. The call has one pass in
/// both orders, and the final answer is its error.
#[test]
fn final_answer_wins_over_a_lost_server() {
    let gone = Act::Names {
        peer: PEERS,
        epoch: None,
    };
    let cases = CALLS.map(|call| (call, gone.clone())).into_iter();
    // For a sequence call this answer of the peer is the end.
    let cases = cases.chain([(Call::GetTs, Act::Fails(Code::Unavailable))]);
    for (call, peer) in cases {
        for code in final_errors(call) {
            let peer = peer.clone();
            Peers::new().run(|peers| async move {
                peers.set(LEADER, Act::Fails(*code));
                peers.set(PEER, peer);
                in_each_order(&peers, call, |error, asked| {
                    let is_kept =
                        matches!(error, ClientError::Rpc(status) if status.code() == *code);
                    assert!(is_kept, "{call:?}, {code:?}: {error}");
                    assert_eq!(asked.len(), 2, "{asked:?}");
                })
                .await;
            });
        }
    }
}

/// The server with the final answer can be a leader that the cluster replaces, so the call waits
/// for the next one.
#[test]
fn peer_that_knows_no_leader_starts_a_wait_after_a_final_answer() {
    for call in CALLS {
        for code in final_errors(call) {
            Peers::new().run(|peers| async move {
                peers.set(LEADER, Act::Fails(*code));
                peers.set(PEER, Act::KnowsNoLeader);
                let client = peers.client(&[LEADER, PEER]).await;
                let election = async {
                    peers.wait_until_asked(LEADER, 3).await;
                    peers.elect(NEXT, 2, NEXT);
                };
                let (answer, ()) = tokio::join!(call.send(&client, "key"), election);
                answer.unwrap_or_else(|error| panic!("{call:?}, {code:?}: {error}"));
                let blocks = usize::from(call != Call::GetTs);
                assert_eq!(peers.writes("key"), blocks, "{call:?}, {code:?}");
            });
        }
    }
}
