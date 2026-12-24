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

//! One call that meets a leader which does something wrong, and what the caller and the servers saw
//! of it.

use std::sync::Arc;
use std::time::Duration;

use tonic::Code;
use tsoracle_client::{ClientError, RetryPolicy};

use crate::peers::{Act, Call, Peers, TICKS};

pub const FOLLOWER: usize = 0;
pub const LEADER: usize = 1;
pub const NEXT: usize = 2;

/// What a call that met a leader did.
#[derive(Debug)]
pub struct Outcome {
    pub answer: Result<(), ClientError>,
    /// The servers that got the call, in this order.
    pub asked: Vec<usize>,
    pub writes: usize,
}

impl Outcome {
    /// Whether the call was not sent again and its caller knows that the result is uncertain.
    /// `writes` is the number of blocks that the leader wrote.
    pub fn is_uncertain(&self, writes: usize) -> bool {
        matches!(self.answer, Err(ClientError::SeqUncertain))
            && self.asked == [FOLLOWER, LEADER]
            && self.writes == writes
    }

    /// Whether the client saw that it lost the leader: it waited, and the next leader answered.
    pub fn is_next_leader(&self) -> bool {
        self.answer.is_ok()
            && self.asked.starts_with(&[FOLLOWER, LEADER])
            && self.asked.last() == Some(&NEXT)
    }

    /// Whether the call ended with this error of the leader after one request to it.
    pub fn is_error(&self, code: Code) -> bool {
        matches!(&self.answer, Err(ClientError::Rpc(status)) if status.code() == code)
            && self.asked == [FOLLOWER, LEADER]
    }

    /// The outcome after a loss of the connection. The leader wrote the block before.
    pub fn is_lost(&self, call: Call) -> bool {
        if call == Call::GetTs {
            self.is_next_leader()
        } else {
            self.is_uncertain(1)
        }
    }
}

/// The first call of a client that knows one follower. The leader that the follower names does
/// `act`. From then on another leader serves, and the follower names it. `limit` is the limit of
/// the transport.
pub fn call_that_meets(peers: &Arc<Peers>, call: Call, act: Act, limit: Duration) -> Outcome {
    let (report, outcome) = std::sync::mpsc::channel();
    peers.run(|peers| async move {
        peers.elect(LEADER, 1, NEXT);
        peers.next(LEADER, act);
        let election = async {
            peers.wait_until_asked(LEADER, 1).await;
            peers.elect(NEXT, 2, NEXT);
            std::future::pending::<()>().await
        };
        let client = peers.client_with(&[FOLLOWER], RetryPolicy::default(), limit);
        let client = client.await;
        let answer = tokio::select! {
            answer = call.send(&client, "key") => answer,
            () = election => unreachable!("the election has no end"),
        };
        // A request on its way arrives in this time.
        tokio::time::sleep(TICKS).await;
        let (asked, writes) = (peers.asked(), peers.writes("key"));
        report
            .send(Outcome {
                answer,
                asked,
                writes,
            })
            .unwrap();
    });
    outcome.recv().unwrap()
}

/// Send each call to a leader that does `act`, and return the calls whose outcome is not `expected`.
pub fn wrong_outcomes(
    act: &Act,
    calls: &[Call],
    expected: impl Fn(Call, &Outcome) -> bool,
) -> Vec<String> {
    let limit = RetryPolicy::default().per_attempt_deadline;
    let mut wrong = Vec::new();
    for call in calls {
        let outcome = call_that_meets(&Peers::new(), *call, act.clone(), limit);
        let line = format!("{call:?}, {act:?}: {outcome:?}");
        println!("{line}");
        if !expected(*call, &outcome) {
            wrong.push(line);
        }
    }
    wrong
}

pub fn assert_none(wrong: Vec<String>) {
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}
