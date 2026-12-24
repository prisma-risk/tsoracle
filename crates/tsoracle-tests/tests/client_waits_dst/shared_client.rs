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
//! Three callers share one client and arrive one after the other. Each one keeps its own limit.

use std::time::Duration;

use tokio::time::Instant;
use tonic::Code;
use tsoracle_client::{Client, ClientError, RetryPolicy};

use crate::nodes::{Answer, CALL_LIMIT, Call, Dial, NODES, Nodes, TICKS, Trailer};

/// Default of `RetryPolicy::per_attempt_deadline`.
const ATTEMPT_LIMIT: Duration = Duration::from_secs(2);

const NO_LEADER: Answer = Answer::Refuses(Trailer::Unnamed { epoch: None });

const SEQUENCE_CALLS: [Call; 2] = [Call::GetSeq, Call::GetSeqBatch];

fn set_all(nodes: &Nodes, answer: Answer) {
    for node in NODES {
        nodes.set(node, answer);
    }
}

/// Start one caller at each of these times. Returns how long each one waited, and its result.
async fn callers(
    client: &Client,
    call: Call,
    arrivals: [Duration; 3],
) -> [(Duration, Result<(), ClientError>); 3] {
    let one = |arrival| async move {
        tokio::time::sleep(arrival).await;
        let called_at = Instant::now();
        let result = call.send(client).await;
        (called_at.elapsed(), result)
    };
    let [first, second, third] = arrivals.map(one);
    tokio::join!(first, second, third).into()
}

/// The servers take each request and give no answer, and an election that is over does not explain
/// that. So no caller hears "not leader": each one hears that its time is over, at its own limit.
#[test]
fn silent_servers_are_not_an_election() {
    Nodes::new().run(|nodes| async move {
        // One attempt takes the complete call, so the callers behind it stay in the queue.
        let policy = RetryPolicy {
            per_attempt_deadline: CALL_LIMIT,
            ..RetryPolicy::default()
        };
        let client = nodes
            .client_with(&NODES, policy, Dial::BeforeRequest)
            .await;
        set_all(&nodes, NO_LEADER);
        let error = client.get_ts().await.expect_err("no server leads");
        assert!(
            matches!(&error, ClientError::Rpc(status) if status.code() == Code::FailedPrecondition),
            "{error}"
        );

        set_all(&nodes, Answer::Holds);
        tokio::time::sleep(TICKS).await;
        let arrivals = [0, 3, 6].map(Duration::from_secs);
        for (waited, result) in callers(&client, Call::GetTs, arrivals).await {
            let error = result.expect_err("no server answers");
            assert!(waited.abs_diff(CALL_LIMIT) <= TICKS, "{waited:?}: {error}");
            assert!(
                matches!(&error, ClientError::Rpc(status) if status.code() == Code::DeadlineExceeded),
                "{error}"
            );
        }
    });
}

/// Sequence calls do not share a request, so no caller waits for another one. Without a leader each
/// one ends in the last `per_attempt_deadline` of its own time, and nothing is persisted.
#[test]
fn each_sequence_caller_keeps_its_own_limit_without_a_leader() {
    for call in SEQUENCE_CALLS {
        Nodes::new().run(|nodes| async move {
            set_all(&nodes, NO_LEADER);
            let client = nodes.client(&NODES).await;
            let arrivals = [0, 3, 7].map(Duration::from_secs);
            for (waited, result) in callers(&client, call, arrivals).await {
                let error = result.expect_err("no server leads");
                assert!(
                    (CALL_LIMIT - ATTEMPT_LIMIT - TICKS..=CALL_LIMIT + TICKS).contains(&waited),
                    "{call:?} waited for {waited:?}: {error}"
                );
                assert!(
                    matches!(&error, ClientError::Rpc(status) if status.code() == Code::FailedPrecondition),
                    "{call:?}: {error}"
                );
            }
            assert_eq!(nodes.persisted(), 0, "{call:?}");
        });
    }
}

/// Three sequence calls wait for a leader. The new leader persists the block of the first request
/// that it gets, and this request gets no usable answer. That caller must hear that the result is
/// uncertain, and its request must not go out again. The other callers get their blocks.
#[test]
fn waiting_sequence_caller_sends_an_uncertain_request_one_time() {
    let losses = [
        Answer::PersistsAndHolds,
        Answer::PersistsAndFails(Code::Internal),
        Answer::PersistsAndFails(Code::Unavailable),
    ];
    const LEADER: usize = 1;
    const EPOCH: u64 = 2;
    for call in SEQUENCE_CALLS {
        for loss in losses {
            Nodes::new().run(|nodes| async move {
                set_all(&nodes, NO_LEADER);
                let client = nodes.client(&NODES).await;
                let election = async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    assert_eq!(nodes.persisted(), 0, "{call:?}, {loss:?}");
                    nodes.elect(LEADER, EPOCH);
                    nodes.set(LEADER, loss);
                    while nodes.persisted() == 0 {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    nodes.set(LEADER, Answer::Serves { epoch: EPOCH });
                };
                let arrivals = [0, 2, 4].map(Duration::from_secs);
                let (results, ()) = tokio::join!(callers(&client, call, arrivals), election);

                let case = format!("{call:?}, {loss:?}: {results:?}");
                let mut uncertain = 0;
                for (waited, result) in &results {
                    assert!(*waited <= CALL_LIMIT + TICKS, "{case}");
                    match result {
                        Ok(()) => {}
                        Err(ClientError::SeqUncertain) => uncertain += 1,
                        Err(_) => panic!("{case}"),
                    }
                }
                // Requests that reach the leader in the same moment can all be lost.
                assert!(uncertain >= 1, "{case}");
                // One block for each caller, with a usable answer or without one, also later.
                tokio::time::sleep(CALL_LIMIT).await;
                assert_eq!(nodes.persisted(), results.len() as u64, "{case}");
            });
        }
    }
}
