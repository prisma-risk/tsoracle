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

//! Servers that stay down while the others wait for a leader, and calls that must not wait.

use std::time::Duration;

use tokio::time::Instant;
use tonic::Code;
use tsoracle_client::{ClientError, RetryPolicy};

use crate::nodes::{
    Answer, CALL_LIMIT, CALLS, Call, Dial, Link, NODES, Nodes, TICKS, Trailer, endpoint,
};

const NO_LEADER: Answer = Answer::Refuses(Trailer::Unnamed { epoch: None });

/// A call that does not wait ends after this time. The attempts have a virtual round trip of some
/// milliseconds, and a failed dial has a pause below 400 ms.
const AT_ONCE: Duration = Duration::from_secs(1);

/// The dead server fails in each pass, and the wait has more passes than a call has failures.
#[test]
fn dead_server_does_not_end_the_wait() {
    const DEAD: usize = 0;
    const MAX_ATTEMPTS: usize = 2;
    for call in CALLS {
        Nodes::new().run(|nodes| async move {
            for node in NODES {
                nodes.set(node, NO_LEADER);
            }
            nodes.link(DEAD, Link::Closed);
            tokio::time::sleep(TICKS).await;
            let policy = RetryPolicy {
                max_attempts: MAX_ATTEMPTS,
                ..RetryPolicy::default()
            };
            let client = nodes.client_with(&NODES, policy, Dial::BeforeRequest).await;
            let election = async {
                // Each pass asks this server one time.
                nodes.wait_for_arrivals(1, 2 * MAX_ATTEMPTS + 1).await;
                let passes = nodes.arrivals_at(1);
                assert!(nodes.dials(DEAD) > MAX_ATTEMPTS, "{call:?}");
                assert!(nodes.dials(DEAD) <= passes, "{call:?}");
                nodes.elect(2, 1);
            };
            let (answer, ()) = tokio::join!(call.send(&client), election);
            answer.unwrap_or_else(|error| panic!("{call:?}: {error}"));
        });
    }
}

/// Send `call` when each server does `answer`. Returns the error, the time and the requests.
fn failed_call(call: Call, answer: Answer) -> (ClientError, Duration, usize) {
    let (report, outcome) = std::sync::mpsc::channel();
    Nodes::new().run(|nodes| async move {
        for node in NODES {
            nodes.set(node, answer);
        }
        let client = nodes.client(&NODES).await;
        let called_at = Instant::now();
        let error = call.send(&client).await.expect_err("no server leads");
        report
            .send((error, called_at.elapsed(), nodes.arrivals().len()))
            .unwrap();
    });
    outcome.recv().unwrap()
}

#[test]
fn malformed_hint_ends_the_call_after_one_pass() {
    for call in CALLS {
        let (error, elapsed, requests) = failed_call(call, Answer::Refuses(Trailer::Malformed));
        assert_eq!(requests, NODES.len(), "{call:?}: {error}");
        assert!(elapsed < AT_ONCE, "{call:?} after {elapsed:?}");
    }
}

/// A sequence call also uses this code for a full counter, so a refusal without a trailer is final.
#[test]
fn sequence_refusal_without_a_trailer_ends_the_call_after_one_pass() {
    for call in [Call::GetSeq, Call::GetSeqBatch] {
        let (error, elapsed, requests) = failed_call(call, Answer::Refuses(Trailer::Absent));
        assert_eq!(requests, NODES.len(), "{call:?}: {error}");
        assert!(elapsed < AT_ONCE, "{call:?} after {elapsed:?}");
    }
}

/// A follower names a leader that answers the request with an error. No election makes the answer
/// better, so the call returns it.
#[test]
fn final_answer_of_the_named_leader_ends_the_call() {
    const LEADER: usize = 0;
    const FOLLOWER: usize = 1;
    for (call, code) in [
        (Call::GetTs, Code::Internal),
        (Call::GetSeq, Code::ResourceExhausted),
        (Call::GetSeqBatch, Code::InvalidArgument),
    ] {
        Nodes::new().run(|nodes| async move {
            nodes.elect(LEADER, 1);
            nodes.set(LEADER, Answer::Fails(code));
            let client = nodes.client(&[FOLLOWER]).await;
            let error = call.send(&client).await.expect_err("the leader refuses");
            assert!(
                matches!(&error, ClientError::Rpc(status) if status.code() == code),
                "{call:?}: {error}"
            );
            assert_eq!(nodes.arrivals().len(), 2, "{call:?}: {error}");
        });
    }
}

/// No server gives an answer. The call ends when it asked each one, before its limit.
#[test]
fn servers_without_an_answer_end_the_call_after_one_pass() {
    let (error, elapsed, requests) = failed_call(Call::GetTs, Answer::Holds);
    assert_eq!(requests, NODES.len(), "{error}");
    assert!(elapsed < CALL_LIMIT, "after {elapsed:?}");
    for link in [Link::Closed, Link::Silent] {
        Nodes::new().run(|nodes| async move {
            for node in NODES {
                nodes.link(node, link);
            }
            tokio::time::sleep(TICKS).await;
            let client = nodes.client(&NODES).await;
            let called_at = Instant::now();
            let error = client.get_ts().await.expect_err("no server lives");
            assert!(called_at.elapsed() < CALL_LIMIT, "{link:?}: {error}");
            for node in NODES {
                assert_eq!(nodes.dials(node), 1, "{link:?}: {error}");
            }
        });
    }
}

/// A hint without an endpoint has the epoch of a newer leader. The cache keeps its leader, and it
/// takes a leader of an epoch between the two later.
#[test]
fn epoch_without_an_endpoint_does_not_change_the_cached_leader() {
    for call in CALLS {
        Nodes::new().run(|nodes| async move {
            nodes.elect(0, 5);
            let client = nodes.client(&NODES).await;
            call.send(&client).await.expect("a healthy leader answers");
            assert_eq!(client.cached_leader(), Some(endpoint(0)));

            for node in NODES {
                nodes.set(node, Answer::Refuses(Trailer::Unnamed { epoch: Some(9) }));
            }
            let seen = nodes.arrivals_at(0);
            let election = async {
                nodes.wait_for_arrivals(0, seen + 3).await;
                tokio::time::sleep(TICKS).await;
                assert_eq!(client.cached_leader(), Some(endpoint(0)), "{call:?}");
                nodes.elect(1, 6);
            };
            let (answer, ()) = tokio::join!(call.send(&client), election);
            answer.unwrap_or_else(|error| panic!("{call:?}: {error}"));
            assert_eq!(client.cached_leader(), Some(endpoint(1)), "{call:?}");
        });
    }
}

/// A released server sends no trailer, or one that names no leader and has an epoch or not.
#[test]
fn each_form_of_an_election_starts_a_wait() {
    let unnamed = [None, Some(3)].map(|epoch| Trailer::Unnamed { epoch });
    for call in CALLS {
        for trailer in unnamed.into_iter().chain([Trailer::Absent]) {
            // Without a trailer the refusal of a sequence call has another reason.
            if matches!(trailer, Trailer::Absent) && call != Call::GetTs {
                continue;
            }
            Nodes::new().run(|nodes| async move {
                for node in NODES {
                    nodes.set(node, Answer::Refuses(trailer));
                }
                let client = nodes.client(&NODES).await;
                let election = async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    nodes.elect(2, 4);
                };
                let (answer, ()) = tokio::join!(call.send(&client), election);
                answer.unwrap_or_else(|error| panic!("{call:?}, {trailer:?}: {error}"));
                assert_eq!(nodes.persisted(), u64::from(call != Call::GetTs));
            });
        }
    }
}

/// The leader refuses the request itself. Its followers name it, which is no reason to wait.
#[test]
fn final_answer_of_the_leader_ends_the_call_after_one_pass() {
    const TIMESTAMP: &[Code] = &[Code::Internal, Code::OutOfRange];
    const SEQUENCE: &[Code] = &[
        Code::InvalidArgument,
        Code::ResourceExhausted,
        Code::Unimplemented,
        Code::FailedPrecondition,
    ];
    let cases = [
        (Call::GetTs, TIMESTAMP),
        (Call::GetSeq, SEQUENCE),
        (Call::GetSeqBatch, SEQUENCE),
    ];
    let mut late = Vec::new();
    for (call, codes) in cases {
        for code in codes {
            let (report, outcome) = std::sync::mpsc::channel();
            Nodes::new().run(|nodes| async move {
                nodes.elect(0, 1);
                nodes.set(0, Answer::Fails(*code));
                let client = nodes.client(&NODES).await;
                let called_at = Instant::now();
                let error = call.send(&client).await.expect_err("the leader refuses");
                let kept = matches!(&error, ClientError::Rpc(status) if status.code() == *code);
                report
                    .send((called_at.elapsed(), nodes.arrivals_at(0), error, kept))
                    .unwrap();
            });
            let (elapsed, requests, error, kept) = outcome.recv().unwrap();
            println!(
                "{call:?}, {code:?}: {requests} requests to the leader in {elapsed:?}, {error}"
            );
            if requests != 1 || elapsed >= AT_ONCE || !kept {
                late.push(format!(
                    "{call:?}, {code:?}: {requests} requests to the leader in {elapsed:?}, {error}"
                ));
            }
        }
    }
    assert!(late.is_empty(), "\n{}\n", late.join("\n"));
}
