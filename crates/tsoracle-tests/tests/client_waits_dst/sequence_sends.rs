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

//! Sequence calls whose request got no answer. The server can have persisted the block, so the
//! client must never send the request again, also when another leader could answer at once.

use std::time::Duration;

use tokio::time::Instant;
use tonic::Code;
use tsoracle_client::{ClientError, RetryPolicy};

use crate::nodes::{Answer, Call, Dial, Link, NODES, Nodes, TICKS, Trailer};

const SEQUENCE_CALLS: [Call; 2] = [Call::GetSeq, Call::GetSeqBatch];

const OLD: usize = 0;
const NEW: usize = 2;

/// What happens to a request that the old leader has.
#[derive(Clone, Copy, Debug)]
enum Loss {
    Cut,
    Link(Link),
    /// The leader takes longer than an attempt.
    NoAnswer,
    /// The leader answers with an error after it persisted the block.
    Status(Code),
}

/// Codes that a leader can give after a persist, and codes of a transport.
const CODES: [Code; 13] = [
    Code::Cancelled,
    Code::Unknown,
    Code::DeadlineExceeded,
    Code::NotFound,
    Code::AlreadyExists,
    Code::PermissionDenied,
    Code::Aborted,
    Code::OutOfRange,
    Code::Internal,
    Code::Unavailable,
    Code::DataLoss,
    Code::Unauthenticated,
    Code::Ok,
];

#[test]
fn request_without_an_answer_is_never_sent_again() {
    let transport = [
        Loss::Cut,
        Loss::Link(Link::Closed),
        Loss::Link(Link::Silent),
        Loss::NoAnswer,
    ];
    let losses = transport
        .into_iter()
        .chain(CODES.map(Loss::Status))
        .collect::<Vec<_>>();
    for call in SEQUENCE_CALLS {
        // The client reaches the leader from its cache, or from the hint of a follower.
        for cached in [false, true] {
            for dial in [Dial::WithRequest, Dial::BeforeRequest] {
                for loss in &losses {
                    lose_one_request(call, *loss, cached, dial);
                }
            }
        }
    }
}

fn lose_one_request(call: Call, loss: Loss, cached: bool, dial: Dial) {
    let case = format!("{call:?}, {loss:?}, cached: {cached}, {dial:?}");
    Nodes::new().run(|nodes| async move {
        nodes.elect(OLD, 1);
        let known: &[usize] = if cached { &NODES } else { &[1, NEW] };
        let client = nodes.client_with(known, RetryPolicy::default(), dial).await;
        if cached {
            call.send(&client).await.expect("a healthy leader answers");
        }
        let sent = nodes.arrivals_at(OLD);
        let persisted = nodes.persisted();
        nodes.set(
            OLD,
            match loss {
                Loss::Status(code) => Answer::PersistsAndFails(code),
                Loss::Cut | Loss::Link(_) | Loss::NoAnswer => Answer::PersistsAndHolds,
            },
        );
        let failover = async {
            nodes.wait_for_arrivals(OLD, sent + 1).await;
            // The next leader serves before the client sees the loss.
            nodes.elect(NEW, 2);
            let requests = nodes.arrivals().len();
            match loss {
                Loss::Cut => nodes.cut(OLD),
                Loss::Link(link) => nodes.link(OLD, link),
                Loss::NoAnswer | Loss::Status(_) => {}
            }
            requests
        };
        let (answer, requests) = tokio::join!(call.send(&client), failover);
        assert!(
            matches!(answer, Err(ClientError::SeqUncertain)),
            "{case}: {answer:?}"
        );
        // The call ended, and a request on its way arrives in this time.
        tokio::time::sleep(TICKS).await;
        assert_eq!(nodes.arrivals().len(), requests, "{case}");
        assert_eq!(nodes.persisted(), persisted + 1, "{case}");
    });
}

/// The election comes first, so the refusals and the refused dials persist nothing. The call waits,
/// and exactly one block is persisted.
#[test]
fn call_in_an_election_persists_one_block() {
    let elections = [
        Answer::Refuses(Trailer::Unnamed { epoch: None }),
        Answer::Refuses(Trailer::Names {
            node: OLD,
            epoch: Some(1),
        }),
    ];
    for call in SEQUENCE_CALLS {
        for refusal in elections {
            Nodes::new().run(|nodes| async move {
                for node in NODES {
                    nodes.set(node, refusal);
                }
                nodes.link(OLD, Link::Closed);
                tokio::time::sleep(TICKS).await;
                let client = nodes
                    .client_with(&NODES, RetryPolicy::default(), Dial::BeforeRequest)
                    .await;
                let election = async {
                    tokio::time::sleep(Duration::from_secs(4)).await;
                    assert_eq!(nodes.persisted(), 0);
                    nodes.elect(NEW, 2);
                };
                let (answer, ()) = tokio::join!(call.send(&client), election);
                answer.unwrap_or_else(|error| panic!("{call:?}, {refusal:?}: {error}"));
                assert_eq!(nodes.persisted(), 1, "{call:?}, {refusal:?}");
            });
        }
    }
}

/// The leader is lost with a request. The caller sees that the outcome is uncertain, and calls
/// again for another block. A new leader serves.
#[test]
fn sequence_call_after_an_uncertain_one_reaches_the_new_leader() {
    let mut late = Vec::new();
    let losses = [
        ("refuses each request as unavailable", Link::Open),
        ("gives no answer", Link::Silent),
        ("is gone", Link::Closed),
    ];
    for dial in [Dial::WithRequest, Dial::BeforeRequest] {
        for (name, link) in losses {
            let (report, outcome) = std::sync::mpsc::channel();
            Nodes::new().run(|nodes| async move {
                nodes.elect(0, 1);
                let client = nodes
                    .client_with(&NODES, RetryPolicy::default(), dial)
                    .await;
                client
                    .get_seq("key", 1)
                    .await
                    .expect("a healthy leader answers");
                nodes.elect(2, 2);
                nodes.set(0, Answer::Fails(Code::Unavailable));
                nodes.link(0, link);
                tokio::time::sleep(TICKS).await;
                let lost_at = Instant::now();
                let mut failed = 0;
                while client.get_seq("key", 1).await.is_err() {
                    failed += 1;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                report.send((failed, lost_at.elapsed())).unwrap();
            });
            let (failed, elapsed) = outcome.recv().unwrap();
            let line = format!(
                "{dial:?}, the old leader {name}: {failed} calls fail, a block after {elapsed:?}"
            );
            println!("{line}");
            if failed > 1 {
                late.push(line);
            }
        }
    }
    assert!(late.is_empty(), "\n{}\n", late.join("\n"));
}
