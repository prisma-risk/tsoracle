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

//! The end of a call: at its limit when no server leads, and at once when the caller cancels it.

use std::time::Duration;

use tokio::time::Instant;
use tonic::Code;
use tsoracle_client::{ClientError, RetryPolicy};

use crate::nodes::{Answer, CALL_LIMIT, CALLS, Call, Dial, Link, NODES, Nodes, TICKS, Trailer};

/// Default of `RetryPolicy::per_attempt_deadline`. A sequence call sends nothing when less than
/// this time is left.
const ATTEMPT_LIMIT: Duration = Duration::from_secs(2);

/// What the servers do for the complete call.
#[derive(Clone, Copy, Debug)]
enum Outage {
    /// No server knows a leader.
    Election,
    /// The followers name a leader that is gone.
    Gone,
    /// The followers name a leader that gives no answer.
    Hung,
}

#[test]
fn call_without_a_leader_ends_at_its_limit_and_tells_about_the_election() {
    for call in CALLS {
        for outage in [Outage::Election, Outage::Gone, Outage::Hung] {
            // The request to a hung leader is the last one of a sequence call.
            if matches!(outage, Outage::Hung) && call != Call::GetTs {
                continue;
            }
            Nodes::new().run(|nodes| async move {
                nodes.elect(0, 1);
                match outage {
                    Outage::Election => {
                        for node in NODES {
                            nodes.set(node, Answer::Refuses(Trailer::Unnamed { epoch: None }));
                        }
                    }
                    Outage::Gone => nodes.link(0, Link::Closed),
                    Outage::Hung => nodes.set(0, Answer::Holds),
                }
                tokio::time::sleep(TICKS).await;
                let client = nodes
                    .client_with(&NODES, RetryPolicy::default(), Dial::BeforeRequest)
                    .await;
                let called_at = Instant::now();
                let error = call.send(&client).await.expect_err("no server leads");
                let elapsed = called_at.elapsed();
                let case = format!("{call:?}, {outage:?}, after {elapsed:?}: {error}");
                let earliest = match call {
                    Call::GetTs => CALL_LIMIT - TICKS,
                    Call::GetSeq | Call::GetSeqBatch => CALL_LIMIT - 2 * ATTEMPT_LIMIT,
                };
                assert!(
                    earliest <= elapsed && elapsed <= CALL_LIMIT + TICKS,
                    "{case}"
                );
                let is_useful = match &error {
                    ClientError::Rpc(status) => status.code() == Code::FailedPrecondition,
                    // An error of a custom connector stays the error of the call.
                    ClientError::Connector(_) => matches!(outage, Outage::Gone),
                    _ => false,
                };
                assert!(is_useful, "{case}");
                // The last request can still be on its way.
                tokio::time::sleep(TICKS).await;
                let requests = nodes.arrivals().len();
                tokio::time::sleep(CALL_LIMIT).await;
                assert_eq!(nodes.arrivals().len(), requests, "{case}");
            });
        }
    }
}

/// A cancelled sequence call has no task, so its last request is the one that it sent already.
#[test]
fn cancelled_sequence_call_sends_no_other_request() {
    for call in [Call::GetSeq, Call::GetSeqBatch] {
        Nodes::new().run(|nodes| async move {
            for node in NODES {
                nodes.set(node, Answer::Refuses(Trailer::Unnamed { epoch: None }));
            }
            let client = nodes.client(&NODES).await;
            tokio::time::timeout(Duration::from_secs(3), call.send(&client))
                .await
                .expect_err("no server leads");
            tokio::time::sleep(TICKS).await;
            let requests = nodes.arrivals().len();
            assert!(requests > 0, "{call:?}");
            tokio::time::sleep(CALL_LIMIT).await;
            assert_eq!(nodes.arrivals().len(), requests, "{call:?}");
        });
    }
}
