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

//! A proxy that refuses each request while a peer names the leader behind it. A timestamp call uses
//! its limit and no more, and its error has the cause. The network takes no time, so no request is
//! cut by the limit of the call.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use tonic::Code;
use tsoracle_client::{ClientError, RetryPolicy};

use crate::peers::{Act, Broken, CALLS, Call, Peers, endpoint};
use crate::script::{PROXY_ERRORS, Script};

const FOLLOWER: usize = 0;
const LEADER: usize = 1;

/// The clock of the runtime has steps of this length.
const STEP: Duration = Duration::from_millis(1);

fn names(peer: usize) -> Act {
    Act::Names { peer, epoch: None }
}

/// Send one timestamp call to servers that never serve. Returns its error and its length.
async fn failed_call(
    peers: &Arc<Peers>,
    known: &[usize],
    policy: RetryPolicy,
) -> (ClientError, Duration) {
    let limit = policy.per_attempt_deadline;
    let client = peers.client_with(known, policy, limit).await;
    let called_at = Instant::now();
    let error = Call::GetTs.send(&client, "key").await;
    let elapsed = called_at.elapsed();
    (error.expect_err("no server serves"), elapsed)
}

/// The text of an election, or a panic for each other error.
fn election(error: &ClientError) -> &str {
    match error {
        ClientError::Rpc(status) if status.code() == Code::FailedPrecondition => status.message(),
        other => panic!("not an election: {other:?}"),
    }
}

#[test]
fn proxy_that_refuses_each_request_costs_the_limit_and_no_more() {
    for http in PROXY_ERRORS {
        for length in [0, 100_000] {
            for limit in [Duration::from_millis(300), Duration::from_secs(10)] {
                Peers::in_memory().run(|peers| async move {
                    let page = Broken::Script(Script::page(http, length).into());
                    peers.set(FOLLOWER, names(LEADER));
                    peers.set(LEADER, Act::Breaks(page));
                    let policy = RetryPolicy {
                        overall_deadline: limit,
                        ..RetryPolicy::default()
                    };
                    let (error, elapsed) = failed_call(&peers, &[FOLLOWER], policy).await;
                    let case = format!("{http}, {length} bytes, {limit:?}, after {elapsed:?}");
                    assert!(
                        limit <= elapsed + STEP && elapsed <= limit + STEP,
                        "{case}: {error}"
                    );
                    let text = election(&error);
                    let status = if length == 0 {
                        format!("HTTP status code {http}")
                    } else {
                        // The library tries to read the page.
                        format!("with status: {http}")
                    };
                    assert!(
                        text.contains(&endpoint(LEADER)) && text.contains(&status),
                        "{case}: {text}"
                    );
                    assert!(peers.asked_at(LEADER) > 1, "{case}");
                });
            }
        }
    }
}

/// No peer reports an election, so the call does not wait.
#[test]
fn proxy_before_each_server_ends_the_call_after_one_pass() {
    for http in PROXY_ERRORS {
        Peers::in_memory().run(|peers| async move {
            let known = [0, 1, 2];
            for peer in known {
                peers.set(peer, Act::Breaks(Broken::Http(http)));
            }
            let (error, elapsed) = failed_call(&peers, &known, RetryPolicy::default()).await;
            assert!(elapsed < Duration::from_secs(1), "{http}: {elapsed:?}");
            let text = error.to_string();
            let status = format!("HTTP status code {http}");
            assert!(text.contains(&status), "{http}: {text}");
            assert_eq!(peers.asked().len(), known.len(), "{http}");
        });
    }
}

/// A server that answers itself gives no failure, so the error has only its name.
#[test]
fn named_server_that_answers_that_it_does_not_lead_has_no_cause() {
    for call in CALLS {
        Peers::in_memory().run(|peers| async move {
            peers.set(FOLLOWER, names(LEADER));
            peers.set(LEADER, names(FOLLOWER));
            let client = peers.client(&[FOLLOWER]).await;
            let error = call.send(&client, "key").await.expect_err("no leader");
            let text = election(&error);
            let is_named = [FOLLOWER, LEADER].iter().any(|peer| {
                let name = endpoint(*peer);
                text == format!("no leader yet: a peer still names {name}, which does not serve")
            });
            assert!(is_named, "{call:?}: {text}");
        });
    }
}

/// The cause is the last failure of the server that the peer names, and not the one of another
/// server.
#[test]
fn cause_is_the_failure_of_the_named_server() {
    Peers::in_memory().run(|peers| async move {
        const OTHER: usize = 2;
        peers.set(FOLLOWER, names(LEADER));
        peers.set(LEADER, Act::Fails(Code::Unavailable));
        peers.set(OTHER, Act::Breaks(Broken::Http(403)));
        let known = [FOLLOWER, OTHER];
        let (error, _) = failed_call(&peers, &known, RetryPolicy::default()).await;
        let text = election(&error);
        assert!(
            text.contains(&endpoint(LEADER)) && text.contains("the server rejects the request"),
            "{text}"
        );
        assert!(!text.contains("403"), "{text}");
    });
}
