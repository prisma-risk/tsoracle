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

//! The number of requests of a call whose `base_backoff` is zero. The network takes no time, so
//! only the lower limit of a wait keeps the call from an endless number of requests.

use std::time::Duration;

use tokio::time::Instant;
use tonic::Code;
use tsoracle_client::RetryPolicy;

use crate::peers::{Act, Broken, CALLS, Call, PEERS, Peers};

/// The servers of one case, as the act of each server that the client knows and of the one that
/// they name.
#[derive(Clone, Copy, Debug)]
enum Outage {
    /// No server knows a leader.
    Election,
    /// The others name a server that does not serve.
    Unavailable,
    /// The others name a leader behind a proxy that refuses each request.
    Proxy,
    /// The others name an address without a server.
    Gone,
    /// Two servers name each other.
    Ring,
}

const NAMED: usize = 3;

fn act(outage: Outage, peer: usize) -> Act {
    let names = |peer| Act::Names { peer, epoch: None };
    match outage {
        Outage::Election => Act::KnowsNoLeader,
        Outage::Gone => names(PEERS),
        Outage::Ring => names(if peer == NAMED { 0 } else { NAMED }),
        _ if peer != NAMED => names(NAMED),
        Outage::Unavailable => Act::Fails(Code::Unavailable),
        Outage::Proxy => Act::Breaks(Broken::Http(403)),
    }
}

/// One pass can start in each step of the clock. The pass at the start and the late pass of the
/// call can come in addition.
#[test]
fn zero_backoff_has_at_most_one_pass_for_each_millisecond() {
    let limits = [1, 20, 500].map(Duration::from_millis);
    let outages = [
        Outage::Election,
        Outage::Unavailable,
        Outage::Proxy,
        Outage::Gone,
        Outage::Ring,
    ];
    for call in CALLS {
        for outage in outages {
            // This answer to a sequence call is its end.
            if call != Call::GetTs && matches!(outage, Outage::Unavailable | Outage::Proxy) {
                continue;
            }
            for known in [&[0][..], &[0, 1, 2]] {
                for limit in limits {
                    let policy = RetryPolicy {
                        base_backoff: Duration::ZERO,
                        per_attempt_deadline: Duration::from_millis(20),
                        overall_deadline: limit,
                        ..RetryPolicy::default()
                    };
                    check(call, outage, known, policy);
                }
            }
        }
    }
}

fn check(call: Call, outage: Outage, known: &[usize], policy: RetryPolicy) {
    let limit = policy.overall_deadline;
    let passes = limit.as_millis() as usize + 2;
    // A pass asks each server at most one time, also the one that the others name.
    let most = passes * (known.len() + 1);
    let case = format!("{call:?}, {outage:?}, {known:?}, {limit:?}");
    let known = known.to_vec();
    Peers::in_memory().run(|peers| async move {
        for peer in 0..PEERS {
            peers.set(peer, act(outage, peer));
        }
        let attempt = policy.per_attempt_deadline;
        let client = peers.client_with(&known, policy, attempt).await;
        let called_at = Instant::now();
        // A call without a wait never comes to its limit, so the servers end the test.
        let answer = tokio::select! {
            biased;
            () = peers.wait_until_asked_in_total(most + 1) => {
                panic!("{case}: more than {most} requests after {:?}", called_at.elapsed())
            }
            answer = call.send(&client, "key") => answer,
        };
        answer.expect_err("no server serves");
        let (requests, elapsed) = (peers.asked().len(), called_at.elapsed());
        println!("{case}: {requests} requests, at most {most}");
        assert!(
            elapsed <= limit + Duration::from_millis(1),
            "{case}: {elapsed:?}"
        );
        // The call used its time.
        if limit >= Duration::from_millis(500) {
            assert!(requests > 100, "{case}: {requests}");
        }
    });
}
