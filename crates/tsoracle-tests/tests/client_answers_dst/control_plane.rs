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

//! The connection of a control-plane call after each kind of answer. The client keeps it while a
//! server uses it, and opens a new one after a lost answer.

use std::time::Duration;

use tonic::Code;
use tsoracle_client::{Client, ClientError};

use crate::peers::{Act, Broken, End, Gate, Peers, SENT};
use crate::script::{ERRORS, PROXY_ERRORS, Script, status};

const SERVER: usize = 0;

#[derive(Clone, Copy, Debug)]
enum Call {
    MaxSafe,
    RenewLease,
}

impl Call {
    async fn send(self, client: &Client) -> Result<(), ClientError> {
        match self {
            Self::MaxSafe => client.get_current_max_safe().await.map(drop),
            Self::RenewLease => client.renew_lease(1).await.map(drop),
        }
    }
}

/// Send a call that gets `act`, and one more. The second one is served. The number of connections
/// must be `expected`.
fn check(act: &Act, expected: usize) {
    for call in [Call::MaxSafe, Call::RenewLease] {
        let act = act.clone();
        Peers::in_memory().run(|peers| async move {
            peers.set(SERVER, Act::Serves { epoch: 1 });
            peers.next(SERVER, act.clone());
            let client = peers.client(&[SERVER]).await;
            let error = call.send(&client).await.expect_err("an error");
            assert!(matches!(error, ClientError::Rpc(_)), "{call:?}: {error:?}");
            call.send(&client).await.expect("the server serves");
            // The call is not sent again.
            assert_eq!(peers.asked().len(), 2, "{call:?}, {act:?}");
            assert_eq!(peers.connections(SERVER), expected, "{call:?}, {act:?}");
        });
    }
}

#[test]
fn answer_of_a_server_keeps_the_connection() {
    for code in ERRORS {
        let is_kept = !matches!(code, Code::Unavailable | Code::DeadlineExceeded);
        let connections = if is_kept { 1 } else { 2 };
        check(&Act::Fails(code), connections);
        let late = Script::late_error(status(code));
        check(&Act::Breaks(Broken::Script(late.into())), connections);
    }
}

#[test]
fn unreadable_answer_keeps_the_connection() {
    for broken in [Broken::TooLong, Broken::Garbage, Broken::Encoded("gzip")] {
        check(&Act::Breaks(broken), 1);
    }
}

/// The connection itself still works in each of these cases, so only the client can drop it.
#[test]
fn lost_answer_drops_the_connection() {
    for sent in SENT {
        for reason in [h2::Reason::ENHANCE_YOUR_CALM, h2::Reason::CANCEL] {
            check(&Act::Breaks(Broken::Ends(sent, End::Reset(reason))), 2);
        }
        check(&Act::Breaks(Broken::Ends(sent, End::Truncate)), 2);
    }
    for http in PROXY_ERRORS {
        check(&Act::Breaks(Broken::Http(http)), 2);
        let page = Script::page(http, 100_000);
        check(&Act::Breaks(Broken::Script(page.into())), 2);
    }
    let hangs = Act::Waits(Gate::new(), Box::new(Act::KnowsNoLeader));
    check(&hangs, 2);
}

/// The hint of a refusal moves the next call, and the connection to the first server stays.
#[test]
fn refusal_moves_the_next_call_to_the_leader() {
    const LEADER: usize = 1;
    Peers::in_memory().run(|peers| async move {
        peers.elect(LEADER, 1, LEADER);
        let client = peers.client(&[SERVER]).await;
        let error = Call::RenewLease.send(&client).await.expect_err("a refusal");
        assert!(matches!(&error, ClientError::Rpc(status)
            if status.code() == Code::FailedPrecondition));
        Call::RenewLease
            .send(&client)
            .await
            .expect("the leader serves");
        assert_eq!(peers.asked(), [SERVER, LEADER]);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(peers.connections(SERVER), 1);
    });
}
