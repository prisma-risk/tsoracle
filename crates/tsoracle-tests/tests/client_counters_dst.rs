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

//! Two counters of the client that also count calls other than `get_ts`: the refusals and errors
//! that made the client go to another server, and the hints that the client rejected as old.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use metrics_util::MetricKind;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tonic::Code;
use tsoracle_client::Client;

#[expect(dead_code, reason = "another test uses the rest of these servers")]
#[path = "client_answers_dst/peers.rs"]
mod peers;
#[expect(dead_code, reason = "another test cuts the connections")]
#[path = "client_answers_dst/pipe.rs"]
mod pipe;
#[expect(dead_code, reason = "another test uses the rest of these answers")]
#[path = "client_answers_dst/script.rs"]
mod script;

use peers::{Act, Broken, CALLS, Call, End, PEERS, Peers, SEQUENCE_CALLS, Sent};

const FOLLOWER: usize = 0;
const LEADER: usize = 1;
const OLD: usize = 2;

/// Run `test` as a client of `servers`, and return each value that the client added to the counter
/// `name`, by the labels of the counter.
fn count<F: Future<Output = ()> + 'static>(
    name: &str,
    servers: &Arc<Peers>,
    test: impl FnOnce(Arc<Peers>) -> F,
) -> BTreeMap<String, u64> {
    // The simulation runs on this thread, so another test does not count here.
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || servers.run(test));
    let mut counts = BTreeMap::new();
    for (metric, _, _, value) in snapshotter.snapshot().into_vec() {
        let key = metric.key();
        if metric.kind() == MetricKind::Counter
            && key.name() == name
            && let DebugValue::Counter(value) = value
        {
            let labels: Vec<_> = key.labels().map(|label| label.value()).collect();
            *counts.entry(labels.join(",")).or_default() += value;
        }
    }
    counts
}

fn names(peer: usize, epoch: u64) -> Act {
    Act::Names {
        peer,
        epoch: Some(epoch),
    }
}

/// The counter of the servers that did not serve has the same values for each of the three calls.
#[test]
fn retries_count_each_server_that_did_not_serve() {
    let retries = |servers: &Arc<Peers>, call: Call, is_served: bool| {
        count(
            "tsoracle.client.retries.total",
            servers,
            |peers| async move {
                let client = peers.client(&[FOLLOWER]).await;
                let answer = call.send(&client, "key").await;
                assert_eq!(answer.is_ok(), is_served, "{call:?}: {answer:?}");
            },
        )
    };
    let counts = |values: &[(&str, u64)]| -> BTreeMap<String, u64> {
        let owned = values
            .iter()
            .map(|(reason, value)| ((*reason).to_owned(), *value));
        owned.collect()
    };
    for call in CALLS {
        let servers = Peers::new();
        servers.elect(LEADER, 1, LEADER);
        let refused = retries(&servers, call, true);
        assert_eq!(refused, counts(&[("not_leader", 1)]), "{call:?}");

        // The first hint names a server that is gone, and the next one names the leader.
        let servers = Peers::new();
        servers.elect(LEADER, 1, LEADER);
        servers.next(FOLLOWER, names(PEERS, 1));
        let gone = retries(&servers, call, true);
        let expected = counts(&[("connect_failure", 1), ("not_leader", 2)]);
        assert_eq!(gone, expected, "{call:?}");

        let servers = Peers::new();
        servers.set(FOLLOWER, names(LEADER, 1));
        servers.set(LEADER, Act::Fails(Code::ResourceExhausted));
        let rejected = retries(&servers, call, false);
        let expected = counts(&[("not_leader", 1), ("transport", 1)]);
        assert_eq!(rejected, expected, "{call:?}");
    }
    // The client does not go to another server with an uncertain call, so there is no retry.
    for call in SEQUENCE_CALLS {
        let servers = Peers::new();
        servers.set(FOLLOWER, names(LEADER, 1));
        let lost = Broken::Ends(Sent::Headers, End::Close);
        servers.set(LEADER, Act::WritesAndBreaks(lost));
        let uncertain = retries(&servers, call, false);
        assert_eq!(uncertain, counts(&[("not_leader", 1)]), "{call:?}");
    }
}

/// A call that asks one server and does not retry.
#[derive(Clone, Copy, Debug)]
enum Control {
    Acquire,
    Renew,
    Release,
}

impl Control {
    async fn send(self, client: &Client) {
        let answer = match self {
            Self::Acquire => {
                let ttl = Duration::from_secs(1);
                client.acquire_lease(b"holder", 1, ttl).await.map(drop)
            }
            Self::Renew => client.renew_lease(1).await.map(drop),
            Self::Release => client.release_lease(1).await,
        };
        answer.expect_err("the server does not lead");
    }
}

/// The cached leader has epoch 5. It refuses, and names another server at an older or a newer one.
#[test]
fn stale_hints_count_for_each_call() {
    let stale = |epoch: u64, control: Option<Control>, call: Call| {
        let servers = Peers::new();
        let counts = count(
            "tsoracle.client.leader_hint.stale.total",
            &servers,
            |peers| async move {
                peers.set(LEADER, Act::Serves { epoch: 5 });
                let client = peers.client(&[LEADER]).await;
                client.get_ts().await.expect("the leader answers");
                peers.next(LEADER, names(OLD, epoch));
                peers.set(OLD, Act::Serves { epoch });
                match control {
                    Some(control) => control.send(&client).await,
                    None => call.send(&client, "key").await.expect("a leader answers"),
                }
            },
        );
        counts.values().sum::<u64>()
    };
    for control in [Control::Acquire, Control::Renew, Control::Release] {
        assert_eq!(stale(4, Some(control), Call::GetTs), 1, "{control:?}");
        assert_eq!(stale(6, Some(control), Call::GetTs), 0, "{control:?}");
    }
    for call in CALLS {
        assert_eq!(stale(4, None, call), 1, "{call:?}");
        assert_eq!(stale(6, None, call), 0, "{call:?}");
    }
}
