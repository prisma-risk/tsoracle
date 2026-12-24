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

//! Many calls at the same time through servers that fail in random ways. Whatever a call tells its
//! caller must agree with the blocks that were written for it.

use std::sync::Arc;

use h2::Reason;
use proptest::prelude::*;
use proptest::sample::select;
use tokio::task::JoinSet;
use tonic::Code;
use tsoracle_client::ClientError;

use crate::peers::{Act, Broken, End, Peers, SENT, SEQUENCE_CALLS};
use crate::pipe::Rest;

const SERVERS: usize = 3;
const CALLS: usize = 12;

/// Codes that a server gives also when it wrote the block.
const AFTER_A_WRITE: [Code; 6] = [
    Code::Unavailable,
    Code::Internal,
    Code::Unknown,
    Code::Aborted,
    Code::DeadlineExceeded,
    Code::Cancelled,
];

fn end() -> impl Strategy<Value = End> {
    let reason = || {
        select(vec![
            Reason::NO_ERROR,
            Reason::REFUSED_STREAM,
            Reason::CANCEL,
            Reason::ENHANCE_YOUR_CALM,
            Reason::INTERNAL_ERROR,
        ])
    };
    prop_oneof![
        Just(End::Close),
        Just(End::Truncate),
        reason().prop_map(End::Reset),
        reason().prop_map(End::GoAway),
    ]
}

fn complete_act() -> impl Strategy<Value = Act> {
    let epoch = || prop::option::of(1..6_u64);
    let unreadable = vec![Broken::TooLong, Broken::Garbage, Broken::Encoded("gzip")];
    prop_oneof![
        2 => (1..6_u64).prop_map(|epoch| Act::Serves { epoch }),
        3 => (0..SERVERS + 1, epoch()).prop_map(|(peer, epoch)| Act::Names { peer, epoch }),
        1 => Just(Act::KnowsNoLeader),
        1 => Just(Act::Fails(Code::ResourceExhausted)),
        1 => Just(Act::Fails(Code::Unavailable)),
        1 => select(&AFTER_A_WRITE[..]).prop_map(Act::WritesAndFails),
        3 => (select(&SENT[..]), end())
            .prop_map(|(sent, end)| Act::WritesAndBreaks(Broken::Ends(sent, end))),
        1 => select(vec![404, 413, 500, 502, 504])
            .prop_map(|status| Act::WritesAndBreaks(Broken::Http(status))),
        1 => select(unreadable).prop_map(Act::WritesAndBreaks),
    ]
}

/// Some of the answers are cut at a random byte. The other calls on this connection lose their
/// answers too.
fn act() -> impl Strategy<Value = Act> {
    let rest = select(vec![Rest::Closes, Rest::IsLost]);
    let cut = (complete_act(), 0..200_usize, rest).prop_map(|(act, after, rest)| Act::IsCut {
        after,
        rest,
        act: Box::new(act),
    });
    prop_oneof![3 => complete_act(), 1 => cut]
}

/// Send the calls while each server does its acts in turn, and check each answer.
fn check(acts: Vec<Vec<Act>>) {
    Peers::new().run(|peers| async move {
        for (peer, acts) in acts.iter().enumerate() {
            for act in acts {
                peers.next(peer, act.clone());
            }
        }
        // After these acts, one server leads.
        peers.elect(1, 9, SERVERS);
        let client = Arc::new(peers.client(&[0, 1, 2]).await);
        let mut calls = JoinSet::new();
        for number in 0..CALLS {
            let (client, peers) = (Arc::clone(&client), Arc::clone(&peers));
            calls.spawn_local(async move {
                let key = format!("call {number}");
                let call = SEQUENCE_CALLS[number % 2];
                let answer = call.send(&client, &key).await;
                let writes = peers.writes(&key);
                match &answer {
                    Ok(()) => assert_eq!(writes, 1, "{key}"),
                    Err(ClientError::SeqUncertain) => assert!(writes <= 1, "{key}: {writes}"),
                    Err(error) => assert_eq!(writes, 0, "{key}: {error}"),
                }
            });
        }
        while let Some(call) = calls.join_next().await {
            call.expect("the answer agrees with the written blocks");
        }
    });
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn answer_of_each_call_agrees_with_the_written_blocks(
        acts in prop::collection::vec(prop::collection::vec(act(), 0..12), SERVERS)
    ) {
        check(acts);
    }
}
