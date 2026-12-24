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

//! Each answer that a leader, an HTTP proxy or the gRPC library can bring to a call, cut at each
//! byte. A sequence call never tells its caller that nothing was written when the leader wrote the
//! block, and it is never sent again. A timestamp call goes on after each cut.

use tonic::{Code, Status};
use tsoracle_client::RetryPolicy;
use tsoracle_proto::v1::LeaderHint;

use crate::meeting::{FOLLOWER, LEADER, NEXT, Outcome, assert_none, call_that_meets};
use crate::peers::{Act, Broken, CALLS, Call, Peers, SEQUENCE_CALLS, hint, refusal};
use crate::pipe::Rest;
use crate::script::{Content, PROXY_ERRORS, Script, field, status};

/// What the complete answer says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Says {
    /// The server served the call.
    Served,
    /// The server gives this code. It is the word of a server.
    Error(Code),
    /// The server does not lead and names the next leader.
    NotLeader,
    /// The server does not lead and knows no leader. The call waits for one.
    NoLeader,
    /// No `grpc-status` arrives.
    NoStatus,
    /// The library gives this code, because it cannot read the answer.
    Unreadable(Code),
}

/// The codes with which a server proves that it did not write a block.
const DEFINITE: [Code; 4] = [
    Code::InvalidArgument,
    Code::ResourceExhausted,
    Code::Unimplemented,
    Code::FailedPrecondition,
];

/// The answers with the word of a server.
fn answers_of_a_server() -> Vec<(Says, Script)> {
    let mut answers = vec![(Says::Served, Script::answer())];
    let mut add = |says, status: Status| {
        answers.push((says, Script::error(status.clone())));
        answers.push((says, Script::late_error(status)));
    };
    // Another test sends the other codes, which have no rule of their own.
    let others = [Code::Internal, Code::Unavailable];
    for code in DEFINITE.into_iter().chain(others) {
        add(Says::Error(code), status(code));
    }
    add(Says::NotLeader, refusal(NEXT, Some(2)));
    let nobody = LeaderHint {
        leader_endpoint: None,
        leader_epoch: None,
    };
    add(Says::NoLeader, hint(&nobody));
    // A proxy that knows gRPC counts as the server.
    let mut proxy = Script::error(status(Code::PermissionDenied));
    proxy.http = 403;
    answers.push((Says::Error(Code::PermissionDenied), proxy));
    // The library refuses the encoding with the code that the server gives.
    let refused = Script::error(status(Code::Unimplemented)).with_header("grpc-encoding", "gzip");
    answers.push((Says::Error(Code::Unimplemented), refused));
    answers
}

/// The answers of a proxy that does not know gRPC, or that lost the end of an answer.
fn answers_without_a_status() -> Vec<(Says, Script)> {
    let mut scripts = Vec::new();
    for http in PROXY_ERRORS {
        scripts.push(Script::page(http, 0).with_content(Content::Nothing));
    }
    for http in [403, 503] {
        scripts.extend([0, 3, 120].map(|length| Script::page(http, length)));
        // The page is in the place of the message, and the proxy adds trailers of its own.
        let trailers = Some(field("x-proxy", "lost"));
        scripts.push(Script::page(http, 120).with_trailers(trailers));
    }
    let trailers = Some(field("x-proxy", "lost"));
    let refused = Script::answer().with_header("grpc-encoding", "gzip");
    scripts.extend([
        Script::answer().with_trailers(None),
        Script::answer().with_trailers(trailers.clone()),
        Script::answer()
            .with_content(Content::Nothing)
            .with_trailers(trailers),
        // A page that is shorter than the five bytes before a message.
        Script::page(200, 3),
        refused.with_content(Content::Nothing).with_trailers(None),
    ]);
    let says = |script| (Says::NoStatus, script);
    scripts.into_iter().map(says).collect()
}

/// The answers that the library cannot read. Some of them have the status of a server.
fn unreadable_answers() -> Vec<(Says, Script)> {
    let too_long = [&[0][..], &(64_u32 << 20).to_be_bytes()].concat();
    let compressed = vec![1, 0, 0, 0, 1, 0];
    let damaged = vec![0, 0, 0, 0, 3, 0xff, 0xff, 0xff];
    let mut answers = vec![
        (
            Says::Unreadable(Code::OutOfRange),
            Script::answer().with_content(Content::Bytes(too_long)),
        ),
        (
            Says::Unreadable(Code::Internal),
            Script::answer().with_content(Content::Bytes(compressed)),
        ),
        (
            Says::Unreadable(Code::Internal),
            Script::answer().with_content(Content::Bytes(damaged)),
        ),
        // The server says that it served the call, and sends no message.
        (
            Says::Unreadable(Code::Internal),
            Script::answer().with_content(Content::Nothing),
        ),
        (
            Says::Unreadable(Code::Internal),
            Script::error(status(Code::Ok)),
        ),
    ];
    let refused = Says::Unreadable(Code::Unimplemented);
    let with = |script: Script| (refused, script.with_header("grpc-encoding", "gzip"));
    answers.push(with(Script::answer()));
    answers.push(with(Script::answer().with_trailers(None)));
    answers.push(with(Script::error(status(Code::Ok))));
    answers.push(with(Script::answer().with_header("grpc-status", "0")));
    answers.push(with(Script::error(status(Code::ResourceExhausted))));
    answers.push(with(Script::late_error(status(Code::ResourceExhausted))));
    answers.push(with(Script::late_error(status(Code::Unimplemented))));
    // The text of the status is not UTF-8, so the library drops the code of the server.
    for code in DEFINITE {
        let unclear = Status::new(code, "");
        let text = |mut script: Script| {
            let trailers = script.trailers.as_mut().unwrap_or(&mut script.headers);
            trailers.extend(field("grpc-message", "%FF"));
            script
        };
        for script in [Script::error(unclear.clone()), Script::late_error(unclear)] {
            answers.push((Says::Unreadable(Code::Unknown), text(script)));
        }
    }
    answers
}

/// Whether a leader that wrote the block, or a proxy before it, can bring this answer.
fn follows_a_write(says: Says) -> bool {
    match says {
        Says::Served | Says::NoStatus | Says::Unreadable(_) => true,
        Says::Error(code) => !DEFINITE.contains(&code),
        Says::NotLeader | Says::NoLeader => false,
    }
}

/// The outcome of the complete answer. `writes` is the number of blocks that the leader wrote.
fn is_right(call: Call, says: Says, outcome: &Outcome, writes: usize) -> bool {
    let served = || outcome.answer.is_ok() && outcome.asked == [FOLLOWER, LEADER];
    let is_next = |writes| outcome.is_next_leader() && outcome.writes == writes;
    if call == Call::GetTs {
        return match says {
            Says::Served => served(),
            Says::Unreadable(code) => outcome.is_error(code),
            // Without a leader hint, the last of these codes is an election.
            Says::Error(Code::Unavailable | Code::DeadlineExceeded | Code::FailedPrecondition)
            | Says::NotLeader
            | Says::NoLeader
            | Says::NoStatus => is_next(0),
            Says::Error(code) => outcome.is_error(code),
        };
    }
    match says {
        Says::Served => served() && outcome.writes == 1,
        Says::Error(code) if DEFINITE.contains(&code) => outcome.is_error(code) && writes == 0,
        // Only the next leader writes a block.
        Says::NotLeader | Says::NoLeader => is_next(1) && writes == 0,
        Says::Error(_) | Says::NoStatus | Says::Unreadable(_) => outcome.is_uncertain(writes),
    }
}

/// The outcome when a part of the answer did not arrive.
fn is_right_after_a_cut(call: Call, says: Says, outcome: &Outcome, writes: usize) -> bool {
    match (call, says) {
        // The part that arrived can be sufficient to see that the rest does not help.
        (Call::GetTs, Says::Unreadable(code)) => outcome.is_next_leader() || outcome.is_error(code),
        (Call::GetTs, _) => outcome.is_next_leader(),
        _ => outcome.is_uncertain(writes),
    }
}

/// Send each of `calls` to a leader that gives `script` as its answer, whole and cut after each byte.
/// Returns the number of the requests, and the ones with a wrong outcome.
fn check(calls: &[Call], says: Says, script: &Script) -> (usize, Vec<String>) {
    let limit = RetryPolicy::default().per_attempt_deadline;
    let (mut count, mut wrong) = (0, Vec::new());
    let mut check = |call, is_written, after, rest| {
        let broken = Broken::Script(script.clone().into());
        let act = Box::new(if is_written {
            Act::WritesAndBreaks(broken)
        } else {
            Act::Breaks(broken)
        });
        let peers = Peers::in_memory();
        let outcome = call_that_meets(&peers, call, Act::IsCut { after, rest, act }, limit);
        let writes = usize::from(is_written && call != Call::GetTs);
        let is_right = if peers.offered() <= after {
            is_right(call, says, &outcome, writes)
        } else {
            is_right_after_a_cut(call, says, &outcome, writes)
        };
        count += 1;
        if !is_right {
            wrong.push(format!(
                "{call:?}, {says:?}, {writes} written, {after} bytes, {rest:?}: {outcome:?}, {script:?}"
            ));
        }
        peers.offered()
    };
    for &call in calls {
        for is_written in [false, true] {
            let is_possible = if is_written {
                call != Call::GetTs && follows_a_write(says)
            } else {
                call == Call::GetTs || says != Says::Served
            };
            if !is_possible {
                continue;
            }
            let length = check(call, is_written, usize::MAX, Rest::Closes);
            for after in 0..length {
                check(call, is_written, after, Rest::Closes);
                check(call, is_written, after, Rest::IsLost);
            }
        }
    }
    (count, wrong)
}

fn check_all(calls: &[Call], answers: Vec<(Says, Script)>) {
    let mut wrong = Vec::new();
    let mut total = 0;
    for (says, script) in &answers {
        let (count, found) = check(calls, *says, script);
        total += count;
        wrong.extend(found);
    }
    println!(
        "{} answers, {total} requests, {} wrong",
        answers.len(),
        wrong.len()
    );
    // Each answer has many bytes.
    assert!(total > answers.len() * 100, "{total} requests");
    wrong.truncate(20);
    assert_none(wrong);
}

#[test]
fn only_the_complete_status_of_a_server_is_its_word() {
    check_all(&CALLS, answers_of_a_server());
}

#[test]
fn answer_without_a_status_is_a_lost_leader() {
    check_all(&CALLS, answers_without_a_status());
}

#[test]
fn unreadable_answer_is_uncertain_at_each_cut() {
    check_all(&CALLS, unreadable_answers());
}

/// The page has the HTTP status of a gRPC answer, and the library reads its text as a message.
#[test]
fn page_in_the_place_of_a_message_is_uncertain_at_each_cut() {
    let page = Script::page(200, 120);
    let trailers = Some(field("x-proxy", "lost"));
    let pages = [page.clone(), page.with_trailers(trailers)];
    let says = |script| (Says::Unreadable(Code::Internal), script);
    check_all(&SEQUENCE_CALLS, pages.into_iter().map(says).collect());
}
