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

//! A leader that gives a broken answer, or none, after it got the complete request and wrote the
//! block. The client must see that a sequence call has an uncertain result, and must not send it
//! again. A timestamp call goes on to the next leader when the connection was lost, and ends when
//! the server gave the error itself.

use std::time::Duration;

use h2::Reason;
use tonic::Code;

use crate::meeting::{Outcome, assert_none, call_that_meets, wrong_outcomes};
use crate::peers::{Act, Broken, CALLS, Call, End, Gate, Peers, SENT};
use crate::script::{ERRORS, PROXY_ERRORS, Script, status};

const REASONS: [Reason; 14] = [
    Reason::NO_ERROR,
    Reason::PROTOCOL_ERROR,
    Reason::INTERNAL_ERROR,
    Reason::FLOW_CONTROL_ERROR,
    Reason::SETTINGS_TIMEOUT,
    Reason::STREAM_CLOSED,
    Reason::FRAME_SIZE_ERROR,
    Reason::REFUSED_STREAM,
    Reason::CANCEL,
    Reason::COMPRESSION_ERROR,
    Reason::CONNECT_ERROR,
    Reason::ENHANCE_YOUR_CALM,
    Reason::INADEQUATE_SECURITY,
    Reason::HTTP_1_1_REQUIRED,
];

fn lost(call: Call, outcome: &Outcome) -> bool {
    outcome.is_lost(call)
}

#[test]
fn closed_connection_is_a_lost_leader() {
    let wrong = SENT.into_iter().flat_map(|sent| {
        let act = Act::WritesAndBreaks(Broken::Ends(sent, End::Close));
        wrong_outcomes(&act, &CALLS, lost)
    });
    assert_none(wrong.collect());
}

#[test]
fn announced_end_of_the_connection_is_a_lost_leader() {
    let mut wrong = Vec::new();
    for sent in SENT {
        for reason in REASONS {
            let act = Act::WritesAndBreaks(Broken::Ends(sent, End::GoAway(reason)));
            wrong.extend(wrong_outcomes(&act, &CALLS, lost));
        }
    }
    assert_none(wrong);
}

/// After the headers of an answer, the HTTP library reports `NO_ERROR` and `CANCEL` as a regular
/// end. They are the loss of the leader too.
#[test]
fn reset_request_is_a_lost_leader() {
    let mut wrong = Vec::new();
    for sent in SENT {
        for reason in REASONS {
            let act = Act::WritesAndBreaks(Broken::Ends(sent, End::Reset(reason)));
            wrong.extend(wrong_outcomes(&act, &CALLS, lost));
        }
    }
    assert_none(wrong);
}

#[test]
fn answer_without_an_end_is_a_lost_leader() {
    let wrong = SENT.into_iter().flat_map(|sent| {
        let act = Act::WritesAndBreaks(Broken::Ends(sent, End::Truncate));
        wrong_outcomes(&act, &CALLS, lost)
    });
    assert_none(wrong.collect());
}

/// The limit of the transport is shorter than the one of an attempt, so the library ends the
/// request and not the client.
#[test]
fn limit_of_the_transport_is_a_lost_leader() {
    for call in CALLS {
        let never = Act::Waits(Gate::new(), Box::new(Act::Serves { epoch: 1 }));
        let outcome = call_that_meets(&Peers::new(), call, never, Duration::from_millis(300));
        if call == Call::GetTs {
            assert!(outcome.is_next_leader(), "{outcome:?}");
        } else {
            // The leader waits before the write.
            assert!(outcome.is_uncertain(0), "{call:?}: {outcome:?}");
        }
    }
}

/// A server that wrote nothing gives each error, in the headers or in the trailers. Only two codes
/// say that it is not in service. For a sequence call, four codes prove that no block was written.
#[test]
fn error_of_a_server_is_its_answer() {
    let mut wrong = Vec::new();
    for code in ERRORS {
        let is_right = |call, outcome: &Outcome| match (call, code) {
            // Without a leader hint, the last code of a timestamp call is an election.
            (
                Call::GetTs,
                Code::Unavailable | Code::DeadlineExceeded | Code::FailedPrecondition,
            ) => outcome.is_next_leader(),
            (Call::GetTs, _)
            | (
                _,
                Code::InvalidArgument
                | Code::ResourceExhausted
                | Code::Unimplemented
                | Code::FailedPrecondition,
            ) => outcome.is_error(code),
            // The next leader does not get the call.
            _ => outcome.is_uncertain(0),
        };
        let late = Script::late_error(status(code));
        for act in [Act::Fails(code), Act::Breaks(Broken::Script(late.into()))] {
            wrong.extend(wrong_outcomes(&act, &CALLS, is_right));
        }
    }
    assert_none(wrong);
}

/// A proxy lost the answer of the leader, or it has no leader behind it. It gives an HTTP error of
/// its own, with a page or without one.
#[test]
fn error_of_a_proxy_is_a_lost_leader() {
    let mut wrong = Vec::new();
    for http in PROXY_ERRORS {
        for broken in [
            Broken::Http(http),
            Broken::Script(Script::page(http, 100_000).into()),
        ] {
            wrong.extend(wrong_outcomes(&Act::WritesAndBreaks(broken), &CALLS, lost));
        }
    }
    assert_none(wrong);
}

/// The leader wrote the block, and the client cannot read the answer. A timestamp call ends with
/// the cause, because another answer of this server does not help.
#[test]
fn unreadable_answer_is_final_or_uncertain() {
    let answers = [
        (Broken::TooLong, Code::OutOfRange),
        (Broken::Garbage, Code::Internal),
        (Broken::Encoded("gzip"), Code::Unimplemented),
        (Broken::Encoded("br"), Code::Unimplemented),
    ];
    let wrong = answers.into_iter().flat_map(|(broken, code)| {
        let act = Act::WritesAndBreaks(broken);
        wrong_outcomes(&act, &CALLS, |call, outcome| {
            if call == Call::GetTs {
                outcome.is_error(code)
            } else {
                outcome.is_uncertain(1)
            }
        })
    });
    assert_none(wrong.collect());
}
