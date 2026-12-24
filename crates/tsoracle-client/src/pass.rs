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

//! What one pass over the endpoints learns: which endpoint did not serve and why, which leader the
//! peers name, and thus whether the call waits for a leader. The queue is in [`crate::worklist`].

use std::collections::HashMap;
use std::error::Error;

use crate::error::ClientError;
use crate::leader_hint::{HintUnusableReason, NotLeader};
use crate::worklist::Worklist;

/// Why an endpoint did not serve a request. When the peers name this endpoint as the leader, the
/// reason decides what the call does:
///
/// | Reason | The leader | The call |
/// | --- | --- | --- |
/// | [`DoesNotLead`](Self::DoesNotLead) | Lost its place | Waits for the election |
/// | [`NoAnswer`](Self::NoAnswer) | Is lost | Waits for the election |
/// | [`Final`](Self::Final) | Serves, and rejects this request | Ends with the error |
/// | [`Unusable`](Self::Unusable) | Has no address | Ends with the error |
///
/// Each reason also proves that a second request is safe: the first one changed nothing, or a
/// repetition does no harm. A request with an uncertain result is never in this type.
#[cfg_attr(test, derive(Debug))]
pub(crate) enum NotServed {
    /// The endpoint answered that it does not lead.
    DoesNotLead(NotLeader),
    /// The endpoint gave no status, or it answered that it cannot serve at the moment.
    NoAnswer(ClientError),
    /// The final answer of a server that took the request as the leader, or an answer that the
    /// client cannot read. A wait does not change it.
    Final(ClientError),
    /// The endpoint is not an address, so the client cannot ask it. A wait does not repair it.
    Unusable(ClientError),
}

impl NotServed {
    /// Whether the endpoint was out of reach. The error then says nothing about the request, and a
    /// short wait before the next attempt keeps the clients apart. The error of a connector that
    /// the user supplied is not in this group, because the client does not know its cause.
    pub(crate) fn is_out_of_reach(&self) -> bool {
        match self {
            Self::NoAnswer(error) => !matches!(error, ClientError::Connector(_)),
            Self::DoesNotLead(_) | Self::Final(_) | Self::Unusable(_) => false,
        }
    }
}

/// The last error of a pass, or of a whole call.
#[cfg_attr(test, derive(Debug))]
pub(crate) enum LastError {
    /// An endpoint was out of reach, see [`NotServed::is_out_of_reach`].
    OutOfReach(ClientError),
    /// Each other error. It is definite about the request, the endpoint or the election.
    Definite(ClientError),
}

impl LastError {
    pub(crate) fn into_inner(self) -> ClientError {
        match self {
            Self::OutOfReach(error) | Self::Definite(error) => error,
        }
    }
}

/// One pass. It asks each endpoint at most one time.
pub(crate) struct Pass {
    worklist: Worklist,
    /// Endpoints that this pass asked and that do not lead or gave no answer. The value is the text
    /// of the failure, if there was one.
    out_of_service: HashMap<String, Option<String>>,
    /// The leaders that the peers named, in the order of the answers.
    named: Vec<String>,
    /// The last answer of a peer that shows an election by itself.
    election: Option<tonic::Status>,
    final_error: Option<ClientError>,
    last_error: Option<LastError>,
}

impl Pass {
    pub(crate) fn new(endpoints: Vec<String>) -> Self {
        Pass {
            worklist: Worklist::new(endpoints),
            out_of_service: HashMap::new(),
            named: Vec::new(),
            election: None,
            final_error: None,
            last_error: None,
        }
    }

    /// The next endpoint to ask.
    pub(crate) fn next(&mut self) -> Option<String> {
        self.worklist.next()
    }

    /// Record why `endpoint` did not serve. Returns the leader that it names, if this pass did not
    /// ask that leader yet.
    pub(crate) fn record(&mut self, endpoint: &str, reason: NotServed) -> Option<String> {
        let failure = match &reason {
            NotServed::DoesNotLead(_) => Some(None),
            NotServed::NoAnswer(error) => Some(Some(with_causes(error))),
            NotServed::Final(_) | NotServed::Unusable(_) => None,
        };
        if let Some(failure) = failure {
            self.out_of_service.insert(endpoint.to_owned(), failure);
        }
        let is_out_of_reach = reason.is_out_of_reach();
        match reason {
            NotServed::DoesNotLead(NotLeader::LeaderHint {
                endpoint: leader, ..
            }) => {
                let is_new = !self.worklist.has_visited(&leader);
                self.named.push(leader.clone());
                return is_new.then_some(leader);
            }
            NotServed::DoesNotLead(
                NotLeader::NoLeaderYet(status)
                | NotLeader::HintUnusable {
                    status,
                    reason: HintUnusableReason::StaleEpoch,
                },
            ) => self.record_election(status),
            NotServed::DoesNotLead(NotLeader::HintUnusable {
                status,
                reason: HintUnusableReason::Rejected,
            }) => self.last_error = Some(LastError::Definite(ClientError::Rpc(status))),
            NotServed::NoAnswer(error) | NotServed::Unusable(error) => {
                self.last_error = Some(if is_out_of_reach {
                    LastError::OutOfReach(error)
                } else {
                    LastError::Definite(error)
                });
            }
            NotServed::Final(error) => self.final_error = Some(error),
        }
        None
    }

    /// Record that `status` shows an election.
    pub(crate) fn record_election(&mut self, status: tonic::Status) {
        self.last_error = Some(LastError::Definite(ClientError::Rpc(status.clone())));
        self.election = Some(status);
    }

    /// Whether `endpoint` waits in the queue of this pass.
    pub(crate) fn will_ask(&self, endpoint: &str) -> bool {
        self.worklist.has_queued(endpoint)
    }

    /// Ask `leader` before the rest of the queue.
    pub(crate) fn ask_next(&mut self, leader: String) {
        self.worklist.redirect_to(leader);
    }

    /// The sign of an election, or `None` when a wait does not help. There are two signs:
    ///
    /// - A peer reports it: it knows no leader, or its leader is older than the one of the client.
    /// - A peer names a leader that this pass asked and that is out of service. The peer did not
    ///   see the loss yet. The order in which the pass asks the two makes no difference. A final
    ///   answer in the same pass cancels this sign: a server took the request as the leader, so the peer
    ///   is late and no election runs.
    pub(crate) fn election(&self) -> Option<tonic::Status> {
        if self.election.is_some() {
            return self.election.clone();
        }
        if self.final_error.is_some() {
            return None;
        }
        self.named.iter().rev().find_map(|leader| {
            let failure = self.out_of_service.get(leader)?;
            Some(named_leader_does_not_serve(leader, failure.as_deref()))
        })
    }

    /// The error of the pass. The final answer of a server says more about the request than the
    /// failure of another endpoint, also when that one came later.
    pub(crate) fn into_error(self) -> Option<LastError> {
        self.final_error
            .map(LastError::Definite)
            .or(self.last_error)
    }
}

fn named_leader_does_not_serve(leader: &str, failure: Option<&str>) -> tonic::Status {
    let mut message = format!("no leader yet: a peer still names {leader}, which does not serve");
    if let Some(failure) = failure {
        message.push_str(&format!(" ({failure})"));
    }
    tonic::Status::failed_precondition(message)
}

/// The text of `error` and of each error below it. The transport error of the library has a general
/// text, and only the errors below it name the cause, such as a wrong name or certificate.
fn with_causes(error: &ClientError) -> String {
    let mut text = match error {
        // The `Display` of a status also gives the `Debug` text of its source.
        ClientError::Rpc(status) => format!("{:?}: {}", status.code(), status.message()),
        other => other.to_string(),
    };
    let mut below = error.source();
    while let Some(cause) = below {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        below = cause.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::{Code, Status};

    const LEADER: &str = "leader:1";

    fn names(leader: &str) -> NotServed {
        NotServed::DoesNotLead(NotLeader::LeaderHint {
            endpoint: leader.into(),
            epoch: None,
        })
    }

    fn no_leader() -> NotServed {
        NotServed::DoesNotLead(NotLeader::NoLeaderYet(Status::failed_precondition(
            "not leader",
        )))
    }

    fn no_answer() -> NotServed {
        NotServed::NoAnswer(ClientError::Rpc(Status::unavailable("gone")))
    }

    fn unusable() -> NotServed {
        NotServed::Unusable(ClientError::Rpc(Status::invalid_argument("not an address")))
    }

    fn final_answer() -> NotServed {
        NotServed::Final(ClientError::Rpc(Status::unimplemented("no sequences")))
    }

    /// Run a pass over the endpoints in this order. Returns whether it saw an election, and the
    /// code of its error.
    fn pass(answers: Vec<(&str, NotServed)>) -> (bool, Option<Code>) {
        let endpoints = answers.iter().map(|(endpoint, _)| (*endpoint).to_owned());
        let mut pass = Pass::new(endpoints.collect());
        for (endpoint, reason) in answers {
            assert_eq!(pass.next().as_deref(), Some(endpoint));
            pass.record(endpoint, reason);
        }
        let is_election = pass.election().is_some();
        let code = pass.into_error().map(|error| match error.into_inner() {
            ClientError::Rpc(status) => status.code(),
            other => panic!("unexpected {other:?}"),
        });
        (is_election, code)
    }

    /// Only an endpoint out of reach is worth a short wait before the next attempt. Each other
    /// error stays the same, so a wait would only delay the call.
    #[test]
    fn only_an_endpoint_out_of_reach_backs_off() {
        let out_of_reach = [
            ClientError::Rpc(Status::unavailable("u")),
            ClientError::Rpc(Status::deadline_exceeded("d")),
            ClientError::TransportFanout("t".into()),
        ];
        for error in out_of_reach {
            let reason = NotServed::NoAnswer(error);
            assert!(reason.is_out_of_reach(), "{reason:?}");
        }
        let connector = ClientError::Connector("a connector of the user".into());
        let definite = [
            NotServed::NoAnswer(connector),
            final_answer(),
            unusable(),
            no_leader(),
            names(LEADER),
        ];
        for reason in definite {
            assert!(!reason.is_out_of_reach(), "{reason:?}");
        }
    }

    /// A named leader starts a wait only when it is out of service, for each order of the answers.
    #[test]
    fn reason_of_the_named_leader_decides_about_the_wait() {
        let cases: [(fn() -> NotServed, bool); 5] = [
            (no_answer, true),
            (|| names("peer:1"), true),
            (no_leader, true),
            (final_answer, false),
            (unusable, false),
        ];
        for (reason, waits) in cases {
            for leader_first in [false, true] {
                let mut answers = vec![("peer:1", names(LEADER)), (LEADER, reason())];
                if leader_first {
                    answers.reverse();
                }
                let (is_election, _) = pass(answers);
                assert_eq!(is_election, waits, "{:?}, {leader_first}", reason());
            }
        }
    }

    /// The final answer ends the call, whatever an endpoint without an answer or a late peer adds.
    #[test]
    fn final_answer_is_the_error_of_the_pass() {
        let others: [fn() -> NotServed; 3] = [no_answer, || names(LEADER), || names("old:1")];
        for other in others {
            let answers = vec![
                ("old:1", no_answer()),
                (LEADER, final_answer()),
                ("peer:1", other()),
            ];
            assert_eq!(pass(answers), (false, Some(Code::Unimplemented)));
        }
    }

    /// A peer that knows no leader starts the wait also after a final answer. The server with the
    /// final answer can be a leader that the cluster replaces.
    #[test]
    fn peer_without_a_leader_starts_a_wait_after_a_final_answer() {
        let answers = vec![(LEADER, final_answer()), ("peer:1", no_leader())];
        assert_eq!(pass(answers), (true, Some(Code::Unimplemented)));
    }

    /// An endpoint without an address is not the answer of a leader, so it does not end the wait.
    #[test]
    fn unusable_endpoint_does_not_stop_the_wait_for_another_leader() {
        let answers = vec![
            ("bad", unusable()),
            (LEADER, no_answer()),
            ("peer:1", names(LEADER)),
        ];
        assert_eq!(pass(answers), (true, Some(Code::Unavailable)));
    }

    #[test]
    fn endpoints_without_an_answer_start_no_wait() {
        let answers = vec![("a:1", no_answer()), ("b:1", no_answer())];
        assert_eq!(pass(answers), (false, Some(Code::Unavailable)));
    }

    #[test]
    fn asked_leader_is_not_asked_again() {
        let mut pass = Pass::new(vec!["a:1".into(), LEADER.into(), "b:1".into()]);
        assert_eq!(pass.next().as_deref(), Some("a:1"));
        assert_eq!(pass.record("a:1", names(LEADER)).as_deref(), Some(LEADER));
        assert!(pass.will_ask(LEADER));
        assert_eq!(pass.next().as_deref(), Some(LEADER));
        assert!(pass.record(LEADER, no_answer()).is_none());
        assert!(!pass.will_ask(LEADER));
        assert_eq!(pass.next().as_deref(), Some("b:1"));
        assert_eq!(pass.record("b:1", names(LEADER)), None);
        assert_eq!(pass.next(), None);
    }
}
