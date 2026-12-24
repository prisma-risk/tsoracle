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

//! Client side of the tests: calls the service in process and compares the answers of two leaders.
//! `StaleAnswers` records how long, how often and how far the old leader answered below the new.

use std::fmt;
use std::time::Duration;

use tokio::time::{Instant, timeout};
use tonic::service::Routes;
use tonic::{Code, Status};
use tsoracle_proto::v1::GetTsRequest;
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;

/// A client that calls the routes of one server directly. No socket is between them, so a test that
/// pauses the tokio clock controls every delay.
pub type Client = TsoServiceClient<Routes>;

/// A caller that gets no answer in this time has no timestamp, which is the same as a refusal.
pub const CALL_DEADLINE: Duration = Duration::from_secs(5);

/// One timestamp in the total order of the service.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timestamp {
    pub physical_ms: u64,
    pub logical: u32,
}

/// Ask for one timestamp. An answer that does not come before [`CALL_DEADLINE`] is an error.
pub async fn get_ts(client: &mut Client) -> Result<Timestamp, Status> {
    let answer = within_deadline(client.get_ts(GetTsRequest { count: 1 })).await?;
    Ok(Timestamp {
        physical_ms: answer.physical_ms,
        logical: answer.logical_start,
    })
}

/// Await `call` for at most [`CALL_DEADLINE`] and unwrap the message of the response.
pub async fn within_deadline<T>(
    call: impl Future<Output = Result<tonic::Response<T>, Status>>,
) -> Result<T, Status> {
    match timeout(CALL_DEADLINE, call).await {
        Ok(answer) => answer.map(tonic::Response::into_inner),
        Err(_) => Err(Status::deadline_exceeded("no answer before the deadline")),
    }
}

/// Assert that `status` tells the caller to go to another node or to try again.
pub fn assert_refused(call: &str, status: &Status) {
    assert!(
        matches!(
            status.code(),
            Code::FailedPrecondition | Code::Unavailable | Code::DeadlineExceeded
        ),
        "{call} on a leader without a quorum must end in a refusal that the caller can retry on \
         another node, got {status:?}"
    );
}

/// What the old leader did after the new leader answered.
#[derive(Debug, Default)]
pub struct StaleAnswers {
    /// Number of answers of the old leader that are not above an earlier answer of the new leader.
    pub count: u32,
    /// Time from the first answer of the new leader to the last stale answer of the old leader.
    pub overlap: Duration,
    /// Largest distance between a stale answer and the answer of the new leader before it.
    pub worst_lag_ms: u64,
    /// The first pair that breaks the order: the earlier new answer, then the later old answer.
    pub first: Option<(Timestamp, Timestamp)>,
}

impl StaleAnswers {
    /// Assert that the old leader gave no answer below an earlier answer of the new leader.
    pub fn assert_none(&self) {
        assert!(self.count == 0, "{self}");
    }
}

impl fmt::Display for StaleAnswers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some((from_new, from_old)) = self.first else {
            return write!(f, "the old leader gave no stale answer");
        };
        write!(
            f,
            "a request that started after the new leader answered {from_new:?} got {from_old:?} \
             from the old leader; {} stale answers in {} ms, worst lag {} ms",
            self.count,
            self.overlap.as_millis(),
            self.worst_lag_ms
        )
    }
}

/// Ask the new leader and then the old leader, again and again, until `watch` ended.
///
/// Each request to the old leader starts after the answer of the new leader arrived, so real-time
/// order requires a larger timestamp or a refusal. The pause between two rounds only sets how fine
/// the measurement is; no assertion depends on it.
pub async fn compare_leaders(
    new_leader: &mut Client,
    old_leader: &mut Client,
    watch: Duration,
    pause: Duration,
) -> StaleAnswers {
    let mut stale = StaleAnswers::default();
    let mut newest = get_ts(new_leader)
        .await
        .expect("the new leader answers after it reports that it serves");
    let first_answer = Instant::now();
    loop {
        if let Ok(from_old) = get_ts(old_leader).await
            && from_old <= newest
        {
            stale.count += 1;
            stale.overlap = first_answer.elapsed();
            stale.worst_lag_ms = stale
                .worst_lag_ms
                .max(newest.physical_ms - from_old.physical_ms);
            stale.first.get_or_insert((newest, from_old));
        }
        if first_answer.elapsed() >= watch {
            return stale;
        }
        tokio::time::sleep(pause).await;
        newest = get_ts(new_leader)
            .await
            .expect("the new leader continues to answer");
    }
}
