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

//! The deadline of one caller in the client driver, and the error that the caller gets when this
//! deadline passes before its batch has an answer.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;
use tonic::Status;

use crate::error::ClientError;

/// The limit of the time that a caller waits in the driver. It counts from the arrival of the
/// caller, also when the caller first waits in the queue behind another batch.
pub(crate) struct CallerDeadline {
    overall: Duration,
    refusals: Arc<LastRefusal>,
}

impl CallerDeadline {
    pub(crate) fn new(overall: Duration, refusals: Arc<LastRefusal>) -> Self {
        CallerDeadline { overall, refusals }
    }

    /// The deadline of a caller that arrived at `arrived`.
    pub(crate) fn of(&self, arrived: Instant) -> Instant {
        arrived + self.overall
    }

    /// The time that a batch waits for more callers. A longer flush interval would use the deadline
    /// of the first caller before the client sends a request, so half of the time stays for it.
    pub(crate) fn flush_interval(&self, configured: Duration) -> Duration {
        configured.min(self.overall / 2)
    }

    /// The error of a caller whose deadline passed.
    pub(crate) fn error(&self, arrived: Instant) -> ClientError {
        ClientError::Rpc(self.refusals.since(arrived).unwrap_or_else(|| {
            Status::deadline_exceeded(format!(
                "no answer within the overall_deadline of {:?}",
                self.overall
            ))
        }))
    }
}

/// The last status that shows a cluster without a leader. A caller that waits in the queue does not
/// see the answers that the batch in flight gets, so the retry loop leaves this one for it.
#[derive(Default)]
pub(crate) struct LastRefusal(Mutex<Option<(Instant, Status)>>);

impl LastRefusal {
    pub(crate) fn record(&self, status: &Status) {
        *self.0.lock() = Some((Instant::now(), status.clone()));
    }

    /// The last status, if it is not older than `arrived`. An older one says nothing about the time
    /// in which the caller waited.
    fn since(&self, arrived: Instant) -> Option<Status> {
        let last = self.0.lock();
        let (_, status) = last.as_ref().filter(|(at, _)| *at >= arrived)?;
        Some(status.clone())
    }
}
