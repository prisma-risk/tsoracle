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

// #[PerformanceCriticalPath]
//! The gate between a computed answer and its caller.
//!
//! An answer leaves the server only after a quorum confirmed the leadership of this node, in a
//! confirmation that started after the request came. Requests that wait at the same time share one
//! confirmation.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use parking_lot::Mutex;
use tokio::sync::{oneshot, watch};
use tokio::task::AbortHandle;
use tokio::time::Instant;
use tsoracle_consensus::ConsensusDriver;
use tsoracle_core::Epoch;

use crate::reporter::Reporter;

/// Longest time that a request waits for a confirmation, and longest time that one confirmation
/// runs.
///
/// The client gives one attempt 2 s. This limit is below that, so a client that talks to an
/// isolated leader gets the refusal and can go to the next endpoint. It is above 1 s, so a leader
/// that hears nothing from its peers for less than the default election timeout loses no request.
const CONFIRMATION_LIMIT: Duration = Duration::from_millis(1_500);

/// Shares leadership confirmations between requests.
///
/// The gate keeps at most two rounds. One round runs: its confirmation is in flight and it takes no
/// new request. One round collects: each request that comes now joins it, and its confirmation
/// starts when the first one ends. A request thus never uses a confirmation that started before it
/// came.
///
/// One task per busy period drives the rounds. It belongs to the gate, not to a request, so a
/// request that its caller cancels stops nothing for the others. The task ends when no round
/// collects, which is at most [`CONFIRMATION_LIMIT`] after the last request. A drop of the gate
/// aborts it.
pub(crate) struct LeadershipGate {
    shared: Arc<Shared>,
}

struct Shared {
    consensus: Arc<dyn ConsensusDriver>,
    reporter: Arc<Reporter>,
    rounds: Mutex<Rounds>,
}

#[derive(Default)]
struct Rounds {
    /// The newest epoch that enrolled. Both rounds belong to it.
    epoch: Option<Epoch>,
    /// The round that collects requests. A drop of its sender refuses them.
    collecting: Option<watch::Sender<bool>>,
    /// Present while a confirmation runs. A drop abandons that confirmation.
    in_flight: Option<oneshot::Sender<()>>,
    /// The task that drives the rounds, while there is one.
    task: Option<AbortHandle>,
}

/// The place of one request in a round of the epoch that it enrolled for.
pub(crate) struct Ticket {
    deadline: Instant,
    /// `None` when the epoch was already superseded at enrolment.
    verdict: Option<watch::Receiver<bool>>,
}

/// One confirmation to run.
struct Round {
    epoch: Epoch,
    verdict: watch::Sender<bool>,
    superseded: oneshot::Receiver<()>,
}

impl LeadershipGate {
    pub(crate) fn new(consensus: Arc<dyn ConsensusDriver>, reporter: Arc<Reporter>) -> Self {
        LeadershipGate {
            shared: Arc::new(Shared {
                consensus,
                reporter,
                rounds: Mutex::new(Rounds::default()),
            }),
        }
    }

    /// Join the round that collects requests for `epoch`. Its confirmation starts after this call.
    ///
    /// A newer epoch refuses the requests of an older one at once, and an older epoch cannot enrol
    /// after a newer one: the leadership that it names is over.
    pub(crate) fn enroll(&self, epoch: Epoch) -> Ticket {
        let deadline = Instant::now() + CONFIRMATION_LIMIT;
        let mut rounds = self.shared.rounds.lock();
        if rounds.epoch.is_some_and(|newest| epoch < newest) {
            return Ticket {
                deadline,
                verdict: None,
            };
        }
        if rounds.epoch != Some(epoch) {
            rounds.epoch = Some(epoch);
            rounds.collecting = None;
            rounds.in_flight = None;
        }
        let verdict = rounds
            .collecting
            .get_or_insert_with(|| watch::channel(false).0)
            .subscribe();
        if rounds.task.is_none() {
            let task = tokio::spawn(drive_rounds(Arc::clone(&self.shared)));
            rounds.task = Some(task.abort_handle());
        }
        Ticket {
            deadline,
            verdict: Some(verdict),
        }
    }
}

impl Drop for LeadershipGate {
    fn drop(&mut self) {
        if let Some(task) = self.shared.rounds.lock().task.take() {
            task.abort();
        }
    }
}

impl Ticket {
    /// Wait for the verdict. `false` means that no quorum confirmed the leadership in time, and
    /// that the request must be refused.
    pub(crate) async fn confirmed(self) -> bool {
        let Some(mut verdict) = self.verdict else {
            return false;
        };
        let wait = verdict.wait_for(|confirmed| *confirmed);
        matches!(
            tokio::time::timeout_at(self.deadline, wait).await,
            Ok(Ok(_))
        )
    }
}

async fn drive_rounds(shared: Arc<Shared>) {
    while let Some(round) = shared.start_round() {
        // A round whose callers are all gone needs no confirmation.
        if round.verdict.receiver_count() == 0 {
            continue;
        }
        let confirmed = tokio::select! {
            confirmed = shared.confirm(round.epoch) => confirmed,
            _ = round.superseded => false,
        };
        // Every other way out of the round drops the sender, and a dropped sender refuses.
        if confirmed {
            round.verdict.send_replace(true);
        }
    }
}

impl Shared {
    /// Close the collecting round and hand it over to be confirmed. The round takes no request
    /// after this, which is what puts the start of its confirmation after each of its requests.
    ///
    /// `None` releases the task slot under the same lock that enrolment takes, so a request either
    /// finds this task still at work or starts the next one.
    fn start_round(&self) -> Option<Round> {
        let mut rounds = self.rounds.lock();
        let Some((epoch, verdict)) = rounds.epoch.zip(rounds.collecting.take()) else {
            rounds.in_flight = None;
            rounds.task = None;
            return None;
        };
        let (in_flight, superseded) = oneshot::channel();
        rounds.in_flight = Some(in_flight);
        Some(Round {
            epoch,
            verdict,
            superseded,
        })
    }

    async fn confirm(&self, epoch: Epoch) -> bool {
        self.reporter.leadership_confirmations.increment(1);
        let started_at = std::time::Instant::now();
        // A driver that panics refuses the round. The task must live on to serve the next one.
        let confirmation =
            AssertUnwindSafe(self.consensus.confirm_leadership(epoch)).catch_unwind();
        let outcome = tokio::time::timeout(CONFIRMATION_LIMIT, confirmation).await;
        self.reporter
            .leadership_confirmation_latency
            .record(started_at.elapsed().as_secs_f64());
        match outcome {
            Ok(Ok(Ok(()))) => true,
            Ok(Ok(Err(_error))) => {
                #[cfg(feature = "tracing")]
                tracing::debug!(?epoch, error = %_error, "leadership confirmation failed");
                false
            }
            Ok(Err(_)) | Err(_) => {
                #[cfg(feature = "tracing")]
                tracing::debug!(?epoch, "leadership confirmation panicked or timed out");
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;

    use futures::Stream;
    use tokio::sync::mpsc;
    use tsoracle_consensus::{ConsensusError, LeaderState};

    use super::*;

    const EPOCH: Epoch = Epoch(3);

    /// One confirmation that the driver is asked for. The test decides how it ends.
    struct Call {
        epoch: Epoch,
        reply: oneshot::Sender<Result<(), ConsensusError>>,
    }

    impl Call {
        fn succeed(self) {
            self.reply.send(Ok(())).expect("the gate waits for it");
        }

        fn fail(self) {
            self.reply
                .send(Err(ConsensusError::NotLeader { observed: None }))
                .expect("the gate waits for it");
        }
    }

    /// Hands each confirmation to the test. A dropped `reply` makes the driver panic.
    struct ScriptedDriver {
        calls: mpsc::UnboundedSender<Call>,
    }

    #[async_trait::async_trait]
    impl ConsensusDriver for ScriptedDriver {
        fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
            Box::pin(futures::stream::empty())
        }

        async fn load_high_water(&self) -> Result<u64, ConsensusError> {
            Ok(0)
        }

        async fn persist_high_water(&self, at_least: u64, _: Epoch) -> Result<u64, ConsensusError> {
            Ok(at_least)
        }

        async fn confirm_leadership(&self, epoch: Epoch) -> Result<(), ConsensusError> {
            let (reply, verdict) = oneshot::channel();
            self.calls
                .send(Call { epoch, reply })
                .expect("the test holds the receiver");
            verdict.await.expect("the test dropped the call")
        }
    }

    fn gate() -> (LeadershipGate, mpsc::UnboundedReceiver<Call>) {
        let (calls, received) = mpsc::unbounded_channel();
        let gate = LeadershipGate::new(
            Arc::new(ScriptedDriver { calls }),
            Arc::new(Reporter::for_tests()),
        );
        (gate, received)
    }

    async fn next_call(calls: &mut mpsc::UnboundedReceiver<Call>) -> Call {
        calls.recv().await.expect("the gate owns the driver")
    }

    #[tokio::test(start_paused = true)]
    async fn request_never_uses_a_confirmation_that_already_runs() {
        let (gate, mut calls) = gate();
        let first = gate.enroll(EPOCH);
        let running = next_call(&mut calls).await;

        let late = gate.enroll(EPOCH);
        let later = gate.enroll(EPOCH);
        running.succeed();
        assert!(first.confirmed().await);

        // The late requests share the next confirmation, and only that one decides.
        let next = next_call(&mut calls).await;
        assert!(calls.try_recv().is_err(), "one confirmation runs at a time");
        next.fail();
        assert!(!late.confirmed().await);
        assert!(!later.confirmed().await);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_request_does_not_stop_the_confirmation_of_the_others() {
        let (gate, mut calls) = gate();
        let cancelled = gate.enroll(EPOCH);
        let other = gate.enroll(EPOCH);
        let running = next_call(&mut calls).await;
        drop(cancelled);
        running.succeed();
        assert!(other.confirmed().await);
    }

    #[tokio::test(start_paused = true)]
    async fn request_after_a_failed_confirmation_gets_its_own() {
        let (gate, mut calls) = gate();
        let refused = gate.enroll(EPOCH);
        next_call(&mut calls).await.fail();
        assert!(!refused.confirmed().await);

        let confirmed = gate.enroll(EPOCH);
        next_call(&mut calls).await.succeed();
        assert!(confirmed.confirmed().await);
    }

    #[tokio::test(start_paused = true)]
    async fn request_behind_a_confirmation_without_an_end_waits_no_longer_than_the_limit() {
        let (gate, mut calls) = gate();
        let _first = gate.enroll(EPOCH);
        let _stuck = next_call(&mut calls).await;

        tokio::time::advance(Duration::from_millis(100)).await;
        let enrolled_at = Instant::now();
        let second = gate.enroll(EPOCH);
        assert!(!second.confirmed().await);
        assert_eq!(enrolled_at.elapsed(), CONFIRMATION_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn newer_epoch_ends_the_rounds_of_the_older_one() {
        let (gate, mut calls) = gate();
        let running = gate.enroll(EPOCH);
        let _old_call = next_call(&mut calls).await;
        let waiting = gate.enroll(EPOCH);

        let started = Instant::now();
        let newer = gate.enroll(Epoch(4));
        assert!(!running.confirmed().await);
        assert!(!waiting.confirmed().await);

        let call = next_call(&mut calls).await;
        assert_eq!(call.epoch, Epoch(4));
        assert_eq!(started.elapsed(), Duration::ZERO, "no wait for the old one");
        assert!(
            !gate.enroll(EPOCH).confirmed().await,
            "the old epoch is over"
        );
        call.succeed();
        assert!(newer.confirmed().await);
    }

    #[tokio::test(start_paused = true)]
    async fn panic_of_the_driver_refuses_its_round_only() {
        let (gate, mut calls) = gate();
        let refused = gate.enroll(EPOCH);
        drop(next_call(&mut calls).await);
        assert!(!refused.confirmed().await);

        let confirmed = gate.enroll(EPOCH);
        next_call(&mut calls).await.succeed();
        assert!(confirmed.confirmed().await);
    }

    #[tokio::test(start_paused = true)]
    async fn drop_of_the_gate_stops_the_confirmation_and_refuses() {
        let (gate, mut calls) = gate();
        let ticket = gate.enroll(EPOCH);
        let mut running = next_call(&mut calls).await;
        drop(gate);
        running.reply.closed().await;
        assert!(!ticket.confirmed().await);
    }
}
