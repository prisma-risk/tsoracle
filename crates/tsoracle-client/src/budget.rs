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

//! Deadline arithmetic for the client retry loop.
//!
//! Three deadlines bound a call, governed by [`crate::RetryPolicy`]:
//!
//! - the overall wall-clock cap on the whole call,
//! - the per-attempt cap on a single `(connect, request)` pair, and
//! - the pair-split that shares one per-attempt budget across the connect
//!   and request phases so a slow connect eats into the time left for the
//!   request instead of each phase getting a fresh full budget.
//!
//! [`Budget`] owns the first two (loop level) and the waits between the passes
//! over the endpoints; [`PairBudget`] owns the third (within a single attempt).
//! Both anchor an [`Instant`] up front and floor at zero via
//! `saturating_duration_since`, so a deadline that has already elapsed yields
//! an immediate-timeout `Duration::ZERO` rather than a fresh full budget.

use std::time::Duration;

use tokio::time::Instant;

use crate::retry_policy::RetryPolicy;

/// Lower limit of the wait between two passes. A `base_backoff` of zero, or a
/// random wait near zero, must not let a client ask a cluster without a leader
/// again and again without a pause. Only the wait for the one late pass of a call
/// can be shorter.
const MIN_PASS_WAIT: Duration = Duration::from_millis(1);

/// Loop-level deadlines, anchored once at the arrival of the caller.
///
/// # The last pass before the limit
///
/// The wait after pass `n` is random between zero and a limit that doubles with
/// each pass. Near the end of a call one wait is thus often longer than the
/// rest, and a call that sleeps through its rest does not see that the election
/// is over. So the first wait that reaches the *late window* at the end of the
/// call becomes shorter: it ends at a random moment inside of this window, and
/// one more pass follows.
///
/// The moment is random because clients that lost their leader together also
/// reach their limits together. With a fixed moment, all of them would ask at
/// the same time. One such pass per call is sufficient, and it keeps the number
/// of requests close to that of a call without the late window.
pub(crate) struct Budget {
    deadline: Instant,
    per_attempt: Duration,
    /// After this moment only the first attempt of the call can start.
    last_start: Instant,
    late_window: Duration,
    made_attempt: bool,
    made_late_pass: bool,
}

impl Budget {
    /// Anchor the overall deadline at `now + overall_deadline` and carry
    /// the per-attempt cap. Attempts can start until the deadline, also when
    /// less than the per-attempt cap is left for them.
    pub(crate) fn start(policy: &RetryPolicy) -> Self {
        Self::until(Instant::now() + policy.overall_deadline, policy)
    }

    /// As [`Self::start`], for callers that arrived before this moment and thus
    /// have an earlier deadline.
    pub(crate) fn until(deadline: Instant, policy: &RetryPolicy) -> Self {
        Budget {
            deadline,
            per_attempt: policy.per_attempt_deadline,
            last_start: deadline,
            late_window: late_window(policy.overall_deadline, policy.per_attempt_deadline),
            made_attempt: false,
            made_late_pass: false,
        }
    }

    /// As [`Self::start`], but each attempt after the first gets the full
    /// per-attempt cap. This is for a request that is not repeatable. If the
    /// deadline cut its attempt short, the timeout would leave a result that
    /// the caller must reconcile, and hide the election that the call saw.
    pub(crate) fn start_with_full_attempts(policy: &RetryPolicy) -> Self {
        let room = policy
            .overall_deadline
            .saturating_sub(policy.per_attempt_deadline);
        let budget = Self::start(policy);
        Budget {
            last_start: budget.deadline - (policy.overall_deadline - room),
            late_window: late_window(room, policy.per_attempt_deadline),
            ..budget
        }
    }

    /// Budget for the next attempt, or `None` if it is too late to start one.
    /// The attempt gets the smaller of the remaining overall budget and the
    /// per-attempt cap.
    pub(crate) fn next_attempt(&mut self) -> Option<Duration> {
        let now = Instant::now();
        if now >= self.deadline || (self.made_attempt && now > self.last_start) {
            return None;
        }
        self.made_attempt = true;
        Some((self.deadline - now).min(self.per_attempt))
    }

    /// Clamp a proposed backoff sleep so it never sleeps past the overall
    /// deadline. Floors at zero when the deadline has already elapsed.
    pub(crate) fn clamp_backoff(&self, backoff: Duration) -> Duration {
        backoff.min(self.deadline.saturating_duration_since(Instant::now()))
    }

    /// Wait between two passes over the endpoints: for `backoff` or
    /// [`MIN_PASS_WAIT`], the longer of the two, or until the one pass in the late
    /// window. Returns `false` when no attempt can start after the wait, so the
    /// call ends.
    pub(crate) async fn wait_for_next_pass(&mut self, backoff: Duration) -> bool {
        let rest = self.last_start.saturating_duration_since(Instant::now());
        if rest.is_zero() {
            return false;
        }
        let backoff = backoff.max(MIN_PASS_WAIT);
        let wait = if !self.made_late_pass && backoff > rest.saturating_sub(self.late_window) {
            self.made_late_pass = true;
            let window = rest.min(self.late_window);
            // The pass still needs time to reach the leader.
            rest - rand::random_range(window / 5..=window)
        } else {
            backoff.min(rest)
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
        wait < rest
    }
}

/// Length of the late window of a call that can start attempts for `room`. A
/// longer window spreads the clients better. A shorter one finds more of the
/// leaders that begin to serve shortly before the limit. The default policy has
/// a window of 1.25 s, in which 1,000 clients make about 100 passes in 100 ms.
fn late_window(room: Duration, per_attempt: Duration) -> Duration {
    per_attempt.min(room / 4) * 5 / 8
}

/// Within-attempt deadline shared across the connect and `get_ts` phases.
/// Anchored at the start of an attempt so the second phase only gets what
/// the first left behind.
pub(crate) struct PairBudget {
    deadline: Instant,
}

impl PairBudget {
    /// Anchor the pair deadline at `now + budget`.
    pub(crate) fn start(budget: Duration) -> Self {
        PairBudget {
            deadline: Instant::now() + budget,
        }
    }

    /// Time left for the next phase of the pair. Floors at zero — a
    /// connect that consumed the whole budget yields an immediate timeout
    /// rather than a fresh one.
    pub(crate) fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }
}

#[cfg(test)]
mod late_pass;

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(per_attempt: Duration, overall: Duration) -> RetryPolicy {
        RetryPolicy {
            max_attempts: 5,
            per_attempt_deadline: per_attempt,
            overall_deadline: overall,
            base_backoff: Duration::from_millis(1),
            leader_ttl: Duration::from_secs(30),
        }
    }

    /// With plenty of overall budget, an attempt is capped at the
    /// per-attempt deadline, not the (larger) remaining overall budget.
    #[tokio::test]
    async fn next_attempt_is_capped_by_per_attempt_deadline() {
        let mut budget =
            Budget::start(&policy(Duration::from_millis(100), Duration::from_secs(10)));
        let attempt = budget.next_attempt().expect("budget remains");
        assert!(
            attempt <= Duration::from_millis(100),
            "attempt must not exceed per_attempt_deadline, got {attempt:?}",
        );
        assert!(
            attempt > Duration::from_millis(90),
            "with 10s overall, the attempt should be ~per_attempt_deadline, got {attempt:?}",
        );
    }

    /// Once the overall deadline has elapsed, no further attempt may start.
    #[tokio::test(start_paused = true)]
    async fn next_attempt_returns_none_past_overall_deadline() {
        let mut budget = Budget::start(&policy(
            Duration::from_millis(100),
            Duration::from_millis(50),
        ));
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            budget.next_attempt(),
            None,
            "no attempt may start after the overall deadline",
        );
    }

    /// The remaining overall budget caps the attempt when it is smaller
    /// than the per-attempt deadline (near the end of the call).
    #[tokio::test(start_paused = true)]
    async fn next_attempt_is_capped_by_remaining_overall_budget() {
        let mut budget =
            Budget::start(&policy(Duration::from_secs(10), Duration::from_millis(100)));
        tokio::time::sleep(Duration::from_millis(70)).await;
        let attempt = budget.next_attempt().expect("budget remains");
        assert!(
            attempt <= Duration::from_millis(30),
            "attempt must be capped by the ~30ms remaining overall budget, got {attempt:?}",
        );
    }

    /// A backoff longer than the remaining overall budget is clamped down
    /// to that remainder so a single sleep cannot overrun the deadline.
    #[tokio::test(start_paused = true)]
    async fn clamp_backoff_caps_at_remaining_overall_budget() {
        let budget = Budget::start(&policy(Duration::from_secs(10), Duration::from_millis(100)));
        tokio::time::sleep(Duration::from_millis(80)).await;
        let sleep = budget.clamp_backoff(Duration::from_secs(5));
        assert!(
            sleep <= Duration::from_millis(20),
            "backoff must clamp to the ~20ms remaining, got {sleep:?}",
        );
    }

    /// Past the overall deadline, the clamp floors at zero.
    #[tokio::test(start_paused = true)]
    async fn clamp_backoff_floors_at_zero_past_deadline() {
        let budget = Budget::start(&policy(Duration::from_secs(10), Duration::from_millis(50)));
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            budget.clamp_backoff(Duration::from_secs(5)),
            Duration::ZERO,
            "an elapsed deadline must yield a zero-length backoff",
        );
    }

    /// One pass falls into the late window, at a moment that is not the same
    /// for all calls. The wait after it that crosses the limit ends the call.
    #[tokio::test(start_paused = true)]
    async fn one_late_pass_has_a_random_moment() {
        let policy = policy(Duration::from_secs(2), Duration::from_secs(10));
        let mut moments = Vec::new();
        for _ in 0..200 {
            let mut budget = Budget::start(&policy);
            let start = Instant::now();
            assert!(budget.wait_for_next_pass(Duration::from_secs(1)).await);
            assert_eq!(start.elapsed(), Duration::from_secs(1), "a short wait");
            assert!(budget.wait_for_next_pass(Duration::from_secs(60)).await);
            moments.push(start.elapsed());
            assert!(!budget.wait_for_next_pass(Duration::from_secs(60)).await);
            assert_eq!(start.elapsed(), Duration::from_secs(10));
        }
        let first = moments.iter().min().expect("200 calls");
        let last = moments.iter().max().expect("200 calls");
        assert!(*first >= Duration::from_millis(8_750), "{first:?}");
        assert!(*last <= Duration::from_millis(9_750), "{last:?}");
        assert!(
            *last - *first > Duration::from_millis(800),
            "{first:?} {last:?}"
        );
    }

    /// A pass that took too long and ended in the late window still gets one
    /// more, and a call without room gets none.
    #[tokio::test(start_paused = true)]
    async fn slow_pass_leaves_one_late_pass() {
        let mut budget = Budget::start(&policy(Duration::from_secs(2), Duration::from_secs(10)));
        tokio::time::advance(Duration::from_millis(9_600)).await;
        assert!(budget.wait_for_next_pass(Duration::from_secs(5)).await);
        assert!(budget.next_attempt().is_some());
        tokio::time::advance(Duration::from_millis(400)).await;
        assert!(!budget.wait_for_next_pass(Duration::ZERO).await);
    }

    /// With full attempts, only the first one can start when less than the
    /// per-attempt cap is left.
    #[tokio::test(start_paused = true)]
    async fn full_attempts_end_before_the_overall_deadline() {
        let policy = policy(Duration::from_secs(2), Duration::from_secs(10));
        let mut budget = Budget::start_with_full_attempts(&policy);
        tokio::time::advance(Duration::from_secs(8)).await;
        assert_eq!(budget.next_attempt(), Some(Duration::from_secs(2)));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(budget.next_attempt(), None);
        assert!(!budget.wait_for_next_pass(Duration::ZERO).await);

        let short = RetryPolicy {
            overall_deadline: Duration::from_secs(1),
            ..policy
        };
        let mut budget = Budget::start_with_full_attempts(&short);
        tokio::time::advance(Duration::from_millis(500)).await;
        assert_eq!(budget.next_attempt(), Some(Duration::from_millis(500)));
        assert_eq!(budget.next_attempt(), None);
    }

    /// A pair budget consumed in full by the first phase leaves nothing
    /// for the second — `remaining` floors at zero rather than wrapping.
    #[tokio::test(start_paused = true)]
    async fn pair_budget_remaining_floors_at_zero() {
        let pair = PairBudget::start(Duration::from_millis(50));
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            pair.remaining(),
            Duration::ZERO,
            "a fully-consumed pair budget must floor at zero",
        );
    }

    /// A pair budget only partly consumed leaves the remainder for the
    /// next phase.
    #[tokio::test(start_paused = true)]
    async fn pair_budget_remaining_returns_leftover() {
        let pair = PairBudget::start(Duration::from_millis(100));
        tokio::time::sleep(Duration::from_millis(40)).await;
        let left = pair.remaining();
        assert!(
            left <= Duration::from_millis(60) && left > Duration::from_millis(50),
            "≈60ms should remain after consuming 40ms of 100ms, got {left:?}",
        );
    }
}
