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

//! The limit on how far a durable window can end ahead of the clock of the leader (sync, no I/O).
//!
//! [`LeadLimit::window_end`] is the one place that computes the end of a durable window, with and
//! without a limit. The window extension, the failover fence and the lease bounds all call it.

/// Largest step past the first value that a window takes while the high-water is above the limit.
///
/// 100 ms hold more than 26 million timestamps, so the time of the service almost stands still in
/// that state, and one durable write still serves many requests.
pub const LEAD_LIMIT_STEP_MS: u64 = 100;

/// Limit on the lead: the durable high-water minus the clock of the leader.
///
/// The default is no limit. The limit never stops the service. When the first value that the
/// service can give is already above the limit, the window continues with a small step from that
/// value. A lead that is too large thus shrinks as the clock advances, and no value goes back.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct LeadLimit {
    limit_ms: Option<u64>,
}

impl LeadLimit {
    /// No limit: each window ends at its first value plus its full length.
    pub const UNLIMITED: LeadLimit = LeadLimit { limit_ms: None };

    /// A window ends at most `limit_ms` ahead of the clock of the leader.
    pub const fn at_most_ms(limit_ms: u64) -> Self {
        LeadLimit {
            limit_ms: Some(limit_ms),
        }
    }

    /// The limit in milliseconds, or `None` when there is no limit.
    pub const fn limit_ms(self) -> Option<u64> {
        self.limit_ms
    }

    /// The end of a durable window, in physical milliseconds.
    ///
    /// `first_ms` is the first value that the window can give, `now_ms` is the clock of the leader
    /// and `ahead_ms` is the length of a full window.
    ///
    /// * Without a limit, the end is `first_ms + ahead_ms`.
    /// * With a limit, the end is the same value, but at most `now_ms` plus the limit.
    /// * If `first_ms` is already above `now_ms` plus the limit, the end is a small step after
    ///   `first_ms`: `ahead_ms`, but at most [`LEAD_LIMIT_STEP_MS`].
    ///
    /// The end is never below `first_ms`, so a window always holds at least one millisecond of
    /// values. It is never above the end without a limit. Returns `None` when there is no limit and
    /// the sum does not fit in a `u64`.
    pub const fn window_end(self, first_ms: u64, now_ms: u64, ahead_ms: u64) -> Option<u64> {
        let Some(limit_ms) = self.limit_ms else {
            return first_ms.checked_add(ahead_ms);
        };
        let latest_end = now_ms.saturating_add(limit_ms);
        let full_end = first_ms.saturating_add(ahead_ms);
        if first_ms > latest_end {
            let step_end = first_ms.saturating_add(LEAD_LIMIT_STEP_MS);
            return Some(if full_end < step_end {
                full_end
            } else {
                step_end
            });
        }
        Some(if full_end < latest_end {
            full_end
        } else {
            latest_end
        })
    }

    /// Check that `end_ms` is at most the limit ahead of `now_ms`.
    ///
    /// A lease must pass this check, for its expiry and for its timestamp bound. A lease is a
    /// promise for a fixed time, so it is refused and not made shorter.
    pub const fn check_end(self, end_ms: u64, now_ms: u64) -> Result<(), LeadLimitExceeded> {
        match self.limit_ms {
            Some(limit_ms) if end_ms > now_ms.saturating_add(limit_ms) => Err(LeadLimitExceeded {
                end_ms,
                now_ms,
                limit_ms,
            }),
            _ => Ok(()),
        }
    }
}

/// An end that is further ahead of the clock than the [`LeadLimit`] permits.
#[derive(Copy, Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[error(
    "end {end_ms} is more than the timestamp lead limit of {limit_ms} ms ahead of the server clock {now_ms}"
)]
pub struct LeadLimitExceeded {
    pub end_ms: u64,
    pub now_ms: u64,
    pub limit_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: LeadLimit = LeadLimit::at_most_ms(5_000);

    #[test]
    fn no_limit_adds_the_full_window() {
        assert_eq!(
            LeadLimit::UNLIMITED.window_end(9_000, 1_000, 3_000),
            Some(12_000)
        );
        assert_eq!(LeadLimit::UNLIMITED.window_end(u64::MAX, 0, 1), None);
        assert_eq!(LeadLimit::default(), LeadLimit::UNLIMITED);
    }

    #[test]
    fn a_window_below_the_limit_keeps_its_full_length() {
        assert_eq!(LIMIT.window_end(1_000, 1_000, 3_000), Some(4_000));
        assert_eq!(LIMIT.window_end(3_000, 1_000, 3_000), Some(6_000));
    }

    #[test]
    fn a_window_that_crosses_the_limit_ends_at_the_limit() {
        assert_eq!(LIMIT.window_end(3_001, 1_000, 3_000), Some(6_000));
        assert_eq!(LIMIT.window_end(6_000, 1_000, 3_000), Some(6_000));
    }

    #[test]
    fn a_first_value_above_the_limit_gets_a_small_step() {
        assert_eq!(LIMIT.window_end(6_001, 1_000, 3_000), Some(6_101));
        assert_eq!(LIMIT.window_end(90_000, 1_000, 3_000), Some(90_100));
        // The step is never longer than the window without a limit.
        assert_eq!(LIMIT.window_end(90_000, 1_000, 40), Some(90_040));
        assert_eq!(LIMIT.window_end(90_000, 1_000, 0), Some(90_000));
    }

    #[test]
    fn a_lease_end_above_the_limit_is_refused_and_the_message_names_the_limit() {
        assert_eq!(LIMIT.check_end(6_000, 1_000), Ok(()));
        let refusal = LIMIT.check_end(6_001, 1_000).unwrap_err();
        assert!(
            refusal
                .to_string()
                .contains("timestamp lead limit of 5000 ms"),
            "{refusal}"
        );
        assert_eq!(LeadLimit::UNLIMITED.check_end(u64::MAX, 0), Ok(()));
    }
}
