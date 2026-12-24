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

//! The late pass of a call with each combination of very short and very long limits.

use std::time::Duration;

use tokio::time::Instant;

use super::Budget;
use crate::RetryPolicy;

const LIMITS: [Duration; 7] = [
    Duration::from_millis(1),
    Duration::from_millis(20),
    Duration::from_millis(400),
    Duration::from_secs(2),
    Duration::from_secs(10),
    Duration::from_secs(60),
    Duration::from_secs(86_400),
];

/// The clock of the runtime has steps of this length.
const STEP: Duration = Duration::from_millis(1);

/// Each wait of the call would go on beyond its limit, so each pass after the first is a late one.
#[tokio::test(start_paused = true)]
async fn call_has_at_most_one_late_pass_with_each_limit() {
    type Start = fn(&RetryPolicy) -> Budget;
    // A sequence call starts no attempt that the limit cuts short.
    let starts: [(bool, Start); 2] = [
        (false, Budget::start),
        (true, Budget::start_with_full_attempts),
    ];
    for overall in LIMITS {
        for per_attempt in LIMITS {
            for (full, start) in starts {
                let policy = RetryPolicy {
                    overall_deadline: overall,
                    per_attempt_deadline: per_attempt,
                    ..RetryPolicy::default()
                };
                let last_start = if full {
                    overall.saturating_sub(per_attempt)
                } else {
                    overall
                };
                // The window that the documentation of the budget gives.
                let window = per_attempt.min(last_start / 4) * 5 / 8;
                let case = format!("{overall:?}, {per_attempt:?}, full attempts: {full}");
                for _ in 0..50 {
                    let mut budget = start(&policy);
                    let started = Instant::now();
                    assert!(budget.next_attempt().is_some(), "{case}");
                    let mut passes = Vec::new();
                    while budget.wait_for_next_pass(Duration::MAX).await {
                        passes.push(started.elapsed());
                        assert_eq!(passes.len(), 1, "{case}: {passes:?}");
                    }
                    assert!(started.elapsed() <= last_start + STEP, "{case}");
                    assert_eq!(passes.is_empty(), last_start.is_zero(), "{case}");
                    for pass in passes {
                        assert!(pass + window >= last_start, "{case}: {pass:?}");
                        assert!(pass <= last_start - window / 5 + STEP, "{case}: {pass:?}");
                    }
                }
            }
        }
    }
}

/// Short waits that end before the window do not use up the late pass, and waits after it do not
/// bring a second one.
#[tokio::test(start_paused = true)]
async fn short_waits_do_not_change_the_number_of_late_passes() {
    let policy = RetryPolicy::default();
    for short in [10, 70, 300].map(Duration::from_millis) {
        for _ in 0..50 {
            let mut budget = Budget::start(&policy);
            let started = Instant::now();
            let in_time = policy.overall_deadline - Duration::from_millis(1_250) - short;
            while started.elapsed() < in_time {
                assert!(budget.wait_for_next_pass(short).await);
            }
            let before = started.elapsed();
            assert!(budget.wait_for_next_pass(Duration::MAX).await);
            let late = started.elapsed();
            assert!(
                late > before && late <= Duration::from_millis(9_751),
                "{late:?}"
            );
            assert!(!budget.wait_for_next_pass(Duration::MAX).await);
            assert!(started.elapsed() <= policy.overall_deadline + STEP);
        }
    }
}
