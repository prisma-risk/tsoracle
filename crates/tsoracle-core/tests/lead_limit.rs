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

//! Property tests of the lead limit in the core: the end of each durable window, and an allocator
//! that runs with a limit through clock steps and leader changes.

use proptest::prelude::*;
use tsoracle_core::{
    Allocator, CommitOutcome, CoreError, Epoch, LeadLimit, PHYSICAL_MS_MAX, PhysicalMs, Timestamp,
};

/// The largest step above the limit, in milliseconds. A literal, so that a change of the constant
/// in the crate is visible here.
const STEP_MS: u64 = 100;
const FULL_MS_OF_TIMESTAMPS: u32 = 262_144;

fn ms(value: u64) -> PhysicalMs {
    PhysicalMs::try_new(value).unwrap()
}

fn leader(limit: LeadLimit, floor: u64, ceiling: u64) -> Allocator {
    let mut allocator = Allocator::with_lead_limit(limit);
    allocator
        .become_leader(ms(floor), ms(ceiling), Epoch(1))
        .unwrap();
    allocator
}

/// Values near zero, near a common clock, and near both ends of the number range.
fn any_ms() -> impl Strategy<Value = u64> {
    prop_oneof![
        0u64..20_000,
        1_000_000u64..1_200_000,
        (PHYSICAL_MS_MAX - 20_000)..=(PHYSICAL_MS_MAX + 20_000),
        (u64::MAX - 20_000)..=u64::MAX,
    ]
}

proptest! {
    #[test]
    fn without_a_limit_the_end_is_the_plain_sum(
        first in any_ms(), now in any_ms(), ahead in any_ms(),
    ) {
        prop_assert_eq!(LeadLimit::UNLIMITED.window_end(first, now, ahead), first.checked_add(ahead));
        prop_assert_eq!(LeadLimit::UNLIMITED.check_end(first, now), Ok(()));
    }

    #[test]
    fn without_a_limit_the_allocator_prepares_the_same_window_and_the_same_error(
        high_water in 0u64..=PHYSICAL_MS_MAX, now in 0u64..=PHYSICAL_MS_MAX, ahead in any_ms(),
    ) {
        for allocator in [
            leader(LeadLimit::UNLIMITED, high_water, high_water),
            {
                let mut allocator = Allocator::new();
                allocator.become_leader(ms(high_water), ms(high_water), Epoch(1)).unwrap();
                allocator
            },
        ] {
            let sum = u128::from((high_water + 1).max(now)) + u128::from(ahead);
            let extension = if sum > u128::from(u64::MAX) {
                Err(CoreError::WindowExtensionOverflow {
                    floor: high_water + 1, now_ms: now, ahead_ms: ahead,
                })
            } else {
                PhysicalMs::try_new(sum as u64)
            };
            prop_assert_eq!(allocator.try_prepare_window_extension(ms(now), ahead), extension);

            let sum = u128::from(now) + u128::from(ahead);
            let renewal = if sum > u128::from(u64::MAX) {
                Err(CoreError::WindowExtensionOverflow {
                    floor: high_water, now_ms: now, ahead_ms: ahead,
                })
            } else {
                PhysicalMs::try_new((sum as u64).max(high_water))
            };
            prop_assert_eq!(allocator.try_prepare_lease_renewal(ms(now), ahead), renewal);
        }
    }

    #[test]
    fn with_a_limit_the_end_follows_the_rule(
        now in any_ms(),
        distance in 0u64..200_000,
        behind in any::<bool>(),
        ahead in prop_oneof![0u64..300, 300u64..100_000],
        limit in prop_oneof![0u64..300, 300u64..100_000],
    ) {
        let first = if behind { now.saturating_sub(distance) } else { now.saturating_add(distance) };
        let end = u128::from(LeadLimit::at_most_ms(limit).window_end(first, now, ahead).unwrap());
        let (first, now) = (u128::from(first), u128::from(now));
        let (ahead, limit) = (u128::from(ahead), u128::from(limit));
        let cap = u128::from(u64::MAX);

        prop_assert!(end >= first.min(cap), "a window must hold its first value");
        prop_assert!(end <= first + ahead, "a limit must not make a window longer");
        if first + ahead <= now + limit {
            prop_assert_eq!(end, (first + ahead).min(cap), "a window below the limit is complete");
        } else if first <= now + limit {
            prop_assert_eq!(end, (now + limit).min(cap), "a window ends at the limit");
        } else {
            let step = ahead.min(u128::from(STEP_MS));
            prop_assert_eq!(end, (first + step).min(cap), "above the limit a window is a step");
        }
    }
}

#[test]
fn a_window_that_starts_at_the_limit_holds_one_millisecond() {
    // The clock is 1_000 and the limit is 5_000, so the last value below the limit is 6_000.
    let mut allocator = leader(LeadLimit::at_most_ms(5_000), 5_999, 5_999);
    let end = allocator
        .try_prepare_window_extension(ms(1_000), 3_000)
        .unwrap();
    assert_eq!(end, ms(6_000));
    allocator
        .try_commit_window_extension(end, Epoch(1))
        .unwrap();

    let mut given = 0u64;
    while let Ok(grant) = allocator.try_grant(1_000, FULL_MS_OF_TIMESTAMPS) {
        given += u64::from(grant.count());
    }
    // One millisecond for the high-water before the extension, and one for the extension.
    assert_eq!(given, 2 * u64::from(FULL_MS_OF_TIMESTAMPS));

    assert_eq!(
        allocator
            .try_prepare_window_extension(ms(1_000), 3_000)
            .unwrap(),
        ms(6_101),
        "the next first value is above the limit, so the window is a step of 100 ms"
    );
}

#[test]
fn a_limit_does_not_hide_the_end_of_the_timestamp_range() {
    let limit = LeadLimit::at_most_ms(5_000);
    let allocator = leader(limit, PHYSICAL_MS_MAX - 10, PHYSICAL_MS_MAX - 10);
    // Far above the limit: first is MAX - 9, and the step of 100 ms leaves the range.
    assert_eq!(
        allocator.try_prepare_window_extension(ms(1_000), 3_000),
        Err(CoreError::PhysicalMsOutOfRange(PHYSICAL_MS_MAX + 91))
    );
    // Below the limit: the full window leaves the range.
    assert_eq!(
        allocator.try_prepare_window_extension(ms(PHYSICAL_MS_MAX), 3_000),
        Err(CoreError::PhysicalMsOutOfRange(PHYSICAL_MS_MAX + 3_000))
    );
}

#[derive(Debug, Clone)]
enum Op {
    Grant { count: u32 },
    Extend { ahead_ms: u64 },
    Renew { ttl_ms: u64 },
    StepClock { by_ms: i64 },
    ChangeLeader { advance_ms: u64 },
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => prop_oneof![1u32..1024, Just(FULL_MS_OF_TIMESTAMPS)].prop_map(|count| Op::Grant { count }),
        4 => (0u64..10_000).prop_map(|ahead_ms| Op::Extend { ahead_ms }),
        1 => (1u64..10_000).prop_map(|ttl_ms| Op::Renew { ttl_ms }),
        3 => (-90_000i64..90_000).prop_map(|by_ms| Op::StepClock { by_ms }),
        2 => (0u64..5_000).prop_map(|advance_ms| Op::ChangeLeader { advance_ms }),
    ]
}

proptest! {
    /// The allocator with a limit gives each timestamp once and in order, each window moves the
    /// high-water up, and no window ends above the limit by more than one small step.
    #[test]
    fn a_limited_allocator_never_regresses_and_always_advances(
        limit in 0u64..20_000,
        ops in prop::collection::vec(op(), 1..256),
    ) {
        let rule = LeadLimit::at_most_ms(limit);
        let mut now = 1_000_000u64;
        let mut high_water = now;
        let mut epoch = 1u128;
        let mut allocator = leader(rule, now, high_water);
        let mut last: Option<Timestamp> = None;

        for op in ops {
            match op {
                Op::Grant { count } => match allocator.try_grant(now, count) {
                    Ok(grant) => {
                        prop_assert!(last < Some(grant.first()));
                        prop_assert!(grant.last().physical_ms() <= high_water);
                        last = Some(grant.last());
                    }
                    Err(error) => prop_assert_eq!(error, CoreError::WindowExhausted),
                },
                Op::Extend { ahead_ms } => {
                    let end = allocator.try_prepare_window_extension(ms(now), ahead_ms).unwrap();
                    prop_assert!(end.get() > high_water, "an extension must advance");
                    prop_assert!(end.get() <= (now + limit).max(high_water + 1 + STEP_MS));
                    let outcome = allocator.try_commit_window_extension(end, Epoch(epoch)).unwrap();
                    prop_assert_eq!(outcome, CommitOutcome::Applied { high_water: end.get() });
                    high_water = end.get();
                }
                Op::Renew { ttl_ms } => {
                    let end = allocator.try_prepare_lease_renewal(ms(now), ttl_ms).unwrap();
                    prop_assert_eq!(end.get(), high_water.max(now + ttl_ms.min(limit)));
                    allocator.try_commit_window_extension(end, Epoch(epoch)).unwrap();
                    high_water = end.get();
                }
                Op::StepClock { by_ms } => now = now.saturating_add_signed(by_ms),
                Op::ChangeLeader { advance_ms } => {
                    epoch += 1;
                    let floor = (high_water + 1).max(now);
                    let ceiling = rule.window_end(floor, now, advance_ms).unwrap();
                    prop_assert!(ceiling <= (now + limit).max(high_water + 1 + STEP_MS));
                    allocator.step_down();
                    prop_assert_eq!(allocator.lead_limit(), rule, "the limit outlives a leader");
                    allocator.become_leader(ms(floor), ms(ceiling), Epoch(epoch)).unwrap();
                    high_water = ceiling;
                }
            }
        }
    }
}
