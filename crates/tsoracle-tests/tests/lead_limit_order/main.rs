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

//! No timestamp goes back and none is given twice, with a timestamp lead limit, on each driver.
//!
//! A generated sequence of requests, clock steps, leader changes and leases runs against real
//! servers. Each leader can have a different limit or none.

mod groups;
mod history;
#[cfg(feature = "openraft")]
mod openraft_cluster;
mod run;
mod serving;

use std::time::Duration;

use proptest::prelude::*;

use groups::{MemoryGroup, RestartGroup};
use run::{Op, run_ops};

/// All timestamps of one millisecond, the largest count of one request.
const FULL_MS: u32 = 262_144;

fn count() -> impl Strategy<Value = u32> {
    prop_oneof![Just(1), 1..=FULL_MS, Just(FULL_MS)]
}

fn op() -> impl Strategy<Value = Op> {
    let counts = |max| prop::collection::vec(count(), 1..max);
    prop_oneof![
        4 => count().prop_map(Op::GetTs),
        2 => counts(150).prop_map(Op::Burst),
        3 => (-90_000..=90_000i64).prop_map(Op::MoveClock),
        2 => (0..=200i64).prop_map(Op::MoveClock),
        2 => Just(Op::ChangeLeader),
        1 => counts(40).prop_map(Op::ChangeLeaderDuringBurst),
        1 => (counts(40), -90_000..=90_000i64)
            .prop_map(|(counts, by_ms)| Op::MoveClockDuringBurst(counts, by_ms)),
        2 => (0..3u8, 1_000..=30_000u64).prop_map(|(holder, ttl_ms)| Op::Acquire { holder, ttl_ms }),
        2 => any::<prop::sample::Index>().prop_map(Op::Renew),
        1 => any::<prop::sample::Index>().prop_map(Op::Release),
    ]
}

fn ops(max: usize) -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(op(), 1..max)
}

/// The limit of each server. The shortest one is equal to the window.
fn limits() -> impl Strategy<Value = Vec<Option<u64>>> {
    let limit = prop_oneof![
        1 => Just(None),
        1 => Just(Some(3_000)),
        2 => Just(Some(5_000)),
        1 => Just(Some(20_000)),
    ];
    prop::collection::vec(limit, 1..=3)
}

/// One thread, and a timer that moves only when all tasks wait.
fn block_on(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(3_600), test)
            .await
            .expect("the sequence must end");
    });
}

fn cases(cases: u32) -> ProptestConfig {
    ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

proptest! {
    #![proptest_config(cases(256))]

    #[test]
    fn timestamps_only_go_up_on_the_memory_driver(limits in limits(), ops in ops(60)) {
        block_on(async { run_ops(MemoryGroup::start(&limits), ops).await });
    }
}

proptest! {
    #![proptest_config(cases(48))]

    #[test]
    fn timestamps_only_go_up_on_the_file_driver(limits in limits(), ops in ops(40)) {
        block_on(async { run_ops(RestartGroup::file(&limits).await, ops).await });
    }
}

#[cfg(feature = "openraft")]
proptest! {
    #![proptest_config(cases(16))]

    #[test]
    fn timestamps_only_go_up_on_the_openraft_driver(limits in limits(), ops in ops(40)) {
        block_on(async { run_ops(openraft_cluster::OpenraftGroup::start(&limits).await, ops).await });
    }
}
