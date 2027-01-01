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

//! What the servers gave and stored so far, and the checks that each new entry must pass.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use tsoracle_proto::v1::GetTsResponse;

const LOGICAL_BITS: u32 = 18;
/// The largest step above the limit.
const STEP_MS: u64 = 100;

#[derive(Clone, Default)]
pub struct History(Arc<Mutex<Entries>>);

#[derive(Default)]
struct Entries {
    /// Each range of timestamps: the first value, and the last value.
    given: BTreeMap<u64, u64>,
    /// The largest timestamp of all complete requests and of all earlier leaders.
    floor: u64,
    /// The largest value that a driver confirmed.
    durable: u64,
    /// The largest value that a server asked for. A failed write can become durable later.
    asked: u64,
    /// The largest clock value since the last quiet point.
    clock_ms: u64,
}

impl History {
    fn entries(&self) -> MutexGuard<'_, Entries> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The value that each timestamp of a request that starts here must exceed.
    pub fn floor(&self) -> u64 {
        self.entries().floor
    }

    pub fn durable(&self) -> u64 {
        self.entries().durable
    }

    pub fn asked(&self) -> u64 {
        self.entries().asked
    }

    /// No request runs, and the clock has this value.
    pub fn quiet(&self, clock_ms: u64) {
        self.entries().clock_ms = clock_ms;
    }

    /// The clock moved while requests run.
    pub fn clock_moved(&self, clock_ms: u64) {
        let mut entries = self.entries();
        entries.clock_ms = entries.clock_ms.max(clock_ms);
    }

    /// A new leader gives timestamps only above everything that an earlier leader could give.
    pub fn leader_changed(&self, durable_before: u64) {
        let mut entries = self.entries();
        let last_possible = ((durable_before + 1) << LOGICAL_BITS) - 1;
        entries.floor = entries.floor.max(last_possible);
    }

    /// A server asks its driver for this high-water.
    pub fn asks(&self, high_water: u64, limit_ms: Option<u64>) {
        let mut entries = self.entries();
        assert!(
            high_water > entries.durable,
            "the high-water {high_water} is not above {}",
            entries.durable
        );
        if let Some(limit_ms) = limit_ms {
            let limit = entries.clock_ms + limit_ms;
            let step = entries.asked + 1 + STEP_MS;
            assert!(
                high_water <= limit.max(step),
                "the high-water {high_water} is above the limit {limit} and the step {step}"
            );
        }
        entries.asked = entries.asked.max(high_water);
    }

    pub fn confirmed(&self, high_water: u64) {
        let mut entries = self.entries();
        entries.durable = entries.durable.max(high_water);
    }

    /// A request that started when the floor had the value `floor` got these timestamps.
    pub fn gave(&self, response: &GetTsResponse, floor: u64) {
        let first = (response.physical_ms << LOGICAL_BITS) | u64::from(response.logical_start);
        let last = first + u64::from(response.count) - 1;
        let mut entries = self.entries();
        assert!(first > floor, "{response:?} is not above {floor}");
        assert!(
            response.physical_ms <= entries.durable,
            "{response:?} is above the durable high-water {}",
            entries.durable
        );
        if let Some((start, end)) = entries.given.range(..=last).next_back() {
            assert!(
                *end < first,
                "{response:?} repeats a part of {start}..={end}"
            );
        }
        entries.given.insert(first, last);
        entries.floor = entries.floor.max(last);
    }
}
