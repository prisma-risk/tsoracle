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

//! Waits on observable states that the clusters of each driver share. A wait polls a state and has
//! an upper bound that only a defect in the setup reaches.

use std::time::Duration;

use tokio::time::Instant;
use tsoracle_consensus::ConsensusDriver;
use tsoracle_server::Clock;

use crate::answers::{Client, get_ts};

/// Default of `ServerBuilder::window_ahead`. A window that the leader just extended ends this far
/// ahead of its clock.
pub const WINDOW_AHEAD: Duration = Duration::from_secs(3);

/// Part of a new window that can pass before [`fill_window`] observes the extension.
pub const WINDOW_TOLERANCE: Duration = Duration::from_millis(200);

const WAIT_LIMIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(1);

/// Wait until `observe` finds something. `what` names the state in the failure message.
pub async fn wait_for<T>(what: &str, mut observe: impl FnMut() -> Option<T>) -> T {
    let limit = Instant::now() + WAIT_LIMIT;
    loop {
        if let Some(found) = observe() {
            return found;
        }
        assert!(Instant::now() < limit, "{what} did not appear");
        tokio::time::sleep(POLL).await;
    }
}

/// Distance from the clock of a leader to its durable high-water. The leader can issue this far
/// without its peers.
pub async fn window_left(driver: &dyn ConsensusDriver, clock: &dyn Clock) -> Duration {
    let high_water = driver
        .load_high_water()
        .await
        .expect("a leader with a quorum reads its high-water");
    Duration::from_millis(high_water.saturating_sub(clock.now_ms()))
}

/// Let a leader use its window until it extends it, so that a test starts with a full window. This
/// is the state of a busy leader directly after an extension.
pub async fn fill_window(leader: &mut Client, driver: &dyn ConsensusDriver, clock: &dyn Clock) {
    let limit = Instant::now() + WAIT_LIMIT;
    while window_left(driver, clock).await + WINDOW_TOLERANCE < WINDOW_AHEAD {
        assert!(Instant::now() < limit, "the leader never extended");
        tokio::time::sleep(POLL).await;
        get_ts(leader).await.expect("a healthy leader answers");
    }
}
