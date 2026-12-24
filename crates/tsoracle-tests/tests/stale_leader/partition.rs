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

//! A leader that its peers do not reach, while clients still reach it. After the new leader
//! answered, the old leader must not issue a timestamp that is not larger.

use std::time::Duration;

use crate::answers::{StaleAnswers, compare_leaders};
use crate::cluster::{Cluster, Timing, acquire_lease};
use crate::waits::{WINDOW_AHEAD, WINDOW_TOLERANCE};

/// A lease of this length puts the durable high-water this far ahead of the leader clock.
const LEASE_TTL: Duration = Duration::from_secs(20);

/// Isolate the leader directly after it extended its window, and compare it with the new leader
/// until its window ended. With `lease`, the window of the old leader reaches `lease` ahead.
async fn isolate_leader(timing: Timing, lease: Option<Duration>) -> StaleAnswers {
    let cluster = Cluster::start(3, timing).await;
    let old_leader = cluster.wait_for_serving(&cluster.ids()).await;
    if let Some(ttl) = lease {
        cluster.activate_leases(old_leader).await;
        acquire_lease(&mut cluster.client(old_leader), "holder", ttl)
            .await
            .expect("a healthy leader grants a lease");
    } else {
        cluster.fill_window(old_leader).await;
    }
    let window = cluster.window_left(old_leader).await;
    assert!(
        window + WINDOW_TOLERANCE >= lease.unwrap_or(WINDOW_AHEAD),
        "the old leader must start with a full window, has {window:?}"
    );

    cluster.network().isolate(old_leader);
    let new_leader = cluster
        .wait_for_serving(&cluster.peers_of(old_leader))
        .await;
    let stale = compare_leaders(
        &mut cluster.client(new_leader),
        &mut cluster.client(old_leader),
        window + Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .await;
    println!("{timing:?}, lease {lease:?}: {stale}");
    stale
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_issues_nothing_below_the_new_leader() {
    isolate_leader(Timing::SHORT, None).await.assert_none();
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_with_a_lease_issues_nothing_below_the_new_leader() {
    isolate_leader(Timing::SHORT, Some(LEASE_TTL))
        .await
        .assert_none();
}

/// The default window ends exactly when the earliest election can start: 3 s is the leader lease of
/// 2 s plus the shortest election timeout of 1 s. A longer window or a shorter timer turns this
/// case into the fault above, as long as the leader does not confirm that it still leads.
#[tokio::test(start_paused = true)]
async fn isolated_leader_with_default_timers_issues_nothing_below_the_new_leader() {
    isolate_leader(Timing::DEFAULT, None).await.assert_none();
}

#[tokio::test(start_paused = true)]
async fn isolated_leader_with_default_timers_and_a_lease_issues_nothing_below_the_new_leader() {
    isolate_leader(Timing::DEFAULT, Some(LEASE_TTL))
        .await
        .assert_none();
}
