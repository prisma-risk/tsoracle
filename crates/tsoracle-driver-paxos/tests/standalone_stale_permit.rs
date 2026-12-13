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

//! Regression: a `StandaloneHost::stop` that fires while no apply task is
//! waiting must not poison the apply task spawned by a later `start`.
//!
//! `stop` signals shutdown with `Notify::notify_one`, which stores a permit
//! when no task is currently parked on `notified()`. If that permit lives on
//! a single host-lifetime `Notify`, a `stop` with no running apply task
//! (stop-before-start, double-stop, or stop after the task already exited)
//! leaves a stale permit behind. The next `start` then spawns an apply task
//! that consumes the permit on its first `select!` turn and breaks out of the
//! loop immediately — so decided entries are never drained into the in-memory
//! high-water, and reads that wait on the apply notifier hang forever.

use tsoracle_consensus::AdvancePayload;
use tsoracle_driver_paxos::HighWaterCommand;

#[path = "common/mod.rs"]
mod common;

// Runs under tokio virtual time (`start_paused`). The poison this regression
// guards lives in the async apply task spawned by `start` (a stale permit
// makes it exit on its first `select!` turn), so the test keeps `start_all` +
// `drive_until` rather than the synchronous step-driver, which would apply via
// `apply_once` and never spawn the task under test. Virtual time only removes
// the wall-clock variance: the runner ticks, the apply drain, and the
// `drive_until` polls all advance in simulated time. `start_paused` implies the
// current-thread runtime.
#[tokio::test(start_paused = true)]
async fn stop_before_start_does_not_poison_apply_task() {
    let mut cluster = common::build_mem_cluster(3);

    // Poison every host: call stop() before it has ever started. No apply
    // task is waiting, so under the bug each host's reused shutdown Notify
    // now holds a stored permit. The runner's stop() is a no-op here (it has
    // not been started), so this only exercises the apply-shutdown path.
    for node in &mut cluster.nodes {
        node.host.as_mut().expect("host present").stop().await;
    }

    cluster.start_all();
    cluster
        .drive_until(common::some_leader_elected(), 1_000)
        .await;
    let leader_id = cluster.leader();

    // Append directly on the leader's handle; the apply task is the only
    // thing that folds the decided entry into the in-memory high-water.
    cluster
        .node(leader_id)
        .omnipaxos()
        .lock()
        .append(HighWaterCommand::Advance(AdvancePayload { at_least: 25 }))
        .expect("append succeeds on leader");

    cluster
        .drive_until(common::all_decided_at_least(1), 1_000)
        .await;

    // Consensus decides the Advance regardless of the apply task, so the
    // poison is invisible until here: a live apply task must drain the
    // decided entry into every node's high-water. Under the bug the apply
    // tasks exited on the stale permit, this never becomes true, and
    // drive_until panics.
    cluster
        .drive_until(
            |state| {
                state
                    .nodes
                    .iter()
                    .all(|node| state.high_water_on(node.node_id) >= 25)
            },
            1_000,
        )
        .await;

    for node in &cluster.nodes {
        assert_eq!(
            cluster.high_water_on(node.node_id),
            25,
            "node {} converged to high-water 25 after a pre-start stop()",
            node.node_id
        );
    }

    cluster.stop_all().await;
}
