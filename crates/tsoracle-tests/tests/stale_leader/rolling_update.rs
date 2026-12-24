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

//! A rolling update from a server version that answers without a confirmation. The cluster has
//! nodes of both versions for some time, and the order rule holds only for the updated nodes.
//!
//! The promise: an answer of an updated node is above each answer that any node gave before the
//! call started. A node of the old version promises nothing when it is the leader that was
//! replaced, so the full rule holds from the update of the last node.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::clients::{Load, when_set};
use crate::cluster::Cluster;
use crate::controls::{Confirmation, ControlSet};
use crate::failover::Failover;
use crate::history::History;

const NODES: [u64; 3] = [1, 2, 3];
const CALL_PAUSE: Duration = Duration::from_millis(5);

/// Time in which both leaders of a change answer.
const OVERLAP: Duration = Duration::from_millis(500);

/// The version of each node. A node changes it without a stop, which is stricter than a restart: it
/// keeps its window and its epoch.
struct Versions {
    controls: ControlSet,
    updated: BTreeMap<u64, Arc<AtomicBool>>,
}

impl Versions {
    fn all_old() -> Self {
        let controls = ControlSet::default();
        for node in NODES {
            controls.of(node).set(Confirmation::Skip);
        }
        Self {
            controls,
            updated: NODES.map(|node| (node, Arc::default())).into(),
        }
    }

    fn update(&self, node: u64) {
        self.controls.of(node).set(Confirmation::Real);
        self.updated[&node].store(true, Ordering::SeqCst);
    }
}

fn start_clients<F: Failover>(cluster: &F, versions: &Versions, load: &mut Load) {
    for node in NODES {
        for _ in 0..2 {
            let promises = when_set(versions.updated[&node].clone());
            load.call(node, cluster.client(node), CALL_PAUSE, promises);
        }
    }
}

/// Replace the leader while all nodes answer. Both versions take each side of a change.
async fn change_of_the_leader<F: Failover>(clock: impl Fn(&F) -> crate::cluster::SharedClock) {
    for old_version_leads_first in [true, false] {
        let versions = Versions::all_old();
        let cluster = F::start(&versions.controls).await;
        let first = cluster.leader().await;
        for node in NODES {
            if (node == first) != old_version_leads_first {
                versions.update(node);
            }
        }
        let mut load = Load::new(clock(&cluster));
        start_clients(&cluster, &versions, &mut load);
        tokio::time::sleep(OVERLAP).await;
        let second = cluster.depose(first).await;
        tokio::time::sleep(OVERLAP).await;
        cluster.elect(first, second).await;
        tokio::time::sleep(OVERLAP).await;

        let history = load.stop().await;
        assert_ne!(first, second);
        assert_used(&history, [first, second]);
        if let Err(broken) = history.check_order() {
            panic!("old version leads first {old_version_leads_first}: {broken}");
        }
    }
}

fn assert_used(history: &History, leaders: [u64; 2]) {
    for node in leaders {
        assert!(history.answers_of(node) > 0, "node {node} answered nothing");
    }
}

#[tokio::test(start_paused = true)]
async fn updated_openraft_nodes_answer_above_every_earlier_answer() {
    change_of_the_leader::<Cluster>(Cluster::clock).await;
}

/// The nodes are updated one after another, and the leader changes after each update.
async fn update_of_all_nodes<F: Failover>(clock: impl Fn(&F) -> crate::cluster::SharedClock) {
    let versions = Versions::all_old();
    let cluster = F::start(&versions.controls).await;
    let mut load = Load::new(clock(&cluster));
    start_clients(&cluster, &versions, &mut load);
    let mut leader = cluster.leader().await;
    for node in NODES {
        versions.update(node);
        leader = cluster.depose(leader).await;
        tokio::time::sleep(OVERLAP).await;
    }
    // Every node promises the rule from here, and one more change must keep it.
    cluster.depose(leader).await;
    tokio::time::sleep(OVERLAP).await;
    let history = load.stop().await;
    assert!(history.changes_of_the_leader() > 0);
    if let Err(broken) = history.check_order() {
        panic!("{broken}");
    }
}

#[tokio::test(start_paused = true)]
async fn order_holds_during_the_update_of_all_openraft_nodes() {
    update_of_all_nodes::<Cluster>(Cluster::clock).await;
}
