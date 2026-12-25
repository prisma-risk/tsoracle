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

//! The order rule as a property. Each case is a random sequence of faults on a real cluster while
//! clients call every node, and the model in [`History`] judges what they got.

use std::cell::RefCell;
use std::time::Duration;

use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::{TestCaseError, TestError, TestRunner};

use crate::answers::Client;
use crate::clients::{Load, always};
use crate::cluster::{Cluster, SharedClock, acquire_lease};
use crate::controls::{Confirmation, ControlSet};
use crate::failover::Failover;
use crate::history::History;

const NODES: [u64; 3] = [1, 2, 3];

/// Pause of each client between two calls, and clients of each node.
const CALL_PAUSE: Duration = Duration::from_millis(7);
const CLIENTS_PER_NODE: u64 = 2;

/// Length of a lease in milliseconds. The server grants no shorter one.
const LEASE_TTL_MS: std::ops::Range<u64> = 5_000..7_000;

/// Cases of a run without `PROPTEST_CASES`.
const DEFAULT_CASES: u32 = 12;

/// One event of a case.
#[derive(Clone, Debug)]
enum Step {
    /// The peers no longer reach the node. Its clients do.
    Isolate(u64),
    /// Every message arrives again.
    Heal,
    /// The messages of one node to another one are lost, but not their answers.
    CutEdge(u64, u64),
    /// The leader hands the lead to the node.
    Transfer(u64),
    /// The node starts an election, also when there is a leader.
    Elect(u64),
    /// A caller asks all nodes for the same lease.
    Lease(Duration),
    /// The confirmations of the node take this time, or have no end.
    SlowConfirmations(u64, Option<Duration>),
    /// The confirmations of all nodes are fast again.
    FastConfirmations,
    /// Nothing changes for this time.
    Pause(Duration),
}

fn node() -> impl Strategy<Value = u64> {
    prop::sample::select(&NODES[..])
}

fn milliseconds(range: std::ops::Range<u64>) -> impl Strategy<Value = Duration> {
    range.prop_map(Duration::from_millis)
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        3 => node().prop_map(Step::Isolate),
        3 => Just(Step::Heal),
        1 => (node(), node()).prop_map(|(from, to)| Step::CutEdge(from, to)),
        3 => node().prop_map(Step::Transfer),
        2 => node().prop_map(Step::Elect),
        2 => milliseconds(LEASE_TTL_MS).prop_map(Step::Lease),
        2 => (node(), prop::option::weighted(0.8, milliseconds(1..700)))
            .prop_map(|(node, delay)| Step::SlowConfirmations(node, delay)),
        1 => Just(Step::FastConfirmations),
    ]
}

/// Steps with a pause after each one. A short pause gives the next fault in the middle of the
/// change that the one before it started.
///
/// One of the steps at a random place is always a lease. Without a lease, a case does not test the
/// rule that a frontier stays below each live lease.
fn steps() -> impl Strategy<Value = Vec<Step>> {
    let pause = || prop_oneof![milliseconds(0..60), milliseconds(60..900)].prop_map(Step::Pause);
    let lease = milliseconds(LEASE_TTL_MS).prop_map(Step::Lease);
    let others = prop::collection::vec((step(), pause()), 3..14);
    (others, (lease, pause()), any::<Index>()).prop_map(|(mut steps, lease, place)| {
        steps.insert(place.index(steps.len() + 1), lease);
        steps.into_iter().flat_map(<[Step; 2]>::from).collect()
    })
}

/// The first case of each run is always the same. A healthy leader grants a lease that stays live
/// while the lead moves two times: a transfer, and the isolation of the new leader.
fn first_case() -> Vec<Step> {
    let successor = NODES[1];
    vec![
        Step::Lease(Duration::from_millis(LEASE_TTL_MS.end - 1)),
        Step::Pause(Duration::from_millis(500)),
        Step::Transfer(successor),
        Step::Pause(Duration::from_secs(1)),
        Step::Isolate(successor),
        Step::Pause(Duration::from_secs(2)),
        Step::Heal,
        Step::Pause(Duration::from_secs(1)),
    ]
}

/// The faults that a test can cause in a cluster.
trait Faults: Failover {
    fn clock(&self) -> SharedClock;
    fn isolate(&self, node: u64);
    fn heal(&self);
    fn cut_edge(&self, from: u64, to: u64);
    async fn transfer(&self, to: u64);
    async fn start_election(&self, node: u64);
    async fn enable_leases(&self);
}

impl Faults for Cluster {
    fn clock(&self) -> SharedClock {
        Cluster::clock(self)
    }

    fn isolate(&self, node: u64) {
        self.network().isolate(node);
    }

    fn heal(&self) {
        for from in NODES {
            self.network().heal(from);
            for to in NODES {
                self.network().restore_edge(from, to);
            }
        }
    }

    fn cut_edge(&self, from: u64, to: u64) {
        self.network().cut_edge(from, to);
    }

    async fn transfer(&self, to: u64) {
        let leaders = NODES.map(|id| self.node(id));
        for node in leaders {
            if node.metrics().state.is_leader() {
                node.raft.trigger().transfer_leader(to).await.expect("raft");
            }
        }
    }

    async fn start_election(&self, node: u64) {
        let trigger = self.node(node).raft.clone();
        trigger.trigger().elect(false).await.expect("raft");
    }

    async fn enable_leases(&self) {
        let leader = self.leader().await;
        self.activate_leases(leader).await;
    }
}

/// Run `steps` on a new cluster and return what its clients got.
async fn run<F: Faults>(steps: &[Step], version: Confirmation) -> History {
    let controls = ControlSet::default();
    let cluster = F::start(&controls).await;
    cluster.leader().await;
    cluster.enable_leases().await;
    for node in NODES {
        controls.of(node).set(version);
    }

    let clock = cluster.clock();
    let mut load = Load::new(clock);
    for node in NODES {
        for _ in 0..CLIENTS_PER_NODE {
            load.call(node, cluster.client(node), CALL_PAUSE, always);
        }
    }
    let mut leases = tokio::task::JoinSet::new();
    for (index, step) in steps.iter().enumerate() {
        match step.clone() {
            Step::Isolate(node) => cluster.isolate(node),
            Step::Heal => cluster.heal(),
            Step::CutEdge(from, to) => cluster.cut_edge(from, to),
            Step::Transfer(to) => cluster.transfer(to).await,
            Step::Elect(node) => cluster.start_election(node).await,
            Step::Lease(ttl) => {
                for node in NODES {
                    let holder = format!("holder {index}");
                    let history = load.history.clone();
                    leases.spawn(lease(cluster.client(node), holder, ttl, history));
                }
            }
            Step::SlowConfirmations(node, delay) => {
                if matches!(version, Confirmation::Real) {
                    let slow = delay.map_or(Confirmation::Never, Confirmation::After);
                    controls.of(node).set(slow);
                }
            }
            Step::FastConfirmations => {
                for node in NODES {
                    controls.of(node).set(version);
                }
            }
            Step::Pause(time) => tokio::time::sleep(time).await,
        }
    }
    // The cluster is whole for some time at the end, so the last leader also answers.
    cluster.heal();
    for node in NODES {
        controls.of(node).set(version);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    leases.shutdown().await;
    load.stop().await
}

async fn lease(mut client: Client, holder: String, ttl: Duration, history: History) {
    if let Ok(lease) = acquire_lease(&mut client, &holder, ttl).await {
        history.leased(lease.ts_upper_bound, lease.expires_at_ms);
    }
}

/// Run one case on a runtime of its own, whose clock moves only when every task waits.
fn run_case<F: Faults>(steps: &[Step], version: Confirmation) -> History {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("start a runtime")
        .block_on(run::<F>(steps, version))
}

/// What some cases of a property together did. A property without faults proves nothing.
#[derive(Debug, Default)]
struct Coverage {
    cases: u32,
    changes: usize,
    refusals: u64,
    leases: usize,
}

impl Coverage {
    fn add(&mut self, history: &History) {
        self.cases += 1;
        self.changes += history.changes_of_the_leader();
        self.refusals += history.refusals();
        self.leases += history.leases();
    }

    fn assert_complete(&self, cases: &str) {
        println!("{cases}: {self:?}");
        assert!(
            self.changes > 0 && self.refusals > 0 && self.leases > 0,
            "{cases} must have a change of the leader, a refusal and a lease: {self:?}"
        );
    }
}

/// Check the first case. It has each kind of event by itself, whatever the random cases do.
fn check_first_case<F: Faults>() {
    let steps = first_case();
    let history = run_case::<F>(&steps, Confirmation::Real);
    if let Err(reason) = history.check() {
        panic!("{reason}\nafter {steps:#?}");
    }
    let mut coverage = Coverage::default();
    coverage.add(&history);
    coverage.assert_complete("the first case");
}

fn check_random_cases<F: Faults>() {
    let mut config = ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = DEFAULT_CASES;
    }
    let coverage = RefCell::new(Coverage::default());
    let outcome = TestRunner::new(config).run(&steps(), |steps| {
        let history = run_case::<F>(&steps, Confirmation::Real);
        coverage.borrow_mut().add(&history);
        history.check().map_err(TestCaseError::fail)
    });
    match outcome {
        Ok(()) => coverage.into_inner().assert_complete("the random cases"),
        Err(TestError::Fail(reason, steps)) => panic!("{reason}\nafter {steps:#?}"),
        Err(TestError::Abort(reason)) => panic!("no case: {reason}"),
    }
}

#[test]
fn openraft_answers_follow_the_order_of_the_calls() {
    check_first_case::<Cluster>();
    check_random_cases::<Cluster>();
}

/// The model finds the fault of servers that answer without a confirmation. The first leader
/// answers from its window after its successor answered.
fn model_finds_the_fault<F: Faults>() {
    let mut found = 0;
    for node in NODES {
        let steps = [
            Step::Pause(Duration::from_millis(100)),
            Step::Isolate(node),
            Step::Pause(Duration::from_secs(2)),
        ];
        let history = run_case::<F>(&steps, Confirmation::Skip);
        if let Err(broken) = history.check_order() {
            println!("{broken}");
            found += 1;
        }
    }
    assert!(found > 0, "one of the nodes led when it was isolated");
}

#[test]
fn model_finds_the_fault_of_openraft_servers_without_a_confirmation() {
    model_finds_the_fault::<Cluster>();
}
