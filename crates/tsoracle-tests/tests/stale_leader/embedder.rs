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

//! A service that embeds the timestamp oracle in its own raft and does not write a leadership
//! confirmation. It uses the default of the host trait, which reads the raft metrics.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use openraft::RaftMetrics;
use openraft::async_runtime::watch::{WatchReceiver, WatchSender};
use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::WatchReceiverOf;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tsoracle_consensus::{ConsensusDriver, ConsensusError};
use tsoracle_core::{LeaseRecord, SeqKey};
use tsoracle_driver_openraft::{OpenraftDriver, OpenraftHighWaterHost, StandaloneHost, TypeConfig};

use crate::answers::{Client, compare_leaders, get_ts};
use crate::cluster::{Cluster, Timing};
use crate::controls::ControlSet;
use crate::failover::Failover;
use crate::healthy::assert_answers;
use crate::regained::{confirmation_in_flight, late_confirmation};
use crate::waits::{WINDOW_AHEAD, window_left};

/// The metrics of the embedder come this much later than those of its raft.
const METRICS_DELAY: Duration = Duration::from_millis(40);

/// The host of an embedder. It has each required method and not the optional confirmation.
struct EmbedderHost {
    raft: Arc<StandaloneHost>,
    /// While this is set, a read of the high-water gives the newest known value and asks no quorum.
    /// The trait expects such a barrier and cannot enforce it. The confirmation must not need it.
    reads_locally: Arc<AtomicBool>,
    newest_read: AtomicU64,
    metrics: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
    /// The task ends with the host.
    _relay: JoinSet<()>,
}

impl EmbedderHost {
    fn new(raft: Arc<StandaloneHost>, delay: Duration, reads_locally: Arc<AtomicBool>) -> Self {
        let mut source = raft.metrics();
        let (relay, metrics) = TypeConfig::watch_channel(source.borrow_watched().clone());
        let mut task = JoinSet::new();
        task.spawn(async move {
            while source.changed().await.is_ok() {
                let value = source.borrow_watched().clone();
                tokio::time::sleep(delay).await;
                if relay.send(value).is_err() {
                    return;
                }
            }
        });
        Self {
            raft,
            reads_locally,
            newest_read: AtomicU64::new(0),
            metrics,
            _relay: task,
        }
    }

    fn driver(raft: Arc<StandaloneHost>, delay: Duration) -> Arc<dyn ConsensusDriver> {
        OpenraftDriver::new(Self::new(raft, delay, Arc::default()))
    }
}

#[async_trait]
impl OpenraftHighWaterHost for EmbedderHost {
    type Config = TypeConfig;

    fn metrics(&self) -> WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>> {
        self.metrics.clone()
    }

    async fn current_high_water(&self) -> Result<u64, ConsensusError> {
        if self.reads_locally.load(Ordering::Acquire) {
            return Ok(self.newest_read.load(Ordering::Acquire));
        }
        let value = self.raft.current_high_water().await?;
        self.newest_read.fetch_max(value, Ordering::AcqRel);
        Ok(value)
    }

    async fn submit_advance(&self, at_least: u64) -> Result<u64, ConsensusError> {
        self.raft.submit_advance(at_least).await
    }

    fn active_write_version(&self) -> u8 {
        OpenraftHighWaterHost::active_write_version(&*self.raft)
    }

    async fn submit_advance_dense(&self, key: &SeqKey, count: u32) -> Result<u64, ConsensusError> {
        self.raft.submit_advance_dense(key, count).await
    }

    async fn submit_advance_dense_batch(
        &self,
        entries: &[(SeqKey, u32)],
    ) -> Result<Vec<u64>, ConsensusError> {
        self.raft.submit_advance_dense_batch(entries).await
    }

    async fn current_dense_seq(&self, key: &SeqKey) -> Result<u64, ConsensusError> {
        self.raft.current_dense_seq(key).await
    }

    async fn current_leases(&self) -> Result<Vec<LeaseRecord>, ConsensusError> {
        self.raft.current_leases().await
    }

    async fn submit_set_leases(
        &self,
        expected_term: u64,
        leases: &[LeaseRecord],
    ) -> Result<(), ConsensusError> {
        self.raft.submit_set_leases(expected_term, leases).await
    }
}

/// A cluster of three embedders with late metrics.
struct Embedders(Cluster);

impl Failover for Embedders {
    async fn start(controls: &ControlSet) -> Self {
        let controls = controls.clone();
        let cluster = Cluster::start_with(3, Timing::SHORT, move |id, raft| {
            controls
                .of(id)
                .wrap(EmbedderHost::driver(raft, METRICS_DELAY))
        });
        Self(cluster.await)
    }

    fn client(&self, id: u64) -> Client {
        self.0.client(id)
    }

    fn is_serving(&self, id: u64) -> bool {
        self.0.node(id).is_serving()
    }

    async fn leader(&self) -> u64 {
        Failover::leader(&self.0).await
    }

    async fn depose(&self, old: u64) -> u64 {
        self.0.depose(old).await
    }

    async fn elect(&self, next: u64, current: u64) {
        self.0.elect(next, current).await;
    }
}

#[tokio::test(start_paused = true)]
async fn embedder_with_late_metrics_continues_to_answer() {
    let cluster = Cluster::start_with(3, Timing::DEFAULT, |_, raft| {
        EmbedderHost::driver(raft, Duration::from_millis(200))
    })
    .await;
    let leader = cluster.leader().await;
    assert_answers(&mut cluster.client(leader), Duration::from_secs(10)).await;
}

/// Let the leader use its window until it extends it. A confirmation takes as long as the metrics
/// are late, so the leader can use this part of the new window before the test sees it.
async fn extend_window(cluster: &Cluster, leader: u64) {
    let driver = &*cluster.node(leader).driver;
    let before = driver.load_high_water().await.expect("a leader");
    let limit = Instant::now() + Duration::from_secs(60);
    while driver.load_high_water().await.expect("a leader") == before {
        assert!(Instant::now() < limit, "the leader never extended");
        tokio::time::sleep(Duration::from_millis(1)).await;
        get_ts(&mut cluster.client(leader)).await.expect("a leader");
    }
    let left = window_left(driver, &cluster.clock()).await;
    assert!(left > WINDOW_AHEAD / 2, "only {left:?} are left");
}

/// The metrics of the old leader show a healthy leader for `delay` after the partition. The longest
/// delay is longer than the election.
async fn isolated_embedder(reads_locally: bool) {
    for delay in [Duration::ZERO, METRICS_DELAY, Duration::from_millis(500)] {
        let isolated: [Arc<AtomicBool>; 3] = Default::default();
        let flags = isolated.clone();
        let cluster = Cluster::start_with(3, Timing::SHORT, move |id, raft| {
            let reads_locally = flags[id as usize - 1].clone();
            OpenraftDriver::new(EmbedderHost::new(raft, delay, reads_locally))
        })
        .await;
        let old_leader = cluster.leader().await;
        extend_window(&cluster, old_leader).await;
        cluster.network().isolate(old_leader);
        isolated[old_leader as usize - 1].store(reads_locally, Ordering::Release);
        let new_leader = cluster
            .wait_for_serving(&cluster.peers_of(old_leader))
            .await;
        let stale = compare_leaders(
            &mut cluster.client(new_leader),
            &mut cluster.client(old_leader),
            WINDOW_AHEAD + Duration::from_secs(1),
            Duration::from_millis(10),
        )
        .await;
        println!("metrics {delay:?} late: {stale}");
        stale.assert_none();
    }
}

#[tokio::test(start_paused = true)]
async fn isolated_embedder_issues_nothing_below_the_new_leader() {
    isolated_embedder(false).await;
}

#[tokio::test(start_paused = true)]
async fn isolated_embedder_that_reads_without_a_quorum_issues_nothing_below_the_new_leader() {
    isolated_embedder(true).await;
}

#[tokio::test(start_paused = true)]
async fn embedder_refuses_a_late_confirmation_of_the_first_leadership() {
    late_confirmation::<Embedders>().await;
}

#[tokio::test(start_paused = true)]
async fn embedder_refuses_a_request_whose_confirmation_was_in_flight() {
    confirmation_in_flight::<Embedders>(|cluster, id| cluster.0.network().isolate(id)).await;
}
