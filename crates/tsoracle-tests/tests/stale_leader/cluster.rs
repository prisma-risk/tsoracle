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

//! An openraft cluster in one process: each node has its own log, state machine, driver and server.
//! The nodes talk over the in-memory network, and the server clocks follow the tokio clock, so a
//! test with a paused clock runs without real delays.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::{Config, Raft, RaftMetrics};
use rocksdb::{ColumnFamilyDescriptor, DB, Options};
use tempfile::TempDir;
use tokio::sync::watch;
use tokio::time::Instant;
use tonic::service::Routes;
use tsoracle_consensus::ConsensusDriver;
use tsoracle_driver_openraft::{
    CapabilitySource, HighWaterStateMachine, NodeCapabilities, OpenraftDriver, OpenraftLogCodec,
    OpenraftPeer, RocksdbSnapshotStore, SnapshotStore, StandaloneHost, TypeConfig,
};
use tsoracle_openraft_toolkit::test_fakes::{MemNetwork, PartitionController};
use tsoracle_openraft_toolkit::{
    ActiveWriteVersion, BASELINE_WRITE_VERSION, Flat, LEASE_WRITE_VERSION, RocksdbLogStore,
    recover_active_write_version,
};
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;
use tsoracle_proto::v1::{AcquireLeaseRequest, AcquireLeaseResponse};
use tsoracle_server::{Clock, Server, ServingState, WatchGuard};

use crate::answers::{Client, within_deadline};
use crate::waits::{fill_window, wait_for, window_left};

const LOG_CF: &str = "raft_log";
const META_CF: &str = "raft_meta";
const SNAPSHOT_CF: &str = "raft_snapshot";

/// Start of the shared server clock, in milliseconds since the Unix epoch.
const CLOCK_ORIGIN_MS: u64 = 1_800_000_000_000;

/// The raft timers of a cluster.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    pub heartbeat: Duration,
    pub election_min: Duration,
    /// openraft uses this value also as the length of the leader lease.
    pub election_max: Duration,
}

impl Timing {
    /// Short timers: the new leader starts long before the window of the old leader ends.
    pub const SHORT: Self = Self::new(50, 150, 300);
    /// The defaults of the standalone server.
    pub const DEFAULT: Self = Self::new(250, 1_000, 2_000);

    const fn new(heartbeat_ms: u64, election_min_ms: u64, election_max_ms: u64) -> Self {
        Self {
            heartbeat: Duration::from_millis(heartbeat_ms),
            election_min: Duration::from_millis(election_min_ms),
            election_max: Duration::from_millis(election_max_ms),
        }
    }

    /// Time in which the peers of a leader reject an ordinary election after its last message.
    pub fn leader_lease(self) -> Duration {
        self.election_max
    }

    fn raft_config(self) -> Arc<Config> {
        let config = Config {
            heartbeat_interval: self.heartbeat.as_millis() as u64,
            election_timeout_min: self.election_min.as_millis() as u64,
            election_timeout_max: self.election_max.as_millis() as u64,
            ..Default::default()
        };
        Arc::new(config.validate().expect("valid raft timers"))
    }
}

/// A server clock that follows the tokio clock. All nodes share one origin, so no skew hides or
/// causes a wrong order.
#[derive(Clone, Copy)]
pub struct SharedClock {
    origin: Instant,
}

impl SharedClock {
    pub fn start() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Clock for SharedClock {
    fn now_ms(&self) -> u64 {
        CLOCK_ORIGIN_MS + self.origin.elapsed().as_millis() as u64
    }
}

/// Every member runs this binary, so each one can read what the local node can read.
struct SameBinary;

#[async_trait]
impl CapabilitySource for SameBinary {
    type Node = OpenraftPeer;

    async fn query(&self, _id: u64, _member: &OpenraftPeer) -> Result<NodeCapabilities, String> {
        Ok(NodeCapabilities::local(BASELINE_WRITE_VERSION))
    }
}

/// One member of the cluster with its server.
pub struct Node {
    pub raft: Raft<TypeConfig, HighWaterStateMachine>,
    pub client: Client,
    pub routes: Routes,
    host: Arc<StandaloneHost>,
    pub driver: Arc<dyn ConsensusDriver>,
    serving: watch::Receiver<ServingState>,
    server: WatchGuard,
    db: Arc<DB>,
}

impl Node {
    async fn open(id: u64, db: Arc<DB>, shared: &Shared) -> Self {
        let log_store: RocksdbLogStore<TypeConfig, Flat, OpenraftLogCodec> =
            RocksdbLogStore::open(db.clone(), LOG_CF, META_CF, Flat).expect("open the log");
        let snapshots: Arc<dyn SnapshotStore> =
            Arc::new(RocksdbSnapshotStore::open(db.clone(), SNAPSHOT_CF).expect("open snapshots"));
        // The log and the state machine share one write version, recovered from what is on disk.
        let snapshot_version = snapshots
            .load()
            .expect("load the snapshot")
            .and_then(|bytes| bytes.first().copied());
        let log_version = log_store
            .highest_log_record_version()
            .expect("scan the log versions");
        let write_version = ActiveWriteVersion::new(
            recover_active_write_version(snapshot_version, log_version).expect("write version"),
        );
        let log_store = log_store.with_active_write_version(write_version.clone());
        let state_machine =
            HighWaterStateMachine::with_store_and_active_version(snapshots, write_version)
                .expect("recover the state machine");

        let raft = Raft::<TypeConfig, HighWaterStateMachine>::new(
            id,
            shared.config.clone(),
            shared.network.factory_for(id),
            log_store,
            state_machine.clone(),
        )
        .await
        .expect("start raft");
        shared.network.register(id, raft.clone());

        let host = Arc::new(StandaloneHost::new(raft.clone(), state_machine));
        let driver = (shared.setup)(id, host.clone());
        let server = Server::builder()
            .consensus_driver(driver.clone())
            .clock(Arc::new(shared.clock))
            .build()
            .expect("build the server");
        let serving = server.subscribe();
        let (routes, server) = server.into_router().expect("assemble the routes");
        Self {
            raft,
            client: TsoServiceClient::new(routes.clone()),
            routes,
            host,
            driver,
            serving,
            server,
            db,
        }
    }

    pub fn metrics(&self) -> RaftMetrics<TypeConfig> {
        self.raft.metrics().borrow_watched().clone()
    }

    pub fn is_serving(&self) -> bool {
        matches!(*self.serving.borrow(), ServingState::Serving)
    }

    /// Stop this node as a process stop does, and start it again from the same disk.
    async fn restart(self, id: u64, shared: &Shared) -> Self {
        let Self {
            raft, server, db, ..
        } = self;
        drop(server);
        raft.shutdown().await.expect("stop raft");
        Self::open(id, db, shared).await
    }
}

/// Builds the driver that the server of a node uses, from the id and the host of the node.
pub type DriverSetup = dyn Fn(u64, Arc<StandaloneHost>) -> Arc<dyn ConsensusDriver>;

/// What every node of a cluster uses.
struct Shared {
    setup: Box<DriverSetup>,
    config: Arc<Config>,
    network: Arc<MemNetwork<TypeConfig>>,
    clock: SharedClock,
}

pub struct Cluster {
    nodes: BTreeMap<u64, Node>,
    shared: Shared,
    _disks: Vec<TempDir>,
}

impl Cluster {
    /// Start `size` nodes and return when one of them serves.
    pub async fn start(size: u64, timing: Timing) -> Self {
        Self::start_with(size, timing, |_, host| OpenraftDriver::from_arc(host)).await
    }

    /// Start a cluster whose servers use the drivers that `setup` builds.
    pub async fn start_with(
        size: u64,
        timing: Timing,
        setup: impl Fn(u64, Arc<StandaloneHost>) -> Arc<dyn ConsensusDriver> + 'static,
    ) -> Self {
        let shared = Shared {
            setup: Box::new(setup),
            config: timing.raft_config(),
            network: MemNetwork::new(),
            clock: SharedClock::start(),
        };
        let mut nodes = BTreeMap::new();
        let mut disks = Vec::new();
        for id in 1..=size {
            let disk = TempDir::new().expect("create a disk folder");
            nodes.insert(id, Node::open(id, open_database(&disk), &shared).await);
            disks.push(disk);
        }
        let members: BTreeMap<u64, OpenraftPeer> =
            (1..=size).map(|id| (id, member_address(id))).collect();
        nodes[&1].raft.initialize(members).await.expect("form");
        let cluster = Self {
            nodes,
            shared,
            _disks: disks,
        };
        cluster.wait_for_serving(&cluster.ids()).await;
        cluster
    }

    pub fn ids(&self) -> Vec<u64> {
        self.nodes.keys().copied().collect()
    }

    pub fn peers_of(&self, id: u64) -> Vec<u64> {
        self.ids().into_iter().filter(|peer| *peer != id).collect()
    }

    pub fn node(&self, id: u64) -> &Node {
        &self.nodes[&id]
    }

    /// A client of node `id`. Clients reach every node, also a node that its peers do not reach.
    pub fn client(&self, id: u64) -> Client {
        self.nodes[&id].client.clone()
    }

    pub fn clock(&self) -> SharedClock {
        self.shared.clock
    }

    pub fn network(&self) -> Arc<PartitionController<u64>> {
        self.shared.network.partitions()
    }

    /// Wait until one of `candidates` reports that it serves, and return its id.
    pub async fn wait_for_serving(&self, candidates: &[u64]) -> u64 {
        wait_for("a serving leader", || {
            candidates
                .iter()
                .copied()
                .find(|id| self.nodes[id].is_serving())
        })
        .await
    }

    /// Restart all of `ids` at the same time.
    pub async fn restart(&mut self, ids: &[u64]) {
        let mut stopped = Vec::new();
        for id in ids {
            stopped.push((*id, self.nodes.remove(id).expect("a member")));
        }
        for (id, node) in stopped {
            let node = node.restart(id, &self.shared).await;
            self.nodes.insert(id, node);
        }
    }

    /// Distance from the clock of the leader to its durable high-water.
    pub async fn window_left(&self, leader: u64) -> Duration {
        window_left(&*self.nodes[&leader].driver, &self.shared.clock).await
    }

    /// Let the leader extend its window, so that it can issue for the longest time without peers.
    pub async fn fill_window(&self, leader: u64) {
        let driver = &*self.nodes[&leader].driver;
        fill_window(&mut self.client(leader), driver, &self.shared.clock).await;
    }

    /// Activate the write version that the lease and sequence calls need.
    pub async fn activate_leases(&self, leader: u64) {
        self.nodes[&leader]
            .host
            .initiate_format_activation(LEASE_WRITE_VERSION, &SameBinary)
            .await
            .expect("activate the lease format");
    }
}

/// Acquire a lease. The grant moves the durable high-water `ttl` ahead of the leader clock.
pub async fn acquire_lease(
    client: &mut Client,
    holder: &str,
    ttl: Duration,
) -> Result<AcquireLeaseResponse, tonic::Status> {
    within_deadline(client.acquire_lease(AcquireLeaseRequest {
        holder: holder.as_bytes().to_vec(),
        holder_epoch: 1,
        ttl_ms: ttl.as_millis() as u64,
    }))
    .await
}

/// Host name of the simulated host in which a test serves the nodes of a cluster.
pub const HOST: &str = "cluster";

/// Port of a node on [`HOST`].
pub fn port(id: u64) -> u16 {
    7_000 + u16::try_from(id).expect("a small id")
}

/// The endpoint that a node tells its peers. A follower sends a client to the endpoint of its
/// leader. Only a test that serves the nodes on [`HOST`] can connect to it.
pub fn service_endpoint(id: u64) -> String {
    format!("{HOST}:{}", port(id))
}

/// Address entry of a member. The in-memory network routes by id and never reads `addr`.
fn member_address(id: u64) -> OpenraftPeer {
    OpenraftPeer {
        addr: format!("node-{id}"),
        service_endpoint: service_endpoint(id),
        admin_endpoint: String::new(),
    }
}

fn open_database(disk: &TempDir) -> Arc<DB> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let families = [LOG_CF, META_CF, SNAPSHOT_CF]
        .map(|name| ColumnFamilyDescriptor::new(name, Options::default()));
    Arc::new(DB::open_cf_descriptors(&options, disk.path(), families).expect("open the database"))
}
