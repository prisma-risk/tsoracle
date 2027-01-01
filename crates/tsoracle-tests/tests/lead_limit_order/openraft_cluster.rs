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

//! Three openraft nodes in one process, with leases activated.
//!
//! To change the leader, its network stops until the other two nodes have a new leader.

use std::sync::Arc;
use std::time::Duration;

use tsoracle_driver_openraft::{CapabilitySource, NodeCapabilities, OpenraftPeer, StandaloneHost};
use tsoracle_openraft_toolkit::test_fakes::PartitionController;
use tsoracle_openraft_toolkit::{BASELINE_WRITE_VERSION, LEASE_WRITE_VERSION};

use crate::groups::Group;
use crate::run::Burst;
use crate::serving::{Serving, Shared};

#[path = "../../../tsoracle-driver-openraft/tests/common/mod.rs"]
mod kit;

/// Each member runs this binary, so each one can read what this binary can read.
struct SameBinary;

#[async_trait::async_trait]
impl CapabilitySource for SameBinary {
    type Node = OpenraftPeer;

    async fn query(&self, _: u64, _: &OpenraftPeer) -> Result<NodeCapabilities, String> {
        Ok(NodeCapabilities::local(BASELINE_WRITE_VERSION))
    }
}

pub struct OpenraftGroup {
    shared: Shared,
    nodes: kit::TestCluster,
    partitions: Arc<PartitionController<u64>>,
    /// The server of each node, in the order of `nodes`.
    servers: Vec<Serving>,
    leader: usize,
}

impl OpenraftGroup {
    pub async fn start(limits: &[Option<u64>]) -> Self {
        let shared = Shared::new();
        let nodes = kit::build_three_node().await;
        let servers = nodes.drivers.iter().enumerate().map(|(index, driver)| {
            Serving::start(driver.clone(), &shared, limits[index % limits.len()])
        });
        let mut group = OpenraftGroup {
            servers: servers.collect(),
            shared,
            partitions: nodes.partitions.clone().unwrap(),
            nodes,
            leader: 0,
        };
        group.leader = group.wait_for_leader(None).await;
        let leader = &group.nodes.nodes[group.leader];
        kit::wait_until_writable(&leader.raft).await;
        StandaloneHost::new(leader.raft.clone(), leader.sm.clone())
            .initiate_format_activation(LEASE_WRITE_VERSION, &SameBinary)
            .await
            .expect("each member can read leases");
        group
    }

    /// Wait until only one server serves. `ignored` is a node that does not count.
    async fn wait_for_leader(&self, ignored: Option<usize>) -> usize {
        let leader = async {
            loop {
                let mut serving = (0..self.servers.len())
                    .filter(|index| Some(*index) != ignored && self.servers[*index].is_serving());
                if let (Some(leader), None) = (serving.next(), serving.next()) {
                    return leader;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), leader)
            .await
            .expect("the group must get one leader")
    }
}

#[async_trait::async_trait(?Send)]
impl Group for OpenraftGroup {
    fn shared(&self) -> &Shared {
        &self.shared
    }

    fn leader(&mut self) -> &mut Serving {
        &mut self.servers[self.leader]
    }

    async fn change_leader(&mut self, burst: &mut Burst) {
        let old = self.leader;
        let old_id = self.nodes.nodes[old].id;
        self.partitions.isolate(old_id);
        self.wait_for_leader(Some(old)).await;
        self.partitions.heal(old_id);
        // An isolated leader still serves its last window until it sees its replacement.
        let old_stopped = self.servers[old].wait_until(false);
        tokio::time::timeout(Duration::from_secs(60), old_stopped)
            .await
            .expect("the old leader must see its replacement");
        burst.join().await;
        self.leader = self.wait_for_leader(None).await;
    }

    async fn stop(self) {
        for server in self.servers {
            server.stop().await;
        }
        for node in &self.nodes.nodes {
            node.raft.shutdown().await.unwrap();
        }
    }
}
