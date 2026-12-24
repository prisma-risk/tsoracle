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

//! The two failovers that the tests share: a leader loses the lead to a peer, and the same node wins
//! it again. The rest of the test does not depend on the driver.

use std::time::Duration;

use tokio::time::Instant;

use crate::answers::Client;
use crate::cluster::{Cluster, Timing};
use crate::controls::ControlSet;
use crate::waits::wait_for;

/// Time that a node gets to follow a transfer before the leader sends it again.
const TRANSFER_RETRY: Duration = Duration::from_millis(100);

pub trait Failover: Sized {
    /// Start three nodes whose drivers obey `controls`.
    async fn start(controls: &ControlSet) -> Self;

    fn client(&self, id: u64) -> Client;

    fn is_serving(&self, id: u64) -> bool;

    /// The node that serves after the start.
    async fn leader(&self) -> u64;

    /// Lose `old` until a peer serves, and let it return. Ends when `old` follows the peer and does
    /// not serve. Returns the peer.
    async fn depose(&self, old: u64) -> u64;

    /// Move the lead from `current` to `next`. Ends when the consensus of `next` leads, which is
    /// before its server serves.
    async fn elect(&self, next: u64, current: u64);
}

impl Failover for Cluster {
    async fn start(controls: &ControlSet) -> Self {
        let controls = controls.clone();
        Cluster::start_with(3, Timing::SHORT, move |id, host| {
            controls
                .of(id)
                .wrap(tsoracle_driver_openraft::OpenraftDriver::from_arc(host))
        })
        .await
    }

    fn client(&self, id: u64) -> Client {
        Cluster::client(self, id)
    }

    fn is_serving(&self, id: u64) -> bool {
        self.node(id).is_serving()
    }

    async fn leader(&self) -> u64 {
        self.wait_for_serving(&self.ids()).await
    }

    async fn depose(&self, old: u64) -> u64 {
        self.network().isolate(old);
        let successor = self.wait_for_serving(&self.peers_of(old)).await;
        self.network().heal(old);
        wait_for("the old leader steps down", || {
            (!self.is_serving(old)).then_some(())
        })
        .await;
        successor
    }

    async fn elect(&self, next: u64, current: u64) {
        let mut transfer = Instant::now();
        while !self.node(next).metrics().state.is_leader() {
            if transfer <= Instant::now() {
                let raft = &self.node(current).raft;
                raft.trigger()
                    .transfer_leader(next)
                    .await
                    .expect("start the transfer");
                transfer = Instant::now() + TRANSFER_RETRY;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}
