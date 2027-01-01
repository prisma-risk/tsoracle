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

//! Groups of servers over one durable state, and how each group changes its leader.

use std::sync::Arc;
use std::time::Duration;

use tsoracle_consensus::ConsensusDriver;
use tsoracle_core::Epoch;
use tsoracle_driver_file::FileDriver;
use tsoracle_server::test_fakes::InMemoryDriver;

use crate::run::Burst;
use crate::serving::{Serving, Shared};

#[async_trait::async_trait(?Send)]
pub trait Group {
    fn shared(&self) -> &Shared;

    /// The server that leads.
    fn leader(&mut self) -> &mut Serving;

    /// Replace the leader while the requests of `burst` run, and wait until only the next leader
    /// serves.
    async fn change_leader(&mut self, burst: &mut Burst);

    async fn stop(self);
}

/// One server that leads again in a later epoch.
pub struct MemoryGroup {
    shared: Shared,
    driver: Arc<InMemoryDriver>,
    server: Serving,
    epoch: u128,
}

impl MemoryGroup {
    pub fn start(limits: &[Option<u64>]) -> Self {
        let shared = Shared::new();
        let driver = Arc::new(InMemoryDriver::new());
        let server = Serving::start(driver.clone(), &shared, limits[0]);
        driver.become_leader(Epoch(1));
        MemoryGroup {
            shared,
            driver,
            server,
            epoch: 1,
        }
    }
}

#[async_trait::async_trait(?Send)]
impl Group for MemoryGroup {
    fn shared(&self) -> &Shared {
        &self.shared
    }

    fn leader(&mut self) -> &mut Serving {
        &mut self.server
    }

    async fn change_leader(&mut self, _: &mut Burst) {
        self.driver.become_follower(None);
        self.server.wait_until(false).await;
        self.epoch += 1;
        self.driver.become_leader(Epoch(self.epoch));
        self.server.wait_until(true).await;
    }

    async fn stop(self) {
        self.server.stop().await;
    }
}

type OpenDriver = Box<dyn Fn() -> Result<Arc<dyn ConsensusDriver>, String>>;

/// A new server over the same durable state for each leader. Each one has the next limit.
pub struct RestartGroup {
    shared: Shared,
    limits: Vec<Option<u64>>,
    changes: usize,
    open: OpenDriver,
    server: Option<Serving>,
}

impl RestartGroup {
    pub async fn start(shared: Shared, limits: &[Option<u64>], open: OpenDriver) -> Self {
        let mut group = RestartGroup {
            shared,
            limits: limits.to_vec(),
            changes: 0,
            open,
            server: None,
        };
        group.start_server().await;
        group
    }

    /// Start with an empty directory of the file driver.
    pub async fn file(limits: &[Option<u64>]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let open: OpenDriver = Box::new(move || match FileDriver::open_or_init(dir.path()) {
            Ok(driver) => Ok(driver),
            Err(error) => Err(error.to_string()),
        });
        Self::start(Shared::new(), limits, open).await
    }

    async fn start_server(&mut self) {
        // The last request of the earlier server can still hold the lock of the directory.
        let mut attempts = 0;
        let driver = loop {
            match (self.open)() {
                Ok(driver) => break driver,
                Err(error) => assert!(attempts < 100, "{error}"),
            }
            attempts += 1;
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        let limit_ms = self.limits[self.changes % self.limits.len()];
        let mut server = Serving::start(driver, &self.shared, limit_ms);
        server.wait_until(true).await;
        self.server = Some(server);
    }
}

#[async_trait::async_trait(?Send)]
impl Group for RestartGroup {
    fn shared(&self) -> &Shared {
        &self.shared
    }

    fn leader(&mut self) -> &mut Serving {
        self.server.as_mut().unwrap()
    }

    async fn change_leader(&mut self, burst: &mut Burst) {
        self.server.take().unwrap().stop().await;
        burst.join().await;
        self.changes += 1;
        self.start_server().await;
    }

    async fn stop(self) {
        self.server.unwrap().stop().await;
    }
}
