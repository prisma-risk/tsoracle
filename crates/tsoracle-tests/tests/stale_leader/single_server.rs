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

//! One server on the in-memory driver of the server crate, for the tests that need no cluster. The
//! test decides when the node leads and what a leadership confirmation does.

use std::sync::{Arc, Weak};

use tokio::sync::watch;
use tsoracle_consensus::ConsensusDriver;
use tsoracle_core::Epoch;
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;
use tsoracle_server::test_fakes::InMemoryDriver;
use tsoracle_server::{Clock, Server, ServingState, WatchGuard};

use crate::answers::Client;
use crate::cluster::SharedClock;
use crate::controls::Controls;
use crate::waits::wait_for;

pub struct SingleServer {
    pub client: Client,
    pub guard: WatchGuard,
    pub controls: Controls,
    /// Handle on the state of the driver. It does not keep the driver of the server alive.
    pub leadership: InMemoryDriver,
    pub serving: watch::Receiver<ServingState>,
    /// The driver itself. The server and its tasks hold it.
    pub driver: Weak<InMemoryDriver>,
}

/// Build a server whose driver obeys `controls`, and return a weak reference to that driver.
pub fn build_server(
    controls: &Controls,
    leadership: &InMemoryDriver,
    clock: Arc<dyn Clock>,
) -> (Server, Weak<InMemoryDriver>) {
    let driver = Arc::new(leadership.clone());
    let weak = Arc::downgrade(&driver);
    let driver: Arc<dyn ConsensusDriver> = driver;
    let server = Server::builder()
        .consensus_driver(controls.wrap(driver))
        .clock(clock)
        .build()
        .expect("build the server");
    (server, weak)
}

impl SingleServer {
    /// Start a server that leads epoch 1 and serves. Its clock follows the tokio clock.
    pub async fn start() -> Self {
        Self::start_with(Arc::new(SharedClock::start())).await
    }

    pub async fn start_with(clock: Arc<dyn Clock>) -> Self {
        let controls = Controls::default();
        let leadership = InMemoryDriver::new();
        let (server, driver) = build_server(&controls, &leadership, clock);
        let serving = server.subscribe();
        let (routes, guard) = server.into_router().expect("assemble the routes");
        let started = Self {
            client: TsoServiceClient::new(routes),
            guard,
            controls,
            leadership,
            serving,
            driver,
        };
        started.lead(1).await;
        started
    }

    pub fn is_serving(&self) -> bool {
        matches!(*self.serving.borrow(), ServingState::Serving)
    }

    /// Lead `epoch` and return when the server serves it.
    pub async fn lead(&self, epoch: u128) {
        // The window moves in the fence, in which the server does not serve.
        let before = self.leadership.current_high_water();
        self.leadership.become_leader(Epoch(epoch));
        wait_for("the window of the new leadership", || {
            (self.leadership.current_high_water() > before).then_some(())
        })
        .await;
        wait_for("a server that serves", || self.is_serving().then_some(())).await;
    }
}
