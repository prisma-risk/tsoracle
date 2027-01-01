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

//! One server without a socket, over a driver that writes each high-water to the history.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::Stream;
use tokio::sync::watch;
use tonic::service::Routes;
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::{Epoch, LeaseRecord};
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;
use tsoracle_server::test_fakes::MockClock;
use tsoracle_server::{Server, ServingState, WatchGuard};

use crate::history::History;

/// The clock and the history that all servers of a group share.
#[derive(Clone)]
pub struct Shared {
    pub clock: Arc<MockClock>,
    pub history: History,
}

impl Shared {
    pub fn new() -> Self {
        let start_ms = 10_000_000;
        let history = History::default();
        history.quiet(start_ms);
        Shared {
            clock: Arc::new(MockClock::new(start_ms)),
            history,
        }
    }
}

struct RecordedDriver {
    inner: Arc<dyn ConsensusDriver>,
    history: History,
    limit_ms: Option<u64>,
}

#[async_trait::async_trait]
impl ConsensusDriver for RecordedDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        self.inner.leadership_events()
    }

    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        self.inner.load_high_water().await
    }

    // The default goes through the persist call, and the history would take it for an extension.
    async fn confirm_leadership(&self, epoch: Epoch) -> Result<(), ConsensusError> {
        self.inner.confirm_leadership(epoch).await
    }

    async fn persist_high_water(&self, value: u64, epoch: Epoch) -> Result<u64, ConsensusError> {
        self.history.asks(value, self.limit_ms);
        // Other requests run before and after the write.
        tokio::task::yield_now().await;
        let actual = self.inner.persist_high_water(value, epoch).await?;
        self.history.confirmed(actual);
        tokio::task::yield_now().await;
        Ok(actual)
    }

    async fn load_leases(&self) -> Result<Vec<LeaseRecord>, ConsensusError> {
        self.inner.load_leases().await
    }

    async fn persist_leases(
        &self,
        live: &[LeaseRecord],
        epoch: Epoch,
    ) -> Result<(), ConsensusError> {
        self.inner.persist_leases(live, epoch).await
    }
}

pub struct Serving {
    pub client: TsoServiceClient<Routes>,
    pub limit_ms: Option<u64>,
    state: watch::Receiver<ServingState>,
    watch: WatchGuard,
}

impl Serving {
    pub fn start(driver: Arc<dyn ConsensusDriver>, shared: &Shared, limit_ms: Option<u64>) -> Self {
        let driver = RecordedDriver {
            inner: driver,
            history: shared.history.clone(),
            limit_ms,
        };
        let mut builder = Server::builder()
            .consensus_driver(Arc::new(driver))
            .clock(shared.clock.clone())
            .lease_ttl_floor(Duration::from_secs(1));
        if let Some(limit_ms) = limit_ms {
            builder = builder
                .timestamp_lead_limit(Duration::from_millis(limit_ms))
                .unwrap();
        }
        let server = builder.build().unwrap();
        let state = server.subscribe();
        let (routes, watch) = server.into_router().unwrap();
        Serving {
            client: TsoServiceClient::new(routes),
            limit_ms,
            state,
            watch,
        }
    }

    pub fn is_serving(&self) -> bool {
        matches!(*self.state.borrow(), ServingState::Serving)
    }

    pub async fn wait_until(&mut self, serving: bool) {
        self.state
            .wait_for(|state| matches!(state, ServingState::Serving) == serving)
            .await
            .expect("the server stopped");
    }

    pub async fn stop(self) {
        self.watch.shutdown().await.unwrap();
    }
}
