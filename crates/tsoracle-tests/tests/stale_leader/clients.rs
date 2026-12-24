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

//! Clients that call one node again and again, and record each call in a [`History`].

use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tsoracle_server::Clock;

use crate::answers::{Client, Timestamp, get_ts};
use crate::cluster::SharedClock;
use crate::control_plane::{Reading, safe_frontier, safe_point};
use crate::history::{History, Kind};

/// Clients of all nodes. They stop when this value is dropped.
pub struct Load {
    pub history: History,
    clock: SharedClock,
    clients: JoinSet<()>,
}

impl Load {
    pub fn new(clock: SharedClock) -> Self {
        Self {
            history: History::default(),
            clock,
            clients: JoinSet::new(),
        }
    }

    /// Ask `node` for a timestamp, a safe point and a frontier in turn, with `pause` after each
    /// call. `bound` tells for each call whether the node promises the order rule at that time.
    pub fn call(
        &mut self,
        node: u64,
        mut client: Client,
        pause: Duration,
        bound: impl Fn() -> bool + Send + 'static,
    ) {
        let (history, clock) = (self.history.clone(), self.clock);
        self.clients.spawn(async move {
            loop {
                for kind in [
                    Kind::Timestamp,
                    Kind::SafePoint,
                    Kind::Timestamp,
                    Kind::SafeFrontier,
                ] {
                    let started = history.start_on(kind, node, bound());
                    let answer = match kind {
                        Kind::Timestamp => get_ts(&mut client).await,
                        Kind::SafePoint => safe_point(&mut client).await.map(bound_value),
                        Kind::SafeFrontier => safe_frontier(&mut client).await.map(bound_value),
                    };
                    match answer {
                        Ok(value) => history.answered(started, value, clock.now_ms()),
                        Err(_) => history.refused(),
                    }
                    tokio::time::sleep(pause).await;
                }
            }
        });
    }

    /// Stop the clients. Calls without an answer have no effect on the rule.
    pub async fn stop(mut self) -> History {
        self.clients.shutdown().await;
        self.history
    }
}

fn bound_value(reading: Reading) -> Timestamp {
    Timestamp {
        physical_ms: reading.physical_ms,
        logical: 0,
    }
}

/// A node that always promises the rule.
pub fn always() -> bool {
    true
}

/// A node that promises the rule from the moment in which `updated` is set.
pub fn when_set(updated: Arc<std::sync::atomic::AtomicBool>) -> impl Fn() -> bool + Send {
    move || updated.load(std::sync::atomic::Ordering::SeqCst)
}
