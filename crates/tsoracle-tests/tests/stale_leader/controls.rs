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

//! A consensus driver whose calls a test can hold, delay, fail and count. It wraps the driver of a
//! node, so the calls that a test does not touch go to the real cluster.

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::Stream;
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::{Epoch, LeaseRecord, SeqKey};

/// What a leadership confirmation does.
#[derive(Clone, Copy, Debug, Default)]
pub enum Confirmation {
    /// Ask the wrapped driver.
    #[default]
    Real,
    /// Wait, and then ask the wrapped driver. The wait stands for the round trip to the peers.
    After(Duration),
    /// Never answer.
    Never,
    /// Panic.
    Panic,
    /// Confirm without a question. This is the behavior of a server version that gives each answer
    /// without a confirmation.
    Skip,
}

/// The confirmations of one node. A confirmation runs until its future ends or is dropped.
#[derive(Clone, Copy, Debug, Default)]
pub struct Counts {
    pub started: u64,
    pub confirmed: u64,
    pub running: u64,
    pub most_at_once: u64,
}

#[derive(Default)]
struct State {
    confirmation: Confirmation,
    counts: Counts,
    held_confirmations: VecDeque<oneshot::Receiver<()>>,
    persists: u64,
    held_persists: VecDeque<oneshot::Receiver<()>>,
}

/// The handle of a test on the driver of one node.
#[derive(Clone, Default)]
pub struct Controls(Arc<Mutex<State>>);

/// One call that waits before it reaches the wrapped driver. It continues on [`Hold::release`] and
/// also when the hold is dropped.
pub struct Hold(oneshot::Sender<()>);

impl Hold {
    pub fn release(self) {
        // The server can drop a call that it no longer needs, which also ends the wait.
        let _ = self.0.send(());
    }
}

impl Controls {
    pub fn set(&self, confirmation: Confirmation) {
        self.0.lock().confirmation = confirmation;
    }

    pub fn counts(&self) -> Counts {
        self.0.lock().counts
    }

    /// Hold the next confirmation. The later ones do not wait.
    pub fn hold_next_confirmation(&self) -> Hold {
        let (release, held) = oneshot::channel();
        self.0.lock().held_confirmations.push_back(held);
        Hold(release)
    }

    /// Hold the next advance of the high-water. The later ones do not wait.
    pub fn hold_next_persist(&self) -> Hold {
        let (release, held) = oneshot::channel();
        self.0.lock().held_persists.push_back(held);
        Hold(release)
    }

    /// Number of advances of the high-water that started.
    pub fn persists(&self) -> u64 {
        self.0.lock().persists
    }

    pub fn wrap(&self, driver: Arc<dyn ConsensusDriver>) -> Arc<dyn ConsensusDriver> {
        Arc::new(ControlledDriver {
            inner: driver,
            controls: self.clone(),
        })
    }
}

/// The controls of each node of a cluster.
#[derive(Clone, Default)]
pub struct ControlSet(Arc<Mutex<BTreeMap<u64, Controls>>>);

impl ControlSet {
    /// The controls of node `id`. They can be set before the node starts.
    pub fn of(&self, id: u64) -> Controls {
        self.0.lock().entry(id).or_default().clone()
    }
}

struct ControlledDriver {
    inner: Arc<dyn ConsensusDriver>,
    controls: Controls,
}

/// Counts a confirmation as running until it is dropped.
struct Running<'a>(&'a Controls);

impl<'a> Running<'a> {
    fn start(controls: &'a Controls) -> Self {
        let counts = &mut controls.0.lock().counts;
        counts.started += 1;
        counts.running += 1;
        counts.most_at_once = counts.most_at_once.max(counts.running);
        Self(controls)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.0.lock().counts.running -= 1;
    }
}

#[async_trait]
impl ConsensusDriver for ControlledDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        self.inner.leadership_events()
    }

    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        self.inner.load_high_water().await
    }

    async fn persist_high_water(&self, at_least: u64, epoch: Epoch) -> Result<u64, ConsensusError> {
        let held = {
            let mut state = self.controls.0.lock();
            state.persists += 1;
            state.held_persists.pop_front()
        };
        if let Some(held) = held {
            let _ = held.await;
        }
        self.inner.persist_high_water(at_least, epoch).await
    }

    async fn confirm_leadership(&self, epoch: Epoch) -> Result<(), ConsensusError> {
        let _running = Running::start(&self.controls);
        let (confirmation, held) = {
            let mut state = self.controls.0.lock();
            (state.confirmation, state.held_confirmations.pop_front())
        };
        if let Some(held) = held {
            let _ = held.await;
        }
        match confirmation {
            Confirmation::Real => {}
            Confirmation::After(delay) => tokio::time::sleep(delay).await,
            Confirmation::Never => std::future::pending().await,
            Confirmation::Panic => panic!("the driver panics in a confirmation"),
            Confirmation::Skip => return Ok(()),
        }
        self.inner.confirm_leadership(epoch).await?;
        self.controls.0.lock().counts.confirmed += 1;
        Ok(())
    }

    async fn load_dense_seq(&self, key: &SeqKey) -> Result<u64, ConsensusError> {
        self.inner.load_dense_seq(key).await
    }

    async fn advance_dense(
        &self,
        key: &SeqKey,
        count: u32,
        expected_epoch: Epoch,
    ) -> Result<u64, ConsensusError> {
        self.inner.advance_dense(key, count, expected_epoch).await
    }

    async fn advance_dense_batch(
        &self,
        entries: &[(SeqKey, u32)],
        expected_epoch: Epoch,
    ) -> Result<Vec<u64>, ConsensusError> {
        self.inner
            .advance_dense_batch(entries, expected_epoch)
            .await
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
