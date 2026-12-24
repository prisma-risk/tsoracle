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

//! A consensus driver for tests that count the written blocks of sequence calls. Drivers that share
//! their [`Blocks`] behave as the nodes of one cluster. A test sets what the next advance does.

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::Stream;
use tokio::sync::watch;
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::{Epoch, LeaseRecord, SeqKey};
use tsoracle_server::test_fakes::InMemoryDriver;

/// The counters of a cluster: for each key, the count of the blocks and the next number.
#[derive(Default)]
pub struct Blocks(watch::Sender<BTreeMap<String, (usize, u64)>>);

impl Blocks {
    /// Number of the blocks that were written for `key`.
    pub fn written(&self, key: &str) -> usize {
        self.0.borrow().get(key).map_or(0, |(count, _)| *count)
    }

    /// Wait until a block is written for `key`. It is written before the server answers.
    pub async fn wait_until_written(&self, key: &str) {
        let mut blocks = self.0.subscribe();
        let written = blocks.wait_for(|blocks| blocks.contains_key(key)).await;
        drop(written.expect("the counters live"));
    }

    fn write(&self, key: &SeqKey, count: u32) -> u64 {
        let mut start = 0;
        self.0.send_modify(|blocks| {
            let (writes, next) = blocks.entry(key.as_str().to_owned()).or_default();
            start = *next;
            *writes += 1;
            *next += u64::from(count);
        });
        start
    }
}

/// What one advance does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Advance {
    Writes,
    /// Refuse, because this node does not lead. Nothing is written.
    NotLeader,
    /// Refuse, because the epoch is over. Nothing is written.
    Fenced,
    /// Refuse, because the counter is full. Nothing is written.
    Overflow,
    /// Refuse, because there are too many keys. Nothing is written.
    Cardinality,
    /// Write, and then report a failure that can pass.
    WritesAndFailsForNow,
    /// Write, and then report a failure that stays.
    WritesAndFailsForGood,
    /// Write, and then give no answer.
    WritesAndHangs,
}

pub struct CountingDriver {
    pub leadership: InMemoryDriver,
    blocks: Arc<Blocks>,
    next: Mutex<VecDeque<Advance>>,
    asked: AtomicUsize,
}

impl CountingDriver {
    pub fn new(blocks: &Arc<Blocks>) -> Arc<Self> {
        Arc::new(Self {
            leadership: InMemoryDriver::new(),
            blocks: Arc::clone(blocks),
            next: Mutex::default(),
            asked: AtomicUsize::new(0),
        })
    }

    /// Set what the next advance does, after the ones that are already set.
    pub fn next(&self, advance: Advance) {
        self.next.lock().unwrap().push_back(advance);
    }

    /// Number of the advances that the server asked for.
    pub fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }

    async fn advance(&self, entries: &[(SeqKey, u32)]) -> Result<Vec<u64>, ConsensusError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let advance = self.next.lock().unwrap().pop_front();
        let advance = advance.unwrap_or(Advance::Writes);
        match advance {
            Advance::NotLeader => return Err(ConsensusError::NotLeader { observed: None }),
            Advance::Fenced => {
                return Err(ConsensusError::Fenced {
                    expected: Epoch(1),
                    current: Epoch(2),
                });
            }
            Advance::Overflow => return Err(ConsensusError::SeqOverflow),
            Advance::Cardinality => {
                return Err(ConsensusError::SeqKeyCardinalityExceeded { cap: 1 });
            }
            _ => {}
        }
        let write = |(key, count): &(SeqKey, u32)| self.blocks.write(key, *count);
        let starts = entries.iter().map(write).collect();
        let failure = || Box::new(std::io::Error::other("the disk failed after the write"));
        match advance {
            Advance::WritesAndFailsForNow => Err(ConsensusError::TransientDriver(failure())),
            Advance::WritesAndFailsForGood => Err(ConsensusError::PermanentDriver(failure())),
            Advance::WritesAndHangs => std::future::pending().await,
            _ => Ok(starts),
        }
    }
}

#[async_trait::async_trait]
impl ConsensusDriver for CountingDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        self.leadership.leadership_events()
    }

    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        self.leadership.load_high_water().await
    }

    async fn persist_high_water(&self, at_least: u64, epoch: Epoch) -> Result<u64, ConsensusError> {
        self.leadership.persist_high_water(at_least, epoch).await
    }

    async fn advance_dense(
        &self,
        key: &SeqKey,
        count: u32,
        _: Epoch,
    ) -> Result<u64, ConsensusError> {
        let starts = self.advance(&[(key.clone(), count)]).await?;
        Ok(starts[0])
    }

    async fn advance_dense_batch(
        &self,
        entries: &[(SeqKey, u32)],
        _: Epoch,
    ) -> Result<Vec<u64>, ConsensusError> {
        self.advance(entries).await
    }

    async fn load_leases(&self) -> Result<Vec<LeaseRecord>, ConsensusError> {
        self.leadership.load_leases().await
    }

    async fn persist_leases(
        &self,
        live: &[LeaseRecord],
        epoch: Epoch,
    ) -> Result<(), ConsensusError> {
        self.leadership.persist_leases(live, epoch).await
    }
}
