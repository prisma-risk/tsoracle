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

//! Lease calls at the drain barrier: a call checked its epoch, and then a fence closed the barrier
//! before the call reached it. Only another thread can come between these two steps, so the tests
//! hold the barrier themselves and do the steps of the fence.

use std::time::Duration;

use futures::poll;
use tonic::Code;
use tsoracle_consensus::ConsensusDriver;

use super::*;
use crate::Clock;
use crate::leader_hint::decode_leader_hint;
use crate::test_fakes::{InMemoryDriver, MockClock};

const START_MS: u64 = 1_000_000;
const TTL_MS: u64 = 5_000;
const EPOCH: Epoch = Epoch(3);

type Call<'a, T> = std::pin::Pin<Box<dyn Future<Output = Result<T, Status>> + Send + 'a>>;

/// How the fence ends.
#[derive(Clone, Copy, Debug)]
enum Fence {
    /// The node serves in this epoch.
    Serves(Epoch),
    /// The node lost the leadership again.
    StepsDown,
}

struct Leader {
    server: Arc<Server>,
    driver: InMemoryDriver,
    clock: MockClock,
    /// The id of a lease of the holder "kept".
    kept: u64,
}

impl Leader {
    async fn new(limit_ms: Option<u64>) -> Self {
        let driver = InMemoryDriver::new();
        let clock = MockClock::new(START_MS);
        let mut builder = Server::builder()
            .consensus_driver(Arc::new(driver.clone()))
            .clock(Arc::new(clock.clone()));
        if let Some(limit_ms) = limit_ms {
            builder = builder
                .timestamp_lead_limit(Duration::from_millis(limit_ms))
                .unwrap();
        }
        let server = Arc::new(builder.build().unwrap());
        server
            .core
            .begin_serving(START_MS, START_MS + 100, EPOCH, Vec::new(), START_MS)
            .unwrap();
        let kept = acquire_lease(&server, acquire("kept")).await.unwrap();
        clock.advance(10);
        Leader {
            server,
            driver,
            clock,
            kept: kept.lease_id,
        }
    }

    /// Run `call` to the barrier, do the steps of a fence, and return the answer of the call.
    /// `during` runs while the fence holds the barrier.
    async fn answer_after_a_fence<T>(
        &self,
        mut call: Call<'_, T>,
        fence: Fence,
        during: impl FnOnce(),
    ) -> Result<T, Status> {
        let core = &self.server.core;
        let barrier = core.drain_barrier_write().await;
        for _ in 0..10 {
            assert!(poll!(call.as_mut()).is_pending());
            tokio::task::yield_now().await;
        }
        let slot = std::pin::pin!(core.extension_slot());
        assert!(poll!(slot).is_pending(), "the call holds the slot");

        core.enter_fencing();
        during();
        if let Fence::Serves(epoch) = fence {
            let floor = self.driver.current_high_water() + 1;
            let ceiling = self
                .driver
                .persist_high_water(floor, epoch)
                .await
                .expect("the driver works");
            core.begin_serving(
                floor,
                ceiling,
                epoch,
                self.driver.current_leases(),
                self.clock.now_ms(),
            )
            .unwrap();
        }
        drop(barrier);
        call.await
    }

    fn durable(&self) -> (u64, Vec<LeaseRecord>) {
        (
            self.driver.current_high_water(),
            self.driver.current_leases(),
        )
    }
}

fn acquire(holder: &str) -> AcquireLeaseRequest {
    AcquireLeaseRequest {
        holder: holder.as_bytes().to_vec(),
        holder_epoch: 1,
        ttl_ms: TTL_MS,
    }
}

/// The three kinds of lease calls, with only the status of the answer.
fn calls(leader: &Leader) -> [(&'static str, Call<'_, ()>); 4] {
    let server = &leader.server;
    let lease_id = leader.kept;
    [
        (
            "acquire",
            Box::pin(async { acquire_lease(server, acquire("new")).await.map(drop) }),
        ),
        (
            "acquire again",
            Box::pin(async { acquire_lease(server, acquire("kept")).await.map(drop) }),
        ),
        (
            "renew",
            Box::pin(async move {
                renew_lease(server, RenewLeaseRequest { lease_id })
                    .await
                    .map(drop)
            }),
        ),
        (
            "release",
            Box::pin(async move {
                release_lease(server, ReleaseLeaseRequest { lease_id })
                    .await
                    .map(drop)
            }),
        ),
    ]
}

const LIMITS: [Option<u64>; 2] = [None, Some(5_000)];

#[tokio::test(start_paused = true)]
async fn a_call_at_the_barrier_is_refused_when_its_epoch_is_over() {
    for limit in LIMITS {
        for fence in [Fence::Serves(Epoch(4)), Fence::StepsDown] {
            for index in 0..4 {
                let leader = Leader::new(limit).await;
                let (kind, call) = calls(&leader).into_iter().nth(index).unwrap();
                let (high_water, leases) = leader.durable();
                let refusal = leader
                    .answer_after_a_fence(call, fence, || {})
                    .await
                    .expect_err(kind);
                let case = format!("limit {limit:?}, {fence:?}, {kind}: {refusal}");
                assert_eq!(refusal.code(), Code::FailedPrecondition, "{case}");
                assert!(decode_leader_hint(&refusal).is_some(), "{case}");
                // Only the fence wrote.
                let high_water = high_water + u64::from(matches!(fence, Fence::Serves(_)));
                assert_eq!(leader.durable(), (high_water, leases), "{case}");
            }
        }
    }
}

/// The fence of the same epoch loaded the lease table again before the call reads it, and the
/// confirmation of the call covers this epoch. The call thus gets a normal answer.
#[tokio::test(start_paused = true)]
async fn a_call_at_the_barrier_is_answered_from_the_new_table_when_the_epoch_is_the_same() {
    const WAITED_MS: u64 = 1_000;
    for limit in LIMITS {
        let leader = Leader::new(limit).await;
        let call = Box::pin(acquire_lease(&leader.server, acquire("new")));
        let lease = leader
            .answer_after_a_fence(call, Fence::Serves(EPOCH), || {
                leader.clock.advance(WAITED_MS);
            })
            .await
            .unwrap();
        // The expiry counts from the end of the wait at the barrier.
        assert_eq!(lease.expires_at_ms, leader.clock.now_ms() + TTL_MS);
        let (high_water, leases) = leader.durable();
        assert_eq!(high_water, lease.ts_upper_bound);
        let ids: Vec<_> = leases.iter().map(|lease| lease.lease_id).collect();
        assert_eq!(ids, [leader.kept, lease.lease_id], "no lease is lost");

        let leader = Leader::new(limit).await;
        let request = RenewLeaseRequest {
            lease_id: leader.kept,
        };
        let call = Box::pin(renew_lease(&leader.server, request));
        let lease = leader
            .answer_after_a_fence(call, Fence::Serves(EPOCH), || {
                leader.clock.advance(WAITED_MS);
            })
            .await
            .unwrap();
        assert_eq!(lease.expires_at_ms, leader.clock.now_ms() + TTL_MS);
        let (_, leases) = leader.durable();
        assert_eq!(leases[0].expires_at_ms, lease.expires_at_ms);

        let leader = Leader::new(limit).await;
        let request = ReleaseLeaseRequest {
            lease_id: leader.kept,
        };
        let call = Box::pin(release_lease(&leader.server, request));
        leader
            .answer_after_a_fence(call, Fence::Serves(EPOCH), || {})
            .await
            .unwrap();
        assert!(leader.driver.current_leases().is_empty());
    }
}

/// A lease that ends during the wait at the barrier is over, also when the epoch is the same. The
/// fence can drop it from the table, and the refusal then says that the lease is unknown.
#[tokio::test(start_paused = true)]
async fn a_lease_that_expires_while_its_renewal_waits_at_the_barrier_is_refused() {
    for limit in LIMITS {
        let leader = Leader::new(limit).await;
        let request = RenewLeaseRequest {
            lease_id: leader.kept,
        };
        let call = Box::pin(renew_lease(&leader.server, request));
        let refusal = leader
            .answer_after_a_fence(call, Fence::Serves(EPOCH), || {
                leader.clock.set(START_MS + TTL_MS);
            })
            .await
            .unwrap_err();
        assert_eq!(refusal.code(), Code::NotFound, "{refusal}");
        let leases = leader.driver.current_leases();
        assert_eq!(leases[0].expires_at_ms, START_MS + TTL_MS, "not renewed");
    }
}
