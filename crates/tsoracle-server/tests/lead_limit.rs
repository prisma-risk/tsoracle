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

//! The timestamp lead limit through the public API: leader changes, a clock
//! that is behind, and leases.

use std::sync::Arc;
use std::time::Duration;

use tonic::Code;
use tonic::transport::Channel;
use tsoracle_core::{Epoch, LEAD_LIMIT_STEP_MS};
use tsoracle_proto::v1::{AcquireLeaseRequest, GetTsRequest, tso_service_client::TsoServiceClient};
use tsoracle_server::test_fakes::{InMemoryDriver, MockClock};
use tsoracle_server::test_support::{BootedServer, boot_leader_server};
use tsoracle_server::{Clock, LeadLimitError, Server};

const START_MS: u64 = 1_000_000;
const LIMIT_MS: u64 = 5_000;
const LEASE_TTL_MS: u64 = 5_000;
const LOGICAL_BITS: u32 = 18;

struct Oracle {
    driver: Arc<InMemoryDriver>,
    clock: Arc<MockClock>,
    booted: BootedServer,
    client: TsoServiceClient<Channel>,
    epoch: u128,
    last_ts: u64,
}

impl Oracle {
    async fn boot(limit: Option<Duration>) -> Self {
        let driver = Arc::new(InMemoryDriver::new());
        let clock = Arc::new(MockClock::new(START_MS));
        let mut builder = Server::builder()
            .consensus_driver(driver.clone())
            .clock(clock.clone());
        if let Some(limit) = limit {
            builder = builder.timestamp_lead_limit(limit).unwrap();
        }
        let server = builder.build().unwrap();
        let (booted, client) = boot_leader_server(server, || driver.become_leader(Epoch(1))).await;
        Oracle {
            driver,
            clock,
            booted,
            client,
            epoch: 1,
            last_ts: 0,
        }
    }

    /// Move leadership to the next epoch and get one timestamp from it.
    async fn change_leader(&mut self) -> u64 {
        self.epoch += 1;
        self.driver.become_leader(Epoch(self.epoch));
        self.get_ts().await
    }

    /// Get one timestamp from the current epoch, and return its physical part.
    async fn get_ts(&mut self) -> u64 {
        loop {
            let response = match self.client.get_ts(GetTsRequest { count: 1 }).await {
                Ok(response) => response.into_inner(),
                Err(status) if status.message() == "not leader" => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(status) => panic!("the lead limit must not stop the service: {status}"),
            };
            let ts = response.physical_ms << LOGICAL_BITS | u64::from(response.logical_start);
            assert!(
                ts > self.last_ts,
                "a timestamp went back or was given twice"
            );
            self.last_ts = ts;
            if Epoch::from_wire(response.epoch_hi, response.epoch_lo) == Epoch(self.epoch) {
                return response.physical_ms;
            }
        }
    }

    async fn acquire(&mut self, holder_epoch: u64, ttl_ms: u64) -> Result<u64, tonic::Status> {
        self.client
            .acquire_lease(AcquireLeaseRequest {
                holder: b"holder".to_vec(),
                holder_epoch,
                ttl_ms,
            })
            .await
            .map(|response| response.into_inner().ts_upper_bound)
    }

    /// Acquire a lease, and move the clock 1 ms after each refusal. Returns the
    /// number of refusals.
    async fn acquire_with_retry(&mut self, holder_epoch: u64) -> u32 {
        for refusals in 0..1_000 {
            match self.acquire(holder_epoch, LEASE_TTL_MS).await {
                Ok(bound) => {
                    assert!(bound >= self.clock.now_ms() + LEASE_TTL_MS);
                    return refusals;
                }
                Err(status) => {
                    assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
                    self.clock.advance(1);
                }
            }
        }
        panic!("the lease is never granted");
    }

    fn lead_ms(&self) -> i64 {
        self.driver.current_high_water() as i64 - self.clock.now_ms() as i64
    }
}

struct Run {
    max_lead_ms: i64,
    final_lead_ms: i64,
    refused_acquires: u32,
}

/// Change the leader once per second for one minute. With `leases`, a new
/// holder generation also gets a lease from each leader.
async fn one_change_each_second(limit: Option<Duration>, leases: bool) -> Run {
    let mut oracle = Oracle::boot(limit).await;
    let mut max_lead_ms = oracle.lead_ms();
    let mut refused_acquires = 0;
    for change in 1..=60u64 {
        oracle.clock.set(START_MS + change * 1_000);
        oracle.change_leader().await;
        max_lead_ms = max_lead_ms.max(oracle.lead_ms());
        if leases {
            refused_acquires += oracle.acquire_with_retry(change).await;
        }
        max_lead_ms = max_lead_ms.max(oracle.lead_ms());
    }
    let final_lead_ms = oracle.lead_ms();
    oracle.booted.shutdown().await.unwrap();
    println!(
        "limit={limit:?} leases={leases}: max lead {max_lead_ms} ms, final lead {final_lead_ms} ms, refused acquires {refused_acquires}"
    );
    Run {
        max_lead_ms,
        final_lead_ms,
        refused_acquires,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leader_change_each_second_keeps_the_lead_below_the_limit() {
    let limit = Some(Duration::from_millis(LIMIT_MS));
    let bound = (LIMIT_MS + LEAD_LIMIT_STEP_MS + 1) as i64;

    let free = one_change_each_second(None, false).await;
    let limited = one_change_each_second(limit, false).await;
    assert_eq!(free.max_lead_ms, limited.max_lead_ms);
    assert!(limited.max_lead_ms <= bound);

    let free = one_change_each_second(None, true).await;
    let limited = one_change_each_second(limit, true).await;
    assert!(free.final_lead_ms > 60 * LEASE_TTL_MS as i64 / 2);
    assert_eq!(free.refused_acquires, 0);
    assert!(limited.max_lead_ms <= bound, "{}", limited.max_lead_ms);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leader_with_a_clock_that_is_behind_serves_in_small_steps() {
    let mut oracle = Oracle::boot(Some(Duration::from_millis(LIMIT_MS))).await;
    oracle.clock.set(START_MS - 60_000);
    for _ in 0..10 {
        let before = oracle.driver.current_high_water();
        let physical_ms = oracle.change_leader().await;
        assert_eq!(physical_ms, before + 1);
        assert_eq!(
            oracle.driver.current_high_water(),
            before + 1 + LEAD_LIMIT_STEP_MS
        );
    }

    oracle.clock.set(START_MS + 60_000);
    assert_eq!(oracle.get_ts().await, START_MS + 60_000);
    assert_eq!(oracle.lead_ms(), 3_000);
    oracle.booted.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_above_the_limit_is_refused_and_moves_nothing() {
    let mut oracle = Oracle::boot(Some(Duration::from_millis(LIMIT_MS))).await;
    let before = oracle.driver.current_high_water();

    let status = oracle.acquire(1, LIMIT_MS + 1).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("5000 ms"), "{status}");
    assert_eq!(oracle.driver.current_high_water(), before);

    let bound = oracle.acquire(1, LIMIT_MS).await.unwrap();
    assert_eq!(bound, START_MS + LIMIT_MS);

    // The high-water is at the limit, so the next grant waits for the clock.
    let status = oracle.acquire(2, LIMIT_MS).await.unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status.message().contains("5000 ms"), "{status}");
    assert_eq!(oracle.driver.current_high_water(), bound);
    oracle.clock.advance(1);
    assert_eq!(oracle.acquire(2, LIMIT_MS).await.unwrap(), bound + 1);
    oracle.booted.shutdown().await.unwrap();
}

#[test]
fn a_limit_below_the_window_is_refused() {
    let result = Server::builder()
        .window_ahead(Duration::from_secs(3))
        .timestamp_lead_limit(Duration::from_millis(2_999));
    assert_eq!(
        result.err(),
        Some(LeadLimitError::BelowWindowAhead {
            limit: Duration::from_millis(2_999),
            window_ahead: Duration::from_secs(3),
        })
    );
}
