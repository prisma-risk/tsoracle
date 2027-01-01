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

//! Runs one generated sequence against a group and checks each answer.

use proptest::sample::Index;
use tokio::task::{JoinSet, yield_now};
use tonic::{Code, Status};
use tsoracle_proto::v1::{
    AcquireLeaseRequest, GetCurrentMaxSafeRequest, GetTsRequest, ReleaseLeaseRequest,
    RenewLeaseRequest,
};
use tsoracle_server::Clock;

use crate::groups::Group;
use crate::history::History;
use crate::serving::Serving;

const WINDOW_MS: u64 = 3_000;

#[derive(Clone, Debug)]
pub enum Op {
    GetTs(u32),
    /// Requests that run at the same time.
    Burst(Vec<u32>),
    MoveClock(i64),
    MoveClockDuringBurst(Vec<u32>, i64),
    ChangeLeader,
    ChangeLeaderDuringBurst(Vec<u32>),
    Acquire {
        holder: u8,
        ttl_ms: u64,
    },
    Renew(Index),
    Release(Index),
}

/// Requests that run in the background.
#[derive(Default)]
pub struct Burst {
    tasks: JoinSet<Result<(), Status>>,
    may_lose_leader: bool,
}

impl Burst {
    fn start(server: &Serving, history: &History, counts: Vec<u32>, may_lose_leader: bool) -> Self {
        let mut tasks = JoinSet::new();
        for count in counts {
            let (mut client, history) = (server.client.clone(), history.clone());
            tasks.spawn(async move {
                let floor = history.floor();
                let response = client.get_ts(GetTsRequest { count }).await?.into_inner();
                assert_eq!(response.count, count);
                history.gave(&response, floor);
                Ok(())
            });
        }
        Burst {
            tasks,
            may_lose_leader,
        }
    }

    /// Wait for all requests. A request can fail only because its server lost the leadership.
    pub async fn join(&mut self) {
        while let Some(outcome) = self.tasks.join_next().await {
            if let Err(status) = outcome.expect("a check of the history failed") {
                let lost = matches!(status.code(), Code::FailedPrecondition | Code::Unavailable);
                assert!(self.may_lose_leader && lost, "{status}");
            }
        }
    }
}

struct Lease {
    lease_id: u64,
    ttl_ms: u64,
}

struct Run<G> {
    group: G,
    history: History,
    leases: Vec<Lease>,
    holder_epoch: u64,
}

pub async fn run_ops<G: Group>(mut group: G, ops: Vec<Op>) {
    group.leader().wait_until(true).await;
    let mut run = Run {
        history: group.shared().history.clone(),
        group,
        leases: Vec::new(),
        holder_epoch: 0,
    };
    for op in ops {
        run.step(op).await;
        run.history.quiet(run.now_ms());
        run.check_safe_point().await;
    }
    // The service still answers at the end.
    run.step(Op::ChangeLeader).await;
    run.step(Op::Burst(vec![crate::FULL_MS; 210])).await;
    run.group.stop().await;
}

impl<G: Group> Run<G> {
    fn now_ms(&self) -> u64 {
        self.group.shared().clock.now_ms()
    }

    fn move_clock(&self, by_ms: i64) {
        let now_ms = self.now_ms().saturating_add_signed(by_ms);
        self.group.shared().clock.set(now_ms);
        self.history.clock_moved(now_ms);
    }

    fn burst(&mut self, counts: Vec<u32>, may_lose_leader: bool) -> Burst {
        Burst::start(self.group.leader(), &self.history, counts, may_lose_leader)
    }

    async fn step(&mut self, op: Op) {
        match op {
            Op::GetTs(count) => self.burst(vec![count], false).join().await,
            Op::Burst(counts) => self.burst(counts, false).join().await,
            Op::MoveClock(by_ms) => self.move_clock(by_ms),
            Op::MoveClockDuringBurst(counts, by_ms) => {
                let mut burst = self.burst(counts, false);
                yield_now().await;
                self.move_clock(by_ms);
                burst.join().await;
            }
            Op::ChangeLeader => self.change_leader(Burst::default()).await,
            Op::ChangeLeaderDuringBurst(counts) => {
                let burst = self.burst(counts, true);
                yield_now().await;
                self.change_leader(burst).await;
            }
            Op::Acquire { holder, ttl_ms } => {
                self.acquire(holder, ttl_ms).await;
            }
            Op::Renew(index) if !self.leases.is_empty() => self.renew(index).await,
            Op::Release(index) if !self.leases.is_empty() => {
                let lease_id = self.leases.remove(index.index(self.leases.len())).lease_id;
                let request = ReleaseLeaseRequest { lease_id };
                let outcome = self.group.leader().client.release_lease(request).await;
                outcome.expect("a release always succeeds");
            }
            Op::Renew(_) | Op::Release(_) => {}
        }
    }

    async fn change_leader(&mut self, mut burst: Burst) {
        let before = self.history.durable();
        self.group.change_leader(&mut burst).await;
        burst.join().await;
        self.history.leader_changed(before);
    }

    async fn check_safe_point(&mut self) {
        let durable = self.history.durable();
        let response = self
            .group
            .leader()
            .client
            .get_current_max_safe(GetCurrentMaxSafeRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.max_safe_physical_ms, durable - WINDOW_MS - 1);
    }

    async fn acquire(&mut self, holder: u8, ttl_ms: u64) {
        let (now_ms, before) = (self.now_ms(), self.history.durable());
        self.holder_epoch += 1;
        let request = AcquireLeaseRequest {
            holder: vec![holder],
            holder_epoch: self.holder_epoch,
            ttl_ms,
        };
        let server = self.group.leader();
        let first_ms = now_ms.max(before + 1);
        // The last value that a lease can have here, and the status when the lease does not fit.
        let (end_ms, refusal) = match server.limit_ms {
            None => (u64::MAX, None),
            Some(limit_ms) if ttl_ms > limit_ms => (0, Some(Code::InvalidArgument)),
            Some(limit_ms) if first_ms > now_ms + limit_ms => (0, Some(Code::FailedPrecondition)),
            Some(limit_ms) => (now_ms + limit_ms, None),
        };
        match (server.client.acquire_lease(request).await, refusal) {
            (Ok(response), None) => {
                let lease = response.into_inner();
                assert_eq!(lease.ts_upper_bound, (first_ms + ttl_ms).min(end_ms));
                assert_eq!(lease.expires_at_ms, now_ms + ttl_ms);
                assert!(lease.ts_upper_bound >= lease.expires_at_ms);
                assert_eq!(self.history.durable(), lease.ts_upper_bound);
                assert!(self.leases.iter().all(|old| old.lease_id != lease.lease_id));
                self.leases.push(Lease {
                    lease_id: lease.lease_id,
                    ttl_ms,
                });
            }
            (Err(status), Some(code)) => {
                assert_eq!(status.code(), code, "{status}");
                assert_eq!(self.history.asked().max(before), self.history.asked());
                assert_eq!(self.history.durable(), before, "a refusal moves nothing");
            }
            (outcome, _) => panic!("expected {refusal:?}, got {outcome:?}"),
        }
    }

    async fn renew(&mut self, index: Index) {
        let lease = &self.leases[index.index(self.leases.len())];
        let (lease_id, ttl_ms) = (lease.lease_id, lease.ttl_ms);
        let (now_ms, before) = (self.now_ms(), self.history.durable());
        let server = self.group.leader();
        let fits = server.limit_ms.is_none_or(|limit_ms| ttl_ms <= limit_ms);
        let request = RenewLeaseRequest { lease_id };
        match server.client.renew_lease(request).await {
            Ok(response) => {
                assert!(fits, "a lease with a TTL of {ttl_ms} ms is above the limit");
                let lease = response.into_inner();
                assert_eq!(lease.expires_at_ms, now_ms + ttl_ms);
                assert_eq!(lease.ts_upper_bound, before.max(now_ms + ttl_ms));
                assert_eq!(self.history.durable(), lease.ts_upper_bound);
            }
            // The lease expired, or its holder has a later generation, or its TTL does not fit.
            Err(status) => {
                let refused = matches!(status.code(), Code::FailedPrecondition | Code::NotFound);
                assert!(refused, "{status}");
                assert_eq!(self.history.durable(), before, "a refusal moves nothing");
            }
        }
    }
}
