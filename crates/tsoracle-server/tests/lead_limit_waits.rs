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

//! Lease calls that wait for another call, for a fence or for a quorum, with and without a
//! timestamp lead limit. Each decision and each expiry must come from after the wait.
//!
//! The runtime has one thread, so a request runs only when its test polls it. The time of the
//! runtime is paused, so no limit of the server depends on the speed of the host.

mod lead_limit_support;

use std::sync::Arc;
use std::task::Poll;

use futures::poll;
use tonic::{Code, Status};
use tsoracle_core::LeaseRecord;
use tsoracle_proto::v1::{AcquireLeaseResponse, LeaderHintLookup, decode_leader_hint};
use tsoracle_server::Clock;
use tsoracle_server::test_fakes::MockClock;

use lead_limit_support::{
    Call, Durable, Node, START_MS, assert_refused_as_not_leader, assert_refused_by_limit,
    run_to_its_answer, run_until_it_waits,
};

const LIMIT_MS: u64 = 5_000;
const LIMITS: [Option<u64>; 2] = [None, Some(LIMIT_MS)];
const TTL_MS: u64 = 5_000;

#[tokio::test(start_paused = true)]
async fn a_new_lease_cannot_use_a_cancelled_windows_bound_above_the_limit() {
    let durable = Durable::new(0);
    let clock = Arc::new(MockClock::new(START_MS));
    let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    node.lead(1).await;

    clock.advance(10_000);
    durable.close_gate();
    durable.apply_before_gate(true);
    let mut extension = node.get_ts_call(1);
    run_until_it_waits(&mut extension).await;
    let high_water = durable.high_water();
    assert!(high_water > START_MS + LIMIT_MS);
    drop(extension);
    durable.open_gate();

    clock.set(START_MS);
    let refusal = node.acquire("new", 1, TTL_MS).await.unwrap_err();
    assert_refused_by_limit(&refusal, Code::FailedPrecondition, LIMIT_MS);
    assert_eq!(durable.high_water(), high_water);
    assert!(durable.leases().is_empty());

    let writes = durable.writes();
    let retry = node.acquire("new", 1, TTL_MS).await.unwrap_err();
    assert_refused_by_limit(&retry, Code::FailedPrecondition, LIMIT_MS);
    assert_eq!(durable.writes(), writes);

    clock.set(high_water + 1 - LIMIT_MS);
    let lease = node.acquire("new", 1, TTL_MS).await.unwrap();
    assert_eq!(lease.ts_upper_bound, high_water + 1);
    node.stop().await;
}

/// A leader with one lease, for the holder "kept" in generation 1.
struct Leader {
    durable: Arc<Durable>,
    clock: Arc<MockClock>,
    node: Node,
    kept: AcquireLeaseResponse,
}

impl Leader {
    async fn new(limit: Option<u64>) -> Self {
        let durable = Durable::new(0);
        let clock = Arc::new(MockClock::new(START_MS));
        let mut node = Node::new(&durable, clock.clone(), limit);
        node.lead(1).await;
        let kept = node.acquire("kept", 1, TTL_MS).await.unwrap();
        assert_eq!(kept.expires_at_ms, START_MS + TTL_MS);
        // The next lease has a higher bound, which must fit the limit too.
        clock.advance(10);
        Leader {
            durable,
            clock,
            node,
            kept,
        }
    }

    /// Start an acquire of another holder that stays in its durable write, and hold the slot.
    async fn hold_the_slot(&mut self, peer: &str) -> Call<AcquireLeaseResponse> {
        self.durable.close_gate();
        let writes = self.durable.writes();
        let mut peer = self.node.acquire_call(peer, 1, TTL_MS);
        run_until_it_waits(&mut peer).await;
        assert_eq!(self.durable.writes(), writes + 1);
        peer
    }

    /// Let the peer end, which gives the slot to the next call.
    async fn release_the_slot(&mut self, mut peer: Call<AcquireLeaseResponse>) {
        self.durable.open_gate();
        run_to_its_answer(&mut peer)
            .await
            .expect("the peer gets its lease");
    }

    /// Check that the service keeps exactly this expiry for the lease, in the durable state and in
    /// the state that it serves from.
    async fn assert_kept(&mut self, holder: &str, lease_id: u64, expires_at_ms: u64) {
        let durable = self.durable.lease(lease_id).expect("the lease is durable");
        assert_eq!(durable.expires_at_ms, expires_at_ms);
        // The same request again returns the live lease.
        let served = self.node.acquire(holder, 1, TTL_MS).await.unwrap();
        assert_eq!(
            (served.lease_id, served.expires_at_ms),
            (lease_id, expires_at_ms)
        );
    }
}

fn assert_refused_as_expired(status: &Status) {
    assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
    assert!(status.message().contains("expired"), "{status}");
    assert!(
        matches!(decode_leader_hint(status), LeaderHintLookup::Absent),
        "the node still leads: {status:?}"
    );
}

// ---------------------------------------------------------------------------
// The clock moves while a call waits for the slot
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_lease_that_expires_while_its_renewal_waits_is_refused() {
    for limit in LIMITS {
        for after_expiry_ms in [0, 1, 60_000] {
            let mut leader = Leader::new(limit).await;
            let peer = leader.hold_the_slot("peer").await;
            let mut renewal = leader.node.renew_call(leader.kept.lease_id);
            run_until_it_waits(&mut renewal).await;

            leader
                .clock
                .set(leader.kept.expires_at_ms + after_expiry_ms);
            leader.release_the_slot(peer).await;
            let before = (leader.durable.high_water(), leader.durable.leases());
            let writes = leader.durable.writes();
            let refusal = run_to_its_answer(&mut renewal).await.unwrap_err();
            assert_refused_as_expired(&refusal);
            assert_eq!(leader.durable.writes(), writes);
            let after = (leader.durable.high_water(), leader.durable.leases());
            assert_eq!(after, before, "limit {limit:?}: a refusal changes nothing");
            leader.node.stop().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_acquire_does_not_return_a_lease_that_expired_while_it_waited() {
    for limit in LIMITS {
        let mut leader = Leader::new(limit).await;
        let peer = leader.hold_the_slot("peer").await;
        // One millisecond before its end the lease is live, and the call returns it.
        let mut again = leader.node.acquire_call("kept", 1, TTL_MS);
        run_until_it_waits(&mut again).await;
        leader.clock.set(leader.kept.expires_at_ms - 1);
        leader.release_the_slot(peer).await;
        let live = run_to_its_answer(&mut again).await.unwrap();
        assert_eq!(live, leader.kept);

        // The next call waits for a second peer, and the lease ends.
        let peer = leader.hold_the_slot("second peer").await;
        let mut again = leader.node.acquire_call("kept", 1, TTL_MS);
        run_until_it_waits(&mut again).await;
        leader.clock.set(leader.kept.expires_at_ms + 10);
        leader.release_the_slot(peer).await;
        let fresh = run_to_its_answer(&mut again).await.unwrap();
        assert_ne!(fresh.lease_id, leader.kept.lease_id, "limit {limit:?}");
        let expires_at_ms = leader.clock.now_ms() + TTL_MS;
        assert_eq!(fresh.expires_at_ms, expires_at_ms);
        leader
            .assert_kept("kept", fresh.lease_id, expires_at_ms)
            .await;
        leader.node.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_expiry_of_a_lease_counts_from_the_end_of_its_wait() {
    for limit in LIMITS {
        for waited_ms in [1, 1_000, TTL_MS - 11] {
            // An acquire of a new holder.
            let mut leader = Leader::new(limit).await;
            let peer = leader.hold_the_slot("peer").await;
            let mut acquire = leader.node.acquire_call("new", 1, TTL_MS);
            run_until_it_waits(&mut acquire).await;
            leader.clock.advance(waited_ms);
            leader.release_the_slot(peer).await;
            let lease = run_to_its_answer(&mut acquire).await.unwrap();
            // The limit is as long as the TTL, so this value is also the clock plus the limit.
            let expires_at_ms = leader.clock.now_ms() + TTL_MS;
            assert_eq!(lease.expires_at_ms, expires_at_ms, "limit {limit:?}");
            assert!(lease.ts_upper_bound >= lease.expires_at_ms);
            leader
                .assert_kept("new", lease.lease_id, expires_at_ms)
                .await;
            leader.node.stop().await;

            // A renewal.
            let mut leader = Leader::new(limit).await;
            let peer = leader.hold_the_slot("peer").await;
            let mut renewal = leader.node.renew_call(leader.kept.lease_id);
            run_until_it_waits(&mut renewal).await;
            leader.clock.advance(waited_ms);
            leader.release_the_slot(peer).await;
            let lease = run_to_its_answer(&mut renewal).await.unwrap();
            let expires_at_ms = leader.clock.now_ms() + TTL_MS;
            assert_eq!(lease.expires_at_ms, expires_at_ms, "limit {limit:?}");
            assert!(lease.ts_upper_bound >= lease.expires_at_ms);
            let lease_id = leader.kept.lease_id;
            leader.assert_kept("kept", lease_id, expires_at_ms).await;
            leader.node.stop().await;
        }
    }
}

/// A clock that steps back makes the expiry earlier. The holder gets that earlier value, so it does
/// not use the lease for longer than the service counts it.
#[tokio::test(start_paused = true)]
async fn a_renewal_after_the_clock_went_back_returns_the_expiry_that_the_service_keeps() {
    for limit in LIMITS {
        let mut leader = Leader::new(limit).await;
        let peer = leader.hold_the_slot("peer").await;
        let mut renewal = leader.node.renew_call(leader.kept.lease_id);
        run_until_it_waits(&mut renewal).await;
        leader.clock.set(START_MS - 3_000);
        leader.release_the_slot(peer).await;
        let lease = run_to_its_answer(&mut renewal).await.unwrap();
        let expires_at_ms = START_MS - 3_000 + TTL_MS;
        assert_eq!(lease.expires_at_ms, expires_at_ms, "limit {limit:?}");
        let lease_id = leader.kept.lease_id;
        leader.assert_kept("kept", lease_id, expires_at_ms).await;
        leader.node.stop().await;
    }
}

/// A small generator with a fixed start, so each run has the same steps.
struct Steps(u64);

impl Steps {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }
}

enum LeaseCall {
    Acquire(Call<AcquireLeaseResponse>),
    Renew(u64, Call<tsoracle_proto::v1::RenewLeaseResponse>),
}

/// Holders acquire and renew at the same time, while the clock moves and the durable writes stop
/// and go on. No answer has an expiry above the clock plus the limit, or later than the one that
/// the service keeps.
#[tokio::test(start_paused = true)]
async fn no_holder_sees_an_expiry_that_is_later_than_the_one_that_the_service_keeps() {
    const HOLDERS: u64 = 6;
    for limit in LIMITS {
        let (mut granted, mut renewed) = (0, 0);
        for seed in 1..=40u64 {
            let mut steps = Steps(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let durable = Durable::new(0);
            let clock = Arc::new(MockClock::new(START_MS));
            let mut node = Node::new(&durable, clock.clone(), limit);
            node.lead(1).await;
            let mut calls: Vec<LeaseCall> = Vec::new();
            let mut leases: Vec<u64> = Vec::new();
            for _ in 0..400 {
                match steps.below(8) {
                    0 if calls.len() < 12 => {
                        let holder = format!("holder-{}", steps.below(HOLDERS));
                        let generation = 1 + steps.below(4);
                        calls.push(LeaseCall::Acquire(
                            node.acquire_call(&holder, generation, TTL_MS),
                        ));
                    }
                    1 if calls.len() < 12 && !leases.is_empty() => {
                        let lease_id = leases[steps.below(leases.len() as u64) as usize];
                        calls.push(LeaseCall::Renew(lease_id, node.renew_call(lease_id)));
                    }
                    2 => clock.advance(steps.below(1_500)),
                    3 => durable.close_gate(),
                    4 => durable.open_gate(),
                    _ => tokio::task::yield_now().await,
                }
                if calls.is_empty() {
                    continue;
                }
                let index = steps.below(calls.len() as u64) as usize;
                let answer = match &mut calls[index] {
                    LeaseCall::Acquire(call) => poll!(call.as_mut()).map(|answer| {
                        answer.map(|lease| {
                            leases.push(lease.lease_id);
                            granted += 1;
                            (lease.lease_id, lease.expires_at_ms)
                        })
                    }),
                    LeaseCall::Renew(lease_id, call) => poll!(call.as_mut()).map(|answer| {
                        answer.map(|lease| {
                            renewed += 1;
                            (*lease_id, lease.expires_at_ms)
                        })
                    }),
                };
                let Poll::Ready(answer) = answer else {
                    continue;
                };
                drop(calls.swap_remove(index));
                match answer {
                    Ok((lease_id, expires_at_ms)) => {
                        assert!(
                            expires_at_ms <= clock.now_ms() + LIMIT_MS,
                            "seed {seed}, limit {limit:?}: the expiry {expires_at_ms} is too far"
                        );
                        let kept = durable.lease(lease_id).expect("the lease is durable");
                        assert!(
                            expires_at_ms <= kept.expires_at_ms,
                            "seed {seed}, limit {limit:?}: {expires_at_ms} is later than {kept:?}"
                        );
                    }
                    Err(status) => {
                        // The service forgets an expired lease at the next change of a lease.
                        let codes = [Code::FailedPrecondition, Code::NotFound];
                        assert!(codes.contains(&status.code()), "{status}");
                        assert!(
                            matches!(decode_leader_hint(&status), LeaderHintLookup::Absent),
                            "the node leads during the whole run: {status:?}"
                        );
                    }
                }
            }
            durable.open_gate();
            drop(calls);
            node.stop().await;
        }
        assert!(
            granted > 200 && renewed > 200,
            "limit {limit:?}: the load is too small, {granted} grants and {renewed} renewals"
        );
    }
}

// ---------------------------------------------------------------------------
// A fence
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Kind {
    Acquire,
    Renew,
    Release,
}

/// Start one lease call. The answer is only of interest for its status.
fn lease_call(node: &Node, kind: Kind, lease_id: u64) -> Call<()> {
    match kind {
        Kind::Acquire => {
            let call = node.acquire_call("new", 1, TTL_MS);
            Box::pin(async move { call.await.map(drop) })
        }
        Kind::Renew => {
            let call = node.renew_call(lease_id);
            Box::pin(async move { call.await.map(drop) })
        }
        Kind::Release => {
            let call = node.release_call(lease_id);
            Box::pin(async move { call.await.map(drop) })
        }
    }
}

/// The refusal comes while the fence still runs, and it is the same for a fence of a later epoch
/// and for one of the same epoch.
#[tokio::test(start_paused = true)]
async fn a_lease_call_behind_a_fence_is_refused_and_does_not_wait_for_the_fence() {
    for limit in LIMITS {
        for epoch in [1, 2] {
            for kind in [Kind::Acquire, Kind::Renew, Kind::Release] {
                let case = format!("limit {limit:?}, epoch {epoch}, {kind:?}");
                let mut leader = Leader::new(limit).await;
                let lease_id = leader.kept.lease_id;
                let mut peer = leader.hold_the_slot("peer").await;
                let mut call = lease_call(&leader.node, kind, lease_id);
                run_until_it_waits(&mut call).await;

                leader.node.elect(epoch);
                leader.node.wait_until_not_serving().await;
                // The peer ends, and the write of the fence waits at the gate.
                let writes = leader.durable.writes();
                leader.durable.admit_waiting_writes();
                let refusal = run_to_its_answer(&mut peer).await.unwrap_err();
                assert_refused_as_not_leader(&refusal);
                while leader.durable.writes() == writes {
                    tokio::task::yield_now().await;
                }
                let before = (leader.durable.high_water(), leader.durable.leases());

                let Poll::Ready(answer) = poll!(call.as_mut()) else {
                    panic!("{case}: the call waits for the fence");
                };
                assert_refused_as_not_leader(&answer.expect_err(&case));
                let after = (leader.durable.high_water(), leader.durable.leases());
                assert_eq!(after, before, "{case}: a refusal changes nothing");

                // The lease of the other holder is still there after the fence.
                leader.durable.open_gate();
                leader.node.wait_until_leading(epoch).await;
                let renewed = leader.node.renew(lease_id).await.expect(&case);
                assert_eq!(renewed.expires_at_ms, leader.clock.now_ms() + TTL_MS);
                leader.node.stop().await;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// No quorum
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_ttl_above_the_limit_is_refused_at_once_without_a_quorum() {
    let mut leader = Leader::new(Some(LIMIT_MS)).await;
    let state = |durable: &Durable| -> (u64, Vec<LeaseRecord>, u64) {
        (durable.high_water(), durable.leases(), durable.writes())
    };
    let before = state(&leader.durable);
    leader.durable.set_quorum(false);

    let started = tokio::time::Instant::now();
    for (holder, generation) in [("new", 1), ("kept", 1), ("kept", 2)] {
        let mut call = leader.node.acquire_call(holder, generation, LIMIT_MS + 1);
        let Poll::Ready(answer) = poll!(call.as_mut()) else {
            panic!("the refusal must not wait for a quorum");
        };
        assert_refused_by_limit(&answer.unwrap_err(), Code::InvalidArgument, LIMIT_MS);
    }
    assert_eq!(started.elapsed(), std::time::Duration::ZERO);

    // A lease that fits needs the quorum. This shows that there is none.
    let refusal = leader.node.acquire("new", 1, LIMIT_MS).await.unwrap_err();
    assert_refused_as_not_leader(&refusal);
    assert!(started.elapsed() > std::time::Duration::ZERO);
    assert_eq!(state(&leader.durable), before, "a refusal changes nothing");

    leader.durable.set_quorum(true);
    leader.clock.advance(TTL_MS);
    leader
        .node
        .acquire("new", 1, LIMIT_MS)
        .await
        .expect("the node never stopped to lead");
    leader.node.stop().await;
}
