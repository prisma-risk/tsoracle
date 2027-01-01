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

//! The rules of the timestamp lead limit that a client can see: a clock that is behind or ahead,
//! leader changes, leases, the safe points, sequences, and a group with mixed settings.

mod lead_limit_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::future::join_all;
use futures::poll;
use tonic::Code;
use tsoracle_driver_file::FileDriver;
use tsoracle_proto::v1::{
    GetSeqBatchRequest, GetSeqRequest, GetTsRequest, SeqRequestEntry,
    tso_service_client::TsoServiceClient,
};
use tsoracle_server::test_fakes::MockClock;
use tsoracle_server::{Clock, LeadLimitError, Server, ServingState};

use lead_limit_support::{
    Durable, FAILOVER_MS, FULL_MS, Node, START_MS, STEP_MS, WINDOW_MS, acquire_request,
    assert_refused_by_limit,
};

const LIMIT_MS: u64 = 5_000;
/// A lease of this length is possible only without the limit.
const LONG_TTL_MS: u64 = 20_000;

fn clock_at(now_ms: u64) -> Arc<MockClock> {
    Arc::new(MockClock::new(now_ms))
}

// ---------------------------------------------------------------------------
// The clock is behind or ahead
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_service_answers_while_the_clock_is_behind_the_high_water() {
    for behind_ms in [LIMIT_MS + 1_000, 60_000] {
        let durable = Durable::new(START_MS);
        let clock = clock_at(START_MS - behind_ms);
        let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
        node.lead(1).await;
        assert_eq!(durable.high_water(), START_MS + 1 + STEP_MS);

        let mut last = START_MS;
        // Each request takes one full millisecond, so this uses ten steps.
        for _ in 0..10 * (STEP_MS + 1) {
            let physical_ms = node.get_ts(FULL_MS).await.expect("must answer").physical_ms;
            assert_eq!(physical_ms, last + 1, "no gap and no step back");
            last = physical_ms;
        }
        // The fence is the first step, and nine extensions give the other nine.
        assert_eq!(durable.writes(), 10);
        assert_eq!(durable.high_water(), START_MS + 10 * (STEP_MS + 1));
        node.stop().await;
    }
}

#[tokio::test]
async fn a_clock_that_was_ahead_and_is_correct_again_does_not_stop_the_service() {
    const AHEAD_MS: u64 = 60_000;
    let durable = Durable::new(0);
    let clock = clock_at(START_MS);
    let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    node.lead(1).await;
    assert_eq!(node.physical_ms().await, START_MS);

    clock.set(START_MS + AHEAD_MS);
    assert_eq!(node.physical_ms().await, START_MS + AHEAD_MS);
    assert_eq!(durable.high_water(), START_MS + AHEAD_MS + WINDOW_MS);

    // The clock is correct again. The rest of the long window is used first.
    clock.set(START_MS + 10);
    let mut last = START_MS + AHEAD_MS;
    while last < START_MS + AHEAD_MS + WINDOW_MS {
        let physical_ms = node.get_ts(FULL_MS).await.expect("must answer").physical_ms;
        assert_eq!(physical_ms, last + 1);
        last = physical_ms;
    }
    let status = node.acquire("a", 1, LIMIT_MS).await.unwrap_err();
    assert_refused_by_limit(&status, Code::FailedPrecondition, LIMIT_MS);

    // Then each window is a small step.
    let high_water = durable.high_water();
    assert_eq!(node.physical_ms().await, high_water + 1);
    assert_eq!(durable.high_water(), high_water + 1 + STEP_MS);

    // The clock passes the high-water, and the windows and the leases are normal again.
    let now_ms = START_MS + AHEAD_MS + 2 * WINDOW_MS;
    clock.set(now_ms);
    assert_eq!(node.physical_ms().await, now_ms);
    assert_eq!(durable.high_water(), now_ms + WINDOW_MS);
    let lease = node.acquire("a", 1, LIMIT_MS).await.unwrap();
    assert_eq!(lease.ts_upper_bound, now_ms + LIMIT_MS);
    assert_eq!(lease.expires_at_ms, now_ms + LIMIT_MS);
    node.stop().await;
}

#[tokio::test]
async fn leader_changes_above_the_limit_add_one_step_and_the_lead_shrinks_with_the_clock() {
    let durable = Durable::new(START_MS + 30_000);
    let clock = clock_at(START_MS);
    let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    for change in 1..=20u64 {
        node.lead(u128::from(change)).await;
        assert_eq!(
            durable.high_water(),
            START_MS + 30_000 + change * (1 + STEP_MS),
            "change {change}"
        );
    }

    // The clock catches up until the high-water is again below the limit.
    let high_water = durable.high_water();
    clock.set(high_water - 2_000);
    node.lead(21).await;
    assert_eq!(
        durable.high_water(),
        high_water + 1 + FAILOVER_MS,
        "a normal fence"
    );
    assert!(durable.high_water() <= clock.now_ms() + LIMIT_MS);
    let lease = node.acquire("a", 1, LIMIT_MS).await.unwrap();
    assert_eq!(lease.expires_at_ms, clock.now_ms() + LIMIT_MS);
    assert_eq!(lease.ts_upper_bound, clock.now_ms() + LIMIT_MS);
    node.stop().await;
}

#[tokio::test]
async fn a_limit_equal_to_the_window_keeps_full_windows_and_short_leases() {
    let durable = Durable::new(0);
    let clock = clock_at(START_MS);
    let mut node = Node::with(&durable, clock.clone(), Some(WINDOW_MS), |builder| {
        builder.lease_ttl_floor(Duration::from_millis(1_000))
    });
    node.lead(1).await;
    assert_eq!(durable.high_water(), START_MS + FAILOVER_MS);

    // Windows that start at the clock have the full length.
    for window in 1..=5u64 {
        let now_ms = START_MS + window * 10_000;
        clock.set(now_ms);
        assert_eq!(node.physical_ms().await, now_ms);
        assert_eq!(durable.high_water(), now_ms + WINDOW_MS);
    }
    // The high-water is at the limit. The limit holds for the longest lease that it permits.
    let now_ms = clock.now_ms();
    let status = node.acquire("a", 1, WINDOW_MS + 1).await.unwrap_err();
    assert_refused_by_limit(&status, Code::InvalidArgument, WINDOW_MS);
    let status = node.acquire("a", 1, WINDOW_MS).await.unwrap_err();
    assert_refused_by_limit(&status, Code::FailedPrecondition, WINDOW_MS);
    clock.advance(1);
    let lease = node.acquire("a", 1, WINDOW_MS).await.unwrap();
    assert_eq!(lease.ts_upper_bound, now_ms + 1 + WINDOW_MS);
    assert_eq!(durable.high_water(), now_ms + 1 + WINDOW_MS);
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_callers_that_use_whole_steps_get_all_their_timestamps() {
    const CALLERS: u64 = 512;
    const CALLS: u64 = 20;
    let durable = Durable::new(START_MS);
    let mut node = Node::new(&durable, clock_at(START_MS - 60_000), Some(LIMIT_MS));
    node.lead(1).await;

    let callers = (0..CALLERS).map(|_| {
        let mut client = node.client.clone();
        tokio::spawn(async move {
            let mut given = Vec::new();
            for _ in 0..CALLS {
                let response = client.get_ts(GetTsRequest { count: FULL_MS }).await;
                given.push(response.expect("the limit must not stop the service"));
            }
            let given = given
                .into_iter()
                .map(|given| given.into_inner().physical_ms);
            given.collect::<Vec<_>>()
        })
    });
    let mut given = Vec::new();
    for caller in join_all(callers).await {
        let physical = caller.unwrap();
        assert!(physical.is_sorted_by(|earlier, later| earlier < later));
        given.extend(physical);
    }
    given.sort_unstable();
    let expected: Vec<u64> = (1..=CALLERS * CALLS)
        .map(|index| START_MS + index)
        .collect();
    assert_eq!(given, expected, "each millisecond is given once");
    node.stop().await;
}

// ---------------------------------------------------------------------------
// Leases
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_acquire_with_a_ttl_above_the_limit_changes_nothing() {
    let durable = Durable::new(0);
    let clock = clock_at(START_MS);
    let mut free = Node::new(&durable, clock.clone(), None);
    free.lead(1).await;
    free.acquire("old", 7, LONG_TTL_MS).await.unwrap();
    free.follow().await;

    let mut limited = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    limited.lead(2).await;
    let before = (durable.high_water(), durable.leases(), durable.writes());
    // A new holder, the same request for the live lease, and the next generation of its holder.
    for (holder, holder_epoch, ttl_ms) in [
        ("new", 1, LIMIT_MS + 1),
        ("old", 7, LONG_TTL_MS),
        ("old", 8, LONG_TTL_MS),
    ] {
        let status = limited.acquire(holder, holder_epoch, ttl_ms).await;
        assert_refused_by_limit(&status.unwrap_err(), Code::InvalidArgument, LIMIT_MS);
        let after = (durable.high_water(), durable.leases(), durable.writes());
        assert_eq!(after, before);
    }

    // The same for a live lease that the limited leader granted.
    clock.advance(LONG_TTL_MS);
    limited.acquire("short", 1, LIMIT_MS).await.unwrap();
    let before = (durable.high_water(), durable.leases(), durable.writes());
    let status = limited.acquire("short", 1, LIMIT_MS + 1).await.unwrap_err();
    assert_refused_by_limit(&status, Code::InvalidArgument, LIMIT_MS);
    let after = (durable.high_water(), durable.leases(), durable.writes());
    assert_eq!(after, before);
    free.stop().await;
    limited.stop().await;
}

#[tokio::test]
async fn a_lease_as_long_as_the_limit_has_a_bound_at_or_above_its_expiry() {
    let durable = Durable::new(0);
    let clock = clock_at(START_MS);
    let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    node.lead(1).await;
    for generation in 1..=20 {
        clock.advance(1_000);
        let lease = node.acquire("a", generation, LIMIT_MS).await.unwrap();
        assert_eq!(lease.expires_at_ms, clock.now_ms() + LIMIT_MS);
        assert_eq!(lease.ts_upper_bound, clock.now_ms() + LIMIT_MS);
        assert_eq!(durable.high_water(), lease.ts_upper_bound);
        assert_eq!(durable.leases().last().unwrap().lease_id, lease.lease_id);
    }
    node.stop().await;
}

#[tokio::test]
async fn refused_acquires_do_not_move_the_high_water_and_one_is_granted_when_the_clock_moved() {
    let durable = Durable::new(START_MS + 60_000);
    let clock = clock_at(START_MS);
    let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    node.lead(1).await;
    let high_water = durable.high_water();
    assert_eq!(high_water, START_MS + 60_000 + 1 + STEP_MS);
    let writes = durable.writes();
    for attempt in 0..200 {
        let status = node.acquire("a", attempt, LIMIT_MS).await.unwrap_err();
        assert_refused_by_limit(&status, Code::FailedPrecondition, LIMIT_MS);
    }
    // The last refused value of the clock: the first value of the lease is 1 ms above the limit.
    clock.set(high_water - LIMIT_MS);
    let status = node.acquire("a", 1, LIMIT_MS).await.unwrap_err();
    assert_refused_by_limit(&status, Code::FailedPrecondition, LIMIT_MS);
    assert_eq!(durable.high_water(), high_water);
    assert_eq!(durable.writes(), writes);
    assert!(durable.leases().is_empty());

    clock.advance(1);
    let lease = node.acquire("a", 1, LIMIT_MS).await.unwrap();
    assert_eq!(lease.ts_upper_bound, high_water + 1);
    assert_eq!(lease.expires_at_ms, clock.now_ms() + LIMIT_MS);
    assert_eq!(durable.high_water(), high_water + 1);
    node.stop().await;
}

#[tokio::test]
async fn an_acquire_that_waited_for_a_peer_uses_the_clock_after_the_wait() {
    let durable = Durable::new(0);
    let clock = clock_at(START_MS);
    let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    node.lead(1).await;

    durable.close_gate();
    let writes = durable.writes();
    let (mut first, mut second) = (node.client.clone(), node.client.clone());
    let mut first = Box::pin(first.acquire_lease(acquire_request("a", 1, LIMIT_MS)));
    // A request first waits for its leadership confirmation, which a different task runs.
    while durable.writes() == writes {
        assert!(poll!(first.as_mut()).is_pending());
        tokio::task::yield_now().await;
    }
    assert_eq!(
        durable.writes(),
        writes + 1,
        "the first request is in its durable write"
    );

    // On this runtime each yield runs the confirmation task until it waits. These polls thus take
    // the second request past its confirmation, to the point where it waits for the first one.
    let mut second = Box::pin(second.acquire_lease(acquire_request("b", 1, LIMIT_MS)));
    for _ in 0..10 {
        assert!(poll!(second.as_mut()).is_pending());
        tokio::task::yield_now().await;
    }
    assert_eq!(
        durable.writes(),
        writes + 1,
        "the second request waits for the first"
    );

    clock.advance(10);
    durable.open_gate();
    let first = first.await.unwrap().into_inner();
    assert_eq!(first.ts_upper_bound, START_MS + LIMIT_MS);

    // With the clock from before the wait, the first value of this lease is above the limit.
    let second = second
        .await
        .expect("the lease fits at the new clock")
        .into_inner();
    assert_eq!(second.ts_upper_bound, START_MS + 10 + LIMIT_MS);
    assert_eq!(second.expires_at_ms, START_MS + 10 + LIMIT_MS);
    assert_ne!(first.lease_id, second.lease_id);
    node.stop().await;
}

/// A clock that moves 1 ms at each read.
struct TickingClock(AtomicU64);

impl Clock for TickingClock {
    fn now_ms(&self) -> u64 {
        self.0.fetch_add(1, Ordering::SeqCst)
    }
}

#[tokio::test]
async fn many_acquires_that_wait_together_get_different_leases() {
    const HOLDERS: usize = 32;
    let durable = Durable::new(0);
    let clock = Arc::new(TickingClock(AtomicU64::new(START_MS)));
    let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    node.lead(1).await;

    durable.close_gate();
    let writes = durable.writes();
    let mut requests: Vec<_> = (0..HOLDERS)
        .map(|holder| {
            let mut client = node.client.clone();
            Box::pin(async move {
                let request = acquire_request(&format!("holder-{holder}"), 1, LIMIT_MS);
                client.acquire_lease(request).await
            })
        })
        .collect();
    // The first rounds take the requests past their leadership confirmation.
    for _ in 0..10 {
        for request in &mut requests {
            assert!(poll!(request.as_mut()).is_pending());
            // A fresh budget of the runtime for the next poll, so that only the slot can stop it.
            tokio::task::yield_now().await;
        }
    }
    assert_eq!(
        durable.writes(),
        writes + 1,
        "all other requests wait for the first"
    );

    durable.open_gate();
    let mut leases: Vec<_> = join_all(requests)
        .await
        .into_iter()
        .map(|lease| lease.expect("each request has a later clock").into_inner())
        .collect();
    leases.sort_by_key(|lease| lease.lease_id);
    assert!(leases.is_sorted_by(|a, b| a.lease_id < b.lease_id));
    for lease in &leases {
        assert!(lease.ts_upper_bound >= lease.expires_at_ms);
    }
    let mut durable_ids: Vec<u64> = durable.leases().iter().map(|r| r.lease_id).collect();
    durable_ids.sort_unstable();
    let ids: Vec<u64> = leases.iter().map(|lease| lease.lease_id).collect();
    assert_eq!(ids, durable_ids);
    node.stop().await;
}

#[tokio::test]
async fn a_long_lease_from_before_the_limit_cannot_be_renewed() {
    let durable = Durable::new(0);
    let clock = clock_at(START_MS);
    let mut free = Node::new(&durable, clock.clone(), None);
    free.lead(1).await;
    let lease = free.acquire("a", 1, LONG_TTL_MS).await.unwrap();
    free.follow().await;

    let mut limited = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    limited.lead(2).await;
    // While the high-water is above the limit, and also when it is below the limit again.
    for elapsed_ms in [0, LONG_TTL_MS - 1] {
        clock.set(START_MS + elapsed_ms);
        let before = (durable.high_water(), durable.leases(), durable.writes());
        let status = limited.renew(lease.lease_id).await.unwrap_err();
        assert_refused_by_limit(&status, Code::FailedPrecondition, LIMIT_MS);
        let after = (durable.high_water(), durable.leases(), durable.writes());
        assert_eq!(after, before);
    }
    free.stop().await;
    limited.stop().await;
}

#[tokio::test]
async fn a_short_lease_can_be_renewed_while_the_high_water_is_above_the_limit() {
    let durable = Durable::new(0);
    let clock = clock_at(START_MS);
    let mut free = Node::new(&durable, clock.clone(), None);
    free.lead(1).await;
    let short = free.acquire("short", 1, LIMIT_MS).await.unwrap();
    free.acquire("long", 1, LONG_TTL_MS).await.unwrap();
    free.follow().await;

    let mut limited = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    limited.lead(2).await;
    let high_water = durable.high_water();
    assert!(high_water > clock.now_ms() + 2 * LIMIT_MS);
    let writes = durable.writes();
    for _ in 0..5 {
        clock.advance(1_000);
        let renewed = limited.renew(short.lease_id).await.unwrap();
        assert_eq!(renewed.expires_at_ms, clock.now_ms() + LIMIT_MS);
        assert_eq!(renewed.ts_upper_bound, high_water);
        assert_eq!(durable.high_water(), high_water);
    }
    assert_eq!(durable.writes(), writes, "no write of the high-water");

    // Below the limit a renewal moves the high-water to the clock plus the TTL again.
    let steps = (high_water - clock.now_ms()).div_ceil(LIMIT_MS - 1);
    for _ in 0..steps {
        clock.advance(LIMIT_MS - 1);
        limited.renew(short.lease_id).await.unwrap();
    }
    assert_eq!(durable.high_water(), clock.now_ms() + LIMIT_MS);
    free.stop().await;
    limited.stop().await;
}

#[tokio::test]
async fn a_long_lease_from_before_the_limit_holds_the_safe_frontier_until_it_expires() {
    let durable = Durable::new(0);
    let clock = clock_at(START_MS);
    let mut free = Node::new(&durable, clock.clone(), None);
    free.lead(1).await;
    let lease = free.acquire("a", 1, LONG_TTL_MS).await.unwrap();
    free.follow().await;

    let mut limited = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    limited.lead(2).await;
    assert!(durable.high_water() > lease.ts_upper_bound);
    assert_eq!(limited.safe_frontier().await, lease.ts_upper_bound);
    clock.set(lease.expires_at_ms - 1);
    assert_eq!(limited.safe_frontier().await, lease.ts_upper_bound);
    clock.set(lease.expires_at_ms);
    assert_eq!(limited.safe_frontier().await, durable.high_water());
    free.stop().await;
    limited.stop().await;
}

// ---------------------------------------------------------------------------
// The safe point
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_safe_point_is_below_each_later_timestamp_without_leases() {
    let durable = Durable::new(START_MS);
    let clock = clock_at(START_MS - 60_000);
    let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    let mut largest_safe = 0;
    // Small steps with a leader change after each third step, then normal windows.
    for round in 1..=30u64 {
        if round % 3 == 1 {
            node.lead(u128::from(round)).await;
        }
        if round > 15 {
            clock.set(START_MS + round * 10_000);
        }
        for _ in 0..=STEP_MS {
            let safe = node.max_safe().await;
            assert_eq!(safe, durable.high_water() - WINDOW_MS - 1);
            largest_safe = largest_safe.max(safe);
            let given = node.get_ts(FULL_MS).await.unwrap().physical_ms;
            assert!(
                largest_safe < given,
                "safe {largest_safe}, then given {given}"
            );
        }
    }
    node.stop().await;
}

/// A lease moves the high-water, and direct timestamps continue from their own position, so the
/// safe point can pass the next timestamp. The limit bounds that distance.
#[tokio::test]
async fn a_lease_moves_the_safe_point_ahead_of_the_clock_by_less_than_the_limit_minus_the_window() {
    for (limit_ms, ttl_ms) in [
        (WINDOW_MS, WINDOW_MS),
        (LIMIT_MS, LIMIT_MS),
        (LONG_TTL_MS, LONG_TTL_MS),
    ] {
        let durable = Durable::new(0);
        let clock = clock_at(START_MS);
        let mut node = Node::with(&durable, clock.clone(), Some(limit_ms), |builder| {
            builder.lease_ttl_floor(Duration::from_millis(1_000))
        });
        for change in 1..=20u64 {
            clock.advance(200);
            node.lead(u128::from(change)).await;
            clock.advance(200);
            // Also after a refusal the safe point stays in its bound.
            let _ = node.acquire("a", change, ttl_ms).await;
            let safe = node.max_safe().await;
            assert_eq!(safe, durable.high_water() - WINDOW_MS - 1);
            // A fence at the limit can add one step.
            let bound = clock.now_ms() + limit_ms + STEP_MS + 1 - WINDOW_MS - 1;
            assert!(
                safe <= bound,
                "limit {limit_ms}: safe {safe}, bound {bound}"
            );
        }
        node.stop().await;
    }
}

// ---------------------------------------------------------------------------
// Sequences, settings and groups
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sequences_are_the_same_with_and_without_a_limit() {
    let mut answers = Vec::new();
    for limit in [None, Some(Duration::from_millis(LIMIT_MS))] {
        let dir = tempfile::tempdir().unwrap();
        let state_dir = dir.path().join("state");
        // The high-water starts far above the limit.
        FileDriver::init_seeded(&state_dir, START_MS + 60_000).unwrap();
        let driver = FileDriver::open_or_init(&state_dir).unwrap();
        let mut builder = Server::builder()
            .consensus_driver(driver)
            .clock(clock_at(START_MS));
        if let Some(limit) = limit {
            builder = builder.timestamp_lead_limit(limit).unwrap();
        }
        let server = builder.build().unwrap();
        let mut state = server.subscribe();
        let (routes, watch) = server.into_router().unwrap();
        state
            .wait_for(|state| matches!(state, ServingState::Serving))
            .await
            .unwrap();
        let mut client = TsoServiceClient::new(routes);

        let mut answer = Vec::new();
        for (key, count) in [("a", 1), ("b", 10), ("a", 5), ("a", 0), ("", 1)] {
            let request = GetSeqRequest {
                key: key.to_owned(),
                count,
            };
            let response = client.get_seq(request).await;
            answer.push(format!(
                "{:?}",
                response.map(|response| response.into_inner())
            ));
        }
        let entry = |key: &str, count| SeqRequestEntry {
            key: key.to_owned(),
            count,
        };
        let request = GetSeqBatchRequest {
            entries: vec![entry("a", 2), entry("c", 3), entry("a", 4)],
        };
        let response = client.get_seq_batch(request).await;
        answer.push(format!(
            "{:?}",
            response.map(|response| response.into_inner())
        ));
        let files = ["dense", "state"].map(|name| std::fs::read(state_dir.join(name)).ok());
        answers.push((answer, files[0].clone()));
        watch.shutdown().await.unwrap();
    }
    assert!(
        answers[0].0[2].contains("start: 1, count: 5"),
        "{answers:?}"
    );
    assert_eq!(answers[0], answers[1]);
}

#[test]
fn a_limit_from_the_window_up_is_accepted_and_a_smaller_one_names_both_values() {
    let window = Duration::from_millis(WINDOW_MS);
    assert!(Server::builder().timestamp_lead_limit(window).is_ok());
    assert!(
        Server::builder()
            .timestamp_lead_limit(Duration::MAX)
            .is_ok()
    );
    for limit in [Duration::ZERO, window - Duration::from_nanos(1)] {
        let Err(error) = Server::builder().timestamp_lead_limit(limit) else {
            panic!("a limit of {limit:?} is below the window");
        };
        let LeadLimitError::BelowWindowAhead { window_ahead, .. } = error else {
            panic!("unexpected error {error}");
        };
        assert_eq!(window_ahead, window);
        assert!(error.to_string().contains("3s"), "{error}");
    }
    // The limit is compared with the window that the operator set.
    let builder = Server::builder().window_ahead(Duration::from_secs(1));
    assert!(builder.timestamp_lead_limit(Duration::from_secs(1)).is_ok());
}

#[tokio::test]
async fn the_limit_stays_after_the_node_was_a_follower() {
    let durable = Durable::new(START_MS + 60_000);
    let mut node = Node::new(&durable, clock_at(START_MS), Some(LIMIT_MS));
    for epoch in 1..=5u64 {
        node.lead(u128::from(epoch)).await;
        assert_eq!(
            durable.high_water(),
            START_MS + 60_000 + epoch * (1 + STEP_MS)
        );
        let status = node.acquire("a", 1, LIMIT_MS + 1).await.unwrap_err();
        assert_refused_by_limit(&status, Code::InvalidArgument, LIMIT_MS);
        let status = node.acquire("a", 1, LIMIT_MS).await.unwrap_err();
        assert_refused_by_limit(&status, Code::FailedPrecondition, LIMIT_MS);
        node.follow().await;
        assert_eq!(
            node.get_ts(1).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
    }
    node.stop().await;
}

#[tokio::test]
async fn a_leader_with_the_limit_serves_after_a_leader_without_it() {
    let durable = Durable::new(0);
    let clock = clock_at(START_MS);
    let mut free = Node::new(&durable, clock.clone(), None);
    let mut limited = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
    let mut last = 0;
    for round in 0..5u64 {
        free.lead(u128::from(2 * round + 1)).await;
        let given = free.physical_ms().await;
        assert!(given > last);
        last = given;
        for holder in ["a", "b", "c"] {
            free.acquire(holder, round + 1, 300_000).await.unwrap();
        }
        free.follow().await;
        let high_water = durable.high_water();
        assert!(high_water >= clock.now_ms() + 900_000);

        limited.lead(u128::from(2 * round + 2)).await;
        assert_eq!(durable.high_water(), high_water + 1 + STEP_MS);
        for step in 0..3 * (STEP_MS + 1) {
            let given = limited.get_ts(FULL_MS).await.expect("must answer");
            assert_eq!(given.physical_ms, high_water + 1 + step);
            last = given.physical_ms;
        }
        limited.follow().await;
        clock.advance(1_000);
    }
    free.stop().await;
    limited.stop().await;
}
