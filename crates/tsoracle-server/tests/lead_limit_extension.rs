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

//! The window extension under load, with and without a timestamp lead limit: a caller that goes
//! away, a queue of callers, a clock that moves, a driver that is stuck, and a leader change.
//!
//! The runtime has one thread, so a request runs only when its test polls it. The time of the
//! runtime is paused, so no limit of the server depends on the speed of the host.

mod lead_limit_support;

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures::poll;
use tonic::{Code, Status};
use tsoracle_proto::v1::{GetTsResponse, LeaderHintLookup, decode_leader_hint};
use tsoracle_server::ServerBuilder;
use tsoracle_server::test_fakes::MockClock;

use lead_limit_support::{
    Call, Durable, FULL_MS, Node, START_MS, assert_refused_by_limit, run_to_its_answer,
    run_until_it_waits,
};

const LIMIT_MS: u64 = 5_000;
const LIMITS: [Option<u64>; 2] = [None, Some(LIMIT_MS)];

/// A clock that is behind the high-water by more than the limit. The windows are small steps with
/// a limit, and have the full length without one.
fn clock_behind() -> Arc<MockClock> {
    Arc::new(MockClock::new(START_MS - 60_000))
}

/// Windows of `ahead_ms + 1` milliseconds, while the clock is behind.
fn windows_of(ahead_ms: u64) -> impl FnOnce(ServerBuilder) -> ServerBuilder {
    move |builder| {
        builder
            .window_ahead(Duration::from_millis(ahead_ms))
            .failover_advance(Duration::from_millis(ahead_ms))
            .lease_ttl_floor(Duration::from_millis(1))
    }
}

/// The timestamps that the callers got. Checks that none is given twice, and that each one was
/// durable when its caller got it.
struct Given {
    durable: Arc<Durable>,
    timestamps: BTreeSet<(u64, u32)>,
}

impl Given {
    fn new(durable: &Arc<Durable>) -> Self {
        Given {
            durable: durable.clone(),
            timestamps: BTreeSet::new(),
        }
    }

    fn record(&mut self, answer: Result<GetTsResponse, Status>) -> u64 {
        let given = answer.expect("a leader with a healthy driver must answer");
        assert!(
            given.physical_ms <= self.durable.high_water(),
            "{given:?} is above the durable high-water {}",
            self.durable.high_water()
        );
        for logical in [given.logical_start, given.logical_start + given.count - 1] {
            // A request for one timestamp has the same first and last one.
            let first_seen = self.timestamps.insert((given.physical_ms, logical));
            assert!(first_seen || given.count == 1, "{given:?} is given twice");
        }
        given.physical_ms
    }

    fn largest(&self) -> u64 {
        self.timestamps.last().expect("some are given").0
    }
}

// ---------------------------------------------------------------------------
// A caller that goes away
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_cancelled_extension_serves_the_next_caller_and_gives_no_timestamp_twice() {
    for limit in LIMITS {
        // The durable write of the cancelled call can be complete or not.
        for applied in [false, true] {
            let case = format!("limit {limit:?}, applied {applied}");
            let durable = Durable::new(START_MS);
            let mut node = Node::new(&durable, clock_behind(), limit);
            node.lead(1).await;
            let mut given = Given::new(&durable);
            let last = node.use_up_the_window(&durable).await;
            let writes = durable.writes();

            durable.close_gate();
            durable.apply_before_gate(applied);
            let mut extender = node.get_ts_call(FULL_MS);
            run_until_it_waits(&mut extender).await;
            assert_eq!(durable.writes(), writes + 1, "{case}");
            let mut next = node.get_ts_call(FULL_MS);
            let mut leaves_the_queue = node.get_ts_call(FULL_MS);
            let mut third = node.get_ts_call(1);
            for waiter in [&mut next, &mut leaves_the_queue, &mut third] {
                run_until_it_waits(waiter).await;
            }
            assert_eq!(durable.writes(), writes + 1, "{case}: the others wait");

            drop(extender);
            drop(leaves_the_queue);
            // The next caller extends the window itself. The dropped window was never installed.
            run_until_it_waits(&mut next).await;
            run_until_it_waits(&mut third).await;
            assert_eq!(durable.writes(), writes + 2, "{case}");

            durable.open_gate();
            // The calls that went away left no gap.
            assert_eq!(given.record(run_to_its_answer(&mut next).await), last + 1);
            assert_eq!(given.record(run_to_its_answer(&mut third).await), last + 2);
            assert_eq!(durable.writes(), writes + 2, "{case}: one write for both");

            // A new leader starts above the durable value. A timestamp that was not durable is thus
            // not below this one.
            node.lead(2).await;
            let largest = given.largest();
            assert!(given.record(node.get_ts(1).await) > largest, "{case}");
            node.stop().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_call_that_ends_at_any_of_its_waits_does_not_stop_the_next_one() {
    const MOST_POLLS: usize = 12;
    for limit in LIMITS {
        for gate_is_open in [false, true] {
            let durable = Durable::new(START_MS);
            let mut node = Node::with(&durable, clock_behind(), limit, windows_of(0));
            node.lead(1).await;
            let mut given = Given::new(&durable);
            let mut answered = 0;
            for polls in 0..=MOST_POLLS {
                // Each window has one millisecond, so each of these calls must extend.
                if !gate_is_open {
                    durable.close_gate();
                }
                let mut call = node.get_ts_call(FULL_MS);
                for _ in 0..polls {
                    if let Poll::Ready(answer) = poll!(call.as_mut()) {
                        given.record(answer);
                        answered += 1;
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                drop(call);
                durable.open_gate();
                let mut next = node.get_ts_call(FULL_MS);
                given.record(run_to_its_answer(&mut next).await);
            }
            // The closed gate holds each call. With the open gate the last calls end by themselves.
            assert_eq!(answered > 0, gate_is_open);
            node.stop().await;
        }
    }
}

// ---------------------------------------------------------------------------
// A queue of callers
// ---------------------------------------------------------------------------

/// What a queued call gets.
enum Outcome {
    Timestamps(GetTsResponse),
    Lease,
}

/// A call, and the number of extensions that started while it ran.
struct Queued {
    call: Call<Outcome>,
    is_lease: bool,
    in_front: u64,
    durable: Arc<Durable>,
    writes_before: u64,
    /// The outcome and the number of extensions.
    end: Option<(Result<Outcome, Status>, u64)>,
}

impl Queued {
    fn get_ts(node: &Node, durable: &Arc<Durable>, in_front: usize) -> Self {
        let call = node.get_ts_call(FULL_MS);
        let call: Call<Outcome> = Box::pin(async move { call.await.map(Outcome::Timestamps) });
        Self::new(call, durable, in_front)
    }

    fn acquire(node: &Node, durable: &Arc<Durable>, in_front: usize, ttl_ms: u64) -> Self {
        let call = node.acquire_call(&format!("holder-{in_front}"), 1, ttl_ms);
        let call: Call<Outcome> = Box::pin(async move { call.await.map(|_| Outcome::Lease) });
        Queued {
            is_lease: true,
            ..Self::new(call, durable, in_front)
        }
    }

    fn new(call: Call<Outcome>, durable: &Arc<Durable>, in_front: usize) -> Self {
        Queued {
            call,
            is_lease: false,
            in_front: in_front as u64,
            durable: durable.clone(),
            writes_before: durable.writes(),
            end: None,
        }
    }

    /// The extensions that started before the answer, or until now if there is no answer.
    fn extensions(&self) -> u64 {
        match &self.end {
            Some((_, extensions)) => *extensions,
            None => self.durable.writes() - self.writes_before,
        }
    }

    /// Poll the call one time, if it has no answer yet.
    async fn step(&mut self) {
        if self.end.is_none()
            && let Poll::Ready(outcome) = poll!(self.call.as_mut())
        {
            self.end = Some((outcome, self.extensions()));
        }
    }

    /// Run the call until it has an answer or waits for another call.
    async fn run(&mut self) {
        for _ in 0..10 {
            self.step().await;
            tokio::task::yield_now().await;
        }
    }
}

/// Each window has four milliseconds. New callers ask for four of them at the moment when the
/// window is installed, so the next call in the queue finds no room.
#[tokio::test(start_paused = true)]
async fn a_queued_caller_needs_at_most_its_own_extension_and_one_for_each_call_in_front() {
    const AHEAD_MS: u64 = 3;
    const QUEUE: usize = 12;
    for limit in LIMITS {
        let durable = Durable::new(START_MS);
        let mut node = Node::with(&durable, clock_behind(), limit, windows_of(AHEAD_MS));
        node.lead(1).await;
        let mut given = Given::new(&durable);
        node.use_up_the_window(&durable).await;

        durable.close_gate();
        let mut queue: VecDeque<Queued> = VecDeque::new();
        for position in 0..QUEUE {
            // A lease call uses the same slot, so it counts as a call in front.
            let mut queued = if position % 4 == 2 {
                Queued::acquire(&node, &durable, position, AHEAD_MS)
            } else {
                Queued::get_ts(&node, &durable, position)
            };
            queued.run().await;
            assert!(queued.end.is_none(), "the call must wait");
            queue.push_back(queued);
        }

        let mut most_extensions = 0;
        let mut round = 0;
        while let Some(mut first) = queue.pop_front() {
            // One poll takes the call to the end of its extension. The new callers come before
            // anything else can run.
            durable.admit_waiting_writes();
            first.step().await;
            if round < QUEUE {
                for _ in 0..=AHEAD_MS {
                    let mut newcomer = Queued::get_ts(&node, &durable, queue.len());
                    newcomer.run().await;
                    match newcomer.end.take() {
                        Some((Ok(Outcome::Timestamps(timestamps)), _)) => {
                            given.record(Ok(timestamps));
                        }
                        Some(_) => panic!("limit {limit:?}: a new caller is refused"),
                        None => queue.push_back(newcomer),
                    }
                }
            }
            first.run().await;

            for call in queue.iter().chain([&first]) {
                let (extensions, in_front) = (call.extensions(), call.in_front);
                assert!(
                    extensions <= in_front + 1,
                    "limit {limit:?}: {extensions} extensions with {in_front} calls in front"
                );
            }
            round += 1;
            let in_front = first.in_front;
            let Some((outcome, extensions)) = first.end else {
                queue.push_back(first);
                continue;
            };
            most_extensions = most_extensions.max(extensions);
            match outcome {
                Ok(Outcome::Timestamps(timestamps)) => {
                    given.record(Ok(timestamps));
                }
                Ok(Outcome::Lease) => {}
                // The high-water is above the limit, so no lease fits.
                Err(status) if first.is_lease && limit.is_some() => {
                    assert_refused_by_limit(&status, Code::FailedPrecondition, LIMIT_MS);
                }
                Err(status) => panic!("limit {limit:?}, {in_front} calls in front: {status}"),
            }
            // The next call takes the slot and tries the window.
            if let Some(next) = queue.front_mut() {
                next.step().await;
            }
        }
        // The new callers really used the windows, so the calls at the back needed many of them.
        assert!(
            most_extensions >= QUEUE as u64 / 2,
            "limit {limit:?}: the load is too small, {most_extensions} extensions"
        );
        durable.open_gate();
        node.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_burst_that_waits_while_the_clock_moves_needs_one_extension() {
    const CALLERS: usize = 200;
    for limit in LIMITS {
        let durable = Durable::new(START_MS);
        let clock = Arc::new(MockClock::new(START_MS));
        let mut node = Node::with(&durable, clock.clone(), limit, windows_of(1));
        node.lead(1).await;
        let mut given = Given::new(&durable);

        // The clock is past the high-water, so each caller needs a new window.
        let now_ms = START_MS + 10_000;
        clock.set(now_ms);
        durable.close_gate();
        let writes = durable.writes();
        let mut burst: Vec<_> = (0..CALLERS).map(|_| node.get_ts_call(1)).collect();
        for call in &mut burst {
            run_until_it_waits(call).await;
        }
        assert_eq!(durable.writes(), writes + 1);

        // The clock passes the end of the window that the first caller asked for.
        clock.advance(10_000);
        durable.open_gate();
        for call in &mut burst {
            assert_eq!(given.record(run_to_its_answer(call).await), now_ms);
        }
        assert_eq!(
            durable.writes(),
            writes + 1,
            "limit {limit:?}: one extension serves the burst"
        );
        assert_eq!(given.timestamps.len(), CALLERS);

        // A caller that comes later starts at the new clock.
        assert_eq!(given.record(node.get_ts(1).await), now_ms + 10_000);
        assert_eq!(durable.writes(), writes + 2);
        node.stop().await;
    }
}

// ---------------------------------------------------------------------------
// A driver that is stuck
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_driver_that_does_not_move_the_high_water_costs_one_write_for_each_call() {
    const CALLERS: u64 = 64;
    for limit in LIMITS {
        let durable = Durable::new(START_MS);
        let mut node = Node::new(&durable, clock_behind(), limit);
        node.lead(1).await;
        let last = node.use_up_the_window(&durable).await;
        durable.stick(true);
        durable.close_gate();
        let writes = durable.writes();
        let mut calls: Vec<_> = (0..CALLERS).map(|_| node.get_ts_call(1)).collect();
        for call in &mut calls {
            run_until_it_waits(call).await;
        }
        durable.open_gate();
        for call in &mut calls {
            let status = run_to_its_answer(call).await.unwrap_err();
            assert_eq!(status.code(), Code::Internal, "{status}");
            assert_eq!(status.message(), "window exhausted");
        }
        assert_eq!(durable.writes(), writes + CALLERS, "limit {limit:?}");

        // The node still leads, and serves again when the driver does.
        durable.stick(false);
        let given = node.get_ts(1).await.expect("the driver works again");
        assert_eq!((given.physical_ms, given.logical_start), (last + 1, 0));
        assert_eq!(durable.writes(), writes + CALLERS + 1);
        node.stop().await;
    }
}

// ---------------------------------------------------------------------------
// A leader change
// ---------------------------------------------------------------------------

fn assert_get_ts_refused_without_hint(status: &Status) {
    assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
    assert_eq!(status.message(), "not leader");
    // GetTs sends a hint only when the node knows the new leader's endpoint.
    assert!(matches!(
        decode_leader_hint(status),
        LeaderHintLookup::Absent
    ));
}

/// Make a call wait behind an extension of epoch 1, and let the node lead `epoch` before the call
/// runs again. Returns the call and the last timestamp from before.
async fn call_that_waits_through_a_fence(
    node: &mut Node,
    durable: &Arc<Durable>,
    epoch: u128,
) -> (Call<GetTsResponse>, u64) {
    node.lead(1).await;
    let last = node.use_up_the_window(durable).await;
    durable.close_gate();
    let mut peer = node.get_ts_call(1);
    run_until_it_waits(&mut peer).await;
    let mut waiter = node.get_ts_call(FULL_MS);
    run_until_it_waits(&mut waiter).await;

    node.follow().await;
    node.elect(epoch);
    durable.open_gate();
    // The epoch of this extension is over when its durable write ends.
    let refusal = run_to_its_answer(&mut peer).await.unwrap_err();
    assert_get_ts_refused_without_hint(&refusal);
    node.wait_until_leading(epoch).await;
    (waiter, last)
}

#[tokio::test(start_paused = true)]
async fn get_ts_refuses_the_grant_of_a_later_epoch() {
    for limit in LIMITS {
        // The waiter takes its grant from the window of the fence, or from its own extension.
        for extends in [false, true] {
            let case = format!("limit {limit:?}, extends {extends}");
            let durable = Durable::new(START_MS);
            let mut node = Node::new(&durable, clock_behind(), limit);
            let (mut waiter, last) = call_that_waits_through_a_fence(&mut node, &durable, 2).await;
            let mut largest = last;
            if extends {
                largest = node.use_up_the_window(&durable).await;
            }
            let writes = durable.writes();
            match run_to_its_answer(&mut waiter).await {
                Err(refusal) => assert_get_ts_refused_without_hint(&refusal),
                Ok(given) => panic!("{case}: the confirmation is from epoch 1, given {given:?}"),
            }
            assert_eq!(durable.writes(), writes + u64::from(extends), "{case}");

            // The new epoch serves, and its timestamps are above all others.
            assert!(node.physical_ms().await > largest, "{case}");
            node.stop().await;
        }
    }
}

/// A node can lead the same epoch again. The confirmation covers that grant, and the fence put it
/// above each timestamp from before.
#[tokio::test(start_paused = true)]
async fn get_ts_serves_a_call_that_waited_through_a_fence_of_its_own_epoch() {
    for limit in LIMITS {
        let durable = Durable::new(START_MS);
        let mut node = Node::new(&durable, clock_behind(), limit);
        let before_fence = durable.writes();
        let (mut waiter, last) = call_that_waits_through_a_fence(&mut node, &durable, 1).await;
        let given = run_to_its_answer(&mut waiter).await;
        let given = given.expect("the epoch did not change");
        assert_eq!((given.epoch_hi, given.epoch_lo), (0, 1));
        assert!(given.physical_ms > last);
        // Two fences and the extension of the peer.
        assert_eq!(durable.writes(), before_fence + 3, "limit {limit:?}");
        node.stop().await;
    }
}
