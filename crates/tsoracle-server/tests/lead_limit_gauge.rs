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

//! The gauge of the timestamp lead, after each event that changes it.
//!
//! Each test has its own metrics recorder and its own runtime with one thread and a paused timer,
//! so no test depends on real time.

mod lead_limit_support;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use futures::{FutureExt, poll};
use metrics::{
    Counter, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};
use parking_lot::Mutex;
use tokio::time::{Duration, sleep};
use tsoracle_proto::v1::{GetTsRequest, GetTsResponse};
use tsoracle_server::Clock;
use tsoracle_server::test_fakes::MockClock;

use lead_limit_support::{Durable, FULL_MS, Node, START_MS, STEP_MS, WINDOW_MS, acquire_request};

const LIMIT_MS: u64 = 5_000;

type Hook = Box<dyn FnOnce() + Send>;

/// Keeps the last value of the lead gauge. It can also run a function once, at the next update.
#[derive(Default)]
struct LeadGauge {
    secs: Mutex<Option<f64>>,
    at_next_update: Mutex<Option<Hook>>,
}

impl LeadGauge {
    /// The last exported value, in milliseconds.
    #[track_caller]
    fn lead_ms(&self) -> i64 {
        let secs = self.secs.lock().expect("the server exported no lead");
        (secs * 1_000.0).round() as i64
    }
}

impl GaugeFn for LeadGauge {
    fn increment(&self, _: f64) {
        panic!("the lead is an absolute value");
    }

    fn decrement(&self, _: f64) {
        panic!("the lead is an absolute value");
    }

    fn set(&self, value: f64) {
        *self.secs.lock() = Some(value);
        let hook = self.at_next_update.lock().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

struct LeadRecorder(Arc<LeadGauge>);

impl Recorder for LeadRecorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn register_counter(&self, _: &Key, _: &Metadata<'_>) -> Counter {
        Counter::noop()
    }

    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        if key.name() == "tsoracle.window.high_water_lead" {
            Gauge::from_arc(self.0.clone())
        } else {
            Gauge::noop()
        }
    }

    fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

fn run<F: Future<Output = ()>>(test: impl FnOnce(Arc<LeadGauge>) -> F) {
    let gauge = Arc::new(LeadGauge::default());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    metrics::with_local_recorder(&LeadRecorder(gauge.clone()), || {
        runtime.block_on(test(gauge));
    });
}

fn lead_of(durable: &Durable, now_ms: u64) -> i64 {
    durable.high_water() as i64 - now_ms as i64
}

#[test]
fn each_move_of_the_high_water_exports_the_lead() {
    for limit_ms in [None, Some(LIMIT_MS)] {
        run(|gauge| async move {
            let durable = Durable::new(START_MS + 500);
            let clock = Arc::new(MockClock::new(START_MS));
            let mut node = Node::new(&durable, clock.clone(), limit_ms);

            node.lead(1).await;
            assert_eq!(gauge.lead_ms(), 500 + 1 + 1_000, "after the fence");
            assert_eq!(gauge.lead_ms(), lead_of(&durable, START_MS));

            clock.advance(2_000);
            node.physical_ms().await;
            assert_eq!(gauge.lead_ms(), WINDOW_MS as i64, "after an extension");

            clock.advance(100);
            let lease = node.acquire("a", 1, LIMIT_MS).await.unwrap();
            // Without a limit the bound starts above the last window.
            let expected = match limit_ms {
                None => WINDOW_MS as i64 - 100 + 1 + LIMIT_MS as i64,
                Some(_) => LIMIT_MS as i64,
            };
            assert_eq!(gauge.lead_ms(), expected, "after an acquire");

            clock.advance(4_900);
            node.renew(lease.lease_id).await.unwrap();
            assert_eq!(gauge.lead_ms(), LIMIT_MS as i64, "after a renewal");
            assert_eq!(gauge.lead_ms(), lead_of(&durable, clock.now_ms()));
            node.stop().await;
        });
    }
}

#[test]
fn the_lead_follows_the_clock_each_second_without_traffic() {
    run(|gauge| async move {
        let durable = Durable::new(0);
        let clock = Arc::new(MockClock::new(START_MS));
        let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
        node.lead(1).await;
        assert_eq!(gauge.lead_ms(), 1_000);

        // The lead shrinks from +1 s to -4 s. No request arrives.
        for second in 1..=5i64 {
            clock.advance(1_000);
            sleep(Duration::from_millis(1_001)).await;
            assert_eq!(gauge.lead_ms(), 1_000 - second * 1_000);
        }
        node.stop().await;
    });
}

#[test]
fn a_node_that_is_not_the_leader_exports_zero() {
    run(|gauge| async move {
        let durable = Durable::new(START_MS + 60_000);
        let clock = Arc::new(MockClock::new(START_MS));
        let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
        node.lead(1).await;
        assert_eq!(gauge.lead_ms(), 60_000 + 1 + STEP_MS as i64);

        node.follow().await;
        // The watch task exports the value after the state change, so let it run.
        tokio::task::yield_now().await;
        assert_eq!(gauge.lead_ms(), 0, "after a step down");
        sleep(Duration::from_secs(3)).await;
        assert_eq!(
            gauge.lead_ms(),
            0,
            "the sample of each second does not bring it back"
        );

        node.lead(2).await;
        assert_eq!(gauge.lead_ms(), 60_000 + 2 * (1 + STEP_MS as i64));
        node.stop().await;
        assert_eq!(gauge.lead_ms(), 0, "after the stop");
    });
}

#[test]
fn a_fence_that_waits_exports_zero() {
    run(|gauge| async move {
        let durable = Durable::new(START_MS + 60_000);
        let clock = Arc::new(MockClock::new(START_MS));
        let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
        node.lead(1).await;
        assert_ne!(gauge.lead_ms(), 0);

        // The same node leads again in a later epoch, and its durable write waits.
        durable.close_gate();
        let writes = durable.writes();
        node.elect(2);
        while durable.writes() == writes {
            tokio::task::yield_now().await;
        }
        assert_eq!(gauge.lead_ms(), 0);
        node.wait_until_not_serving().await;
        sleep(Duration::from_secs(3)).await;
        assert_eq!(gauge.lead_ms(), 0, "still in the fence");

        durable.open_gate();
        node.wait_until_leading(2).await;
        assert_eq!(gauge.lead_ms(), 60_000 + 2 * (1 + STEP_MS as i64));
        node.stop().await;
    });
}

type PeerCall =
    Pin<Box<dyn Future<Output = Result<tonic::Response<GetTsResponse>, tonic::Status>> + Send>>;

/// The server updates the gauge after it commits an extension and before it answers the caller that
/// extended. This test starts a second caller at that point, which is an order that two threads can
/// also have. Both callers must get timestamps.
fn two_callers_share_a_window(limit_ms: Option<u64>) {
    run(|gauge| async move {
        let durable = Durable::new(START_MS);
        let clock = Arc::new(MockClock::new(START_MS - LIMIT_MS));
        let mut node = Node::new(&durable, clock.clone(), limit_ms);
        node.lead(1).await;
        let first_free_ms = durable.high_water() + 1;
        while node.get_ts(FULL_MS).await.unwrap().physical_ms + 1 < first_free_ms {}
        assert_eq!(
            durable.high_water() + 1,
            first_free_ms,
            "the window is empty"
        );
        // The next value is exactly at the clock plus the limit.
        clock.set(first_free_ms - LIMIT_MS);

        let peer: Arc<Mutex<Option<PeerCall>>> = Arc::default();
        let (mut client, started) = (node.client.clone(), peer.clone());
        *gauge.at_next_update.lock() = Some(Box::new(move || {
            let mut call: PeerCall =
                Box::pin(async move { client.get_ts(GetTsRequest { count: FULL_MS }).await });
            // The first poll goes to the allocator. Then the peer waits at least for its
            // leadership confirmation.
            assert!((&mut call).now_or_never().is_none());
            *started.lock() = Some(call);
        }));
        let own = node.get_ts(FULL_MS).await;
        let own = own.expect("the limit must not stop the service");
        let peer = peer.lock().take().expect("the peer started");
        let peer = peer.await.expect("the peer gets timestamps").into_inner();
        let mut given = [own.physical_ms, peer.physical_ms];
        given.sort_unstable();
        assert_eq!(given, [first_free_ms, first_free_ms + 1]);
        node.stop().await;
    });
}

#[test]
fn two_callers_that_share_a_full_window_both_get_timestamps() {
    two_callers_share_a_window(None);
}

#[test]
fn two_callers_that_share_a_window_of_one_millisecond_both_get_timestamps() {
    two_callers_share_a_window(Some(LIMIT_MS));
}

#[test]
fn the_gauge_of_a_waiting_acquire_does_not_change() {
    run(|gauge| async move {
        let durable = Durable::new(0);
        let clock = Arc::new(MockClock::new(START_MS));
        let mut node = Node::new(&durable, clock.clone(), Some(LIMIT_MS));
        node.lead(1).await;
        let before = gauge.lead_ms();
        durable.close_gate();
        let mut client = node.client.clone();
        let mut lease = Box::pin(client.acquire_lease(acquire_request("a", 1, LIMIT_MS)));
        assert!(poll!(lease.as_mut()).is_pending());
        assert_eq!(gauge.lead_ms(), before, "the high-water did not move yet");
        durable.open_gate();
        lease.await.unwrap();
        assert_eq!(gauge.lead_ms(), LIMIT_MS as i64);
        node.stop().await;
    });
}
