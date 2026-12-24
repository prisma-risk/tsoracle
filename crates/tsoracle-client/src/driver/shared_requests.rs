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
//! The deadlines of callers that share a request, that wait behind one, or that wait for a place in
//! the queue. The request function is a script, and the clock is simulated.

use std::collections::HashSet;

use parking_lot::Mutex;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tonic::{Code, Status};

use super::*;
use crate::caller_deadline::LastRefusal;

/// The `overall_deadline` of each caller.
const LIMIT: Duration = Duration::from_secs(10);

/// The clock of the runtime has steps of 1 ms, and some of them can add up.
const TICKS: Duration = Duration::from_millis(5);

const HALF_REQUEST: u32 = MAX_TIMESTAMPS_PER_RPC / 2;

const fn s(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

const fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// What the server does with one request.
#[derive(Clone, Copy, Debug)]
enum Plan {
    AnswersAfter(Duration),
    RefusesAfter(Duration),
    Never,
}

/// A request that the driver sent. The times count from the start of the test.
#[derive(Clone, Copy, Debug)]
struct Sent {
    at: Duration,
    count: u32,
    deadline: Duration,
}

/// A driver in front of a scripted server. The server gives each request values of its own.
struct Script {
    driver: Arc<Driver>,
    sent: Arc<Mutex<Vec<Sent>>>,
    refusals: Arc<LastRefusal>,
    start: Instant,
}

/// The physical part of the values that request number `index` gets.
fn physical_of(index: usize) -> u64 {
    1_000 + index as u64
}

impl Script {
    /// `plan` gives the plan of each request by its number.
    fn new(flush_interval: Duration, plan: impl Fn(usize) -> Plan + Send + Sync + 'static) -> Self {
        let start = Instant::now();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let refusals = Arc::new(LastRefusal::default());
        let log = Arc::clone(&sent);
        let rpc = move |count,
                        deadline: Instant|
              -> futures::future::BoxFuture<
            'static,
            Result<TimestampRange, ClientError>,
        > {
            let mut log = log.lock();
            let index = log.len();
            log.push(Sent {
                at: start.elapsed(),
                count,
                deadline: deadline - start,
            });
            let plan = plan(index);
            Box::pin(async move {
                match plan {
                    Plan::AnswersAfter(delay) => {
                        sleep(delay).await;
                        Ok(TimestampRange::new(physical_of(index), 0, count))
                    }
                    Plan::RefusesAfter(delay) => {
                        sleep(delay).await;
                        Err(ClientError::Rpc(Status::internal("refused")))
                    }
                    // Long after each caller left. A test thus fails, and does not hang, when the
                    // driver still waits for this request.
                    Plan::Never => {
                        sleep_until(deadline + Duration::from_secs(3_600)).await;
                        Err(ClientError::Rpc(Status::internal("too late")))
                    }
                }
            })
        };
        let deadline = CallerDeadline::new(LIMIT, Arc::clone(&refusals));
        Script {
            driver: Arc::new(Driver::spawn(rpc, flush_interval, deadline)),
            sent,
            refusals,
            start,
        }
    }

    /// Start a caller at this time of the test.
    fn call(&self, at: Duration, count: u32) -> JoinHandle<Outcome> {
        let driver = Arc::clone(&self.driver);
        let start = self.start;
        tokio::spawn(async move {
            sleep_until(start + at).await;
            let arrived = Instant::now();
            let result = driver.request(count).await;
            Outcome {
                arrived: at,
                waited: arrived.elapsed(),
                result,
            }
        })
    }

    fn sent(&self) -> Vec<Sent> {
        self.sent.lock().clone()
    }
}

#[derive(Debug)]
struct Outcome {
    arrived: Duration,
    waited: Duration,
    result: Result<Vec<Timestamp>, ClientError>,
}

impl Outcome {
    /// The caller waited for this time.
    #[track_caller]
    fn waited(&self, expected: Duration) {
        assert!(
            self.waited.abs_diff(expected) <= TICKS,
            "the caller at {:?} waited for {:?} and not for {expected:?}",
            self.arrived,
            self.waited,
        );
    }

    /// The caller left at its own deadline. Returns the status that it got.
    #[track_caller]
    fn left_at_its_deadline(&self) -> &Status {
        self.waited(LIMIT);
        match &self.result {
            Err(ClientError::Rpc(status)) => status,
            Err(other) => panic!("the caller at {:?} got {other}", self.arrived),
            Ok(_) => panic!("the caller at {:?} got values", self.arrived),
        }
    }

    /// The caller got `count` values of request number `index`, and `given` has none of them yet.
    #[track_caller]
    fn got(&self, count: u32, index: usize, given: &mut HashSet<Timestamp>) {
        let values = self.result.as_ref().expect("the caller gets values");
        assert_eq!(values.len(), count as usize);
        for value in values {
            assert_eq!(value.physical_ms(), physical_of(index), "another request");
            assert!(given.insert(*value), "{value:?} is given two times");
        }
    }
}

/// Four callers share a batch of two requests, and the server answers only the first request. The
/// callers of the second one leave at their own time. A caller that comes later is not in the
/// batch: it does not move the deadline of the requests, and it gets values of its own request.
#[tokio::test(start_paused = true)]
async fn answered_request_of_a_batch_serves_only_its_own_callers() {
    let script = Script::new(s(4), |index| match index {
        0 => Plan::AnswersAfter(s(3)),
        1 => Plan::Never,
        _ => Plan::AnswersAfter(s(1)),
    });
    let callers = [0, 1, 2, 3].map(|at| script.call(s(at), HALF_REQUEST));
    let late = script.call(s(5), 1);
    let [first, second, third, fourth] = callers;
    let mut given = HashSet::new();

    let first = first.await.unwrap();
    first.waited(s(7));
    first.got(HALF_REQUEST, 0, &mut given);
    let second = second.await.unwrap();
    second.waited(s(6));
    second.got(HALF_REQUEST, 0, &mut given);

    third.await.unwrap().left_at_its_deadline();
    fourth.await.unwrap().left_at_its_deadline();

    let late = late.await.unwrap();
    late.waited(s(9));
    late.got(1, 2, &mut given);

    let sent = script.sent();
    let seen: Vec<_> = sent
        .iter()
        .map(|sent| (sent.count, sent.deadline))
        .collect();
    let youngest = s(3) + LIMIT;
    assert_eq!(
        seen,
        [
            (MAX_TIMESTAMPS_PER_RPC, youngest),
            (MAX_TIMESTAMPS_PER_RPC, youngest),
            (1, s(5) + LIMIT),
        ],
        "a request ends at the deadline of the youngest caller of its batch"
    );
}

/// The first request of a batch gets no answer. When its last caller left, the next request starts,
/// and its callers still have the rest of their time.
#[tokio::test(start_paused = true)]
async fn request_without_an_answer_leaves_time_for_the_next_one() {
    let script = Script::new(s(4), |index| match index {
        0 => Plan::Never,
        _ => Plan::AnswersAfter(ms(500)),
    });
    let [first, second, third, fourth] = [0, 1, 2, 3].map(|at| script.call(s(at), HALF_REQUEST));
    let mut given = HashSet::new();

    first.await.unwrap().left_at_its_deadline();
    second.await.unwrap().left_at_its_deadline();
    let third = third.await.unwrap();
    third.waited(ms(9_500));
    third.got(HALF_REQUEST, 1, &mut given);
    let fourth = fourth.await.unwrap();
    fourth.waited(ms(8_500));
    fourth.got(HALF_REQUEST, 1, &mut given);
}

/// A caller whose time ends in the queue has no part in the next request.
#[tokio::test(start_paused = true)]
async fn caller_that_left_in_the_queue_is_not_in_the_next_request() {
    let script = Script::new(Duration::ZERO, |index| match index {
        0 => Plan::Never,
        _ => Plan::AnswersAfter(ms(500)),
    });
    let first = script.call(s(0), 1);
    // The same deadline as the first caller, but behind its request.
    let expired = script.call(s(0), 7);
    let waiting = script.call(s(1), 5);

    first.await.unwrap().left_at_its_deadline();
    expired.await.unwrap().left_at_its_deadline();
    let waiting = waiting.await.unwrap();
    waiting.waited(ms(9_500));
    waiting.got(5, 1, &mut HashSet::new());
    let counts: Vec<_> = script.sent().iter().map(|sent| sent.count).collect();
    assert_eq!(counts, [1, 5]);
}

/// The oldest caller leaves while the request is on its way. Then the answer arrives. The values of
/// the oldest caller are lost, and nobody gets them or another value a second time.
#[tokio::test(start_paused = true)]
async fn answer_after_the_oldest_caller_left_serves_the_younger_ones() {
    let script = Script::new(s(3), |index| match index {
        0 => Plan::AnswersAfter(ms(7_500)),
        _ => Plan::AnswersAfter(ms(1)),
    });
    let oldest = script.call(s(0), 3);
    let younger = script.call(s(1), 5);
    let youngest = script.call(s(2), 4);
    let next = script.call(s(12), 12);

    oldest.await.unwrap().left_at_its_deadline();
    let mut given = HashSet::new();
    let younger = younger.await.unwrap();
    younger.waited(ms(9_500));
    younger.got(5, 0, &mut given);
    let youngest = youngest.await.unwrap();
    youngest.waited(ms(8_500));
    youngest.got(4, 0, &mut given);
    next.await.unwrap().got(12, 1, &mut given);
    let counts: Vec<_> = script.sent().iter().map(|sent| sent.count).collect();
    assert_eq!(counts, [12, 12]);
}

/// Callers that find the driver full wait for a place. This wait is a part of their time: they
/// leave at their arrival plus the limit, and they learn of the election that they waited in.
#[tokio::test(start_paused = true)]
async fn wait_for_a_place_in_the_queue_is_a_part_of_the_limit() {
    const BLOCKED: usize = 64;
    for leader_comes in [false, true] {
        // The first two requests have the callers before the blocked ones.
        let script = Script::new(Duration::ZERO, move |index| {
            if leader_comes && index >= 2 {
                Plan::AnswersAfter(ms(100))
            } else {
                Plan::Never
            }
        });
        let mut before = vec![script.call(s(0), 1)];
        before.extend((0..QUEUE_CAPACITY).map(|_| script.call(s(1), 1)));
        let blocked: Vec<_> = (0..BLOCKED).map(|_| script.call(s(2), 1)).collect();

        sleep_until(script.start + s(3)).await;
        assert_eq!(script.driver.tx.capacity(), 0, "the driver must be full");
        assert_eq!(script.sent().len(), 1);
        script
            .refusals
            .record(&Status::failed_precondition("not leader"));

        for caller in before {
            let caller = caller.await.unwrap();
            assert_eq!(caller.left_at_its_deadline().message(), "not leader");
        }
        let mut given = HashSet::new();
        for caller in blocked {
            let caller = caller.await.unwrap();
            if leader_comes {
                assert!(caller.waited < LIMIT - ms(500), "{:?}", caller.waited);
                for value in caller.result.expect("a leader serves") {
                    assert!(given.insert(value), "{value:?} is given two times");
                }
            } else {
                assert_eq!(caller.left_at_its_deadline().message(), "not leader");
            }
        }
        assert_eq!(given.len(), if leader_comes { BLOCKED } else { 0 });
    }
}

/// "Not leader" is an answer of a server. A caller gets it only when a server gave it while the
/// caller waited. Without that, the caller learns that its time is over.
#[tokio::test(start_paused = true)]
async fn caller_hears_of_an_election_only_when_a_server_reported_it_in_its_time() {
    let script = Script::new(Duration::ZERO, |_| Plan::Never);
    let first = script.call(s(0), 1);
    let before = script.call(s(2), 1);
    let after = script.call(s(4), 1);
    sleep_until(script.start + s(3)).await;
    script
        .refusals
        .record(&Status::failed_precondition("not leader"));

    for caller in [first, before] {
        let caller = caller.await.unwrap();
        let status = caller.left_at_its_deadline();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), "not leader");
    }
    let after = after.await.unwrap();
    let status = after.left_at_its_deadline();
    assert_eq!(status.code(), Code::DeadlineExceeded);
    assert!(status.message().contains("10s"), "{status:?}");
}

/// A flush interval near the limit or above it must not use the time that the request needs. The
/// callers of the interval still share one request.
#[tokio::test(start_paused = true)]
async fn long_flush_interval_leaves_half_of_the_limit_for_the_request() {
    let intervals = [
        LIMIT / 2 + ms(1),
        LIMIT - ms(1),
        LIMIT,
        LIMIT + ms(1),
        LIMIT * 100,
        Duration::MAX,
    ];
    for flush_interval in intervals {
        let script = Script::new(flush_interval, |index| match index {
            0 => Plan::AnswersAfter(s(1)),
            _ => Plan::Never,
        });
        let first = script.call(s(0), 2);
        let second = script.call(s(4), 3);
        let mut given = HashSet::new();
        let first = first.await.unwrap();
        first.waited(LIMIT / 2 + s(1));
        first.got(2, 0, &mut given);
        let second = second.await.unwrap();
        second.waited(s(2));
        second.got(3, 0, &mut given);

        // The interval of a later caller is also not longer, and its time ends at the limit.
        let later = script.call(s(20), 1).await.unwrap();
        later.left_at_its_deadline();
        let sent = script.sent();
        assert_eq!(sent.len(), 2, "{flush_interval:?}");
        let started = sent[1].at;
        assert!(
            started.abs_diff(s(25)) <= TICKS,
            "{flush_interval:?}: {started:?}"
        );
    }
}

/// A flush interval below the half of the limit stays as it is.
#[tokio::test(start_paused = true)]
async fn short_flush_interval_does_not_change() {
    let script = Script::new(LIMIT / 2 - s(1), |_| Plan::AnswersAfter(s(1)));
    script.call(s(0), 1).await.unwrap().waited(LIMIT / 2);
}

mod random_schedules {
    use super::*;
    use proptest::prelude::*;

    /// Two callers with this count do not fit into one request.
    const LARGE: u32 = HALF_REQUEST + 1;

    fn plan() -> impl Strategy<Value = Plan> {
        prop_oneof![
            4 => (1_u64..12_000).prop_map(|delay| Plan::AnswersAfter(ms(delay))),
            1 => (1_u64..12_000).prop_map(|delay| Plan::RefusesAfter(ms(delay))),
            2 => Just(Plan::Never),
        ]
    }

    async fn run(callers: Vec<(u64, u32)>, flush_interval: Duration, plans: Vec<Plan>) {
        let script = Script::new(flush_interval, move |index| plans[index % plans.len()]);
        let calls: Vec<_> = callers
            .iter()
            .map(|(at, count)| script.call(ms(*at), *count))
            .collect();
        let outcomes = futures::future::join_all(calls).await;
        let sent = script.sent();
        let mut given = HashSet::new();
        for ((_, count), outcome) in callers.iter().zip(outcomes) {
            let outcome = outcome.unwrap();
            assert!(
                outcome.waited <= LIMIT + TICKS,
                "the caller at {:?} waited for {:?}",
                outcome.arrived,
                outcome.waited
            );
            match &outcome.result {
                Ok(values) => {
                    let index = (values[0].physical_ms() - physical_of(0)) as usize;
                    assert!(
                        sent[index].at >= outcome.arrived,
                        "the values are older than the call"
                    );
                    outcome.got(*count, index, &mut given);
                }
                Err(ClientError::Rpc(status)) if status.code() == Code::DeadlineExceeded => {
                    outcome.left_at_its_deadline();
                }
                Err(ClientError::Rpc(status)) => assert_eq!(status.message(), "refused"),
                Err(other) => panic!("unexpected {other}"),
            }
        }
        for request in &sent {
            let arrivals = callers.iter().map(|(at, _)| ms(*at) + LIMIT);
            let of_a_caller = arrivals
                .filter(|deadline| deadline.abs_diff(request.deadline) <= TICKS)
                .count();
            assert!(of_a_caller > 0, "{request:?} has the deadline of no caller");
            assert!(request.deadline <= request.at + LIMIT, "{request:?}");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 128, ..ProptestConfig::default() })]

        /// No caller waits longer than its limit, no value is given two times or is older than the
        /// call, and no caller loses time to another one.
        #[test]
        fn each_caller_keeps_its_own_limit_and_its_own_values(
            callers in prop::collection::vec(
                (0_u64..25_000, prop_oneof![3 => 1_u32..50, 1 => Just(LARGE)]),
                1..14,
            ),
            flush_interval in prop_oneof![Just(0_u64), 0_u64..15_000],
            plans in prop::collection::vec(plan(), 1..8),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .expect("build a runtime");
            runtime.block_on(run(callers, ms(flush_interval), plans));
        }
    }
}
