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

//! Changes of the serving state that stop at a chosen step, and what a reader and a second change
//! see in that moment. The test holds the lock that the next step needs, so no result depends on
//! the speed of a thread.

use std::thread;
use std::time::{Duration, Instant};

use tsoracle_core::{CoreError, Epoch, LeaseRecord, PHYSICAL_MS_MAX};

use super::ServingCore;
use crate::server::ServingState;

/// Time of the server clock in these tests. No lease expires.
const NOW_MS: u64 = 1;

/// Upper bound of a wait that ends at once unless the order of the steps is wrong.
const LIMIT: Duration = Duration::from_secs(30);

/// The changes of the serving state. Each epoch has a lease and a window of its own.
#[derive(Clone, Copy, Debug)]
enum Change {
    Begin(u64),
    /// Begin with a floor above the ceiling. This is the last check, after the lease table and the
    /// sequence gate changed.
    FailedBegin(u64),
    StepDown,
    Fence,
}

impl Change {
    fn apply(self, core: &ServingCore) {
        match self {
            Self::Begin(epoch) => begin(core, high_water(epoch), high_water(epoch), epoch)
                .expect("the window is valid"),
            Self::FailedBegin(epoch) => {
                begin(core, high_water(epoch) + 1, high_water(epoch), epoch)
                    .expect_err("the floor is above the ceiling");
            }
            Self::StepDown => core.step_down(None, None),
            Self::Fence => core.enter_fencing(),
        }
    }

    /// The epoch that the node serves after this change.
    fn epoch(self) -> Option<u64> {
        match self {
            Self::Begin(epoch) => Some(epoch),
            Self::FailedBegin(_) | Self::StepDown | Self::Fence => None,
        }
    }

    /// The epoch before this change. A node stops to serve before it begins again.
    fn epoch_before(self) -> Option<u64> {
        match self {
            Self::Begin(_) | Self::FailedBegin(_) => None,
            Self::StepDown | Self::Fence => Some(1),
        }
    }
}

/// A step that a change cannot do while the test holds its lock.
#[derive(Clone, Copy, Debug)]
enum Step {
    SequenceGate,
    Epoch,
    Publish,
}

const STEPS: [Step; 3] = [Step::SequenceGate, Step::Epoch, Step::Publish];

/// Durable high-water of `epoch`.
fn high_water(epoch: u64) -> u64 {
    epoch * 1_000
}

/// Bound of the lease of `epoch`. It is below each high-water, so it is the safe frontier.
fn frontier(epoch: u64) -> u64 {
    epoch * 10
}

fn epoch(epoch: u64) -> Epoch {
    Epoch(epoch.into())
}

fn begin(core: &ServingCore, floor: u64, ceiling: u64, served: u64) -> Result<(), CoreError> {
    let lease = LeaseRecord {
        lease_id: served,
        holder: b"holder".to_vec(),
        holder_epoch: 1,
        ttl_ms: 10_000,
        ts_upper_bound: frontier(served),
        expires_at_ms: NOW_MS + 10_000,
        superseded: false,
    };
    core.begin_serving(floor, ceiling, epoch(served), vec![lease], NOW_MS)
}

/// A node that serves `epoch`, or does not serve.
fn node_at(epoch: Option<u64>) -> ServingCore {
    let core = ServingCore::new(
        Duration::ZERO,
        tsoracle_core::DEFAULT_MAX_SEQ_COUNT,
        tsoracle_core::DEFAULT_MAX_SEQ_BATCH_KEYS,
    );
    if let Some(epoch) = epoch {
        Change::Begin(epoch).apply(&core);
    }
    core
}

fn wait_until(what: &str, reached: impl Fn() -> bool) {
    let limit = Instant::now() + LIMIT;
    while !reached() {
        assert!(Instant::now() < limit, "{what}: did not happen");
        thread::yield_now();
    }
}

/// Wait until a change runs. Each change holds the lease table from its first step to its last one.
fn wait_until_started(core: &ServingCore) {
    wait_until("a change holds the lease table", || {
        core.lease_table.try_lock().is_none()
    });
}

/// Ids of the leases that a lease call of `at` finds.
fn leases_at(core: &ServingCore, at: u64) -> Option<Vec<u64>> {
    match core.lease_projected_live_set(None, None, None, epoch(at), NOW_MS) {
        Ok(leases) => Some(leases.iter().map(|lease| lease.lease_id).collect()),
        Err(CoreError::NotLeader) => None,
        Err(error) => panic!("unexpected: {error}"),
    }
}

/// Each reader sees the complete state of `served`, or a node that does not serve.
fn assert_serves(core: &ServingCore, served: Option<u64>, case: &str) {
    assert_eq!(core.serving_epoch(), served.map(epoch), "{case}");
    assert_eq!(
        core.current_max_safe_physical_ms(),
        served.map(|served| (epoch(served), high_water(served) - 1)),
        "{case}"
    );
    assert_eq!(
        core.safe_frontier_physical_ms(NOW_MS),
        served.map(|served| (epoch(served), frontier(served))),
        "{case}"
    );
    for at in 1..=3 {
        let expected = (served == Some(at)).then(|| vec![at]);
        assert_eq!(leases_at(core, at), expected, "{case}, the leases of {at}");
    }
    assert_eq!(
        matches!(core.serving_state(), ServingState::Serving),
        served.is_some(),
        "{case}"
    );
    match core.try_grant(NOW_MS, 1) {
        Ok(grant) => assert_eq!(Some(grant.epoch()), served.map(epoch), "{case}"),
        Err(CoreError::NotLeader) => assert_eq!(served, None, "{case}"),
        Err(error) => panic!("{case}: {error}"),
    }
    if served.is_some() {
        let gate = core.seq_allocator.lock().epoch();
        assert_eq!(gate, served.map(epoch), "{case}, the sequence gate");
    }
}

#[test]
fn epoch_appears_after_the_leases_and_the_sequence_gate() {
    let core = node_at(None);
    thread::scope(|scope| {
        let allocator = core.allocator.lock();
        scope.spawn(|| Change::Begin(2).apply(&core));
        wait_until("the sequence gate opens", || {
            core.seq_allocator.lock().epoch() == Some(epoch(2))
        });
        assert_eq!(allocator.epoch(), None);
        assert!(core.lease_table.try_lock().is_none(), "the table is free");
        assert!(!matches!(core.serving_state(), ServingState::Serving));
    });
    assert_serves(&core, Some(2), "after the change");
}

#[test]
fn epoch_appears_before_an_observer_reads_the_change() {
    let core = node_at(None);
    thread::scope(|scope| {
        let state = core.state_tx.borrow();
        scope.spawn(|| Change::Begin(2).apply(&core));
        wait_until("the node serves", || core.serving_epoch() == Some(epoch(2)));
        assert!(core.lease_table.try_lock().is_none(), "the table is free");
        assert!(!matches!(*state, ServingState::Serving));
    });
    assert_serves(&core, Some(2), "after the change");
}

#[test]
fn epoch_ends_before_the_sequence_gate_the_leases_and_the_state() {
    for change in [Change::StepDown, Change::Fence] {
        let core = node_at(Some(1));
        thread::scope(|scope| {
            let gate = core.seq_allocator.lock();
            scope.spawn(|| change.apply(&core));
            wait_until("the epoch ends", || core.serving_epoch().is_none());
            assert_eq!(gate.epoch(), Some(epoch(1)), "{change:?}");
            assert!(core.lease_table.try_lock().is_none(), "the table is free");
            assert!(matches!(core.serving_state(), ServingState::Serving));
        });
        assert_serves(&core, None, "after the change");

        let core = node_at(Some(1));
        thread::scope(|scope| {
            let state = core.state_tx.borrow();
            scope.spawn(|| change.apply(&core));
            wait_until("the sequence gate closes", || {
                core.seq_allocator.lock().epoch().is_none()
            });
            assert_eq!(core.serving_epoch(), None, "{change:?}");
            assert!(core.lease_table.try_lock().is_none(), "the table is free");
            assert!(matches!(*state, ServingState::Serving));
        });
        assert_serves(&core, None, "after the change");
    }
}

/// Hold `change` at `step` while `others` start, and let everything finish.
fn hold<'core>(
    core: &'core ServingCore,
    change: Change,
    step: Step,
    others: Vec<Box<dyn FnOnce() + Send + 'core>>,
) {
    thread::scope(|scope| {
        let gate = matches!(step, Step::SequenceGate).then(|| core.seq_allocator.lock());
        let allocator = matches!(step, Step::Epoch).then(|| core.allocator.lock());
        let state = matches!(step, Step::Publish).then(|| core.state_tx.borrow());
        scope.spawn(move || change.apply(core));
        // A failed begin has no last step. It can thus be complete before this point.
        if !matches!((change, step), (Change::FailedBegin(_), Step::Publish)) {
            wait_until_started(core);
        }
        for other in others {
            scope.spawn(other);
        }
        drop((gate, allocator, state));
    });
}

/// The readers start while the change is at a step, and each one gets the state after the change.
#[test]
fn reader_in_a_change_gets_no_part_of_it() {
    let changes = [
        Change::Begin(2),
        Change::FailedBegin(2),
        Change::StepDown,
        Change::Fence,
    ];
    for change in changes {
        for step in STEPS {
            let core = node_at(change.epoch_before());
            let frontier_reader = || {
                let expected = change.epoch().map(|at| (epoch(at), frontier(at)));
                let read = core.safe_frontier_physical_ms(NOW_MS);
                assert_eq!(read, expected, "{change:?} at {step:?}");
            };
            let mut readers: Vec<Box<dyn FnOnce() + Send>> = vec![Box::new(frontier_reader)];
            for at in 1..=2 {
                let core = &core;
                readers.push(Box::new(move || {
                    let expected = (change.epoch() == Some(at)).then(|| vec![at]);
                    let read = leases_at(core, at);
                    assert_eq!(read, expected, "leases of {at}, {change:?} at {step:?}");
                }));
            }
            hold(&core, change, step, readers);
        }
    }
}

/// The second change starts while the first one is at a step, and the node then has only the state
/// of the second one.
#[test]
fn second_change_never_mixes_with_the_first_one() {
    let first = [
        Change::Begin(2),
        Change::FailedBegin(2),
        Change::StepDown,
        Change::Fence,
    ];
    for first in first {
        for second in [
            Change::Begin(3),
            Change::FailedBegin(3),
            Change::StepDown,
            Change::Fence,
        ] {
            // A begin that fails leaves the epoch of a node that serves. The service always ends
            // that epoch before a begin.
            if first.epoch().is_some() && matches!(second, Change::FailedBegin(_)) {
                continue;
            }
            for step in STEPS {
                let core = node_at(first.epoch_before());
                let other: Box<dyn FnOnce() + Send> = Box::new(|| second.apply(&core));
                hold(&core, first, step, vec![other]);
                // Without a last step, the first change can start after the second one ends.
                if matches!((first, step), (Change::FailedBegin(_), Step::Publish)) {
                    continue;
                }
                let case = format!("{first:?} at {step:?}, then {second:?}");
                assert_serves(&core, second.epoch(), &case);
            }
        }
    }
}

/// A begin fails before its first step, or at its last one. The node then does not serve, and the
/// next begin shows nothing of the failed one.
#[test]
fn begin_after_a_failed_begin_has_only_its_own_state() {
    let out_of_range = PHYSICAL_MS_MAX + 1;
    let windows = [
        (out_of_range, high_water(2)),
        (high_water(2), out_of_range),
        (high_water(2) + 1, high_water(2)),
    ];
    for (floor, ceiling) in windows {
        let case = format!("floor {floor}, ceiling {ceiling}");
        let core = node_at(Some(1));
        core.enter_fencing();
        begin(&core, floor, ceiling, 2).expect_err("the window is not valid");
        assert_serves(&core, None, &case);
        Change::Begin(3).apply(&core);
        assert_serves(&core, Some(3), &case);
    }
}
