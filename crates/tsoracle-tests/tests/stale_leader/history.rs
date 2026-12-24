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

//! The order rule as a model of its own: it sees only when each call started and ended, and what it
//! returned. It knows nothing about leaders, epochs, windows or confirmations.

use std::fmt;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::answers::Timestamp;

/// What a call returned. Each kind has an order of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// One timestamp. A later call gets a higher one, and no two calls get the same one.
    Timestamp,
    /// A safe point. It stays or grows. Zero promises nothing.
    SafePoint,
    /// A safe frontier. It stays or grows, and it does not pass a live lease. Zero is no promise.
    SafeFrontier,
}

/// One answer. `start` and `end` are positions in the sequence of all starts and ends.
#[derive(Clone, Copy, Debug)]
pub struct Answer {
    kind: Kind,
    node: u64,
    start: u64,
    end: u64,
    value: Timestamp,
    /// The clock of the caller when the answer came.
    at_ms: u64,
    /// The node follows the rule. A node that does not can still have answered before.
    bound: bool,
}

/// A lease of a caller, from the end of its grant until `expires_at_ms`.
#[derive(Clone, Copy, Debug)]
struct Lease {
    end: u64,
    upper_bound: u64,
    expires_at_ms: u64,
}

#[derive(Default)]
struct Log {
    position: u64,
    answers: Vec<Answer>,
    leases: Vec<Lease>,
    refusals: u64,
}

impl Log {
    fn next(&mut self) -> u64 {
        self.position += 1;
        self.position
    }
}

/// Records the calls of all clients of a cluster.
#[derive(Clone, Default)]
pub struct History(Arc<Mutex<Log>>);

/// A call that started.
#[derive(Clone, Copy)]
pub struct Started {
    kind: Kind,
    node: u64,
    start: u64,
    bound: bool,
}

/// Two answers that break the rule. The second call started after the first one ended.
#[derive(Clone, Copy, Debug)]
pub struct Break {
    pub before: Answer,
    pub after: Answer,
}

impl fmt::Display for Break {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "node {} answered {:?} to a call that started after node {} answered {:?} ({:?})",
            self.after.node, self.after.value, self.before.node, self.before.value, self.after.kind
        )
    }
}

impl History {
    /// Record the start of a call to `node`.
    pub fn start(&self, kind: Kind, node: u64) -> Started {
        self.start_on(kind, node, true)
    }

    /// Record the start of a call. The rule promises nothing for its answer if `bound` is false.
    pub fn start_on(&self, kind: Kind, node: u64, bound: bool) -> Started {
        Started {
            kind,
            node,
            start: self.0.lock().next(),
            bound,
        }
    }

    pub fn answered(&self, started: Started, value: Timestamp, at_ms: u64) {
        let mut log = self.0.lock();
        let answer = Answer {
            kind: started.kind,
            node: started.node,
            start: started.start,
            end: log.next(),
            value,
            at_ms,
            bound: started.bound,
        };
        log.answers.push(answer);
    }

    pub fn refused(&self) {
        self.0.lock().refusals += 1;
    }

    /// Record a lease that a caller holds from this time.
    pub fn leased(&self, upper_bound: u64, expires_at_ms: u64) {
        let mut log = self.0.lock();
        let end = log.next();
        log.leases.push(Lease {
            end,
            upper_bound,
            expires_at_ms,
        });
    }

    pub fn refusals(&self) -> u64 {
        self.0.lock().refusals
    }

    pub fn leases(&self) -> usize {
        self.0.lock().leases.len()
    }

    /// Number of answers of `node`, of any kind that is not zero.
    pub fn answers_of(&self, node: u64) -> usize {
        let log = self.0.lock();
        let answers = log.answers.iter();
        answers
            .filter(|answer| answer.node == node && answer.value.physical_ms > 0)
            .count()
    }

    /// Number of times that a timestamp came from another node than the one before it.
    pub fn changes_of_the_leader(&self) -> usize {
        let log = self.0.lock();
        let mut timestamps: Vec<&Answer> = log
            .answers
            .iter()
            .filter(|answer| answer.kind == Kind::Timestamp)
            .collect();
        timestamps.sort_by_key(|answer| answer.value);
        timestamps
            .windows(2)
            .filter(|pair| pair[0].node != pair[1].node)
            .count()
    }

    /// The rule: when one call ended before another one started, the later one is not lower.
    pub fn check_order(&self) -> Result<(), Break> {
        let log = self.0.lock();
        for kind in [Kind::Timestamp, Kind::SafePoint, Kind::SafeFrontier] {
            let mut by_start: Vec<&Answer> = log
                .answers
                .iter()
                .filter(|answer| answer.kind == kind && answer.value.physical_ms > 0)
                .collect();
            let mut by_end = by_start.clone();
            by_start.sort_by_key(|answer| answer.start);
            by_end.sort_by_key(|answer| answer.end);

            let mut ended = by_end.into_iter().peekable();
            let mut newest: Option<&Answer> = None;
            for after in by_start {
                while let Some(before) = ended.next_if(|before| before.end < after.start) {
                    if newest.is_none_or(|newest| before.value > newest.value) {
                        newest = Some(before);
                    }
                }
                let Some(before) = newest.filter(|_| after.bound) else {
                    continue;
                };
                let in_order = match kind {
                    Kind::Timestamp => after.value > before.value,
                    Kind::SafePoint | Kind::SafeFrontier => after.value >= before.value,
                };
                if !in_order {
                    return Err(Break {
                        before: *before,
                        after: *after,
                    });
                }
            }
        }
        Ok(())
    }

    /// No timestamp is given twice, also not to calls that ran at the same time.
    pub fn check_unique(&self) -> Result<(), Break> {
        let log = self.0.lock();
        let mut timestamps: Vec<&Answer> = log
            .answers
            .iter()
            .filter(|answer| answer.kind == Kind::Timestamp)
            .collect();
        timestamps.sort_by_key(|answer| (answer.value, answer.start));
        match timestamps
            .windows(2)
            .find(|pair| pair[0].value == pair[1].value)
        {
            Some(pair) => Err(Break {
                before: *pair[0],
                after: *pair[1],
            }),
            None => Ok(()),
        }
    }

    /// No frontier passes the bound of a lease that its holder had before the call and still has
    /// after it.
    pub fn check_leases(&self) -> Result<(), String> {
        let log = self.0.lock();
        for lease in &log.leases {
            let passed = log.answers.iter().find(|answer| {
                answer.kind == Kind::SafeFrontier
                    && answer.start > lease.end
                    && answer.at_ms < lease.expires_at_ms
                    && answer.value.physical_ms > lease.upper_bound
            });
            if let Some(answer) = passed {
                return Err(format!("{answer:?} passes the live lease {lease:?}"));
            }
        }
        Ok(())
    }

    pub fn check(&self) -> Result<(), String> {
        self.check_order().map_err(|broken| broken.to_string())?;
        self.check_unique()
            .map_err(|twice| format!("the same timestamp two times: {twice}"))?;
        self.check_leases()
    }
}

fn at(physical_ms: u64, logical: u32) -> Timestamp {
    Timestamp {
        physical_ms,
        logical,
    }
}

#[test]
fn model_accepts_any_order_of_calls_that_overlap() {
    let history = History::default();
    let first = history.start(Kind::Timestamp, 1);
    let second = history.start(Kind::Timestamp, 2);
    history.answered(first, at(10, 1), 0);
    history.answered(second, at(10, 0), 0);
    history.check().unwrap();
}

#[test]
fn model_finds_a_later_call_with_a_lower_or_equal_answer() {
    for (kind, later, in_order) in [
        (Kind::Timestamp, at(10, 1), false),
        (Kind::Timestamp, at(10, 0), false),
        (Kind::Timestamp, at(10, 2), true),
        (Kind::SafePoint, at(10, 1), true),
        (Kind::SafePoint, at(9, 0), false),
        (Kind::SafeFrontier, at(9, 0), false),
        (Kind::SafeFrontier, at(0, 0), true),
    ] {
        let history = History::default();
        // The first call is still the newest one after a second one with a lower value.
        let overlaps = history.start(kind, 3);
        history.answered(history.start(kind, 1), at(10, 1), 0);
        history.answered(overlaps, at(5, 0), 0);
        history.answered(history.start(kind, 2), later, 0);
        assert_eq!(history.check().is_ok(), in_order, "{kind:?} {later:?}");
    }
}

#[test]
fn model_finds_a_timestamp_that_two_calls_got() {
    let history = History::default();
    let first = history.start(Kind::Timestamp, 1);
    let second = history.start(Kind::Timestamp, 2);
    history.answered(first, at(10, 0), 0);
    history.answered(second, at(10, 0), 0);
    history.check_order().expect("the calls overlap");
    assert!(history.check().is_err());
}

#[test]
fn model_finds_a_frontier_that_passes_a_live_lease_only() {
    for (at_ms, passes) in [(49, true), (50, false)] {
        let history = History::default();
        history.leased(20, 50);
        history.answered(history.start(Kind::SafeFrontier, 1), at(21, 0), at_ms);
        assert_eq!(history.check().is_err(), passes, "at {at_ms} ms");
    }
}
