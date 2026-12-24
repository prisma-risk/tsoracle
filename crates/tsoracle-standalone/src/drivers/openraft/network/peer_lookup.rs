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

//! The name lookups of the openraft peers and their limits. A lookup holds a blocking thread until
//! the resolver returns, and nothing can stop it earlier. [`PeerLookups`] limits the number of
//! lookups and can pass an unused answer to the next dial.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::FutureExt;
use futures::future::{BoxFuture, OptionFuture};
use hyper_util::client::legacy::connect::dns::Name;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};

use super::NodeId;

/// Lookups of one peer that can run before the slow rate of [`PEER_SLOW_LOOKUP_INTERVAL`] applies.
/// With one new dial each 0.9 s, this number is sufficient for 20 s without a name server.
pub(super) const PEER_FAST_LOOKUPS: usize = 24;

/// Time between two more lookups of one peer while at least [`PEER_FAST_LOOKUPS`] run. It is also
/// the time after which a peer gets a new lookup when the name server is back and all older lookups
/// still hang.
pub(super) const PEER_SLOW_LOOKUP_INTERVAL: Duration = Duration::from_secs(5);

/// Hard limit of the lookups of one peer.
///
/// - **Not too small.** With the default glibc options, a `SERVFAIL` between two silent servers
///   can make a lookup last 88 s with three search domains or 110 s with four. A truncated reply
///   followed by a stalled TCP retry can leave the lookup blocked indefinitely. If no lookup
///   ends, the limit comes after about 100 s of continuous dials.
/// - **Not too large.** The runtime of the server has 512 blocking threads, the default of tokio,
///   and other work needs some of them. The raft calls and the capability query have a pool each.
///   A cluster of 7 nodes, more than the 3 or 5 that we recommend, thus uses at most
///   6 peers * 2 pools * 40 = 480 threads.
pub(super) const PEER_MAX_LOOKUPS: usize = 40;

/// Give the next dial time to pick up a late answer, then require a fresh lookup.
pub(super) const LATE_ANSWER_TTL: Duration = Duration::from_secs(5);

/// Resolves a host name on a blocking thread.
pub(super) type Lookup = Arc<dyn Fn(&str) -> io::Result<Vec<SocketAddr>> + Send + Sync>;

/// The resolver of the operating system.
pub(super) fn system_lookup() -> Lookup {
    Arc::new(|host| Ok((host, 0).to_socket_addrs()?.collect()))
}

/// The lookups of one peer that run now, also those of dials that already ended.
///
/// Up to [`PEER_FAST_LOOKUPS`] start at once. Above that number, one more starts each
/// [`PEER_SLOW_LOOKUP_INTERVAL`], because it is possible that no old lookup ever ends. At
/// [`PEER_MAX_LOOKUPS`], a new lookup waits for the end of an old one.
pub(super) struct PeerLookups {
    target: NodeId,
    state: Mutex<LookupState>,
    changed: Notify,
}

#[derive(Default)]
struct LookupState {
    running: usize,
    last_slow_start: Option<Instant>,
    next_id: u64,
    newest_answer: Option<u64>,
    late_answer: Option<LateAnswer>,
    /// The warning about the hard limit is in the log. The next one needs a peer that had fewer
    /// than [`PEER_FAST_LOOKUPS`] between them.
    warned: bool,
}

struct LateAnswer {
    expires: Instant,
    addrs: Vec<SocketAddr>,
}

enum NextLookup {
    Answer(Vec<SocketAddr>),
    Start(RunningLookup),
}

enum LookupDecision {
    Ready(NextLookup),
    Wait { until: Option<Instant>, warn: bool },
}

impl LookupState {
    fn end_lookup(&mut self) {
        self.running -= 1;
        if self.running < PEER_FAST_LOOKUPS {
            self.warned = false;
        }
    }

    fn discard_expired_answer(&mut self, now: Instant) {
        if self
            .late_answer
            .as_ref()
            .is_some_and(|answer| now >= answer.expires)
        {
            self.late_answer = None;
        }
    }
}

/// One lookup and its place in the peer pool. The reply holds the place until it is delivered.
struct RunningLookup {
    owner: Arc<PeerLookups>,
    id: u64,
}

impl Drop for RunningLookup {
    fn drop(&mut self) {
        self.owner.state().end_lookup();
        self.owner.changed.notify_waiters();
    }
}

/// Return an unused answer to the peer. This also covers cancellation after the worker sent
/// the reply but before the dial read it.
struct LookupReply {
    running: RunningLookup,
    expires: Instant,
    addrs: Vec<SocketAddr>,
}

impl Drop for LookupReply {
    fn drop(&mut self) {
        if !self.addrs.is_empty() && Instant::now() < self.expires {
            let mut state = self.running.owner.state();
            if state.newest_answer == Some(self.running.id) {
                state.late_answer = Some(LateAnswer {
                    expires: self.expires,
                    addrs: std::mem::take(&mut self.addrs),
                });
            }
        }
        // RunningLookup releases the place and wakes the waiting dials after publication.
    }
}

impl PeerLookups {
    pub(super) fn new(target: NodeId) -> Arc<Self> {
        Arc::new(PeerLookups {
            target,
            state: Mutex::default(),
            changed: Notify::new(),
        })
    }

    /// No code can panic while it holds the lock, so a poisoned lock still has a correct state.
    fn state(&self) -> std::sync::MutexGuard<'_, LookupState> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub(super) fn is_idle(&self) -> bool {
        let mut state = self.state();
        state.discard_expired_answer(Instant::now());
        state.running == 0 && state.late_answer.is_none()
    }

    /// Wait for a late answer or for permission to start one more lookup.
    async fn next(self: &Arc<Self>) -> NextLookup {
        loop {
            // Register before the check, because `notify_waiters` stores nothing for a later wait.
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            let (until, warn) = match self.try_next() {
                LookupDecision::Wait { until, warn } => (until, warn),
                LookupDecision::Ready(ready) => return ready,
            };
            if warn {
                tracing::warn!(
                    peer = self.target,
                    lookups = PEER_MAX_LOOKUPS,
                    "name lookups of a raft peer hang; a new one waits until an old one ends"
                );
            }
            tokio::select! {
                () = changed => {}
                Some(()) = OptionFuture::from(until.map(sleep_until)) => {}
            }
        }
    }

    fn try_next(self: &Arc<Self>) -> LookupDecision {
        let now = Instant::now();
        let mut state = self.state();
        state.discard_expired_answer(now);
        if let Some(answer) = state.late_answer.take() {
            return LookupDecision::Ready(NextLookup::Answer(answer.addrs));
        }
        if state.running >= PEER_MAX_LOOKUPS {
            return LookupDecision::Wait {
                until: None,
                warn: !std::mem::replace(&mut state.warned, true),
            };
        }
        if state.running >= PEER_FAST_LOOKUPS {
            if let Some(last) = state.last_slow_start
                && now < last + PEER_SLOW_LOOKUP_INTERVAL
            {
                return LookupDecision::Wait {
                    until: Some(last + PEER_SLOW_LOOKUP_INTERVAL),
                    warn: false,
                };
            }
            state.last_slow_start = Some(now);
        }
        state.running += 1;
        let id = state.next_id;
        state.next_id += 1;
        LookupDecision::Ready(NextLookup::Start(RunningLookup {
            owner: self.clone(),
            id,
        }))
    }
}

impl RunningLookup {
    fn reply(self, addrs: Vec<SocketAddr>) -> LookupReply {
        if !addrs.is_empty() {
            let mut state = self.owner.state();
            if state.newest_answer.is_none_or(|id| id < self.id) {
                state.newest_answer = Some(self.id);
                state.late_answer = None;
            }
        }
        LookupReply {
            running: self,
            expires: Instant::now() + LATE_ANSWER_TTL,
            addrs,
        }
    }
}

/// The resolver of the connector, with the limits on the lookups of one peer.
#[derive(Clone)]
pub(super) struct PeerResolver {
    pub(super) lookup: Lookup,
    pub(super) lookups: Arc<PeerLookups>,
}

impl tonic::codegen::Service<Name> for PeerResolver {
    type Response = std::vec::IntoIter<SocketAddr>;
    type Error = io::Error;
    type Future = BoxFuture<'static, io::Result<Self::Response>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, name: Name) -> Self::Future {
        let lookup = self.lookup.clone();
        let lookups = self.lookups.clone();
        async move {
            match lookups.next().await {
                NextLookup::Answer(addrs) => Ok(addrs.into_iter()),
                NextLookup::Start(running) => {
                    let mut reply = tokio::task::spawn_blocking(move || {
                        lookup(name.as_str()).map(|addrs| running.reply(addrs))
                    })
                    .await
                    .map_err(io::Error::other)??;
                    Ok(std::mem::take(&mut reply.addrs).into_iter())
                }
            }
        }
        .boxed()
    }
}

#[cfg(test)]
impl PeerLookups {
    pub(super) fn running_count(&self) -> usize {
        self.state().running
    }

    pub(super) fn has_late_answer(&self) -> bool {
        self.state().late_answer.is_some()
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::timeout;

    use super::*;

    async fn start(lookups: &Arc<PeerLookups>) -> RunningLookup {
        match lookups.next().await {
            NextLookup::Start(lookup) => lookup,
            NextLookup::Answer(_) => panic!("no lookup returned an answer"),
        }
    }

    async fn fill(lookups: &Arc<PeerLookups>) -> Vec<(u64, RunningLookup)> {
        let from = Instant::now();
        let mut running = Vec::new();
        for _ in 0..PEER_MAX_LOOKUPS {
            let lookup = timeout(Duration::from_secs(600), start(lookups))
                .await
                .unwrap();
            running.push((from.elapsed().as_secs(), lookup));
        }
        running
    }

    fn assert_wait_at_limit(lookups: &Arc<PeerLookups>, expected_warn: bool) {
        assert!(matches!(
            lookups.try_next(),
            LookupDecision::Wait { until: None, warn } if warn == expected_warn
        ));
    }

    /// The first 24 lookups start immediately, then one starts every 5 s, up to 40. Only the
    /// first wait at the limit warns. Another warning needs fewer than 24 running lookups first.
    #[tokio::test(start_paused = true)]
    async fn lookups_that_never_end_have_a_slow_rate_and_a_hard_limit() {
        let lookups = PeerLookups::new(7);
        let mut running = fill(&lookups).await;
        let starts: Vec<u64> = running.iter().map(|(at, _)| *at).collect();
        let mut expected = vec![0; 24];
        expected.extend((0..16).map(|number| 5 * number));
        assert_eq!(starts, expected);
        assert_wait_at_limit(&lookups, true);
        assert_wait_at_limit(&lookups, false);
        assert!(
            timeout(Duration::from_secs(600), start(&lookups))
                .await
                .is_err()
        );

        running.pop();
        running.push((0, start(&lookups).await));
        assert_wait_at_limit(&lookups, false);

        running.truncate(23);
        while running.len() < PEER_MAX_LOOKUPS {
            running.push((0, start(&lookups).await));
        }
        assert_wait_at_limit(&lookups, true);

        drop(running);
        assert!(lookups.is_idle());
    }

    /// A lookup that waits at the hard limit starts as soon as an old one ends.
    #[tokio::test(start_paused = true)]
    async fn a_lookup_at_the_hard_limit_starts_when_an_old_one_ends() {
        let lookups = PeerLookups::new(7);
        let mut running = fill(&lookups).await;
        tokio::time::advance(PEER_SLOW_LOOKUP_INTERVAL).await;
        let from = Instant::now();
        let end_one = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            running.pop();
        };
        let (_lookup, ()) = tokio::join!(start(&lookups), end_one);
        assert_eq!(from.elapsed().as_secs(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_answer_is_recent_single_use_and_cannot_replace_a_newer_answer() {
        let lookups = PeerLookups::new(7);
        let old_addr = SocketAddr::from(([127, 0, 0, 1], 0));
        let new_addr = SocketAddr::from(([127, 0, 0, 2], 0));

        let old = start(&lookups).await;
        let older = start(&lookups).await;
        let new = start(&lookups).await;
        drop(new.reply(vec![new_addr]));
        drop(old.reply(vec![old_addr]));
        tokio::time::advance(Duration::from_millis(4999)).await;
        assert!(matches!(lookups.next().await, NextLookup::Answer(addrs) if addrs == [new_addr]));
        drop(older.reply(vec![old_addr]));
        assert!(
            lookups.is_idle(),
            "an older lookup must not publish after consumption"
        );

        let next = start(&lookups).await;
        drop(next.reply(vec![old_addr]));
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(matches!(lookups.next().await, NextLookup::Start(_)));
    }
}
