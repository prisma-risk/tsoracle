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
//! the resolver returns, and nothing can stop it earlier. [`PeerLookups`] has the rule that keeps
//! their number small and still lets a peer come back when no old lookup ends.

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
/// - **Not too small.** The resolver of glibc with its default options gives up after 56 s at the
///   latest: three name servers that do not answer, and a short name with a search list of three
///   domains. With 60 s for each lookup, 24 + 60 / 5 + 1 = 37 run at one time. Such a resolver thus
///   never reaches the limit, whatever the length of the outage. If a lookup never ends, the limit
///   comes after about 100 s.
/// - **Not too large.** The runtime of the server has 512 blocking threads, the default of tokio,
///   and other work needs some of them. The raft calls and the capability query have a pool each.
///   A cluster of 7 nodes, more than the 3 or 5 that we recommend, thus uses at most
///   6 peers * 2 pools * 40 = 480 threads.
pub(super) const PEER_MAX_LOOKUPS: usize = 40;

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
    ended: Notify,
}

#[derive(Default)]
struct LookupState {
    running: usize,
    last_slow_start: Option<Instant>,
    /// The warning about the hard limit is in the log. The next one needs a peer that had fewer
    /// than [`PEER_FAST_LOOKUPS`] between them.
    warned: bool,
}

/// One lookup that runs. Its thread holds it.
struct RunningLookup(Arc<PeerLookups>);

impl Drop for RunningLookup {
    fn drop(&mut self) {
        {
            let mut state = self.0.state();
            state.running -= 1;
            if state.running < PEER_FAST_LOOKUPS {
                state.warned = false;
            }
        }
        self.0.ended.notify_waiters();
    }
}

impl PeerLookups {
    pub(super) fn new(target: NodeId) -> Arc<Self> {
        Arc::new(PeerLookups {
            target,
            state: Mutex::default(),
            ended: Notify::new(),
        })
    }

    /// No code can panic while it holds the lock, so a poisoned lock still has a correct state.
    fn state(&self) -> std::sync::MutexGuard<'_, LookupState> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub(super) fn is_idle(&self) -> bool {
        self.state().running == 0
    }

    /// Wait until one more lookup can start.
    async fn start(self: Arc<Self>) -> RunningLookup {
        loop {
            // Register before the check, because `notify_waiters` stores nothing for a later wait.
            let mut ended = std::pin::pin!(self.ended.notified());
            ended.as_mut().enable();
            let next_slow_start = match self.try_start() {
                Ok(()) => return RunningLookup(self.clone()),
                Err(next_slow_start) => next_slow_start,
            };
            tokio::select! {
                () = ended => {}
                Some(()) = OptionFuture::from(next_slow_start.map(sleep_until)) => {}
            }
        }
    }

    /// Count one more lookup. If it cannot start, the error has the time at which it can, or `None`
    /// at the hard limit.
    fn try_start(&self) -> Result<(), Option<Instant>> {
        let mut state = self.state();
        if state.running >= PEER_MAX_LOOKUPS {
            let warned = std::mem::replace(&mut state.warned, true);
            drop(state);
            if !warned {
                tracing::warn!(
                    peer = self.target,
                    lookups = PEER_MAX_LOOKUPS,
                    "name lookups of a raft peer hang; a new one waits until an old one ends"
                );
            }
            return Err(None);
        }
        if state.running >= PEER_FAST_LOOKUPS {
            let now = Instant::now();
            if let Some(last) = state.last_slow_start
                && now < last + PEER_SLOW_LOOKUP_INTERVAL
            {
                return Err(Some(last + PEER_SLOW_LOOKUP_INTERVAL));
            }
            state.last_slow_start = Some(now);
        }
        state.running += 1;
        Ok(())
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
            let running = lookups.start().await;
            let addrs = tokio::task::spawn_blocking(move || {
                // The thread holds this, because it outlives a dial that is dropped.
                let _running = running;
                lookup(name.as_str())
            });
            Ok(addrs.await.map_err(io::Error::other)??.into_iter())
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::timeout;
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl MakeWriter<'_> for Log {
        type Writer = Log;
        fn make_writer(&self) -> Log {
            self.clone()
        }
    }

    impl Log {
        fn lines(&self) -> Vec<String> {
            let bytes = self.0.lock().unwrap().clone();
            let text = String::from_utf8(bytes).unwrap();
            text.lines().map(str::to_owned).collect()
        }
    }

    /// Start lookups that never end, until no more can start or 100 run. Returns them with the start
    /// times.
    async fn fill(lookups: &Arc<PeerLookups>) -> Vec<(u64, RunningLookup)> {
        let from = Instant::now();
        let mut running = Vec::new();
        while running.len() < 100
            && let Ok(lookup) = timeout(Duration::from_secs(600), lookups.clone().start()).await
        {
            running.push((from.elapsed().as_secs(), lookup));
        }
        running
    }

    /// 24 lookups start at once and one more each 5 s, up to 40. Then none starts, and the log has
    /// one warning, whatever the number of calls that wait. A lookup that ends gives its place to
    /// the next one. When fewer than 24 run, the rules start from the beginning.
    #[tokio::test(start_paused = true)]
    async fn lookups_that_never_end_have_a_slow_rate_and_a_hard_limit() {
        let log = Log::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(log.clone())
            .with_ansi(false)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let lookups = PeerLookups::new(7);

        let mut running = fill(&lookups).await;
        let starts: Vec<u64> = running.iter().map(|(at, _)| *at).collect();
        let mut expected = vec![0; 24];
        expected.extend((0..16).map(|number| 5 * number));
        assert_eq!(starts, expected);
        assert!(fill(&lookups).await.is_empty());
        assert_eq!(log.lines().len(), 1, "{:?}", log.lines());
        assert!(log.lines()[0].contains("WARN") && log.lines()[0].contains("peer=7 lookups=40"));

        running.pop();
        running.extend(fill(&lookups).await);
        assert_eq!((running.len(), log.lines().len()), (40, 1));

        running.truncate(23);
        running.extend(fill(&lookups).await);
        assert_eq!((running.len(), log.lines().len()), (40, 2));

        drop(running);
        assert!(lookups.is_idle());
    }

    /// A lookup that waits at the hard limit starts as soon as an old one ends.
    #[tokio::test(start_paused = true)]
    async fn a_lookup_at_the_hard_limit_starts_when_an_old_one_ends() {
        let lookups = PeerLookups::new(7);
        let mut running = fill(&lookups).await;
        let from = Instant::now();
        let end_one = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            running.pop();
        };
        let (_lookup, ()) = tokio::join!(lookups.clone().start(), end_one);
        assert_eq!(from.elapsed().as_secs(), 3);
    }
}
