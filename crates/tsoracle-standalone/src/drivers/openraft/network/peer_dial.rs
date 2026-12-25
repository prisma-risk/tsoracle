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

//! The dials of the openraft peers: name lookup, TCP and TLS, their limits, and the pool that the
//! calls to a peer share. A dial that hangs does not stop a later one. [`PeerNetwork::client`] has
//! the rule for that.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared, select_all};
use hyper_util::client::legacy::connect::HttpConnector;
use openraft::error::{RPCError, Unreachable};
use tokio::sync::Mutex;
use tokio::time::{Instant, timeout_at};
use tonic::transport::{Channel, ClientTlsConfig};
use tsoracle_driver_openraft::TypeConfig;

use super::peer_lookup::{PeerLookups, PeerResolver};
use super::proto::raft_peer_service_client::RaftPeerServiceClient;
use super::{NodeId, PeerNetwork};

/// Limit of the TCP connect of a dial. A peer that restarts can get a new address while its name
/// still resolves to the old one. Nothing answers there, and without a limit the kernel tries for
/// about two minutes.
pub(super) const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// Limit of a complete dial: name lookup, TCP connect and TLS handshake. It is also the limit of
/// each reconnect that tonic does on a pooled channel. A dial that hangs does not stop a later one,
/// so this limit frees its socket. A name lookup can outlast the dial and give the next dial
/// its answer.
pub(super) const PEER_DIAL_TIMEOUT: Duration = Duration::from_secs(30);

/// Age of the newest incomplete dial at which a call starts one more beside it. It is shorter than
/// the default minimum time between two elections, 1 s. Each election thus gets a new dial, also
/// when all earlier ones hang.
pub(super) const PEER_NEXT_DIAL_AFTER: Duration = Duration::from_millis(900);

/// HTTP/2 keepalive of a peer channel. It pings only while a call is open. A peer that goes away
/// without a FIN or an RST thus fails a snapshot after the interval plus the timeout, and not at
/// [`SNAPSHOT_SEND_TIMEOUT`](super::SNAPSHOT_SEND_TIMEOUT). A unary call does not depend on it,
/// because it ends at its own deadline.
pub(super) const PEER_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// Time that the peer has to answer a keepalive ping. A ping waits behind the data that is already
/// on its way, and the flow control window of the receiver permits up to 1 MiB of that. The largest
/// state is about 2.7 MB, so [`SNAPSHOT_STREAM_TIMEOUT`](super::SNAPSHOT_STREAM_TIMEOUT) permits a
/// link of only 45 KB/s, and 1 MiB then needs about 23 s. With a shorter timeout, each snapshot on
/// such a link would fail although the peer is alive.
pub(super) const PEER_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(25);

// ---------------------------------------------------------------------------
// One dial.
// ---------------------------------------------------------------------------

/// Connect to `addr`. A dial or channel reconnect can use one recent answer left by a canceled
/// dial. Otherwise it resolves the name again.
async fn dial(
    addr: String,
    tls: Option<ClientTlsConfig>,
    resolver: PeerResolver,
) -> Result<PeerClient, Unreachable<TypeConfig>> {
    let endpoint = match tls {
        Some(tls) => Channel::from_shared(format!("https://{addr}"))
            .map_err(|err| Unreachable::new(&err))?
            .tls_config(tls)
            .map_err(|err| Unreachable::new(&err))?,
        None => {
            Channel::from_shared(format!("http://{addr}")).map_err(|err| Unreachable::new(&err))?
        }
    }
    .connect_timeout(PEER_DIAL_TIMEOUT)
    .http2_keep_alive_interval(PEER_KEEPALIVE_INTERVAL)
    .keep_alive_timeout(PEER_KEEPALIVE_TIMEOUT);
    // For a connector of its caller, tonic applies the connect timeout to TCP and TLS together, and
    // for its own connector to TCP only. The other settings are those of its own connector.
    let mut tcp = HttpConnector::new_with_resolver(resolver);
    tcp.enforce_http(false);
    tcp.set_nodelay(true);
    tcp.set_connect_timeout(Some(PEER_CONNECT_TIMEOUT));
    let channel = endpoint
        .connect_with_connector(tcp)
        .await
        .map_err(|err| Unreachable::new(&err))?;
    Ok(PeerClient::new(channel))
}

// ---------------------------------------------------------------------------
// The pool.
// ---------------------------------------------------------------------------

pub(super) type PeerClient = RaftPeerServiceClient<Channel>;

/// A dial of one peer, shared by the calls that need it. A complete dial stays in the pool as the
/// connection.
///
/// The dial makes progress while a call waits for it, and it can outlast that call. On a link where
/// the TCP and TLS handshakes take longer than a heartbeat deadline, the next heartbeat thus
/// continues the dial. A dial that ended with each call would never connect such a peer.
pub(super) type PeerDial = Shared<BoxFuture<'static, Result<PeerClient, Unreachable<TypeConfig>>>>;

pub(super) type Pool = Arc<Mutex<HashMap<(NodeId, String), PeerDials>>>;

/// The dials of one peer at one address, the oldest first. When one of them connects, it is the
/// only one that stays.
pub(super) struct PeerDials {
    started: Vec<(Instant, PeerDial)>,
    lookups: Arc<PeerLookups>,
}

impl PeerDials {
    pub(super) fn new(target: NodeId) -> Self {
        PeerDials {
            started: Vec::new(),
            lookups: PeerLookups::new(target),
        }
    }

    pub(super) fn add(&mut self, dial: PeerDial) {
        self.started.push((Instant::now(), dial));
    }

    pub(super) fn holds(&self, dial: &PeerDial) -> bool {
        self.started.iter().any(|(_, other)| other.ptr_eq(dial))
    }

    fn connection(&self) -> Option<&PeerDial> {
        let connected = |dial: &&PeerDial| matches!(dial.peek(), Some(Ok(_)));
        self.started.iter().map(|(_, dial)| dial).find(connected)
    }

    /// Remove each incomplete dial that is past its limit. Its own timer runs only while a call
    /// waits for it, and that is never again the case for a peer that left the membership.
    fn drop_expired(&mut self) {
        let now = Instant::now();
        self.started
            .retain(|(at, dial)| dial.peek().is_some() || now < *at + PEER_DIAL_TIMEOUT);
    }

    /// An entry without a dial stays while a lookup runs, because it holds the limit for them.
    fn is_unused(&self) -> bool {
        self.started.is_empty() && self.lookups.is_idle()
    }
}

fn sweep(pool: &mut HashMap<(NodeId, String), PeerDials>) {
    pool.retain(|_, peer| {
        peer.drop_expired();
        !peer.is_unused()
    });
}

/// The pool entry that a call uses. A failed call removes its entry through this value and not by
/// the name of the peer: when an old call fails late, the pool can already have a new dial or
/// connection for the same peer.
pub(super) struct PooledDial {
    pub(super) pool: Pool,
    pub(super) key: (NodeId, String),
    /// Never polled itself, only its clones. A handle that was polled to its end no longer knows
    /// its dial, and `ptr_eq` is then false.
    pub(super) dial: PeerDial,
}

impl PooledDial {
    /// Remove this dial from the pool. A different dial of the same peer stays.
    pub(super) async fn evict(&self) {
        let mut pool = self.pool.lock().await;
        if let Some(peer) = pool.get_mut(&self.key) {
            peer.started.retain(|(_, dial)| !dial.ptr_eq(&self.dial));
            if peer.is_unused() {
                pool.remove(&self.key);
            }
        }
    }

    /// This dial connected: drop the other dials of the peer.
    async fn keep_only_this(&self) {
        if let Some(peer) = self.pool.lock().await.get_mut(&self.key)
            && peer.holds(&self.dial)
        {
            peer.started.retain(|(_, dial)| dial.ptr_eq(&self.dial));
        }
    }
}

impl PeerNetwork {
    pub(super) fn pool_key(&self) -> (NodeId, String) {
        (self.target, self.addr.clone())
    }

    fn pooled(&self, dial: PeerDial) -> PooledDial {
        PooledDial {
            pool: self.pool.clone(),
            key: self.pool_key(),
            dial,
        }
    }

    /// Return the pooled client of a complete dial, if there is one.
    pub(super) async fn connected(&self) -> Option<(PooledDial, PeerClient)> {
        let mut pool = self.pool.lock().await;
        sweep(&mut pool);
        let dial = pool.get(&self.pool_key())?.connection()?.clone();
        let client = dial.peek()?.as_ref().ok()?.clone();
        Some((self.pooled(dial), client))
    }

    /// Return the dials that a call can wait for, and the time at which it must look again. If no
    /// dial is younger than [`PEER_NEXT_DIAL_AFTER`], start one and add it to `own`.
    ///
    /// The newest dial is the first one, and the call must poll them in this order. When one more
    /// name lookup can start, the first dial that asks gets it. The newest dial has the most time
    /// left to use the answer.
    async fn dials(&self, own: &mut Vec<PeerDial>) -> (Vec<PeerDial>, Instant) {
        let now = Instant::now();
        let mut pool = self.pool.lock().await;
        sweep(&mut pool);
        let peer = pool
            .entry(self.pool_key())
            .or_insert_with(|| PeerDials::new(self.target));
        // Release expired dials before waiting again so their unused lookup replies can be reused.
        own.retain(|dial| peer.holds(dial));
        let mut look_again = match peer.started.last() {
            Some((at, _)) => *at + PEER_NEXT_DIAL_AFTER,
            None => now,
        };
        if peer.connection().is_none() && look_again <= now {
            let resolver = PeerResolver {
                lookup: self.lookup.clone(),
                lookups: peer.lookups.clone(),
            };
            let new = dial(self.addr.clone(), self.tls.clone(), resolver)
                .boxed()
                .shared();
            peer.add(new.clone());
            own.push(new);
            look_again = now + PEER_NEXT_DIAL_AFTER;
        }
        let newest_first = peer.started.iter().rev();
        let dials = newest_first.map(|(_, dial)| dial.clone()).collect();
        (dials, look_again)
    }

    /// Return a cached (or freshly connected) tonic client to the target, with its pool entry.
    ///
    /// The caller sets the time that it can wait. The calls to one peer share its dials, and the
    /// pool lock is not held while a dial runs. The first dial that connects is used.
    ///
    /// A dial can hang in the name lookup or in the TLS handshake. It then must not be the only way
    /// to the peer, or an election has to wait for it. A call thus starts one more dial when the
    /// newest one is [`PEER_NEXT_DIAL_AFTER`] old. It replaces no dial: a slow one can still
    /// connect, and it is not known which of them is slow and which one hangs.
    ///
    /// If a dial that a different call started fails, this call goes on, because the failed dial
    /// can have resolved the name before the peer got its present address.
    pub(super) async fn client(&self) -> Result<(PooledDial, PeerClient), RPCError<TypeConfig>> {
        let mut own = Vec::new();
        loop {
            let (mut dials, look_again) = self.dials(&mut own).await;
            let first = select_all(dials.iter().cloned());
            let Ok((result, index, _)) = timeout_at(look_again, first).await else {
                continue;
            };
            let entry = self.pooled(dials.swap_remove(index));
            match result {
                Ok(client) => {
                    entry.keep_only_this().await;
                    return Ok((entry, client));
                }
                Err(error) => {
                    entry.evict().await;
                    if own.iter().any(|dial| dial.ptr_eq(&entry.dial)) {
                        return Err(RPCError::Unreachable(error));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
impl PeerDials {
    pub(super) fn lookup_state(&self) -> &Arc<PeerLookups> {
        &self.lookups
    }

    pub(super) fn dial_count(&self) -> usize {
        self.started.len()
    }
}
