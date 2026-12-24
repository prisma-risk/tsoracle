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

#![doc = include_str!("../README.md")]
// Panic policy (see CONTRIBUTING.md). `cfg_attr(not(test), ...)` skips the lint
// for the lib's own unit tests; integration tests are separate compilation units.
#![cfg_attr(not(test), warn(clippy::unwrap_used, clippy::expect_used))]

mod arrival;
mod attempt;
mod budget;
mod caller_deadline;
mod channel_pool;
mod driver;
mod driver_supervisor;
mod error;
mod leader_hint;
mod pass;
mod response;
mod retry;
mod retry_policy;
mod seq_attempt;
mod transport;
mod worklist;

#[cfg(test)]
mod test_support;

pub use error::ClientError;
pub use retry_policy::RetryPolicy;
pub use seq_attempt::SeqBlock;
pub use transport::BoxError;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;
use tonic::transport::Channel;
use tsoracle_core::{Epoch, LOGICAL_MAX, Timestamp};
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;

/// The server's per-call cap on requested timestamps, fixed by the 18-bit
/// logical width. Callers asking for more than this can't be served by any
/// single RPC; the client rejects them up-front rather than burning a queue
/// slot and round-trip to learn the same thing from the server.
pub(crate) const MAX_TIMESTAMPS_PER_RPC: u32 = LOGICAL_MAX + 1;

use crate::arrival::{ObservedChannel, StatusClass, observe};
use crate::caller_deadline::CallerDeadline;
use crate::channel_pool::ChannelPool;

type ControlPlaneChannel = (
    String,
    Duration,
    crate::budget::PairBudget,
    Channel,
    Arc<OnceCell<Channel>>,
);

pub struct ClientBuilder {
    endpoints: Vec<String>,
    flush_interval: Duration,
    connector: Option<Arc<crate::transport::ChannelConnector>>,
    tls_required: bool,
    retry_policy: RetryPolicy,
}

impl ClientBuilder {
    pub fn endpoints(endpoints: Vec<String>) -> Self {
        ClientBuilder {
            endpoints,
            flush_interval: Duration::from_millis(1),
            connector: None,
            tls_required: false,
            retry_policy: RetryPolicy::default(),
        }
    }

    pub fn batch_flush_interval(mut self, flush_interval: Duration) -> Self {
        self.flush_interval = flush_interval;
        self
    }

    /// Override the default [`RetryPolicy`].
    ///
    /// The policy controls per-attempt deadlines, the overall deadline
    /// across all candidate endpoints, the cap on attempts, and the
    /// jittered backoff base. The per-attempt deadline is also pushed
    /// down to `tonic::transport::Endpoint::connect_timeout` and
    /// `Endpoint::timeout` for the built-in default and TLS transport
    /// paths so a blackholed peer fails fast at the transport layer.
    /// User-supplied [`Self::channel_connector`] closures own their
    /// own Endpoint config; the policy still bounds the retry loop's
    /// outer `tokio::time::timeout` around them.
    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    /// Configure the client to dial bare endpoints with TLS. Bare `host:port`
    /// becomes `https://host:port`; explicit `http://...` endpoints supplied
    /// in [`Self::endpoints`] remain plaintext; explicit `https://...`
    /// endpoints use the provided TLS config.
    ///
    /// Wire-supplied `http://...` leader-hint trailers are NOT honored under
    /// `tls_config` — they are dropped to prevent a contacted peer from
    /// downgrading the transport. Operator-supplied configuration still wins;
    /// untrusted wire input does not.
    ///
    /// Setting both [`Self::channel_connector`] and `tls_config` is allowed;
    /// the last call wins (standard builder semantics). Calling
    /// `channel_connector` after `tls_config` also clears the
    /// reject-plaintext-hint policy, since the caller-owned connector owns
    /// its own scheme policy.
    #[cfg(any(feature = "tls-rustls", feature = "tls-native"))]
    pub fn tls_config(mut self, cfg: tonic::transport::ClientTlsConfig) -> Self {
        self.connector = Some(crate::transport::tls_connector(
            cfg,
            self.retry_policy.clone(),
        ));
        self.tls_required = true;
        self
    }

    /// Replace the default plaintext channel construction with a caller-owned
    /// closure. The closure is invoked on first use of each endpoint —
    /// configured endpoints and leader-hint redirects alike. Errors returned
    /// from the closure surface as [`ClientError::Connector`].
    ///
    /// See module docs for the interaction with [`Self::tls_config`]
    /// (last-wins) and the scheme matrix. A caller-owned connector replaces
    /// the built-in TLS plumbing entirely, including the
    /// reject-plaintext-leader-hint policy — the closure is responsible for
    /// whatever scheme policy it wants to enforce.
    pub fn channel_connector<F, Fut>(mut self, connector: F) -> Self
    where
        F: Fn(&str) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<tonic::transport::Channel, crate::BoxError>>
            + Send
            + 'static,
    {
        let wrapped: Arc<crate::transport::ChannelConnector> = Arc::new(move |endpoint: &str| {
            let fut = connector(endpoint);
            Box::pin(async move { fut.await.map_err(ClientError::Connector) })
        });
        self.connector = Some(wrapped);
        self.tls_required = false;
        self
    }

    pub async fn build(self) -> Result<Client, ClientError> {
        if self.endpoints.is_empty() {
            return Err(ClientError::NoReachableEndpoints);
        }
        let pool = Arc::new(ChannelPool::new(
            self.endpoints,
            self.connector,
            self.tls_required,
            self.retry_policy,
        ));
        let deadline = CallerDeadline::new(
            pool.retry_policy().overall_deadline,
            pool.last_refusal().clone(),
        );
        let pool_for_rpc = pool.clone();
        let driver = driver::Driver::spawn(
            move |count, deadline| {
                let pool = pool_for_rpc.clone();
                Box::pin(async move { retry::issue_rpc(&pool, count, deadline).await })
            },
            self.flush_interval,
            deadline,
        );
        Ok(Client { pool, driver })
    }
}

pub struct Client {
    pool: Arc<ChannelPool>,
    driver: driver::Driver,
}

impl Client {
    pub async fn connect(endpoints: Vec<String>) -> Result<Self, ClientError> {
        ClientBuilder::endpoints(endpoints).build().await
    }

    /// The endpoint the client currently believes is the leader, or `None`
    /// if no leader has been observed yet or the cached entry has aged past
    /// the configured `leader_ttl`.
    ///
    /// Read-only diagnostic surface for ops dashboards and integration tests
    /// asserting that a client has converged to the expected leader. It
    /// reflects the cache as last updated by a completed RPC — it neither
    /// triggers nor waits on any network round-trip, and the TTL check is
    /// lazy (an expired entry reads as `None`). An endpoint that just failed
    /// stays in the cache until a peer names another leader, although
    /// [`Client::get_ts`] and the sequence calls no longer start with it.
    pub fn cached_leader(&self) -> Option<String> {
        self.pool.cached_leader()
    }

    /// Request one timestamp.
    ///
    /// While the cluster has no leader, the call waits for the next one and asks
    /// again, for at most [`RetryPolicy::overall_deadline`] from its start. It
    /// then returns `ClientError::Rpc` with the `FAILED_PRECONDITION` of the
    /// servers. Use a shorter `overall_deadline` to get this error earlier.
    pub async fn get_ts(&self) -> Result<Timestamp, ClientError> {
        Ok(self.driver.request(1).await?[0])
    }

    /// Request `count` timestamps with one call. The timestamps are consecutive.
    ///
    /// The call waits for the next leader as [`Client::get_ts`] does.
    pub async fn get_ts_batch(&self, count: u32) -> Result<Vec<Timestamp>, ClientError> {
        if count == 0 || count > MAX_TIMESTAMPS_PER_RPC {
            return Err(ClientError::InvalidCount(count));
        }
        self.driver.request(count).await
    }

    /// Request a contiguous block of `count` dense ordinals for the given
    /// sequence `key`.
    ///
    /// **Non-idempotent:** if this call returns `ClientError::SeqUncertain` it
    /// means a commit may or may not have occurred on the server — do NOT
    /// silently retry, as that would risk spending a second block. The caller
    /// must resolve the ambiguity (e.g. by reading back the current counter
    /// with a coordinator-level read) before re-issuing.
    ///
    /// All other errors are pre-commit-certain (the server rejected the request
    /// before any durable advance) and are safe to retry.
    ///
    /// While the cluster has no leader, the call waits for the next one and asks
    /// again, within [`RetryPolicy::overall_deadline`]. It sends a request again
    /// only after a server refused it because that server does not lead. Upgrade
    /// the servers before the clients: an older server can send this refusal after
    /// the advance, and the repeated request then leaves a hole in the sequence. No
    /// value is issued twice.
    ///
    /// The client only pre-rejects universally-invalid inputs — an empty/oversized
    /// `key` and a zero `count` (a block always covers at least one ordinal).
    /// The upper bound on `count` is the server's configured
    /// `ServerBuilder::max_seq_count`, which is deployment-specific, so the client
    /// does not second-guess it: an over-cap `count` is forwarded and the server
    /// rejects it with `INVALID_ARGUMENT` (surfaced as `ClientError::Rpc`). This
    /// keeps a client built against one cap correct against a server configured
    /// with another.
    pub async fn get_seq(&self, key: &str, count: u32) -> Result<SeqBlock, ClientError> {
        if key.is_empty() || key.len() > tsoracle_core::MAX_SEQ_KEY_LEN {
            return Err(ClientError::InvalidSeqKey);
        }
        if count == 0 {
            return Err(ClientError::InvalidCount(0));
        }
        retry::issue_seq_rpc(&self.pool, key, count).await
    }

    /// Atomically request contiguous dense blocks for several DISTINCT keys in
    /// one round-trip. Returns one [`SeqBlock`] per entry, in request order.
    ///
    /// **Non-idempotent (whole batch):** on `ClientError::SeqUncertain` the
    /// entire batch may or may not have committed — do NOT retry; reconcile
    /// first (the atomic server contract means it is all-or-nothing, so there is
    /// never a partial mix to untangle). All other errors are pre-commit-certain.
    ///
    /// The call waits for the next leader as [`Client::get_seq`] does.
    ///
    /// Client-side pre-checks reject only universally-invalid input: an empty
    /// batch, a duplicate key, an empty/oversized key, or a zero count. The
    /// per-entry count cap and the batch-size cap are server-side and are
    /// forwarded for the server to reject, so a client built against one
    /// configuration stays correct against a server with another.
    pub async fn get_seq_batch(
        &self,
        entries: &[(&str, u32)],
    ) -> Result<Vec<SeqBlock>, ClientError> {
        if entries.is_empty() {
            return Err(ClientError::InvalidCount(0));
        }
        let mut seen = std::collections::HashSet::with_capacity(entries.len());
        for (key, count) in entries {
            if key.is_empty() || key.len() > tsoracle_core::MAX_SEQ_KEY_LEN {
                return Err(ClientError::InvalidSeqKey);
            }
            if *count == 0 {
                return Err(ClientError::InvalidCount(0));
            }
            if !seen.insert(*key) {
                // Distinct-key contract — mirror the server's pre-commit reject.
                return Err(ClientError::InvalidSeqKey);
            }
        }
        retry::issue_seq_batch_rpc(&self.pool, entries).await
    }

    async fn control_plane_channel(&self) -> Result<ControlPlaneChannel, ClientError> {
        let endpoint = self
            .pool
            .cached_leader()
            .or_else(|| self.pool.iter_round_robin().into_iter().next())
            .ok_or(ClientError::NoReachableEndpoints)?;
        let budget = self.pool.retry_policy().per_attempt_deadline;
        let pair = crate::budget::PairBudget::start(budget);
        let (channel, cell) =
            match tokio::time::timeout(budget, self.pool.channel_with_cell(&endpoint)).await {
                Ok(Ok(leased)) => leased,
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    return Err(ClientError::Rpc(tonic::Status::deadline_exceeded(format!(
                        "connect exceeded per_attempt_deadline of {budget:?}"
                    ))));
                }
            };
        Ok((endpoint, budget, pair, channel, cell))
    }

    async fn control_plane_rpc<ProtoResponse, Output, Rpc, RpcFuture, Map>(
        &self,
        rpc: Rpc,
        map: Map,
    ) -> Result<Output, ClientError>
    where
        Rpc: FnOnce(TsoServiceClient<ObservedChannel>) -> RpcFuture,
        RpcFuture: Future<Output = Result<tonic::Response<ProtoResponse>, tonic::Status>>,
        Map: FnOnce(ProtoResponse) -> Result<ControlPlaneReply<Output>, ClientError>,
    {
        let (endpoint, budget, pair, channel, cell) = self.control_plane_channel().await?;
        let (svc, arrival) = observe(channel);
        let rpc_budget = pair.remaining();
        let (status, class) = match tokio::time::timeout(rpc_budget, rpc(svc)).await {
            Ok(Ok(response)) => {
                let reply = map(response.into_inner())?;
                // A reply only the serving leader can produce refreshes the cached leader under the same monotone-forward rule a successful `get_ts` uses. Without it a caller that only issues lease RPCs keeps a seated hint for exactly `leader_ttl`, then falls back to the first configured endpoint and is redirected again, once per TTL.
                if let Some(epoch) = reply.leader_epoch {
                    self.pool.record_success(&endpoint, epoch.0);
                }
                return Ok(reply.output);
            }
            Ok(Err(status)) => {
                // A NOT_LEADER reply with a leader hint is a redirect over a healthy channel. The call stays single-attempt, but the hint is seated under the same epoch-monotone rule `get_ts` uses, so the caller's retry targets the leader. Without it every retry returns to the first configured endpoint, and behind a load-balanced address to whichever member that channel first reached. Lease precondition refusals share the status code but carry no hint trailer, so they leave the cache alone.
                if status.code() == tonic::Code::FailedPrecondition
                    && matches!(
                        crate::channel_pool::decode_leader_hint(&status),
                        crate::channel_pool::LeaderHintLookup::Decoded(_)
                    )
                {
                    let _ = crate::leader_hint::classify_not_leader_hint(
                        &self.pool,
                        &endpoint,
                        status.clone(),
                    );
                }
                let class = arrival.classify(&status);
                (status, class)
            }
            // No answer came in time, so the eviction tail below drops the
            // possibly-half-open channel — matching the `get_ts` attempt path.
            Err(_) => {
                let status = tonic::Status::deadline_exceeded(format!(
                    "rpc exceeded its share of per_attempt_deadline \
                     ({rpc_budget:?} of {budget:?})"
                ));
                (status, StatusClass::OutOfService)
            }
        };
        if class == StatusClass::OutOfService {
            self.pool.evict_if_current(&endpoint, &cell);
        }
        Err(ClientError::Rpc(status))
    }

    /// Read the leader's current safe-point in physical-millisecond units.
    ///
    /// Targets the cached leader if known, otherwise the first configured
    /// endpoint. Followers return `MaxSafe::max_safe_physical_ms == 0` rather
    /// than erroring, matching the proto contract; pollers needing freshness
    /// should target the leader endpoint.
    ///
    /// Single-shot by design — the proto contract is "followers return 0"
    /// rather than NOT_LEADER, so there is no hint to chase and no worklist
    /// to drain; a caller polling for freshness retries the next tick rather
    /// than the next endpoint. The one `(connect, RPC)` pair is bounded by
    /// [`RetryPolicy::per_attempt_deadline`] (shared across both phases via
    /// `PairBudget`, exactly like one `get_ts` attempt), and a request that no server
    /// answers evicts the cached channel so a half-open / black-holing
    /// connection is dropped before the next poll lands on it.
    pub async fn get_current_max_safe(&self) -> Result<MaxSafe, ClientError> {
        self.control_plane_rpc(
            |mut svc| async move {
                svc.get_current_max_safe(tsoracle_proto::v1::GetCurrentMaxSafeRequest {})
                    .await
            },
            // Followers answer with zero rather than NOT_LEADER, so a success is not leadership proof.
            |inner| {
                Ok(ControlPlaneReply::unproven(MaxSafe {
                    max_safe_physical_ms: inner.max_safe_physical_ms,
                    epoch: Epoch::from_wire(inner.epoch_hi, inner.epoch_lo),
                }))
            },
        )
        .await
    }

    /// Acquire a stamping lease for an opaque holder group.
    ///
    /// Single-attempt control-plane call: callers own retry and re-route policy.
    /// A NOT_LEADER refusal seats its leader hint, so the next control-plane call targets the hinted leader.
    /// A success refreshes the cached leader at the granting epoch, as a successful `get_ts` does.
    /// Retrying an ambiguous acquire is safe for the same `(holder,
    /// holder_epoch)` because the server treats that pair idempotently while
    /// the lease is live.
    pub async fn acquire_lease(
        &self,
        holder: &[u8],
        holder_epoch: u64,
        ttl: Duration,
    ) -> Result<Lease, ClientError> {
        let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
        let holder = holder.to_vec();
        self.control_plane_rpc(
            |mut svc| async move {
                svc.acquire_lease(tsoracle_proto::v1::AcquireLeaseRequest {
                    holder,
                    holder_epoch,
                    ttl_ms,
                })
                .await
            },
            |inner| {
                let epoch = required_epoch(inner.epoch, "lease response missing epoch")?;
                Ok(ControlPlaneReply::from_leader(
                    Lease {
                        lease_id: inner.lease_id,
                        ts_upper_bound: inner.ts_upper_bound,
                        expires_at_ms: inner.expires_at_ms,
                        epoch,
                    },
                    epoch,
                ))
            },
        )
        .await
    }

    /// Renew a live lease, re-arming its acquire-time TTL.
    ///
    /// Single-attempt control-plane call; callers own retry and re-route policy.
    /// A success refreshes the cached leader at the renewing epoch, as a successful `get_ts` does.
    pub async fn renew_lease(&self, lease_id: u64) -> Result<LeaseRenewal, ClientError> {
        self.control_plane_rpc(
            |mut svc| async move {
                svc.renew_lease(tsoracle_proto::v1::RenewLeaseRequest { lease_id })
                    .await
            },
            |inner| {
                let epoch = required_epoch(inner.epoch, "lease renewal missing epoch")?;
                Ok(ControlPlaneReply::from_leader(
                    LeaseRenewal {
                        ts_upper_bound: inner.ts_upper_bound,
                        expires_at_ms: inner.expires_at_ms,
                        epoch,
                    },
                    epoch,
                ))
            },
        )
        .await
    }

    /// Release a lease. The server treats unknown or already-released leases as
    /// success, making graceful surrender idempotent.
    pub async fn release_lease(&self, lease_id: u64) -> Result<(), ClientError> {
        self.control_plane_rpc(
            |mut svc| async move {
                svc.release_lease(tsoracle_proto::v1::ReleaseLeaseRequest { lease_id })
                    .await
            },
            // Only the serving leader answers a release, but the reply carries no epoch. An epoch-less confirmed success cannot rank itself against a cached entry, and on an empty or expired cache it would seat an entry with no monotone floor that a later confirmed success from the real leader could not displace. So a release leaves the cache alone. A lease holder's acquire and renewals already keep the leader fresh.
            |_inner| Ok(ControlPlaneReply::unproven(())),
        )
        .await
    }

    /// Read the lease-aware safe frontier in physical-millisecond units.
    pub async fn get_safe_frontier(&self) -> Result<SafeFrontier, ClientError> {
        self.control_plane_rpc(
            |mut svc| async move {
                svc.get_safe_frontier(tsoracle_proto::v1::GetSafeFrontierRequest {})
                    .await
            },
            // Followers answer this RPC too, with a zero frontier and `Epoch::ZERO`, and a single-node leader also runs at `Epoch::ZERO`. A success therefore proves nothing about leadership and must not seat or refresh the cached leader.
            |inner| {
                Ok(ControlPlaneReply::unproven(SafeFrontier {
                    frontier_physical_ms: inner.frontier_physical_ms,
                    epoch: Epoch::from_wire(inner.epoch_hi, inner.epoch_lo),
                }))
            },
        )
        .await
    }
}

/// The leader's view of the durable safe-point, returned by
/// [`Client::get_current_max_safe`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MaxSafe {
    /// Safe-point in physical-millisecond units; `0` is the cold-start sentinel
    /// (also the value any follower returns).
    pub max_safe_physical_ms: u64,
    /// Leader epoch that issued this view.
    pub epoch: Epoch,
}

/// A granted stamping lease.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Lease {
    pub lease_id: u64,
    pub ts_upper_bound: u64,
    pub expires_at_ms: u64,
    pub epoch: Epoch,
}

/// A renewed stamping lease.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct LeaseRenewal {
    pub ts_upper_bound: u64,
    pub expires_at_ms: u64,
    pub epoch: Epoch,
}

/// Lease-aware safe frontier.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SafeFrontier {
    pub frontier_physical_ms: u64,
    pub epoch: Epoch,
}

/// A decoded control-plane success plus what it proves about the endpoint that served it.
struct ControlPlaneReply<Output> {
    output: Output,
    /// The epoch the endpoint led at when it produced this reply, or `None` when a follower could have produced it too.
    leader_epoch: Option<Epoch>,
}

impl<Output> ControlPlaneReply<Output> {
    /// A reply only the serving leader produces, at `epoch`.
    fn from_leader(output: Output, epoch: Epoch) -> Self {
        ControlPlaneReply {
            output,
            leader_epoch: Some(epoch),
        }
    }

    /// A reply that proves nothing about leadership, so it leaves the leader cache alone.
    fn unproven(output: Output) -> Self {
        ControlPlaneReply {
            output,
            leader_epoch: None,
        }
    }
}

fn required_epoch(
    epoch: Option<tsoracle_proto::v1::EpochWire>,
    message: &'static str,
) -> Result<Epoch, ClientError> {
    let epoch = epoch.ok_or_else(|| ClientError::Rpc(tonic::Status::internal(message)))?;
    Ok(Epoch::from_wire(epoch.hi, epoch.lo))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cached_leader_is_none_before_any_rpc() {
        // A freshly built client has issued no RPC, so the channel pool's
        // leader cache is empty and `cached_leader()` reports `None`. This
        // pins the "nothing observed yet" branch of the diagnostic accessor
        // without needing a server; the post-RPC `Some(addr)` case is covered
        // end-to-end in `tsoracle-tests`.
        let client = Client::connect(vec!["http://127.0.0.1:1".into()])
            .await
            .expect("build with a non-empty endpoint list must succeed");
        assert_eq!(client.cached_leader(), None);
    }

    #[tokio::test]
    async fn build_rejects_empty_endpoint_list() {
        // Validation prevents a Client whose `pool` has no endpoints to try;
        // every RPC would fail-fast with `NoReachableEndpoints` and burn no
        // network roundtrips at all, so reject up-front instead.
        match ClientBuilder::endpoints(Vec::new()).build().await {
            Err(ClientError::NoReachableEndpoints) => {}
            Err(other) => panic!("expected NoReachableEndpoints, got {other:?}"),
            Ok(_) => panic!("expected Err, got Ok(Client)"),
        }
    }

    #[tokio::test]
    async fn channel_connector_error_surfaces_as_connector_variant() {
        let builder = ClientBuilder::endpoints(vec!["a:1".into()]).channel_connector(
            |_endpoint: &str| async move {
                Err::<tonic::transport::Channel, crate::BoxError>(
                    std::io::Error::other("boom").into(),
                )
            },
        );
        let client = builder.build().await.expect("build must not fail");
        let result = client.get_ts().await;
        match result {
            Err(ClientError::Connector(inner)) => {
                assert!(inner.to_string().contains("boom"));
            }
            other => panic!("expected ClientError::Connector, got {other:?}"),
        }
    }

    // Marker payload used by both last-wins tests. The free function holds
    // the body in one source location so coverage credit flows from the test
    // where the closure DOES run; the test that asserts "this never runs"
    // just calls the same helper.
    #[cfg(any(feature = "tls-rustls", feature = "tls-native"))]
    async fn marker_connector_failure() -> Result<tonic::transport::Channel, crate::BoxError> {
        Err("MARKER".into())
    }

    #[cfg(any(feature = "tls-rustls", feature = "tls-native"))]
    #[tokio::test]
    async fn tls_config_then_channel_connector_last_wins() {
        // channel_connector is set LAST, so its path runs on get_ts. The
        // marker error surfaces as `ClientError::Connector`, proving the
        // builder did not silently keep the prior tls_config.
        let builder = ClientBuilder::endpoints(vec!["a:1".into()])
            .tls_config(tonic::transport::ClientTlsConfig::new())
            .channel_connector(|_endpoint: &str| marker_connector_failure());
        let client = builder.build().await.expect("build must not fail");
        match client.get_ts().await {
            Err(ClientError::Connector(inner)) => {
                assert!(inner.to_string().contains("MARKER"));
            }
            other => panic!("expected Connector(MARKER), got {other:?}"),
        }
    }

    #[cfg(any(feature = "tls-rustls", feature = "tls-native"))]
    #[tokio::test]
    async fn channel_connector_then_tls_config_last_wins() {
        // tls_config is set LAST, so the connector path is replaced and its
        // marker error must NOT surface. The tls_config path produces a
        // transport-level failure (or NoReachableEndpoints / Rpc) instead.
        let builder = ClientBuilder::endpoints(vec!["a:1".into()])
            .channel_connector(|_endpoint: &str| marker_connector_failure())
            .tls_config(tonic::transport::ClientTlsConfig::new());
        let client = builder.build().await.expect("build must not fail");
        let result = client.get_ts().await;
        if let Err(ClientError::Connector(inner)) = &result
            && inner.to_string().contains("MARKER")
        {
            panic!("tls_config set last must overwrite the prior channel_connector");
        }
    }

    #[tokio::test]
    async fn batch_flush_interval_overrides_default() {
        // The builder's `batch_flush_interval` knob feeds the driver's
        // coalescing window; without a test it could silently revert to the
        // default and no-one would notice from black-box behavior. We
        // confirm the override path by reaching into the builder fields.
        let custom = Duration::from_millis(25);
        let builder = ClientBuilder::endpoints(vec!["http://127.0.0.1:1".into()])
            .batch_flush_interval(custom);
        assert_eq!(builder.flush_interval, custom);
    }

    #[tokio::test]
    async fn retry_policy_override_propagates_to_builder() {
        // The builder field is what `build` hands to the pool and retry
        // loop. If `retry_policy()` ever silently stops storing the
        // override, the loop reverts to defaults; this test pins the
        // override path against that.
        let policy = RetryPolicy {
            max_attempts: 7,
            per_attempt_deadline: Duration::from_millis(11),
            overall_deadline: Duration::from_millis(13),
            base_backoff: Duration::from_millis(17),
            leader_ttl: Duration::from_millis(19),
        };
        let builder = ClientBuilder::endpoints(vec!["http://127.0.0.1:1".into()])
            .retry_policy(policy.clone());
        assert_eq!(builder.retry_policy.max_attempts, policy.max_attempts);
        assert_eq!(
            builder.retry_policy.per_attempt_deadline,
            policy.per_attempt_deadline
        );
        assert_eq!(
            builder.retry_policy.overall_deadline,
            policy.overall_deadline
        );
        assert_eq!(builder.retry_policy.base_backoff, policy.base_backoff);
        assert_eq!(builder.retry_policy.leader_ttl, policy.leader_ttl);
    }

    /// Acceptance criterion for the `get_current_max_safe` deadline fix
    /// (security finding 8c3ea943): a single-shot call against a
    /// black-holed endpoint must surface `DeadlineExceeded` within the
    /// configured `per_attempt_deadline`, not park indefinitely on a
    /// connector whose future never resolves. Exercised through the
    /// public `channel_connector` surface — `std::future::pending()`
    /// guarantees the connect future never completes, so any code path
    /// without an outer `tokio::time::timeout` hangs until an external
    /// test timeout kills the runtime. The wall-clock bound is generous
    /// enough to absorb CI scheduler jitter but well below the OS-level
    /// TCP timeout, mirroring the structure of the `get_ts`
    /// equivalent below.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_current_max_safe_returns_within_per_attempt_deadline_when_connector_hangs() {
        let policy = RetryPolicy {
            max_attempts: 1,
            per_attempt_deadline: Duration::from_millis(100),
            overall_deadline: Duration::from_millis(300),
            base_backoff: Duration::ZERO,
            leader_ttl: Duration::from_secs(30),
        };
        let client = ClientBuilder::endpoints(vec!["hang:1".into()])
            .channel_connector(|_endpoint: &str| async {
                // The future never resolves; only an outer timeout can end
                // the await. This is the exact attack shape the finding
                // describes: a user-supplied connector (or a black-holed
                // peer behind one) for which the caller relied on
                // `RetryPolicy` to bound the wait.
                std::future::pending::<Result<tonic::transport::Channel, crate::BoxError>>().await
            })
            .retry_policy(policy)
            .build()
            .await
            .expect("builder must accept the policy");
        // Outer safety timeout: when the fix is missing, `get_current_max_safe`
        // awaits a never-resolving connector indefinitely, which would hang the
        // whole test runner rather than fail this case. The 5s ceiling converts
        // that hang into a clean panic with a diagnostic message. Under a
        // correctly-deadlined call this outer guard never fires — the inner
        // future returns in ~100ms, well below the elapsed-time assertion.
        let outer_safety = Duration::from_secs(5);
        let start = std::time::Instant::now();
        let result = match tokio::time::timeout(outer_safety, client.get_current_max_safe()).await {
            Ok(r) => r,
            Err(_) => panic!(
                "get_current_max_safe failed to honor its own per_attempt_deadline; \
                 the {outer_safety:?} outer safety net had to fire — this is the \
                 security finding's exact symptom (channel acquisition or RPC was \
                 never bounded)",
            ),
        };
        let elapsed = start.elapsed();
        assert!(
            result.is_err(),
            "a hanging connector must surface as Err, got {result:?}",
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "deadline must short-circuit; took {elapsed:?} (per_attempt_deadline was 100ms)",
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_ts_returns_within_overall_deadline_when_all_endpoints_unreachable() {
        // End-to-end test of the issue's acceptance criterion: with no
        // listener bound at the configured endpoints, a `get_ts` call
        // must return well before the OS-default TCP timeout (~75 s on
        // Linux). The bound here is generous enough to absorb CI
        // scheduler jitter — the assertion is "fast", not "exactly the
        // configured deadline".
        let policy = RetryPolicy {
            max_attempts: 3,
            per_attempt_deadline: Duration::from_millis(100),
            overall_deadline: Duration::from_millis(300),
            base_backoff: Duration::ZERO,
            leader_ttl: Duration::from_secs(30),
        };
        let client = ClientBuilder::endpoints(vec![
            "http://127.0.0.1:1".into(),
            "http://127.0.0.1:2".into(),
            "http://127.0.0.1:3".into(),
        ])
        .retry_policy(policy)
        .build()
        .await
        .expect("builder must accept the policy");
        let start = std::time::Instant::now();
        let result = client.get_ts().await;
        let elapsed = start.elapsed();
        assert!(result.is_err(), "no listener can reply: {result:?}");
        assert!(
            elapsed < Duration::from_secs(2),
            "deadline must short-circuit; took {elapsed:?}"
        );
    }

    /// Integration test: `get_seq` against a real loopback gRPC server that
    /// simulates a file-driver leader. The server uses a fake `TsoService`
    /// with a real `get_seq` implementation (incrementing an atomic counter).
    /// Asserts: consecutive blocks are gapless, the epoch is propagated, and
    /// invalid inputs are rejected up-front.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_returns_gapless_blocks_and_rejects_invalid_inputs() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        const EPOCH: u128 = 42;

        let counter = Arc::new(AtomicU64::new(0));
        let server_counter = counter.clone();
        // A leader serving gapless blocks from a single atomic counter, rejecting
        // empty keys / zero counts as InvalidArgument.
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq(move |req| {
                let counter = server_counter.clone();
                async move {
                    if req.key.is_empty() {
                        return Err(tonic::Status::invalid_argument("invalid sequence key"));
                    }
                    if req.count == 0 {
                        return Err(tonic::Status::invalid_argument(
                            "count must be between 1 and the maximum",
                        ));
                    }
                    let start = counter.fetch_add(u64::from(req.count), Ordering::SeqCst);
                    let (hi, lo) = tsoracle_core::Epoch(EPOCH).to_wire();
                    Ok(tsoracle_proto::v1::GetSeqResponse {
                        key: req.key,
                        start,
                        count: req.count,
                        epoch: Some(tsoracle_proto::v1::EpochWire { hi, lo }),
                    })
                }
            })
            .spawn()
            .await;

        let endpoint = format!("http://{addr}");
        let client = ClientBuilder::endpoints(vec![endpoint])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .expect("client must build");

        // First call: block [0, 5).
        let block1 = client
            .get_seq("orders", 5)
            .await
            .expect("first get_seq must succeed");
        assert_eq!(block1.start, 0, "first block must start at 0");
        assert_eq!(block1.count, 5, "first block must have count 5");
        assert_eq!(block1.epoch, EPOCH, "epoch must match the server's epoch");

        // Second call: block [5, 8) — gapless continuation.
        let block2 = client
            .get_seq("orders", 3)
            .await
            .expect("second get_seq must succeed");
        assert_eq!(block2.start, 5, "second block must start at 5 (gapless)");
        assert_eq!(block2.count, 3);
        assert_eq!(block2.epoch, EPOCH);

        // Empty key is rejected up-front by the client, not the server.
        match client.get_seq("", 1).await {
            Err(ClientError::InvalidSeqKey) => {}
            other => panic!("empty key must return InvalidSeqKey, got {other:?}"),
        }

        // Zero count is rejected up-front by the client.
        match client.get_seq("orders", 0).await {
            Err(ClientError::InvalidCount(0)) => {}
            other => panic!("count=0 must return InvalidCount, got {other:?}"),
        }
    }

    /// The upper bound on `count` is the server's configured `max_seq_count`, not
    /// a fixed client-side constant, so the client must forward a large `count`
    /// rather than short-circuit it with a local `InvalidCount`. Here a count far
    /// above the old default reaches a cap-less echo server and is served —
    /// proving the client dropped its hard-coded ceiling check.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_forwards_large_count_to_server() {
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq(|req| async move {
                let (hi, lo) = tsoracle_core::Epoch(1).to_wire();
                Ok(tsoracle_proto::v1::GetSeqResponse {
                    key: req.key,
                    start: 0,
                    count: req.count,
                    epoch: Some(tsoracle_proto::v1::EpochWire { hi, lo }),
                })
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .unwrap();

        // Far above the old hard-coded default — would have been a local
        // InvalidCount before; now it is forwarded and the echo server serves it.
        let big = tsoracle_core::DEFAULT_MAX_SEQ_COUNT + 1;
        let block = client
            .get_seq("orders", big)
            .await
            .expect("a large count must be forwarded to the server, not locally rejected");
        assert_eq!(block.count, big);
    }

    /// The rejection companion to `get_seq_forwards_large_count_to_server`: when
    /// the server's configured `ServerBuilder::max_seq_count` is smaller than the
    /// requested `count`, it rejects with `INVALID_ARGUMENT`
    /// (`CoreError::SeqCountTooLarge`). Because the client no longer pre-checks the
    /// upper bound, that rejection must surface through `Client::get_seq` as
    /// `ClientError::Rpc` preserving the server's message — exactly as the `get_seq`
    /// doc contract promises — and must NOT be mislabelled `InvalidSeqKey`: a valid
    /// key was supplied; only the count was over-cap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_over_cap_count_surfaces_rpc_invalid_argument() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let calls = Arc::new(AtomicU64::new(0));
        let server_calls = calls.clone();
        // Mirrors the server's SeqCountTooLarge → INVALID_ARGUMENT mapping for a
        // count above the configured max_seq_count. Counts calls to prove the
        // definitive-error path stays bounded (no unbounded ride-out).
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq(move |_req| {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(tonic::Status::invalid_argument(
                        "count must be between 1 and the maximum",
                    ))
                }
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .unwrap();

        // A valid key with an over-cap count: the key is fine, so InvalidSeqKey
        // would be the wrong label — the docs promise ClientError::Rpc.
        let big = tsoracle_core::DEFAULT_MAX_SEQ_COUNT + 1;
        match client.get_seq("orders", big).await {
            Err(ClientError::Rpc(status)) => {
                assert_eq!(status.code(), tonic::Code::InvalidArgument);
                assert!(
                    status.message().contains("maximum"),
                    "must surface the server's over-cap message, not a synthetic \
                     or mislabelled error; got {:?}",
                    status.message()
                );
            }
            other => panic!(
                "an over-cap count with a valid key must surface as \
                 ClientError::Rpc(InvalidArgument), not InvalidSeqKey; got {other:?}"
            ),
        }
        // Definitive-error path: bounded attempts, never an unbounded ride-out.
        let n = calls.load(Ordering::SeqCst);
        assert!((1..=3).contains(&n), "expected bounded attempts, got {n}");
    }

    /// Regression guard for the dense classification bug: a bare
    /// `FailedPrecondition` from the server (NO leader-hint trailer) — e.g.
    /// `SeqOverflow` — must surface immediately as that definitive error,
    /// preserving the server's message, NOT be misread as a NOT_LEADER
    /// "no leader yet" and ridden out across passes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_bare_failed_precondition_surfaces_definitive_error() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let calls = Arc::new(AtomicU64::new(0));
        let server_calls = calls.clone();
        // Bare FailedPrecondition with NO leader-hint trailer — mirrors the
        // server's SeqOverflow mapping. Counts calls to prove bounded attempts.
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq(move |_req| {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(tonic::Status::failed_precondition("dense counter overflow"))
                }
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .unwrap();

        match client.get_seq("orders", 1).await {
            Err(ClientError::Rpc(status)) => {
                assert_eq!(status.code(), tonic::Code::FailedPrecondition);
                assert!(
                    status.message().contains("overflow"),
                    "must surface the server's overflow message, not a synthetic \
                     'no leader yet'; got {:?}",
                    status.message()
                );
            }
            other => panic!("expected the overflow FailedPrecondition, got {other:?}"),
        }
        // Definitive-error path: bounded attempts, never an unbounded ride-out.
        let n = calls.load(Ordering::SeqCst);
        assert!((1..=3).contains(&n), "expected bounded attempts, got {n}");
    }

    /// The non-idempotency contract: a post-send transport failure
    /// (`Unavailable` after the request reached the server) is ambiguous — the
    /// advance may have committed — so `get_seq` returns `SeqUncertain` and must
    /// NOT transparently retry (a retry could silently spend a second block).
    /// Asserts the server is invoked exactly once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_ambiguous_post_send_failure_is_uncertain_without_retry() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let calls = Arc::new(AtomicU64::new(0));
        let server_calls = calls.clone();
        // A post-send transport failure (Unavailable after the request reached
        // the server) — ambiguous; counts calls to prove no retry.
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq(move |_req| {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(tonic::Status::unavailable("connection reset mid-call"))
                }
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .unwrap();

        match client.get_seq("orders", 1).await {
            Err(ClientError::SeqUncertain) => {}
            other => panic!("post-send Unavailable must be SeqUncertain, got {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "non-idempotent get_seq must NOT retry an ambiguous post-send failure"
        );
    }

    /// The non-idempotency contract extended to application faults: a post-send
    /// `INTERNAL` (the server's mapping for a permanent dense driver fault — the
    /// file driver emits this for a directory-fsync failure that happens *after*
    /// the durable rename) is ambiguous, not pre-commit-certain. `get_seq` must
    /// return `SeqUncertain` and invoke the server exactly once, never surfacing
    /// it as a definitive (caller-retry-safe) error.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_post_send_internal_is_uncertain_without_retry() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let calls = Arc::new(AtomicU64::new(0));
        let server_calls = calls.clone();
        // A post-send INTERNAL (permanent dense driver fault) — ambiguous; counts
        // calls to prove no retry.
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq(move |_req| {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(tonic::Status::internal("permanent dense driver fault"))
                }
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .unwrap();

        match client.get_seq("orders", 1).await {
            Err(ClientError::SeqUncertain) => {}
            other => panic!("post-send INTERNAL must be SeqUncertain, got {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "post-send INTERNAL must NOT be retried (possible committed advance)"
        );
    }

    /// A successful `GetSeqResponse` whose `count` does not match the request is
    /// a protocol violation: the server committed an advance, but the block it
    /// describes is not the one the caller asked for. The client must not hand
    /// back a malformed block — it surfaces `SeqUncertain` (a commit occurred,
    /// reconcile) and invokes the server exactly once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_response_count_mismatch_is_uncertain() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let calls = Arc::new(AtomicU64::new(0));
        let server_calls = calls.clone();
        // Honour the key but return a count the caller did NOT request — a
        // protocol violation; counts calls to prove no (double-spending) retry.
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq(move |req| {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let (hi, lo) = tsoracle_core::Epoch(7).to_wire();
                    Ok(tsoracle_proto::v1::GetSeqResponse {
                        key: req.key,
                        start: 0,
                        count: req.count + 1,
                        epoch: Some(tsoracle_proto::v1::EpochWire { hi, lo }),
                    })
                }
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .unwrap();

        match client.get_seq("orders", 5).await {
            Err(ClientError::SeqUncertain) => {}
            other => panic!("count-mismatch success must be SeqUncertain, got {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "a malformed success must not trigger a (double-spending) retry"
        );
    }

    /// A successful `GetSeqResponse` echoing a different `key` than requested is
    /// likewise a protocol violation → `SeqUncertain`, server invoked once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_response_key_mismatch_is_uncertain() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let calls = Arc::new(AtomicU64::new(0));
        let server_calls = calls.clone();
        // Echo a DIFFERENT key than requested — a protocol violation; counts
        // calls to prove the malformed success is not retried.
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq(move |req| {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let (hi, lo) = tsoracle_core::Epoch(7).to_wire();
                    Ok(tsoracle_proto::v1::GetSeqResponse {
                        key: format!("{}-tampered", req.key),
                        start: 0,
                        count: req.count,
                        epoch: Some(tsoracle_proto::v1::EpochWire { hi, lo }),
                    })
                }
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .unwrap();

        match client.get_seq("orders", 5).await {
            Err(ClientError::SeqUncertain) => {}
            other => panic!("key-mismatch success must be SeqUncertain, got {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "malformed success: one call"
        );
    }

    /// `get_seq_batch` returns one [`SeqBlock`] per entry, in request order,
    /// with each block's start/count/epoch matching the server's echoed grant.
    /// Uses a fake server that echoes grants positionally from a shared counter.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_batch_returns_blocks_in_request_order() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        const EPOCH: u128 = 77;

        // Simple echo server: for each entry, allocate `count` ordinals from a
        // shared counter and echo them back in request order.
        let counter = Arc::new(AtomicU64::new(0));
        let server_counter = counter.clone();
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq_batch(move |req| {
                let counter = server_counter.clone();
                async move {
                    let mut grants = Vec::with_capacity(req.entries.len());
                    for entry in &req.entries {
                        let start = counter.fetch_add(u64::from(entry.count), Ordering::SeqCst);
                        grants.push(tsoracle_proto::v1::SeqGrantEntry {
                            key: entry.key.clone(),
                            start,
                            count: entry.count,
                        });
                    }
                    let (hi, lo) = tsoracle_core::Epoch(EPOCH).to_wire();
                    Ok(tsoracle_proto::v1::GetSeqBatchResponse {
                        grants,
                        epoch: Some(tsoracle_proto::v1::EpochWire { hi, lo }),
                    })
                }
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .expect("client must build");

        let blocks = client
            .get_seq_batch(&[("orders", 5), ("invoices", 3)])
            .await
            .expect("get_seq_batch must succeed");

        assert_eq!(blocks.len(), 2, "one block per entry");
        // First entry: "orders" with count 5, starting at 0.
        assert_eq!(blocks[0].start, 0);
        assert_eq!(blocks[0].count, 5);
        assert_eq!(blocks[0].epoch, EPOCH);
        // Second entry: "invoices" with count 3, gapless after orders.
        assert_eq!(blocks[1].start, 5);
        assert_eq!(blocks[1].count, 3);
        assert_eq!(blocks[1].epoch, EPOCH);
    }

    /// Duplicate keys are rejected client-side without hitting the server.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_batch_rejects_duplicate_keys_without_hitting_server() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};

        let calls = Arc::new(AtomicU64::new(0));
        let server_calls = calls.clone();
        // Server should never be reached; count calls to prove it.
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq_batch(move |_req| {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(tonic::Status::internal("should not be called"))
                }
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .expect("client must build");

        // Duplicate key "orders" — must be caught client-side.
        match client.get_seq_batch(&[("orders", 1), ("orders", 2)]).await {
            Err(ClientError::InvalidSeqKey) => {}
            other => panic!("duplicate key must return InvalidSeqKey, got {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "duplicate-key rejection must not reach the server"
        );
    }

    /// A malformed success response (wrong grants length, mismatched key/count,
    /// or missing epoch) surfaces as `SeqUncertain`. The server is called
    /// exactly once — the ambiguity is not retried.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_batch_malformed_success_is_uncertain() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};

        // Case 1: grants.len() != entries.len() (one fewer grant than requested).
        {
            let calls = Arc::new(AtomicU64::new(0));
            let server_calls = calls.clone();
            let addr = crate::test_support::FakeTso::new()
                .on_get_seq_batch(move |_req| {
                    let calls = server_calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let (hi, lo) = tsoracle_core::Epoch(1).to_wire();
                        // Return only one grant for a two-entry request.
                        Ok(tsoracle_proto::v1::GetSeqBatchResponse {
                            grants: vec![tsoracle_proto::v1::SeqGrantEntry {
                                key: "orders".into(),
                                start: 0,
                                count: 5,
                            }],
                            epoch: Some(tsoracle_proto::v1::EpochWire { hi, lo }),
                        })
                    }
                })
                .spawn()
                .await;

            let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
                .retry_policy(RetryPolicy {
                    max_attempts: 3,
                    per_attempt_deadline: Duration::from_secs(2),
                    overall_deadline: Duration::from_secs(5),
                    base_backoff: Duration::ZERO,
                    leader_ttl: Duration::from_secs(30),
                })
                .build()
                .await
                .expect("client must build");

            match client
                .get_seq_batch(&[("orders", 5), ("invoices", 3)])
                .await
            {
                Err(ClientError::SeqUncertain) => {}
                other => panic!("wrong grants.len must surface as SeqUncertain, got {other:?}"),
            }
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "malformed success must not trigger a retry"
            );
        }

        // Case 2: grant.count mismatches the requested count.
        {
            let calls = Arc::new(AtomicU64::new(0));
            let server_calls = calls.clone();
            let addr = crate::test_support::FakeTso::new()
                .on_get_seq_batch(move |req| {
                    let calls = server_calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let (hi, lo) = tsoracle_core::Epoch(1).to_wire();
                        // Echo the right key but wrong count for the first entry.
                        let grants = req
                            .entries
                            .iter()
                            .enumerate()
                            .map(|(i, e)| tsoracle_proto::v1::SeqGrantEntry {
                                key: e.key.clone(),
                                start: 0,
                                // Tamper: inflate count for the first entry.
                                count: if i == 0 { e.count + 1 } else { e.count },
                            })
                            .collect();
                        Ok(tsoracle_proto::v1::GetSeqBatchResponse {
                            grants,
                            epoch: Some(tsoracle_proto::v1::EpochWire { hi, lo }),
                        })
                    }
                })
                .spawn()
                .await;

            let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
                .retry_policy(RetryPolicy {
                    max_attempts: 3,
                    per_attempt_deadline: Duration::from_secs(2),
                    overall_deadline: Duration::from_secs(5),
                    base_backoff: Duration::ZERO,
                    leader_ttl: Duration::from_secs(30),
                })
                .build()
                .await
                .expect("client must build");

            match client
                .get_seq_batch(&[("orders", 5), ("invoices", 3)])
                .await
            {
                Err(ClientError::SeqUncertain) => {}
                other => panic!("count-mismatch grant must surface as SeqUncertain, got {other:?}"),
            }
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "malformed success must not trigger a retry"
            );
        }

        // Case 3: missing epoch on an otherwise-valid response.
        {
            let calls = Arc::new(AtomicU64::new(0));
            let server_calls = calls.clone();
            let addr = crate::test_support::FakeTso::new()
                .on_get_seq_batch(move |req| {
                    let calls = server_calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let grants = req
                            .entries
                            .iter()
                            .map(|e| tsoracle_proto::v1::SeqGrantEntry {
                                key: e.key.clone(),
                                start: 0,
                                count: e.count,
                            })
                            .collect();
                        // No epoch — protocol violation.
                        Ok(tsoracle_proto::v1::GetSeqBatchResponse {
                            grants,
                            epoch: None,
                        })
                    }
                })
                .spawn()
                .await;

            let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
                .retry_policy(RetryPolicy {
                    max_attempts: 3,
                    per_attempt_deadline: Duration::from_secs(2),
                    overall_deadline: Duration::from_secs(5),
                    base_backoff: Duration::ZERO,
                    leader_ttl: Duration::from_secs(30),
                })
                .build()
                .await
                .expect("client must build");

            match client
                .get_seq_batch(&[("orders", 5), ("invoices", 3)])
                .await
            {
                Err(ClientError::SeqUncertain) => {}
                other => panic!("missing epoch must surface as SeqUncertain, got {other:?}"),
            }
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "malformed success must not trigger a retry"
            );
        }

        // Case 4: grant.key mismatches the requested key (the other branch of
        // the per-entry `||` guard, distinct from the count-mismatch Case 2).
        {
            let calls = Arc::new(AtomicU64::new(0));
            let server_calls = calls.clone();
            let addr = crate::test_support::FakeTso::new()
                .on_get_seq_batch(move |req| {
                    let calls = server_calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let (hi, lo) = tsoracle_core::Epoch(1).to_wire();
                        // Echo the right count but tamper the first grant's key.
                        let grants = req
                            .entries
                            .iter()
                            .enumerate()
                            .map(|(i, e)| tsoracle_proto::v1::SeqGrantEntry {
                                key: if i == 0 {
                                    format!("{}-tampered", e.key)
                                } else {
                                    e.key.clone()
                                },
                                start: 0,
                                count: e.count,
                            })
                            .collect();
                        Ok(tsoracle_proto::v1::GetSeqBatchResponse {
                            grants,
                            epoch: Some(tsoracle_proto::v1::EpochWire { hi, lo }),
                        })
                    }
                })
                .spawn()
                .await;

            let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
                .retry_policy(RetryPolicy {
                    max_attempts: 3,
                    per_attempt_deadline: Duration::from_secs(2),
                    overall_deadline: Duration::from_secs(5),
                    base_backoff: Duration::ZERO,
                    leader_ttl: Duration::from_secs(30),
                })
                .build()
                .await
                .expect("client must build");

            match client
                .get_seq_batch(&[("orders", 5), ("invoices", 3)])
                .await
            {
                Err(ClientError::SeqUncertain) => {}
                other => panic!("key-mismatch grant must surface as SeqUncertain, got {other:?}"),
            }
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "malformed success must not trigger a retry"
            );
        }
    }

    /// A post-send server error (e.g. `INTERNAL`) from `GetSeqBatch` surfaces as
    /// `SeqUncertain` and the server is invoked exactly once — never retried.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_seq_batch_post_send_error_is_uncertain_without_retry() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};

        let calls = Arc::new(AtomicU64::new(0));
        let server_calls = calls.clone();
        let addr = crate::test_support::FakeTso::new()
            .on_get_seq_batch(move |_req| {
                let calls = server_calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(tonic::Status::internal("permanent dense driver fault"))
                }
            })
            .spawn()
            .await;

        let client = ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .expect("client must build");

        match client
            .get_seq_batch(&[("orders", 1), ("invoices", 2)])
            .await
        {
            Err(ClientError::SeqUncertain) => {}
            other => panic!("post-send INTERNAL must be SeqUncertain, got {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "post-send INTERNAL must NOT be retried (possible committed advance)"
        );
    }

    fn epoch_wire(epoch: u128) -> Option<tsoracle_proto::v1::EpochWire> {
        let (hi, lo) = Epoch(epoch).to_wire();
        Some(tsoracle_proto::v1::EpochWire { hi, lo })
    }

    async fn control_plane_test_client(addr: std::net::SocketAddr) -> Client {
        ClientBuilder::endpoints(vec![format!("http://{addr}")])
            .retry_policy(RetryPolicy {
                max_attempts: 3,
                per_attempt_deadline: Duration::from_secs(2),
                overall_deadline: Duration::from_secs(5),
                base_backoff: Duration::ZERO,
                leader_ttl: Duration::from_secs(30),
            })
            .build()
            .await
            .expect("client must build")
    }

    /// Only the serving leader renews a lease, so a successful renewal seats the endpoint that served it at the epoch the reply carries, exactly as a successful `get_ts` does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn renew_lease_success_seats_the_serving_endpoint_at_its_epoch() {
        let addr = crate::test_support::FakeTso::new()
            .on_renew_lease(|_req| async move {
                Ok(tsoracle_proto::v1::RenewLeaseResponse {
                    ts_upper_bound: 10,
                    expires_at_ms: 20,
                    epoch: epoch_wire(7),
                })
            })
            .spawn()
            .await;
        let client = control_plane_test_client(addr).await;
        assert_eq!(client.cached_leader(), None);

        client.renew_lease(1).await.expect("renewal succeeds");
        let cached = client
            .pool
            .fresh_leader()
            .expect("the renewal seats the cache");
        assert_eq!(cached.endpoint, format!("http://{addr}"));
        assert_eq!(cached.epoch, Some(7));
    }

    /// A control-plane success refreshes the cache under the monotone-forward rule, never around it. A renewal that completes late against a peer that led at an older epoch must not unseat the fresher leader that was seated while it was in flight.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_renewal_success_does_not_unseat_a_fresher_leader() {
        use std::sync::Arc;
        use tokio::sync::Notify;

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let (server_entered, server_release) = (entered.clone(), release.clone());
        let addr = crate::test_support::FakeTso::new()
            .on_renew_lease(move |_req| {
                let (entered, release) = (server_entered.clone(), server_release.clone());
                async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(tsoracle_proto::v1::RenewLeaseResponse {
                        ts_upper_bound: 10,
                        expires_at_ms: 20,
                        epoch: epoch_wire(4),
                    })
                }
            })
            .spawn()
            .await;
        let client = control_plane_test_client(addr).await;
        let fresher_leader = "http://127.0.0.1:1";

        let (renewal, ()) = tokio::join!(client.renew_lease(1), async {
            // The renewal is parked on the stale peer. Seat a higher-epoch leader elsewhere, then let the stale reply land.
            entered.notified().await;
            client.pool.record_success(fresher_leader, 9);
            release.notify_one();
        });
        renewal.expect("the stale peer still answers the renewal");

        let cached = client.pool.fresh_leader().expect("the cache stays seated");
        assert_eq!(cached.endpoint, fresher_leader);
        assert_eq!(cached.epoch, Some(9));
    }

    /// Followers answer the safe-frontier and max-safe reads, and a release reply carries no epoch. None of those successes proves which endpoint leads, so none of them may seat the leader cache.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unproven_control_plane_successes_leave_the_leader_cache_alone() {
        let addr = crate::test_support::FakeTso::new()
            .on_release_lease(|_req| async move { Ok(tsoracle_proto::v1::ReleaseLeaseResponse {}) })
            .spawn()
            .await;
        let client = control_plane_test_client(addr).await;

        client.release_lease(1).await.expect("release succeeds");
        client
            .get_safe_frontier()
            .await
            .expect("safe frontier succeeds");
        client
            .get_current_max_safe()
            .await
            .expect("max safe succeeds");
        assert_eq!(client.cached_leader(), None);
    }
}
