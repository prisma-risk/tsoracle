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

//! One attempt of a request against one endpoint: the `(connect, request)` pair
//! under one `PairBudget`, channel eviction for an endpoint out of service
//! (issue #239), and the outcome that the retry loop dispatches on. [`Request`]
//! holds the facts that differ between the RPCs.

use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;
use tsoracle_core::Epoch;
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;

use crate::arrival::{ObservedChannel, StatusClass, observe};
use crate::budget::PairBudget;
use crate::channel_pool::ChannelPool;
use crate::error::ClientError;
#[cfg(feature = "tracing")]
use crate::leader_hint::NotLeader;
use crate::leader_hint::classify_not_leader_hint;
use crate::pass::NotServed;
use crate::response::{TimestampRange, decode_get_ts_response};

/// An RPC that the retry loop can send. The implementations are [`GetTs`] here
/// and the two sequence requests in [`crate::seq_attempt`].
pub(crate) trait Request: Debug {
    type Response;
    type Answer;

    /// Whether a second request does no harm when the first one reached a
    /// server. Without this, a request that left the client and has no answer
    /// is [`Attempt::Uncertain`].
    const IS_REPEATABLE: bool;

    fn send(
        &self,
        client: &mut TsoServiceClient<ObservedChannel>,
    ) -> impl Future<Output = Result<tonic::Response<Self::Response>, tonic::Status>> + Send;

    /// The answer and the epoch of the leader that gave it.
    fn decode(&self, response: Self::Response) -> Result<(Self::Answer, u128), ClientError>;

    /// What an error status says. The attempt asks this only for a status that
    /// is a [`StatusClass::Answer`] of a server.
    fn rejection(status: &tonic::Status) -> Rejection;
}

/// What the error status of a server says about the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rejection {
    /// The server does not lead. The request changed nothing.
    DoesNotLead,
    /// The final answer. A second request is safe.
    Final,
    /// The request possibly changed the state of the server.
    Uncertain,
}

/// Request for `count` timestamps.
#[derive(Debug)]
pub(crate) struct GetTs {
    pub(crate) count: u32,
}

impl Request for GetTs {
    type Response = tsoracle_proto::v1::GetTsResponse;
    type Answer = TimestampRange;

    /// Timestamps that no caller receives leave a gap, which the contract allows.
    const IS_REPEATABLE: bool = true;

    async fn send(
        &self,
        client: &mut TsoServiceClient<ObservedChannel>,
    ) -> Result<tonic::Response<Self::Response>, tonic::Status> {
        client
            .get_ts(tsoracle_proto::v1::GetTsRequest { count: self.count })
            .await
    }

    fn decode(&self, response: Self::Response) -> Result<(TimestampRange, u128), ClientError> {
        let epoch = Epoch::from_wire(response.epoch_hi, response.epoch_lo).0;
        decode_get_ts_response(response, self.count).map(|range| (range, epoch))
    }

    fn rejection(status: &tonic::Status) -> Rejection {
        match status.code() {
            tonic::Code::FailedPrecondition => Rejection::DoesNotLead,
            _ => Rejection::Final,
        }
    }
}

/// Per-attempt outcome the retry loop dispatches on.
#[cfg_attr(test, derive(Debug))]
pub(crate) enum Attempt<T> {
    Served {
        answer: T,
        /// Leader epoch carried in the response. Plumbed to
        /// `ChannelPool::record_success` so the cache can compare it
        /// against future `LeaderHint` epochs.
        epoch: u128,
    },
    NotServed(NotServed),
    /// The request left the client and possibly changed the state of the
    /// server. No code can send it again.
    Uncertain,
}

/// Send `request` to `endpoint` one time. `budget` bounds the whole
/// `(connect, request)` pair.
pub(crate) async fn attempt<R: Request>(
    pool: &ChannelPool,
    endpoint: &str,
    request: &R,
    budget: Duration,
) -> Attempt<R::Answer> {
    let asked_at = Instant::now();
    // `PairBudget` anchors one deadline up front so a slow connect eats into
    // the time left for the request instead of each phase getting a fresh full
    // budget — which would let one attempt run for up to `2 * budget` and
    // overrun `overall_deadline` before `max_attempts` is reached.
    let pair = PairBudget::start(budget);
    // Keep the channel's cell handle for the whole RPC: a failure
    // below hands this exact cell to `evict_if_current` so the dead
    // channel is dropped without racing a concurrent re-dial (issue #239).
    let connected = tokio::time::timeout(budget, pool.channel_with_cell(endpoint))
        .await
        .unwrap_or_else(|_| {
            Err(ClientError::Rpc(tonic::Status::deadline_exceeded(format!(
                "connect exceeded per_attempt_deadline of {budget:?}"
            ))))
        });
    let (channel, cell) = match connected {
        Ok(leased) => leased,
        Err(err) => {
            #[cfg(feature = "metrics")]
            count_retry(match &err {
                ClientError::Rpc(_) => "deadline_exceeded",
                _ => "connect_failure",
            });
            #[cfg(feature = "tracing")]
            tracing::debug!(
                endpoint = %endpoint,
                budget_ms = budget.as_millis() as u64,
                error = %err,
                "tsoracle-client: connect failed; advancing worklist",
            );
            // No channel was leased, so there is nothing to evict, and no
            // request left the client.
            return Attempt::NotServed(match err {
                ClientError::InvalidEndpoint(_) => NotServed::Unusable(err),
                _ => {
                    pool.distrust(endpoint, asked_at);
                    NotServed::NoAnswer(err)
                }
            });
        }
    };
    // Give the request only what the connect phase left of the pair's budget.
    // `PairBudget::remaining` floors at zero, so a connect that consumed the
    // whole budget yields an immediate timeout rather than a fresh one.
    let rpc_budget = pair.remaining();
    let (mut client, arrival) = observe(channel);
    let answer = tokio::time::timeout(rpc_budget, request.send(&mut client)).await;
    let (status, class) = match answer {
        Ok(Ok(response)) => return decode(request, response.into_inner()),
        Ok(Err(status)) => {
            let class = arrival.classify(&status);
            #[cfg(feature = "tracing")]
            tracing::debug!(
                endpoint = %endpoint,
                code = ?status.code(),
                ?class,
                "tsoracle-client: RPC failed",
            );
            (status, class)
        }
        Err(_) => {
            #[cfg(feature = "tracing")]
            tracing::debug!(
                endpoint = %endpoint,
                budget_ms = rpc_budget.as_millis() as u64,
                "tsoracle-client: RPC exceeded its share of per_attempt_deadline",
            );
            let status = tonic::Status::deadline_exceeded(format!(
                "rpc exceeded its share of per_attempt_deadline \
                 ({rpc_budget:?} of {budget:?})"
            ));
            (status, StatusClass::OutOfService)
        }
    };
    let rejection = match class {
        // Single decision point for every RPC that no server took care of: the
        // connection looks dead (issue #239), so the cached channel is dropped,
        // and the endpoint is no longer the first one that a call asks. In each
        // other class a server used the channel, which is kept.
        StatusClass::OutOfService => {
            pool.evict_if_current(endpoint, &cell);
            pool.distrust(endpoint, asked_at);
            if !R::IS_REPEATABLE {
                return Attempt::Uncertain;
            }
            #[cfg(feature = "metrics")]
            count_retry(match status.code() {
                tonic::Code::DeadlineExceeded => "deadline_exceeded",
                _ => "transport",
            });
            return Attempt::NotServed(NotServed::NoAnswer(ClientError::Rpc(status)));
        }
        StatusClass::Answer => R::rejection(&status),
        // The next answer of this server is not better. As in `decode` below, the
        // server possibly committed the request.
        StatusClass::Unreadable if R::IS_REPEATABLE => Rejection::Final,
        StatusClass::Unreadable => Rejection::Uncertain,
    };
    match rejection {
        Rejection::DoesNotLead => {
            #[cfg(feature = "metrics")]
            {
                metrics::counter!("tsoracle.client.not_leader.total").increment(1);
                count_retry("not_leader");
            }
            // The refusal itself is a reason to distrust the endpoint. Record
            // it before the hint, which the cache then judges.
            pool.distrust(endpoint, asked_at);
            let reason = classify_not_leader_hint(pool, endpoint, status);
            #[cfg(feature = "tracing")]
            if let NotLeader::LeaderHint {
                endpoint: leader,
                epoch,
            } = &reason
            {
                tracing::debug!(
                    from = %endpoint,
                    to = %leader,
                    hint_epoch = ?epoch,
                    "tsoracle-client: a peer names the leader",
                );
            }
            Attempt::NotServed(NotServed::DoesNotLead(reason))
        }
        Rejection::Final => {
            #[cfg(feature = "metrics")]
            count_retry("transport");
            Attempt::NotServed(NotServed::Final(ClientError::Rpc(status)))
        }
        Rejection::Uncertain => Attempt::Uncertain,
    }
}

/// Validate a success. A malformed one came over a healthy connection, so the
/// channel is kept. For a request that is not repeatable, the server possibly
/// committed it, and the client does not know what it committed.
fn decode<R: Request>(request: &R, response: R::Response) -> Attempt<R::Answer> {
    match request.decode(response) {
        Ok((answer, epoch)) => Attempt::Served { answer, epoch },
        Err(_) if !R::IS_REPEATABLE => Attempt::Uncertain,
        Err(err) => {
            #[cfg(feature = "metrics")]
            count_retry("decode_error");
            Attempt::NotServed(NotServed::Final(err))
        }
    }
}

#[cfg(feature = "metrics")]
fn count_retry(reason: &'static str) {
    metrics::counter!("tsoracle.client.retries.total", "reason" => reason).increment(1);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RetryPolicy;
    use crate::channel_pool::ChannelPool;
    use crate::test_support::{enable_tracing, short_policy};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    /// The per-attempt deadline bounds the whole `(connect, get_ts)` pair, not
    /// each phase independently. A slow connect that consumes most of the
    /// budget must leave only the remainder for `get_ts`, so a single
    /// `attempt` never runs longer than ~`per_attempt_deadline`. Wrapping each
    /// phase in the full budget would let a slow-connect/slow-RPC pair burn up
    /// to 2x the deadline and overrun `overall_deadline` before `max_attempts`.
    ///
    /// Uses an injected connector that sleeps for most of the budget before
    /// returning a live channel, then points it at a server whose `get_ts`
    /// hangs — so the RPC phase would block for its full timeout if it were
    /// given one. The assertion is the wall-clock bound on the whole pair.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connect_and_rpc_share_one_per_attempt_deadline() {
        enable_tracing();

        // A server whose get_ts hangs well past any per-attempt budget, so the
        // client's RPC timeout — not a server reply — decides when the phase ends.
        let addr = crate::test_support::FakeTso::new()
            .on_get_ts(|_req| async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Err(tonic::Status::internal(
                    "unreachable: server should be timed out",
                ))
            })
            .spawn()
            .await;

        let budget = Duration::from_millis(300);
        // Burn most of the budget in the connect phase; the RPC must get only
        // the ~50ms remainder, not a fresh full budget.
        let connect_delay = Duration::from_millis(250);

        let connector: std::sync::Arc<crate::transport::ChannelConnector> =
            std::sync::Arc::new(move |_endpoint: &str| {
                Box::pin(async move {
                    tokio::time::sleep(connect_delay).await;
                    let endpoint =
                        tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                            .map_err(ClientError::from)?;
                    endpoint.connect().await.map_err(ClientError::from)
                })
            });

        let policy = RetryPolicy {
            max_attempts: 1,
            per_attempt_deadline: budget,
            overall_deadline: Duration::from_secs(30),
            base_backoff: Duration::ZERO,
            leader_ttl: Duration::from_secs(30),
        };
        let pool = ChannelPool::new(vec!["ignored:1".into()], Some(connector), false, policy);

        let start = std::time::Instant::now();
        let outcome = attempt(&pool, "ignored:1", &GetTs { count: 1 }, budget).await;
        let elapsed = start.elapsed();

        assert!(
            matches!(outcome, Attempt::NotServed(_)),
            "a hanging RPC must surface as Err, got {outcome:?}",
        );
        assert!(
            elapsed < Duration::from_millis(450),
            "connect + get_ts must share one per_attempt_deadline (~{budget:?}); \
             took {elapsed:?} — ~2x budget means each phase got the full deadline",
        );
    }

    /// A connector that counts its invocations and yields the channel built by
    /// `build`. The count is the observable proxy for "did `attempt` re-dial":
    /// an evicted channel forces a fresh `channel_with_cell` cache miss (and
    /// thus a new connector call), while a retained channel is reused without
    /// one. Keeps the eviction tests from reaching into the pool's private
    /// channel map.
    fn counting_connector<F>(
        count: Arc<AtomicUsize>,
        build: F,
    ) -> Arc<crate::transport::ChannelConnector>
    where
        F: Fn() -> tonic::transport::Channel + Send + Sync + 'static,
    {
        Arc::new(move |_endpoint: &str| {
            count.fetch_add(1, Ordering::SeqCst);
            let channel = build();
            Box::pin(async move { Ok(channel) })
        })
    }

    /// Issue #239: a transport-class RPC failure must evict the cached channel
    /// so the next attempt re-dials (and re-resolves the endpoint) rather than
    /// reusing a channel pinned to a dead address. Here a lazily-connected
    /// channel to a closed port surfaces `Unavailable` on the first RPC; with
    /// eviction the connector runs once per attempt (count == 2), without it
    /// the second attempt would reuse the cached channel (count == 1).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transport_failure_evicts_cached_channel() {
        let connect_count = Arc::new(AtomicUsize::new(0));
        let connector = counting_connector(connect_count.clone(), || {
            // connect_lazy returns immediately; the first RPC over it attempts
            // the real connect to the closed port and fails with Unavailable.
            tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy()
        });
        let pool = ChannelPool::new(
            vec!["dead:1".into()],
            Some(connector),
            false,
            short_policy(),
        );

        let budget = Duration::from_millis(200);
        let first = attempt(&pool, "dead:1", &GetTs { count: 1 }, budget).await;
        assert!(
            matches!(first, Attempt::NotServed(_)),
            "a closed port must fail the RPC, got {first:?}",
        );
        let _second = attempt(&pool, "dead:1", &GetTs { count: 1 }, budget).await;

        assert_eq!(
            connect_count.load(Ordering::SeqCst),
            2,
            "a transport failure must evict the channel so the next attempt re-dials",
        );
    }

    /// A non-transport application error (`Internal`) must NOT evict the
    /// cached channel — the connection is healthy, the server merely returned
    /// an error. The connector connects to a real server that always answers
    /// `Internal`; the second attempt must reuse the cached channel, so the
    /// connector runs exactly once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn application_error_preserves_cached_channel() {
        enable_tracing();

        // A healthy server that always answers Internal — the connection is fine,
        // only the application result is an error.
        let addr = crate::test_support::FakeTso::new()
            .on_get_ts(|_req| async { Err(tonic::Status::internal("boom")) })
            .spawn()
            .await;

        let connect_count = Arc::new(AtomicUsize::new(0));
        let connector = counting_connector(connect_count.clone(), move || {
            tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                .expect("valid endpoint")
                .connect_lazy()
        });
        let pool = ChannelPool::new(
            vec!["server:1".into()],
            Some(connector),
            false,
            short_policy(),
        );

        let budget = Duration::from_secs(2);
        let first = attempt(&pool, "server:1", &GetTs { count: 1 }, budget).await;
        assert!(
            matches!(first, Attempt::NotServed(_)),
            "Internal must surface as Err, got {first:?}",
        );
        let _second = attempt(&pool, "server:1", &GetTs { count: 1 }, budget).await;

        assert_eq!(
            connect_count.load(Ordering::SeqCst),
            1,
            "an application error must not evict the channel; it must be reused",
        );
    }

    /// The user-selected policy evicts on timeout too: a hung RPC that exceeds
    /// its share of the per-attempt budget surfaces `DeadlineExceeded`
    /// (transport-class), so the channel is evicted and the next attempt
    /// re-dials. A half-open connection to a replaced pod that black-holes
    /// until timeout — rather than failing fast with `Unavailable` — is the
    /// real-world case this covers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rpc_timeout_evicts_cached_channel() {
        // A server whose get_ts hangs past the per-attempt budget, so the RPC
        // surfaces DeadlineExceeded (transport-class) and the channel is evicted.
        let addr = crate::test_support::FakeTso::new()
            .on_get_ts(|_req| async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Err(tonic::Status::internal("unreachable: should be timed out"))
            })
            .spawn()
            .await;

        let connect_count = Arc::new(AtomicUsize::new(0));
        let connector = counting_connector(connect_count.clone(), move || {
            tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                .expect("valid endpoint")
                .connect_lazy()
        });
        let pool = ChannelPool::new(
            vec!["hang:1".into()],
            Some(connector),
            false,
            short_policy(),
        );

        let budget = Duration::from_millis(200);
        let first = attempt(&pool, "hang:1", &GetTs { count: 1 }, budget).await;
        assert!(
            matches!(first, Attempt::NotServed(_)),
            "a hung RPC must surface as Err, got {first:?}",
        );
        let _second = attempt(&pool, "hang:1", &GetTs { count: 1 }, budget).await;

        assert_eq!(
            connect_count.load(Ordering::SeqCst),
            2,
            "an RPC timeout must evict the channel so the next attempt re-dials",
        );
    }

    /// A server that answers with a structurally valid gRPC message whose
    /// payload fails `decode_get_ts_response` (here: a `count` that disagrees
    /// with the requested count) surfaces as a non-transport `Err` and must NOT
    /// evict the channel — the connection is healthy, only the payload was
    /// wrong. Covers the decode-error arm in `attempt`, which early-returns
    /// before the transport-eviction tail.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn malformed_response_payload_surfaces_error_without_evicting() {
        enable_tracing();

        // A healthy server that answers a structurally valid message whose count
        // (9) disagrees with the requested count (1): the client's decoder rejects
        // the mismatch but the channel stays cached.
        let addr = crate::test_support::FakeTso::new()
            .on_get_ts(|_req| async {
                Ok(tsoracle_proto::v1::GetTsResponse {
                    physical_ms: 1,
                    logical_start: 0,
                    count: 9,
                    epoch_hi: 0,
                    epoch_lo: 0,
                })
            })
            .spawn()
            .await;

        let connect_count = Arc::new(AtomicUsize::new(0));
        let connector = counting_connector(connect_count.clone(), move || {
            tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                .expect("valid endpoint")
                .connect_lazy()
        });
        let pool = ChannelPool::new(
            vec!["server:1".into()],
            Some(connector),
            false,
            short_policy(),
        );

        let budget = Duration::from_secs(2);
        let first = attempt(&pool, "server:1", &GetTs { count: 1 }, budget).await;
        assert!(
            matches!(first, Attempt::NotServed(_)),
            "a malformed payload must surface as Err, got {first:?}",
        );
        let _second = attempt(&pool, "server:1", &GetTs { count: 1 }, budget).await;
        assert_eq!(
            connect_count.load(Ordering::SeqCst),
            1,
            "a decode error leaves the channel cached (the connection is healthy); \
             the second attempt must reuse it rather than re-dial",
        );
    }
}
