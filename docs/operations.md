# Operations

How to run tsoracle in production — the parameters worth tuning (`window_ahead`, `failover_advance`, the timestamp lead limit), monitoring, deployment topologies, and the client's retry behavior. Each section is a focused reference; read in any order.

## Sizing window_ahead

Default is 3 seconds. Each window extension costs one `persist_high_water` round-trip — for the file driver that is `write + fsync + rename + dir-fsync`, roughly 1–5 ms on a modern SSD. At 3-second window-ahead, extension rate is well under 1/sec in steady state. Lower values trade more frequent fsyncs for tighter bounds on stale-window timestamps after a clock skip.

Do not run `window_ahead` below 100 ms with the file driver. The fsync rate dominates throughput at that point. If you need tighter window bounds, use a consensus driver with batched log appends instead.

## Sizing failover_advance

Default is 1 second. On leadership gain, the new leader first computes `serving_floor = max(prior_max + 1, now_ms)` and then persists `requested = serving_floor + failover_advance`. With a [lead limit](#limiting-the-timestamp-lead), `requested` is smaller if that end is above the limit. The `+1` is mandatory because `prior_max` is an inclusive high-water: the prior leader could have served `(prior_max, LOGICAL_MAX)`. Larger `failover_advance` values give more headroom against clock skew between old and new leaders; smaller values reduce timestamp "jumps" visible to clients. 1 second is appropriate for most deployments; consider 5–10 seconds if your nodes' clocks may differ by more than a second.

## Leadership confirmation

Each answer of a leader waits until a quorum confirms its leadership, so one timestamp costs at least one round trip between the leader and the nearest follower that completes a quorum. The waiting requests share the round trip. There is no setting to turn it off. See [Leadership confirmation](key-subsystems.md#leadership-confirmation).

What this means for operation:

- **Latency:** put the voters close to each other. The latency of `GetTs` follows the round-trip time between them, not only the round-trip time to the client.
- **Lost quorum:** a leader without a quorum refuses its requests after at most 1.5 s, with the status of a node that does not lead. It does not step down: it answers again when its peers are back and it still leads.
- **One lost follower:** a cluster of three nodes still has a quorum, and the answers continue.
- **Upgrade:** the order between the answers of two leaders holds only after **each node that can lead** runs a version with the confirmation. A node with an older version still answers from its window after it was replaced. Until the rolling upgrade is complete, the guarantee is the one of the older version.

## Sizing lease TTLs

Lease TTLs are bounded by the server. The default floor is 5 seconds; it keeps sub-failover TTLs from turning every leadership blip into an availability event. The default ceiling is 300 seconds; it bounds how long a dead holder can stall the lease-aware safe frontier.

As guidance, choose a TTL comfortably above your worst-case tsoracle failover window: leader election, failover fence, and client re-route. Holders should renew at roughly TTL/3 so one missed renewal window does not immediately expire the lease. `failover_advance` needs no lease-specific tuning: lease bounds are committed-high-water values, so the existing fence already advances strictly above every outstanding bound. Granting or renewing a lease advances that same shared high-water; `GetCurrentMaxSafe` may jump forward on lease activity, while `GetSafeFrontier` is the lease-aware surface that accounts for unexpired lease bounds.

## Limiting the timestamp lead

Timestamps can go ahead of the wall clock. Each leader change and each lease grant starts above everything that an earlier window made durable, and then adds its own window. The clock catches up only if these events are rare. With many leader changes, or with long leases, the lead grows with no bound.

`--timestamp-lead-limit <duration>` (`TIMESTAMP_LEAD_LIMIT` in the container, `server.timestampLeadLimit` in the chart, `ServerBuilder::timestamp_lead_limit` in an embedded server) bounds the lead. The default is no limit. When the leader makes a window durable, it uses this end:

- Normally the end is the same as without a limit, but at most the clock of the leader plus the limit.
- If the first timestamp that the leader can give is already above that value, the end is a small step (at most 100 ms) after that first timestamp.

The limit never stops the service, and no timestamp goes back or is given twice. A leader that starts above the limit continues in small steps until its clock catches up. Each further leader change then adds at most 101 ms. The server refuses to start if the limit is smaller than `window_ahead`.

**Leases.** A new lease that would end above the limit is refused, and the message names the limit. An acquire with a TTL above the limit gets `INVALID_ARGUMENT`; use a shorter TTL. An acquire with a permitted TTL gets `FAILED_PRECONDITION`, with no leader hint, while the durable high-water is at or above the limit; try again after the clock moved. A renewal gets `FAILED_PRECONDITION` if the lease has a TTL above the limit, which occurs only for a lease from before the limit was set. A renewal with a permitted TTL stays possible while the high-water is above the limit: its expiry obeys the limit, and its `ts_upper_bound` is then the current high-water. A holder that repeats its acquire with the same holder epoch and a permitted TTL gets such a lease back unchanged, so its expiry can still be above the limit until it ends. The `ts_upper_bound` of a lease is never below its expiry, but near the limit it can be only 1 ms above the high-water before it. `tsoracle-client` does not retry a refused lease call, so the holder must handle it. The minimum TTL stays `--lease-ttl-floor`: with a limit below it, no lease is possible.

**A wrong clock.** The limit uses only the clock of the current leader. If that clock is behind, the first timestamp is above the limit, so the service continues in small steps and refuses leases until the clock catches up or a leader with a correct clock takes over. If that clock is ahead, the leader gives timestamps up to its own clock plus the limit, and no later leader can take them back. The limit does not protect against a clock that is ahead. Keep the clocks synchronized, and alert on the lead.

**Turning it on.** Each voter can become the leader, and the limit is a setting of each server.

1. Upgrade each server to a version that has the setting, and leave the setting off.
2. Reduce the lease TTLs that holders request to at most the limit. Wait until each longer lease expired or was released.
3. Set the limit on each server, one server at a time.
4. Watch `tsoracle.window.high_water_lead`. The limit holds from the time when each server has the setting and the metric is at or below the limit.

To turn it off, remove the setting. No stored data changes in either direction.

## Monitoring hooks

`tsoracle-server` and `tsoracle-client` emit signals through the [`metrics`](https://docs.rs/metrics) crate facade. Emission is gated behind the `metrics` Cargo feature on each crate (off by default so the dependency stays opt-in for embedders who do not want it). The client additionally emits structured events through the [`tracing`](https://docs.rs/tracing) crate; `tracing` is on by default for `tsoracle-client` (matching `tsoracle-server`).

**Server signals**

- `tsoracle.get_ts.requests.total` — total well-formed GetTs RPCs offered, counted at entry before the NOT_LEADER gate; the honest offered load (counter)
- `tsoracle.get_ts.success.total` — GetTs RPCs that returned a grant; `requests.total - success.total` is the failure count (counter)
- `tsoracle.get_ts.timestamps_issued` — sum of `count` across all successful GetTs responses (counter)
- `tsoracle.lease.acquire.requests.total` — AcquireLease RPCs offered (counter)
- `tsoracle.lease.acquire.success.total` — AcquireLease RPCs that returned a lease, including idempotent same-epoch re-acquires (counter)
- `tsoracle.lease.renew.requests.total` — RenewLease RPCs offered (counter)
- `tsoracle.lease.renew.success.total` — RenewLease RPCs that advanced a live lease (counter)
- `tsoracle.lease.release.requests.total` — ReleaseLease RPCs offered; releases are idempotent, so there is no separate success counter (counter)
- `tsoracle.leadership.confirmations.total` — leadership confirmations that the server started. Requests that wait at the same time share one, so this is far below the request count under load (counter)
- `tsoracle.leadership.confirmation_latency` — duration of a leadership confirmation, also of a failed one. Each answer waits for at least one of these (histogram, seconds)
- `tsoracle.leadership.confirmation_refusals.total` — requests that a serving node refused because no quorum confirmed its leadership in time; also counted in `tsoracle.not_leader.total`. A short burst during a failover or a transfer is normal. A sustained rate means that the leader has no quorum (counter)
- `tsoracle.window.extensions.total` — number of persist_high_water calls (counter)
- `tsoracle.window.extension_latency` — duration of persist_high_water (histogram, seconds)
- `tsoracle.window.extensions.ignored.not_leader.total` — a persisted window extension was dropped because this node was no longer leader; sustained non-zero rates indicate epoch churn (counter)
- `tsoracle.window.extensions.ignored.epoch_mismatch.total` — a persisted window extension was dropped because it targeted a superseded epoch (fenced out); sustained non-zero rates indicate epoch churn (counter)
- `tsoracle.window.extensions.ignored.not_advanced.total` — a persisted window extension did not exceed the current durable bound, so the monotonic bound rejected it; non-zero rates indicate persist reordering (counter)
- `tsoracle.window.high_water_lead` — how far the durable high-water is ahead of the clock of the leader, updated at each move of the high-water and once each second; negative when the clock passed the high-water, and 0 on a node that is not the leader (gauge, seconds). See [Limiting the timestamp lead](#limiting-the-timestamp-lead)
- `tsoracle.leader_transition.total` — leader-watch saw a state change (counter)
- `tsoracle.leader_transition.fence_latency` — duration of the failover fence (histogram, seconds)
- `tsoracle.leader_transition.fence_transient_retries.total` — fence retried a transient consensus error during failover (counter)
- `tsoracle.not_leader.total` — RPCs rejected with `NOT_LEADER` (counter)
- `tsoracle.shutdown.watch_aborted.total` — a graceful shutdown had to forcibly abort the leader-watch task because it did not stop within `shutdown_grace`, almost always because a consensus-driver call (`load_high_water` / `persist_high_water`) was wedged; any non-zero value means a shutdown narrowly avoided a SIGKILL stall and warrants investigating driver latency (counter)

**Client signals**

- `tsoracle.client.not_leader.total` — `FAILED_PRECONDITION` responses observed by the client (counter)
- `tsoracle.client.leader_pivots.total` — times the retry loop accepted a leader-hint redirect and immediately retried the hinted endpoint (counter)
- `tsoracle.client.retries.total{reason}` — endpoints the retry loop advanced past without success (counter). `reason` is one of `connect_failure`, `not_leader`, `transport`, `decode_error`, `deadline_exceeded`.
- `tsoracle.client.leader_hint.decode_failures.total` — `FAILED_PRECONDITION` responses whose `tsoracle-leader-hint-bin` trailer was present but failed to decode as `LeaderHint` (counter). A non-zero rate indicates a misbehaving peer; absent trailers do not increment this.
- `tsoracle.client.connect.duration` — wall-clock duration of a fresh `Channel` dial on cache miss (histogram, seconds). Cache hits are not sampled.
- `tsoracle.client.connect.failures.total` — connect attempts that returned an error (counter)
- `tsoracle.client.driver.queue_depth` — waiter-queue size inside the coalescing driver task (gauge). Updated after every enqueue and after each dispatch drain.
- `tsoracle.client.driver.in_flight` — 0 or 1 indicating whether the driver currently has an outgoing batch in flight (gauge)
- `tsoracle.client.driver.abandoned_waiters.total` — waiters whose result could not be delivered because the caller dropped its `get_ts()` future (a client-side timeout or cancellation) before the driver finished delivering (counter). An occasional bump is benign; a sustained or spiking rate is a cancellation storm — callers are giving up before the oracle answers, usually because client deadlines are tighter than current end-to-end latency (correlate with `tsoracle.client.connect.duration` and the server's `get_ts` latency) or because a leader election is making requests time out (correlate with `tsoracle.client.not_leader.total` / `tsoracle.client.leader_pivots.total`).

The stock `tsoracle serve` binary installs a Prometheus exporter when built with the `metrics` feature; published images enable it. It listens on `127.0.0.1:9551` by default, can be moved with `--metrics-listen <host:port>`, and can be disabled with `--no-metrics`. The container entrypoint exposes the same controls as `METRICS_LISTEN` and `NO_METRICS=true`.

Both libraries are exporter-agnostic: embedders install whichever recorder they want (`metrics-exporter-prometheus`, `metrics-exporter-influx`, a custom sink) before constructing the `Server` or `Client`. The example below wires Prometheus over an HTTP listener for a process that hosts either side:

```toml
[dependencies]
tsoracle-server             = { version = "1", features = ["metrics"] }
tsoracle-client             = { version = "1", features = ["metrics"] }
metrics-exporter-prometheus = "0.16"
```

```rust,ignore
use metrics_exporter_prometheus::PrometheusBuilder;

PrometheusBuilder::new()
    .with_http_listener(([127, 0, 0, 1], 9100))
    .install()
    .expect("install Prometheus recorder");

// Build and serve `tsoracle_server::Server` as usual; emissions now flow
// through the installed recorder.
```

The exporter has no built-in authentication and the `/metrics` body discloses operational signals an attacker can use to fingerprint leader transitions, window-extension cadence, and load. Bind to loopback for same-host scrapers (Prometheus agent / node_exporter sidecar); when the scraper lives on a different host, prefer a unix-socket or use a non-loopback bind only behind trusted network controls (private subnet, firewall, mTLS at the scrape layer).

## Advertised endpoints in multi-node deployments

The consensus driver owns the mapping from consensus leader identity to tsoracle endpoint. The source of that mapping is the driver's choice — explicit configuration, consensus membership metadata, service discovery, or anything else. Drivers report the resolved endpoint to the server via `LeaderState::Follower { leader_endpoint }`; the server forwards it in `LeaderHint` trailers so clients can redirect. The library itself never sees the mapping and exposes no flag for it. Single-node deployments (`tsoracle-driver-file`) have no peers to advertise to.

## Deployment topologies

**Single-node:** one `tsoracle serve` process, `tsoracle-driver-file`. No HA. Good for dev, small services, deployments where TSO availability is not in the critical path.

**HA via your own consensus:** N nodes (typically 3 or 5), each running `tsoracle serve` embedded in a binary that supplies a custom `ConsensusDriver` over your consensus library. Clients configure all N endpoints. Leader handles `GetTs`; followers redirect.

**Sharded TSO domains:** for systems wanting separate monotonic sequences per keyspace, run one tsoracle cluster per shard. The library has no opinion on sharding.

## OpenRaft peer name resolution

Peer RPCs, including election votes, keep their own deadlines while a name lookup runs. A dial that times out can leave a successful lookup for the next dial. That answer can be used once within 5 seconds of completion. A failed connection can then resolve the name again.

Each peer address and transport pool can start up to 24 concurrent lookups at the normal dial rate. While at least 24 still run, the pool starts at most one more every 5 seconds, up to 40. When all 40 places are in use, a new lookup waits for a place to free up. The process logs one warning per peer address and pool until the number running drops below 24. The warning has fields `peer` and `lookups`.

```text
name lookups of a raft peer hang; a new one waits until an old one ends
```

With the default glibc resolver settings, a `SERVFAIL` reply from a server between two silent servers can make lookups take 88 seconds with three search domains or 110 seconds with four. A truncated reply followed by a stalled TCP retry can leave a lookup blocked indefinitely. If all 40 lookups stay blocked, the peer can remain unreachable after DNS recovers. If the peer does not come back within 2 minutes after DNS recovers, restart the process that logged the warning. Start with a process that is not the leader.

On shutdown, the peer, admin, and client gRPC servers close silent connections at once. Active calls get 5 seconds to end. Each server then closes its remaining connections and cancels their requests. After that, the node waits up to 3 seconds for its database to close and logs a warning if something still holds it.

## Client retry behavior

The client gives `FAILED_PRECONDITION` special handling: it parses the `tsoracle-leader-hint-bin` trailer (see [The leader-hint trailer](key-subsystems.md#the-leader-hint-trailer)) and moves the hinted leader to the front of the current retry worklist. Other gRPC errors, including `UNAVAILABLE` and `INTERNAL`, are recorded and the client continues through the configured endpoints. When a server reports that no leader serves yet, the client waits with a growing backoff and asks the endpoints again until `RetryPolicy::overall_deadline`; else it asks each endpoint once for that call. Configure `endpoints` with all known servers so cold-start works even when the cached leader is unreachable. Under `ClientBuilder::tls_config`, explicit `http://` leader-hint endpoints are dropped to prevent a contacted peer from downgrading the transport — emit hints with bare-host `host:port` (which the client rewrites to `https://` under TLS) or explicit `https://` only.

`RetryPolicy::overall_deadline` counts from the moment at which the caller starts the call. A `get_ts` caller that waits behind a request of other callers of the same client does not get more time. At its deadline, the caller gets the last status that shows a cluster without a leader (`FAILED_PRECONDITION`), or `DEADLINE_EXCEEDED` when no server reported that.

**Upgrade order:** upgrade the servers before the clients. The openraft server of `tsoracle` 2.4.0 and older versions, and `tsoracle-driver-openraft` 2.4.1 and older versions, can answer "not leader" to a `GetSeq` or `GetSeqBatch` request after the advance entered the log. A client that waits for the next leader sends the request again. With an older server, a new client can thus leave a hole in a sequence, and never a repeated value. The timestamp calls do not depend on the order.

## TLS termination

`tsoracle-server` terminates TLS via `ServerBuilder::tls_config(tonic::transport::ServerTlsConfig)`. The configuration is applied inside `Server::serve`, `Server::serve_with_shutdown`, and `Server::serve_with_listener` — all three paths pass through tonic's server builder, and the TLS config is attached before `.add_routes(routes)`. The default feature `tls-rustls` (using `tonic/tls-aws-lc`) is on by default; opt into `tls-native` instead if you prefer the platform root store.

`Server::into_router` does **not** take a TLS config. It returns a `Routes` value for embedders mounting tsoracle alongside their own services on a shared tonic server; in that case the embedder configures TLS on their own `TonicServer::builder()` and we stay out of the way.

Cert and key shapes follow tonic: `ServerTlsConfig::new().identity(Identity::from_pem(cert, key))` for plain TLS; add `.client_ca_root(Certificate::from_pem(ca))` for mTLS.

The stock `tsoracle` CLI exposes `--peer-tls-{cert,key,ca}` for peer mTLS, `--admin-tls-{cert,key,ca}` for the membership-admin gRPC server, and `--tls-cert / --tls-key / --tls-client-ca` for the client-facing gRPC port. See the [HA driver flag tables](../interface-reference.md#tsoracle-serve-openraft) for the per-flag wiring. For a runnable wiring example see [`examples/tls-mtls`](../examples/tls-mtls/).

## Peer-port trust boundary

`tsoracle serve openraft --raft-addr` binds the consensus peer transport. The binary refuses a routable bind without peer TLS unless the operator explicitly sets `--allow-insecure-peer`:

- **Loopback** (`127.0.0.0/8`, `::1/128`) — plaintext allowed. Intended for local-dev and same-pod sidecar callers.
- **Routable** without `--peer-tls-{cert,key,ca}` — rejected at startup with `PeerInsecureRoutable` before the data directory is created.
- **Routable** with `--peer-tls-{cert,key,ca}` — peer mTLS; the cluster CA is the trust root for both directions.
- **Routable** with `--allow-insecure-peer` — the secure-by-default guard is opted out. A startup warning is logged with the bind address: `peer listener bound without TLS via --allow-insecure-peer; relying on out-of-band transport security`. Intended only for single-host dev or deployments where peer security is terminated out-of-band (e.g. a service mesh's pod-to-pod mTLS, or a strict NetworkPolicy + dedicated CNI).

### Helm chart composition

The Helm chart's `tls.allowInsecurePeer` value gates **both** layers:

- **Render-time:** `_helpers.tpl` refuses to render a HA driver with `tls.enabled=false` unless `tls.allowInsecurePeer=true` is also set.
- **Runtime:** when both `tls.enabled=false` and `tls.allowInsecurePeer=true`, the statefulset injects `ALLOW_INSECURE_PEER=true` into the container env, and `entrypoint.sh` translates that to `--allow-insecure-peer` on the binary's argv.

A single intentional opt-in carries through to both layers; the chart will never render a configuration that the binary then crashes on.
