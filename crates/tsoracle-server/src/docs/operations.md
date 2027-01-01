# Operating tsoracle

## Sizing window_ahead

Default is 3 seconds. Each window extension costs one `persist_high_water` round-trip — for the file driver that is `write + fsync + rename + dir-fsync`, roughly 1-5 ms on a modern SSD. At 3-second window-ahead, extension rate is well under 1/sec in steady state. Lower values trade more frequent fsyncs for tighter bounds on stale-window timestamps after a clock skip.

Do not run `window_ahead` below 100ms with the file driver. The fsync rate dominates throughput at that point. If you need tighter window bounds, use a consensus driver with batched log appends instead.

## Sizing failover_advance

Default is 1 second. On leadership gain, the new leader first computes `serving_floor = max(prior_max + 1, now_ms)` and then persists `requested = serving_floor + failover_advance`. With a [lead limit](#limiting-the-timestamp-lead), `requested` is smaller if that end is above the limit. The `+1` is mandatory because `prior_max` is an inclusive high-water: the prior leader could have served `(prior_max, LOGICAL_MAX)`. Larger `failover_advance` values give more headroom against clock skew between old and new leaders; smaller values reduce timestamp "jumps" visible to clients. 1 second is appropriate for most deployments; consider 5-10 seconds if your nodes' clocks may differ by more than a second.

## Leadership confirmation

Each answer of a leader waits until a quorum confirms its leadership, so one timestamp costs at least one round trip between the leader and the nearest follower that completes a quorum. The waiting requests share the round trip. There is no setting to turn it off.

What this means for operation:

- **Latency:** put the voters close to each other. The latency of `GetTs` follows the round-trip time between them, not only the round-trip time to the client.
- **Lost quorum:** a leader without a quorum refuses its requests after at most 1.5 s, with the status of a node that does not lead. It does not step down: it answers again when its peers are back and it still leads.
- **One lost follower:** a cluster of three nodes still has a quorum, and the answers continue.
- **Upgrade:** the order between the answers of two leaders holds only after **each node that can lead** runs a version with the confirmation. A node with an older version still answers from its window after it was replaced. Until the rolling upgrade is complete, the guarantee is the one of the older version.

## Sizing lease TTLs

Lease TTLs are bounded by the server. The default floor is 5 seconds; it keeps sub-failover TTLs from turning every leadership blip into an availability event. The default ceiling is 300 seconds; it bounds how long a dead holder can stall the lease-aware safe frontier.

Choose a TTL comfortably above your worst-case tsoracle failover window: leader election, failover fence, and client re-route. Holders should renew at roughly TTL/3 so one missed renewal window does not immediately expire the lease. `failover_advance` needs no lease-specific tuning: lease bounds are committed-high-water values, so the existing fence already advances strictly above every outstanding bound. Granting or renewing a lease advances that same shared high-water; `GetCurrentMaxSafe` may jump forward on lease activity, while `GetSafeFrontier` is the lease-aware surface that accounts for unexpired lease bounds.

## Migrating from a prior timestamp system

`tsoracle serve` against an empty state directory starts at high-water 0. If you are migrating from any prior timestamp source (a previous TSO, snapshot of max-observed commit timestamps in your data, etc.), seed the state file once:

```bash
tsoracle init --seed-physical-ms <MAX_OBSERVED_MILLIS> --state-dir ./tsoracle-data
tsoracle serve --state-dir ./tsoracle-data
```

`init` refuses to overwrite an existing state file, so accidental rollback is prevented. Pick `MAX_OBSERVED_MILLIS` to be the largest `physical_ms` you have ever served from the prior system, plus a safety margin to account for any timestamps you may have issued but not yet checkpointed. The seed must fit the timestamp layout's 46-bit physical field (`<= PHYSICAL_MS_MAX`).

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

The server emits the following signals through the [`metrics`](https://docs.rs/metrics) crate facade. Emission is gated behind the `metrics` Cargo feature on `tsoracle-server` (off by default so the dependency stays opt-in for embedders who do not want it):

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
- `tsoracle.window.high_water_lead` — how far the durable high-water is ahead of the clock of the leader, updated at each move of the high-water and once each second; negative when the clock passed the high-water, and 0 on a node that is not the leader (gauge, seconds). See [Limiting the timestamp lead](#limiting-the-timestamp-lead)
- `tsoracle.leader_transition.total` — leader-watch saw a state change (counter)
- `tsoracle.leader_transition.fence_latency` — duration of the failover fence (histogram, seconds)
- `tsoracle.leader_transition.fence_transient_retries.total` — fence retried a transient consensus error during failover (counter)
- `tsoracle.not_leader.total` — RPCs rejected with `NOT_LEADER` (counter)
- `tsoracle.shutdown.watch_aborted.total` — a graceful shutdown had to forcibly abort the leader-watch task because it did not stop within `shutdown_grace`, almost always because a consensus-driver call (`load_high_water` / `persist_high_water`) was wedged; any non-zero value means a shutdown narrowly avoided a SIGKILL stall and warrants investigating driver latency (counter)

### Format migration (openraft driver)

These signals are emitted by `tsoracle-driver-openraft` behind its own `metrics` Cargo feature (off by default, the same posture as the server's `metrics` feature). They track the zero-downtime format-migration activation path: the durable active write version, the read-capability bounds, and the `SetFormatVersion` activation-barrier lifecycle.

- `tsoracle.schema.active_write_version` — the node's current durable active write version: the single format version it now emits when persisting and when sending peer RPCs. Set on boot/recovery and on a successful activation flip. A cluster-wide step from N to N+1 is the visible effect of a completed activation (gauge)
- `tsoracle.schema.min_readable_version` — compile-time floor: the oldest format version this binary still ships a parser for. Never rises across releases (gauge)
- `tsoracle.schema.max_readable_version` — compile-time ceiling: the newest format version this binary can read. Only grows across releases; an activation cannot target a version above the lowest member's value (gauge)
- `tsoracle.schema.min_member_read_capability` — the lowest `max_readable_version` observed across all current members (voters and learners) at the most recent activation gate run; the binding constraint on what version activation may target (gauge)
- `tsoracle.schema.format_version.proposed.total` — activation gate passed and a `SetFormatVersion` entry was proposed (counter)
- `tsoracle.schema.format_version.committed.total` — a proposed `SetFormatVersion` entry was observed committed on the Raft log (counter)
- `tsoracle.schema.format_version.applied.total` — a `SetFormatVersion` entry applied successfully: the membership at its log position was a subset of its gated set, so the durable active write version flipped (counter)
- `tsoracle.schema.format_version.noop_membership_subset.total` — a `SetFormatVersion` entry applied as a no-op because the committed membership was not a subset of its gated set; the operator re-gates and re-issues. A non-zero value during an activation means a membership change raced the bump (counter)
- `tsoracle.schema.format_version.rejected_by_gate.total` — an activation attempt was rejected before proposal because a current member's `max_readable_version` was below the target; remediate that member (upgrade or remove) and retry (counter)

The library is exporter-agnostic: embedders install whichever recorder they want (`metrics-exporter-prometheus`, `metrics-exporter-influx`, a custom sink) before constructing the [`Server`]. The example below wires Prometheus over an HTTP listener:

```toml
[dependencies]
tsoracle-server             = { version = "1", features = ["metrics"] }
metrics-exporter-prometheus = "0.16"
```

```rust,ignore
use metrics_exporter_prometheus::PrometheusBuilder;

PrometheusBuilder::new()
    .with_http_listener(([0, 0, 0, 0], 9100))
    .install()
    .expect("install Prometheus recorder");

// Build and serve `tsoracle_server::Server` as usual; emissions now flow
// through the installed recorder.
```

## Client retry behavior

The client gives `FAILED_PRECONDITION` special handling: it parses the `tsoracle-leader-hint-bin` trailer and moves the hinted leader to the front of the current retry worklist. Other gRPC errors, including `UNAVAILABLE` and `INTERNAL`, are recorded and the client continues through the configured endpoints. When a server reports that no leader serves yet, the client waits with a growing backoff and asks the endpoints again until `RetryPolicy::overall_deadline`; else it asks each endpoint once for that call. Configure `endpoints` with all known servers so cold-start works even when the cached leader is unreachable.

## Advertised endpoints in multi-node deployments

The consensus driver owns the mapping from consensus leader identity to tsoracle endpoint. The source of that mapping is the driver's choice — explicit configuration, consensus membership metadata, service discovery, or anything else. Drivers report the resolved endpoint to the server via `LeaderState::Follower { leader_endpoint, leader_epoch }`; the server forwards it in `LeaderHint` trailers so clients can redirect. The driver also reports the leader's epoch (raft term) via `leader_epoch`; the server forwards it in the `LeaderHint` trailer so a client can reject a stale follower's lower-epoch redirect. The library itself never sees the mapping and exposes no flag for it. Single-node deployments (`tsoracle-driver-file`) have no peers to advertise to.

## Deployment topologies

**Single-node:** one `tsoracle serve` process, `tsoracle-driver-file`. No HA. Good for dev, small services, deployments where TSO availability is not in the critical path.

**HA via your own consensus:** N nodes (typically 3 or 5), each running `tsoracle serve` embedded in a binary that supplies a custom `ConsensusDriver` over your consensus library. Clients configure all N endpoints. Leader handles GetTs; followers redirect.

**Sharded TSO domains:** for systems wanting separate monotonic sequences per keyspace, run one tsoracle cluster per shard. The library has no opinion on sharding.

[`Server`]: crate::Server
