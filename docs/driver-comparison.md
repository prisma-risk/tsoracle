# Driver Comparison: openraft vs. file

This chapter is the capability reference for tsoracle's two first-party `ConsensusDriver` implementations. It exists to answer two questions:

- **Operator**: which driver should I pick, and what do I give up by picking it?
- **Contributor**: how is feature *X* implemented per driver, and where do I look in the code?

For *how to deploy* a chosen driver (Helm values, container images, peer mTLS setup) see [Deployment](deployment.md). For the trait contract itself see [Consensus Integration](consensus-integration.md). For the on-disk/on-wire evolution story see [Format Migration & Upgrade](format-migration-upgrade.md).

Legend used in the matrices below: ✅ supported · ❌ not supported · ➖ not applicable · ⚠️ partial / has a known gap.

---

## Part 1 — Operator-facing comparison

### Capability matrix

| Capability | `file` | `openraft` |
|---|---|---|
| Multi-node HA | ❌ (single-node only) | ✅ |
| Tolerates `f` failures with `2f+1` nodes | ➖ | ✅ |
| Strictly monotonic timestamps (`GetTs`) | ✅ | ✅ |
| Dense gapless sequences (`GetSeq`) | ✅ | ✅ ([#585](https://github.com/prisma-risk/tsoracle/pull/585)) |
| Durable leases (`AcquireLease` / `RenewLease` / `ReleaseLease`) | ✅ | ✅ — after activating write version 7; term-fenced `SetLeases` command |
| Persistence backend | local filesystem (atomic rename + fsync) | RocksDB (log + pluggable snapshot store) |
| Peer transport | ➖ | tonic gRPC, unary + client-streaming snapshots |
| Peer mTLS | ➖ | ✅ (`PeerTlsConfig`) |
| Secure-by-default Helm render (peer TLS required for HA) | ➖ | ✅ ([#452](https://github.com/prisma-risk/tsoracle/pull/452)) |
| Runtime dynamic membership (add/remove nodes online) | ❌ | ✅ ([#453](https://github.com/prisma-risk/tsoracle/pull/453)) |
| Admin gRPC service + `tsoracle admin` CLI | ❌ | ✅ (own `--admin-listen` port, optional admin mTLS) |
| Admin mTLS | ➖ | ✅ (`AdminTlsConfig`) |
| Graceful leader handoff on SIGTERM | ➖ | ✅ — transfers leadership to most-caught-up voter, then drains ([#423](https://github.com/prisma-risk/tsoracle/pull/423)) |
| Cooperative shutdown with grace period | ✅ | ✅ |
| `SIGTERM` honored (k8s drain) | ✅ ([#406](https://github.com/prisma-risk/tsoracle/pull/406)) | ✅ |
| Log compaction / snapshots | ➖ (no log) | ✅ (`SnapshotPolicy::LogsSinceLast(N)`, pluggable store: in-memory or RocksDB) |
| Snapshot transport | ➖ | gRPC client-streaming |
| Zero-downtime on-disk + on-wire format evolution | ➖ | ✅ ([#454+](https://github.com/prisma-risk/tsoracle/pull/454) family, see [Format Migration](format-migration-upgrade.md)) |
| Per-RPC deadlines on peer transport | ➖ | ✅ ([#443](https://github.com/prisma-risk/tsoracle/pull/443)) |
| Helm + container images (fat + lean) | ✅ | ✅ |
| Kubernetes e2e lane (cold-start + rolling-restart soak) | ➖ | ✅ |

### What you get from each driver, in one paragraph

**`file`** — a single fsynced state file on local disk, guarded by an OS `flock`. No peers, no log, no replication. The simplest possible deployment: one pod, one PVC, replicas pinned to 1 (the Helm chart enforces this). If the node loses its disk you lose the oracle's high-water mark and must rebuild from a backup. Suitable for development, single-tenant deployments, and anywhere the underlying disk durability story is acceptable.

**`openraft`** — production HA on top of [openraft](https://github.com/databendlabs/openraft). The richest feature set: dynamic membership over a dedicated admin port, graceful leader handoff on SIGTERM, online format evolution, snapshot streaming, peer + admin mTLS, and keyed dense sequences (`GetSeq`). The default choice for HA deployments; the Helm chart treats `driver=openraft` as the recommended default.

### Choosing a driver

**Pick `openraft` when you need HA.** It is the default in the Helm chart and the only replicated driver, with the full operational toolkit — dynamic membership, graceful handoff, zero-downtime format evolution, admin gRPC, admin mTLS.

**Pick `file` when single-node is genuinely sufficient.** Legitimate uses include development clusters, an embedded oracle inside a larger system that already provides HA at another layer (e.g. a per-tenant sidecar where the parent service is what gets replicated), and small single-tenant deployments where you control the disk durability story end-to-end (backup cadence, restore drill, blast radius of the underlying volume). The Helm chart enforces `replicas=1` for `driver=file`; do not try to evade that guard — the file driver has no peer protocol and the second pod will simply fail to acquire the `flock` and exit.

A third driver, `paxos`, is removed. See [The Paxos driver is removed](deployment.md#the-paxos-driver-is-removed) if you run a paxos cluster.

**Things worth knowing before you pick:**

- **Clients ride out elections without an external load balancer.** The leader-hint trailer mechanism means clients re-target after a redirect on their own. You do not need a smart proxy in front of the cluster — point clients at all replicas and let the client handle leader discovery.
- **`tsoracle` is single-shard.** Both drivers issue one monotonic timestamp stream per cluster (plus, where dense sequences are supported, any number of independent named `GetSeq` counters from the same leader). If you need partitioned timestamp domains, deploy multiple clusters; don't try to shard at the driver layer.
- **Brief `NotServing` windows during leader transitions are normal.** Both drivers publish `NotServing` while the failover fence runs (load high-water, reseat the allocator). Clients tolerate this; alerts that page on every `NotServing` will be noisy.
- **Peer mTLS is on by default in the Helm chart for `driver=openraft`.** Disabling it requires the explicit `tls.allowInsecurePeer=true` opt-out. Don't treat this as ceremony — a plaintext peer port with the default headless Service is unauthenticated consensus on the pod network.

---

## Part 2 — Contributor-facing deep dive

### The `ConsensusDriver` trait surface

Both drivers implement [`ConsensusDriver`](consensus-integration.md), defined at `crates/tsoracle-consensus/src/driver.rs`. The trait has three required methods, one confirmation method with a default, and optional dense-sequence and lease methods:

- `leadership_events() -> Stream<LeaderState>` — emits `Leader { epoch }` / `Follower { leader_endpoint, leader_epoch }` / `NotServing` transitions.
- `load_high_water() -> Result<u64>` — read the durable high-water mark.
- `persist_high_water(at_least, epoch) -> Result<u64>` — write the high-water mark; result is the actual persisted value (monotonic).
- `confirm_leadership(epoch) -> Result<()>` — prove that a quorum still accepts this node as the leader of `epoch`. Each answer of the server waits for it. `file` answers at once, because its directory lock admits one process. `openraft` sends one heartbeat round and writes nothing.
- `load_dense_seq(key) -> Result<u64>` and `advance_dense(key, count, expected_epoch) -> Result<u64>` — back `GetSeq`. Both default to `Err(ConsensusError::DenseUnsupported)` (mapped to gRPC `UNIMPLEMENTED`); a driver opts into dense sequences by overriding them.

The trait is location-agnostic: it does not specify who names peers or who opens peer sockets. Each driver makes those decisions independently.

### Per-feature deep dive

#### Dense gapless sequences (`GetSeq`)

The `GetSeq` RPC is backed by the two optional `ConsensusDriver` methods above. `load_dense_seq(key)` reads a key's durable counter; `advance_dense(key, count, expected_epoch)` atomically reserves `count` ordinals and returns the pre-advance value (the block's `start`). Both default to `DenseUnsupported`; the server (`crates/tsoracle-server/src/service.rs`) maps that to `UNIMPLEMENTED` rather than a disguised `NOT_LEADER`, so an unsupported driver is diagnosable at the first call.

- **`file`** — implemented (`crates/tsoracle-driver-file/src/driver.rs`). A durable per-key fetch-add layered on the same write-temp + fsync + atomic-rename path as the timestamp high-water; non-canonical dense records are rejected on decode.
- **`openraft`** — implemented ([#585](https://github.com/prisma-risk/tsoracle/pull/585)): the advance is proposed through the raft log like the high-water mark, so ordinals are committed by quorum and survive failover.

The dense path is non-idempotent on purpose: a committed advance the client never receives is a spent-but-non-duplicate block, surfaced to the caller as `SeqUncertain` rather than retried. See [Interface Reference → GetSeq](interface-reference.md#rpc-getseq) and [Client API → GetSeq](client-api-and-usage.md#getseq--dense-gapless-sequences).

#### Dynamic membership and the admin surface

Definitions live in `crates/tsoracle-standalone/src/admin/`. The `MembershipAdmin` trait (mod.rs:97-104) is implemented by:

- `OpenraftMembershipAdmin` (admin/openraft.rs:40-260) — wires `list_members`, `add_learner`, `promote`, `remove` directly to `Raft::add_learner` / `Raft::change_membership`. Guards against removing the last voter; allows the leader to remove itself (steps down after commit). Maps openraft errors to admin-domain errors (`ForwardToLeader → NotLeader`, `LearnerNotFound → NotMember`, …).
- `UnsupportedAdmin` (admin/mod.rs:187-218) — used by `file`. Every mutating call returns `AdminError::Unsupported`. `list_members` returns a fixed view passed at construction.

The admin proto (`proto/admin.proto`) is the same for all drivers; what differs is the impl behind the trait. For openraft, the admin service runs on its own `--admin-listen` port with an `AdminInsecureRoutable` guard at `drivers/openraft/mod.rs:131-141` that rejects plaintext admin on a routable address (loopback is fine).

#### Graceful leader handoff

Openraft only. The handoff lives in `crates/tsoracle-standalone/src/drivers/openraft/handoff.rs:96` and is invoked via `Standalone::take_drain()` (`lib.rs:99`). The flow:

1. SIGTERM observed via `tsoracle_server::shutdown_signal()` (server/signal.rs).
2. Driver picks the most-caught-up voter from raft metrics, calls `raft.trigger().transfer_leader(target)`.
3. `transfer_leader` is wired into both the wire protocol (`drivers/openraft/network.rs:415` client, `:600` server) and the underlying `Raft::handle_transfer_leader`.
4. Outgoing leader drains in-flight extensions, then exits.

Soak measurement (rolling restart on staging EKS, [`project-openraft-graceful-handoff`](https://github.com/prisma-risk/tsoracle/pull/423)): `NOT_LEADER` responses dropped from 361/46108 to 3/39045 (~100×).

#### On-disk + on-wire format evolution

Openraft only. The version contract is four constants in `crates/tsoracle-openraft-toolkit/src/codec.rs:41-80`:

- `MIN_READABLE_VERSION` — read-floor (today: 4).
- `MAX_READABLE_VERSION` — read-ceiling (today: 7; covers the v5 dense layout `DENSE_WRITE_VERSION`, the v6 batch command `BATCH_WRITE_VERSION`, and the v7 lease command and snapshot lease set `LEASE_WRITE_VERSION`).
- `BASELINE_WRITE_VERSION` — fallback write version (today: 4).
- `ActiveWriteVersion(Arc<AtomicU8>)` — the runtime-mutable active write version, seeded from the log at recovery and *only* mutated by a committed `SetFormatVersion` raft entry.

Activation is gated by `all_members_can_read(target, capabilities)` (`drivers/openraft/capabilities.rs:73-95`), which uses the additive `Capabilities` peer RPC to gather every member's `[min_readable, max_readable, active_write]` triple. The flip itself happens at apply via `ApplyOutcome::FormatActivated`. Wire payloads carry an additive proto `format_version uint32` field that defaults to 0 → `BASELINE_WRITE_VERSION`.

#### Persistence and snapshots

- **`file`** (`crates/tsoracle-driver-file/src/driver.rs`) — one POSIX file `state` holds a fixed-width big-endian `u64`. Write-to-temp + fsync + atomic rename + directory fsync (POSIX) or re-open + sync (Windows). OS-level `flock` on a sentinel `LOCK` inode prevents two processes from opening the same directory; kernel releases on process exit. Three failpoint hooks (`file_driver::before_write`, `…::after_tmp_fsync_before_rename`, `…::after_rename_before_dir_fsync`) cover the rename window.
- **`openraft`** — RocksDB log store from `tsoracle-openraft-toolkit`, framed with the version byte described above. Snapshot store is *pluggable* via the `SnapshotStore` trait (`crates/tsoracle-driver-openraft/src/snapshot_store.rs:52-96`): `InMemorySnapshotStore` by default, `RocksdbSnapshotStore` under the `rocksdb-snapshot-store` feature. Snapshots are version-framed (`[active_write_version | postcard(...)]`) and decoded over the `[MIN_READABLE, MAX_READABLE]` range.

A snapshot-publish TOCTOU hazard ([#426](https://github.com/prisma-risk/tsoracle/pull/426)) is guarded at the openraft toolkit layer by routing build + install through a single `commit_snapshot` gated by `supersedes_published`. The guard exists because the durable disk write must be serialized with the install — CAS on the in-memory publish alone is insufficient (restart recovers from disk, so a stale build can land its write *after* a newer install regresses both).

#### Peer transport and TLS

The openraft driver uses tonic gRPC. The peer proto lives alongside the standalone crate:

- `crates/tsoracle-standalone/proto/raft_peer.proto` — openraft.

It uses unary RPCs plus a client-streaming snapshot RPC (`SnapshotChunk` body after a header message; chunk size = `SNAPSHOT_CHUNK_SIZE`). It pools tonic channels per peer.

Peer mTLS is `PeerTlsConfig { cert, key, ca }` on the per-driver config struct (`crates/tsoracle-standalone/src/config.rs:67-71`). Admin mTLS is `AdminTlsConfig` (line 87) and lives on `OpenraftConfig` only (line 110). The Helm chart fails openraft HA renders without `tls.enabled=true` unless `tls.allowInsecurePeer=true` is explicitly set ([#452](https://github.com/prisma-risk/tsoracle/pull/452)).

Per-RPC deadline handling on the openraft peer transport ([#443](https://github.com/prisma-risk/tsoracle/pull/443)): the shared `unary_call` helper applies `timeout(option.hard_ttl(), …)` and evicts the connection that the call used, on a transport error or at its deadline. Important detail: openraft gives the transport this limit, but it does not stop the call. A heartbeat, a `vote` and a `transfer_leader` stay in flight past `hard_ttl`, and the replication waits for `append_entries` with no limit. A transport that ignores `RPCOption` thus silently black-holes replication until TCP keepalive notices.

#### Peer addressing

- **`openraft`** — addresses live in raft membership (`OpenraftPeer { raft_addr, service_endpoint, admin_endpoint }`). Membership is read from persistent state on recovery or from the bootstrap config. Online membership changes update the addresses without a restart. `service_endpoint` is scheme-less `host:port` (the TLS client rejects explicit `http://`).

#### Bootstrap / standalone host

- **`openraft`** — `tsoracle_driver_openraft::standalone::StandaloneHost` owns `Raft<TypeConfig, HighWaterStateMachine>` and the state machine clone. Bootstrap is `OpenraftConfig { bootstrap: true, initial_membership: Some(...) }` → `StandaloneHost::from_config()`. Recovery merges membership config from raft metrics.
- **`file`** — no standalone host concept; the file driver *is* always standalone.

The openraft driver also exposes a piggyback trait (`OpenraftHighWaterHost`) for embedding the high-water state machine in an existing cluster you already own.

### Forward-looking gaps and follow-ups

These are known gaps rather than bugs — they shape what's safe to deploy where:

- **Single-active leadership-stream lease** — use one `Server` for each driver. Two servers can take the same `Arc<dyn ConsensusDriver>`, and the openraft driver does not refuse the second one. Both servers then have the same leader epoch, so the epoch check of the failover fence cannot tell them apart, and both can issue the same timestamps.
- **Openraft snapshot-publish TOCTOU** — guarded at the toolkit layer; the driver does not need to re-guard.

---

## Where to look next

- [Consensus Integration](consensus-integration.md) — the `ConsensusDriver` trait contract and per-method recipes.
- [Format Migration & Upgrade](format-migration-upgrade.md) — the openraft format-evolution story end-to-end.
- [Deployment](deployment.md) — Helm values, container images, peer TLS setup.
- [Operations](operations.md) — sizing, monitoring, client retry behaviour.
