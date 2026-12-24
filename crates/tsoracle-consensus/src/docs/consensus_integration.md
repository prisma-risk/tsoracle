# Implementing ConsensusDriver

The `ConsensusDriver` trait in `tsoracle-consensus` is the single injection point for HA and durable persistence. Three required methods and one confirmation method with a default. Here is what each one must do.

## leadership_events

Return a `Stream<Item = LeaderState>` that emits transitions for the lifetime of the driver. The first item MUST be the current state, available synchronously on the first poll — not withheld until the next transition fires; subsequent items reflect transitions. This is the normative contract (see the rustdoc on `ConsensusDriver::leadership_events`): the server's leader-watch task blocks on that first item, so a driver that emits it lazily stalls the fence and a node already leading at subscription time never seeds Serving. Use `tokio::sync::watch` + `tokio_stream::wrappers::WatchStream` for the canonical implementation — the watch is seeded with an initial value the stream yields immediately. The server consumes one stream per driver and holds it forever.

`LeaderState::Leader { epoch }` means this node is the elected leader at the named epoch. The epoch is opaque to the library; drivers typically map it to the consensus layer's term or lease generation. `LeaderState::Follower { leader_endpoint, leader_epoch }` means this node is a follower; if `leader_endpoint` is `Some`, the value is the *advertised tsoracle service address* of the current leader (NOT its raft / consensus address); if `leader_epoch` is `Some`, it is the leader's epoch (raft term) that this follower has accepted — the server forwards it in the `LeaderHint` trailer so clients can reject a stale follower's lower-epoch redirect. `LeaderState::Unknown` means the driver does not currently know who is leader (election in progress, network partition, etc.).

## load_high_water

Return the durably-persisted high-water. The read MUST be linearized — the returned value must reflect all writes that durably committed before this call started, from any prior leader at any prior epoch. This is the contract the failover fence depends on.

- **openraft:** call `Raft::ensure_linearizable(ReadPolicy::ReadIndex)` and read the high-water field from the state machine after the barrier passes.
- **raft-rs:** issue a `ReadIndex` request, wait for the returned index to be applied, read from the state machine.
- **etcd:** read with `--consistency=l` (linearizable, the default).
- **Single-node:** read the in-memory cache or the file. No consensus means trivially linearized.

## persist_high_water

"Advance the durable high-water to at least `at_least`, return the actual value." Critical properties: monotonic-advance, durable before returning Ok, and stale-leader rejection. The `epoch` enables that last property, but the *mechanism* is the driver's choice: a driver MAY reject a stale-leader write with an up-front `epoch` pre-check (returning `ConsensusError::Fenced`), or rely on the `max(prev, at_least)` apply plus consensus leader-forwarding (returning `ConsensusError::NotLeader`) and ignore `epoch` entirely. Both are trait-compliant; the server treats `Fenced` and `NotLeader` identically — "this leader is stale, retry against the new leader." See the rustdoc on `ConsensusDriver::persist_high_water` for the normative statement.

- **openraft:** submit `TsoExtend { at_least, epoch }` through `Raft::client_write()`. State machine apply does `stored = max(stored, at_least)`; returns the post-apply value. Stale leaders' writes fail because openraft refuses non-leader client_writes.
- **raft-rs:** propose a `TsoExtend` log entry. On commit, apply does `max(stored, at_least)`. Stale leaders fail at the propose layer.
- **etcd:** transactional update: read current value, compare-and-swap with `max(current, at_least)`. The lease + revision number gives you epoch fencing.
- **Single-node:** read current value under a mutex, take max, write the record atomically (write-then-rename + dir fsync), return.

## confirm_leadership

Prove that this node still led `epoch` at some moment after the call started. The server calls it before it lets a timestamp, a lease answer or a safe bound out, and shares one call between all requests that wait. The rule that depends on it: if one request ends before another one starts, the second one gets the higher timestamp, also when two different nodes answer.

Two properties are critical:

- **Quorum evidence from after the start of the call.** An earlier acknowledgement or a clock-based leader lease is not enough.
- **Bound to the epoch.** A node that lost its leadership and won it again must fail the call for the old epoch, with `Fenced` or `NotLeader`.

An error refuses the waiting requests. It does not make the server step down. The server drops the call after about 1.5 s.

The method has a default, so an existing driver compiles without a change: it loads the high-water and then advances to the loaded value under `epoch`, which changes no durable value. The default is as strong as the epoch fence of `persist_high_water`. **A replicated driver that ignores `epoch` in `persist_high_water` must override this method**, because the default cannot see that the node lost the leadership and won it again. The default also costs two consensus round trips, so override it when your consensus library has a cheaper quorum check.

- **openraft:** call `Raft::get_read_linearizer(ReadPolicy::ReadIndex)` and compare the term of its `noop_log_id()` with the epoch. There is no need to wait for the state machine. `LeaseRead` is not enough.
- **raft-rs:** issue a `ReadIndex` request, and check when it completes that the node still leads the same term.
- **etcd:** do a linearizable transaction that compares the revision of your leader key.
- **Single-node:** return `Ok(())`.

## Leases (optional)

`load_leases` and `persist_leases` back the lease RPCs. Both default to `ConsensusError::LeasesUnsupported`; a driver that only serves direct timestamps can leave them alone, and the server's failover fence treats that as an empty lease set.

- `load_leases` returns the durably committed lease set, linearized with the same read contract as `load_high_water`.
- `persist_leases(live, epoch)` atomically replaces the full live lease set. `live` is absolute state, not a delta, so replay is idempotent. The `epoch` argument fences stale proposers through the same mechanisms as `persist_high_water`.

This is intentionally unlike `advance_dense`: dense sequence advances are fetch-add operations that must commit exactly once, while lease persistence is full-set replacement. Superseding an older lease and inserting the newer lease happens in one persisted set.

Full-set replacement also means a replicated driver cannot fence a stale lease write with an apply-time merge, the way `max(prev, at_least)` fences a stale high-water advance. A set projected before a leadership change may lack leases granted after it. Apply a lease write only when it commits under the `epoch` it was projected in, and return `ConsensusError::Fenced` otherwise. A driver that enables leases through a format activation returns `ConsensusError::LeasesNotActivated` until then.

## Single-leader is intrinsic, not a consensus choice

Any correct TSO has at most one writer to the durable high-water at any moment. This is irreducible — concurrent writers can issue duplicate timestamps. So the `ConsensusDriver` contract implicitly requires single-writer-at-a-time. Multi-writer "consensus" implementations (CRDT, last-write-wins) are not compatible with tsoracle.

## A worked sketch: openraft

```rust,ignore
// Pseudocode — adapt to your openraft TypeConfig and state machine shape.

struct OpenraftDriver {
    raft:  openraft::Raft<TypeConfig>,
    state: Arc<RwLock<StateMachine>>,
    leader_events: watch::Receiver<LeaderState>,
}

#[async_trait]
impl ConsensusDriver for OpenraftDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        Box::pin(WatchStream::new(self.leader_events.clone()).boxed())
    }
    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(|e| ConsensusError::TransientDriver(Box::new(e)))?;
        Ok(self.state.read().high_water)
    }
    async fn persist_high_water(&self, at_least: u64, epoch: Epoch) -> Result<u64, ConsensusError> {
        let req = TsoExtend { at_least, epoch: epoch.0 };
        match self.raft.client_write(req).await {
            Ok(resp) => Ok(resp.data.persisted),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(_))) => {
                Err(ConsensusError::NotLeader { observed: None })
            }
            Err(e) => Err(ConsensusError::TransientDriver(Box::new(e))),
        }
    }
    async fn confirm_leadership(&self, epoch: Epoch) -> Result<(), ConsensusError> {
        // `persist_high_water` above ignores the epoch, so the default is not enough here.
        let linearizer = self
            .raft
            .get_read_linearizer(ReadPolicy::ReadIndex)
            .await
            .map_err(|e| ConsensusError::TransientDriver(Box::new(e)))?;
        let current = Epoch(u128::from(linearizer.noop_log_id().leader_id.term));
        if current != epoch {
            return Err(ConsensusError::Fenced { expected: epoch, current });
        }
        Ok(())
    }
}
```

The `leader_events` watch is populated by a separate task that consumes `Raft::metrics()` and maps `current_leader` + `state` into `LeaderState`. Mapping node IDs to advertised tsoracle endpoints is the driver's job; the library never sees raw node IDs.
