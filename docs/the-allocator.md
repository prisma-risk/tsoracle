# The Allocator (Core Algorithm)

The pure algorithm that issues timestamps. This is `tsoracle-core` end-to-end: the allocation model, the prepare-commit split that keeps the core sync while the server stays async, the monotonic-advance persistence rule, and the formal monotonicity argument. [Key Subsystems](key-subsystems.md) picks up where this chapter leaves off — same algorithm, but the *orchestration* mechanics that live in the server crate.

## Allocation model

tsoracle issues 64-bit monotonic timestamps packed as `physical_ms << 18 | logical`. The high 46 bits are milliseconds since Unix epoch (good through year 4199); the low 18 bits are a logical counter that resets each time `physical_ms` advances. Maximum logical per `physical_ms` is 262 143; maximum timestamp issuance per ms is therefore 262 144 timestamps.

The allocator tracks a *committed high-water* `H` — the persisted upper bound on `physical_ms` that the durable consensus layer has accepted. The allocator will not issue any timestamp with `physical_ms > H`. When approaching exhaustion (or right after a leader transition), the allocator computes `H' = max(H + 1, now_ms) + window_ahead_ms` and asks the driver to persist `H'`. The driver's monotonic-advance semantics return the actual durable value (`max(stored, H')`), which the allocator commits as the new in-memory bound. From that point, the allocator can issue timestamps with `physical_ms` up to the new `H`.

An optional lead limit bounds how far `H` goes ahead of the clock. The end is then at most `now_ms + limit`. If the first value `max(H + 1, now_ms)` is already above that, the end is a small step after the first value, so `H` always advances and the service never stops. See [Limiting the timestamp lead](operations.md#limiting-the-timestamp-lead).

```mermaid
stateDiagram-v2
    [*] --> NoEpoch
    NoEpoch --> Serving: become_leader(floor, H, epoch)
    Serving --> Exhausted: try_grant reaches H
    Exhausted --> Extending: prepare_window_extension
    Extending --> Serving: commit_window_extension(actual, epoch)
    Serving --> NoEpoch: step_down
    Exhausted --> NoEpoch: step_down
    Extending --> NoEpoch: step_down
```

## Prepare-commit split

Window extension is split into `prepare_window_extension` (sync, no I/O, computes the target) and `commit_window_extension` (sync, applies the persisted value after the driver returns). This split keeps the core algorithm crate sync and runtime-neutral. The server crate is the only place async lives: between `prepare` and `commit` it `await`s `driver.persist_high_water` to durably commit the new bound. Folding the persist inside `try_grant` would drag tokio into the core for a single async call; the prepare-commit shape costs about twenty lines in server glue and keeps the core property-testable in microseconds.

## Monotonic persistence

`ConsensusDriver::persist_high_water(at_least, epoch)` is "advance to at least," never "absolute set." A stale or reordered call MUST be silently absorbed without regression. This is defense in depth: even with the allocator's internal monotonicity, a buggy caller, a clock-skew event, or a racing extension cannot regress the durable high-water. The driver returns the actual persisted value so the caller learns the true state.

Lease bounds use the same authority. `AcquireLease` and `RenewLease` first advance the committed high-water through this monotonic `persist_high_water` contract, then persist the lease record whose `ts_upper_bound` is that committed value. The monotonicity proof therefore covers lease bounds without a second argument: a failover fence that loads and advances above the high-water is automatically above every outstanding lease bound.

## Monotonicity proof

A new leader at epoch `E_new` must not issue any timestamp at or below any timestamp the prior leader at epoch `E_prev < E_new` could have issued.

tsoracle guarantees this through a mandatory failover fence run on every transition into `Leader`. The fence's role here is to give the new leader a *persisted* upper bound that strictly exceeds anything the prior leader could have served, so the new leader's first issued timestamp is unambiguously above it. The argument has three steps:

1. The driver's `load_high_water` returns a linearized read — by contract, the returned value reflects all writes that durably committed before the call started, including writes from any prior leader at any prior epoch.
2. The fence computes `serving_floor = max(prior_max + 1, now_ms)`, persists `requested = serving_floor + failover_advance` (or less with a [timestamp lead limit](operations.md#limiting-the-timestamp-lead)) at the new epoch, and waits for the persist to durably commit before allowing the allocator to serve.
3. The allocator is seeded with both the first legal `physical_ms` (`serving_floor`) and the durable high-water `H` returned by the persist. It will not issue below `serving_floor` or above `H`, so the first timestamp from the new leader is strictly above anything any prior leader could have served.

The orchestration of the fence — drain, load, persist, seed, begin serving — is in [The failover fence](key-subsystems.md#the-failover-fence).

### The order of answers from two leaders

The fence orders the *values*. It does not order the *answers*: a leader that is cut off from its peers can still hold an open window after a newer leader started to serve. An answer from that window is unique, but it is below timestamps that a client already got from the newer leader. The server therefore sends an answer only after a *leadership confirmation*: a quorum still accepts this node as the leader of its epoch, at a moment after the request came.

The argument, for a request `R` at epoch `E` and a confirmation that started after `R` came:

1. Each election of a later epoch needs a quorum. That quorum shares a member with the quorum of the confirmation, and that member accepted `E` after `R` came. The later epoch thus did not exist when `R` came, and no answer from it was complete at that time.
2. Each value of a later epoch is above each value of `E`, because of the fence. An answer of a later epoch can thus only overlap with `R` or follow it, and its value is above the value of `R`.
3. Within `E`, the allocator hands out strictly increasing values. A request that starts after another one ended gets a higher value.

The three points give one rule: **if one request ends before another one starts, the second one gets the higher timestamp, also when two different nodes answer.** The order between the grant and the confirmation inside one request is free. The proof needs only that the confirmation started after the request came, that it holds for the epoch of the grant, and that the answer waits for both.

The same argument covers the lease calls and the two safe bounds. The rule holds only when each node that can lead runs a version with the confirmation. See [Leadership confirmation](key-subsystems.md#leadership-confirmation) for the mechanism.

## Dense sequences: a separate counter

The window allocator above issues *timestamps*; the `GetSeq` RPC issues *dense sequences*, and the two share no allocation machinery. A timestamp's gaps come from the `physical_ms`/`logical` packing — the logical counter resets every millisecond, so the issued integer space is sparse. A dense sequence has no packing and no reset: it is a plain per-key durable counter that advances by exactly `count` per grant and returns the pre-advance value, so `[start, start + count)` is gapless by construction.

In `tsoracle-core` this is only the keying-and-validation surface — `SeqKey`, `SeqGrant`, `MAX_SEQ_KEY_LEN`, and the key/`count` bounds checks — and, deliberately, *nothing else*: unlike `Allocator`, it holds no per-key counter state. Every counter lives in the durable layer behind `ConsensusDriver::advance_dense`, so its monotonic-advance and epoch-fencing guarantees come from the same place the high-water's do, and there is no in-memory window to seed at failover. The one contract difference is idempotency: the high-water persist is a monotonic `max` (safe to replay), while a dense advance is a `fetch_add` (replay double-spends) — which is why the client surfaces an ambiguous `GetSeq` failure as `SeqUncertain`. See [Consensus Integration → Dense sequences](consensus-integration.md#dense-sequences-optional).
