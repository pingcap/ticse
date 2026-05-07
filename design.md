# Design: Worker-Local Keyspace Incarnation Fencing

## Problem

The `replication_worker` can keep or recreate stale region delegate state when a
keyspace is removed and later re-added with the same keyspace ID, or when
region topology advances outside the normal `AppliedAdmin` cleanup path.

The current implementation already has partial fencing, but it is not strong
enough across keyspace lifecycles:

- Lazy-load admission is published as `Arc<DashSet<u32>>` membership in
  `components/replication_worker/src/worker.rs` and
  `components/replication_worker/src/worker/lazy_load.rs`.
- `RegionDelegate` identity stores `region_ver` but not keyspace lifecycle in
  `components/replication_worker/src/delegate.rs`.
- Queued shard-load work carries `attempt_token`, `InitId`, and `snap_version`,
  but none of those identify the keyspace lifecycle that created the work.

This leaves an ABA gap: old work can still look valid after
"remove keyspace A / add keyspace A again" because the keyspace ID is reused
while the lifecycle is not.

The main race classes are:

1. **Observer-triggered pinned-load work:** region-change observation can run
   after keyspace teardown has started.
2. **Queued lazy-load work:** pending registers or shard-load completions can
   resume after a remove and re-add of the same keyspace ID.
3. **Topology/version-only change:** merge-target or other topology changes can
   leave a stale delegate alive until a later convergence path notices the
   mismatch.

The design introduces an explicit lifecycle fence for keyspace membership.
Each successful keyspace add mints a fresh incarnation on the worker thread and
publishes it to concurrent readers.

## Design Overview

`ReplicationWorker` publishes the currently active lifecycle of each keyspace
through a concurrently readable map:

`enabled_keyspaces: Arc<DashMap<u32, KeyspaceIncarnation>>`

`KeyspaceIncarnation(u64)` is minted from a worker-owned, monotonically
increasing allocator and published as the lifecycle generation number for a
keyspace ID. Every successful add of keyspace `K` publishes a strictly newer
incarnation than any earlier lifecycle of `K`.

Authoritative lifecycle state remains on the worker thread. The publication map
is only the admission token used by concurrent observers and queued async work.

```text
worker-thread authority                    concurrent publication
----------------------                     ----------------------
next_keyspace_incarnation                  enabled_keyspaces[keyspace_id] = incarnation
self.keyspaces[keyspace_id]
```

`LazyLoadState` keeps only lazy-load queues, throttling, and in-flight
attempts. It no longer owns active keyspace membership.

## Existing Implementation Context

The design changes are localized to the same areas that currently own lazy-load
behavior:

- `components/replication_worker/src/worker.rs`
  - worker startup, observer registration, keyspace add/remove, register flow,
    `send_resolved_ts`, applied/admin/destroy handling
- `components/replication_worker/src/worker/lazy_load.rs`
  - pending registers, in-flight shard loads, pinned observers, async
    prepare/load completion
- `components/replication_worker/src/delegate.rs`
  - per-region delegate identity, request state, scan-lock and init fencing
- `components/replication_worker/src/lib.rs`
  - read-triggered pinned-load admission for `kv_get` / `kv_scan`

The current code already has most of the scaffolding needed for this design.
The missing piece is that the scaffolding is keyed by keyspace membership and
per-attempt tokens, not by lifecycle identity.

## State Model

The worker maintains three related state layers.

```rust
struct KeyspaceIncarnation(u64);

struct KeyspaceRuntimeState {
    service: Keyspace,
    incarnation: KeyspaceIncarnation,
}

next_keyspace_incarnation: KeyspaceIncarnation              // worker-thread only allocator state
keyspaces: HashMap<u32, KeyspaceRuntimeState>               // worker-thread only
enabled_keyspaces: Arc<DashMap<u32, KeyspaceIncarnation>>
```

Lazy-load state remains worker-local except for the shared publication map:

```rust
struct PendingRegister {
    conn_id: ConnId,
    request: ChangeDataRequest,
    keyspace_id: u32,
    keyspace_incarnation: KeyspaceIncarnation,
}

struct InFlightShardLoadState {
    started_at: Instant,
    attempt_token: u64,
    region_version: u64,
    keyspace_id: u32,
    keyspace_incarnation: KeyspaceIncarnation,
}
```

`RegionDelegate` becomes:

```rust
struct RegionDelegate {
    region_id: u64,
    region_ver: u64,
    keyspace_incarnation: KeyspaceIncarnation,
    // existing requests/resolver fields unchanged
}
```

Queued worker messages that can outlive the turn that created them must carry
the fence when they are created from observed topology:

- `EnsurePinnedShardLoaded { region_id, keyspace_id, keyspace_incarnation, trigger }`
- `LoadRegionShard { region_id, region_version, keyspace_id, keyspace_incarnation, attempt_token, ... }`
- `Applied { ..., keyspace_id, keyspace_incarnation }`
- `AppliedAdmin { ..., keyspace_id, keyspace_incarnation: Option<KeyspaceIncarnation>, admin }`
- `RegionDestroyed { ..., keyspace_id, keyspace_incarnation: Option<KeyspaceIncarnation> }`

`AppliedAdmin` and `RegionDestroyed` may carry `None` when producer-side
lifecycle lookup cannot find a matching published incarnation. `None` is
advisory only and never matches a live delegate.

Observers that enqueue these messages (`CdcApplyObserver`,
`PinnedRegionObserver`, and `DestroyedRegionObserver`) receive a clone of
`enabled_keyspaces` so they can snapshot the published incarnation at enqueue
time without calling back into the worker thread. `ReplicationService` also
receives a read-only clone so the `kv_get` / `kv_scan` lazy-load path can
enqueue the current incarnation instead of only a region ID.

The register/scan-lock queue must also carry `RegionIdentity` on
`SpawnScanLocks`, `SpawnRegisterHandler`, `ResumeRegister`, `RegisterResult`,
and `ScanLocksResult`. This is required because `SpawnScanLocks` and
`SpawnRegisterHandler` can create a delegate when none exists; `InitId` and
`snap_version` alone do not protect against remove/re-add ABA.

## Identity Model

The live identity of a delegate and all queued work that can materialize or
mutate it is:

`Identity = (region_id, region_version, keyspace_incarnation)`

Interpretation:

- `region_id` identifies the region slot.
- `region_version` identifies the topology version within one lifecycle.
- `keyspace_incarnation` closes the cross-lifecycle ABA hole when the same
  keyspace ID is removed and re-added.

A work item is stale if any identity component mismatches the live delegate or
the current publication map.

`keyspace_id` is carried with queued work as routing context so the worker or
producer can read the correct publication entry. It is not an additional fence
dimension beyond the incarnation itself.

`KeyspaceIncarnation` values come from one worker-owned monotonic allocator.
They are compared only within one keyspace/region lineage; unrelated keyspaces
do not rely on cross-keyspace ordering semantics.

`InitId`, `snap_version`, and `attempt_token` remain in place. They protect
per-request or per-attempt races inside one identity. They do not replace the
lifecycle fence.

## Lifecycle Publication Rules

### Startup recovery

The incarnation allocator is worker-local and its values are not persisted in
the manifest. This is safe because process restart drops all in-memory
delegates, pending registers, and async shard-load tasks.

On startup:

1. Recover persisted keyspaces and recreate their services.
2. Allocate a fresh incarnation for each recovered keyspace.
3. Build `self.keyspaces` with that incarnation.
4. Publish `enabled_keyspaces` before external traffic is accepted.

This is equivalent to a batch add in a quiescent worker. No pre-restart work
survives to observe an older incarnation.

### Add keyspace

Add is successful only after the new lifecycle is fully installed in worker
state.

1. Start the keyspace service and validate TiCDC readiness.
2. Load shards according to the current load mode:
   - eager mode: full keyspace shard load
   - lazy mode: pinned-shard-only load
3. On the serialized worker-thread install path, mint the next incarnation from
   the worker-owned monotonic allocator.
4. Install the worker-thread runtime state:
   - `self.keyspaces[keyspace_id] = KeyspaceRuntimeState { ..., incarnation }`
   - region reporting loop
   - safepoint registration
   - persisted `merged_engine.set_keyspace_states(...)`
5. Publish `enabled_keyspaces[keyspace_id] = incarnation`.

If any step before publication fails, the worker tears down the partially
started service and returns an error without publishing the incarnation.
Incarnation values may have gaps after failed adds or because other keyspaces
consumed allocator values first; they must remain monotonic, not gap-free.

The incarnation allocator must not wrap. If it reaches `u64::MAX`, add fails
with an operator-visible error. Unlike `attempt_token`, lifecycle identity
must never reuse a previous value.

### Remove keyspace

Remove must revoke admission before any asynchronous cleanup can observe stale
state.

1. Remove `enabled_keyspaces[keyspace_id]`.
2. Remove the authoritative worker-thread keyspace entry.
3. Drain all pending registers and in-flight shard-load attempts for regions of
   that keyspace.
4. Remove delegates for the same incarnation.
5. Remove merged-engine keyspace shards and manifest state, and persist the
   manifest before reporting success.
6. Remove safepoint state and destroy the service.

If a later add of the same keyspace ID succeeds, it always publishes a new
incarnation. No old async completion may attach itself to the new lifecycle.

The success callback means durable local removal, not only worker-memory
removal. If `MergedEngine::remove_keyspace` remains an in-memory mutation, the
implementation must add an explicit persist step on the remove path.

## Detailed Work Fences

| Work class | Where it starts | Identity carried | Required revalidation | Stale result |
| --- | --- | --- | --- | --- |
| Observer-triggered pinned load | `PinnedRegionObserver` region create/update | `(region_id, keyspace_id, keyspace_incarnation)` | Current publication still exists and matches; current rfengine region version still matches or is explicitly superseded | Drop silently or reschedule with the newer current identity |
| Read-triggered pinned load | `kv_get` / `kv_scan` on pinned missing shard | `(region_id, keyspace_id, request_region_version, keyspace_incarnation)` | Same as above | Return current read error only; never attach stale work |
| Missing-shard register | `handle_register` when lazy shard missing | request epoch + current incarnation | Current publication matches; rfengine region still exists and still matches the request epoch | `epoch_not_match` or `region_not_found` |
| Async shard-load completion | `LoadRegionShard` | full identity + `attempt_token` | In-flight state still matches token and identity; current rfengine region/keyspace still matches | Drop or fail pending requests with retry-oriented errors |
| Scan locks / incremental scan | `SpawnScanLocks`, `SpawnRegisterHandler`, `ResumeRegister`, `RegisterResult`, `ScanLocksResult` | delegate identity + existing `InitId` / `snap_version` | Delegate still exists with exact identity | Ignore stale result |
| Applied / admin / destroy | `Applied`, `AppliedAdmin`, `RegionDestroyed` | event identity | Delegate identity still matches | Drop stale event; remove stale delegate only when the signal matches the installed identity |
| Periodic convergence | `send_resolved_ts` | delegate identity re-read from live state | Shard version and incarnation still match | Remove stale delegate and send retry-oriented topology error |

## Observer-Triggered and Read-Triggered Pinned Loads

Pinned loads are best-effort and do not own client state, but they still must
not cross lifecycles.

### Observer path

`PinnedRegionObserver`:

1. Derives `keyspace_id` from region metadata.
2. Reads `enabled_keyspaces.get(keyspace_id)`.
3. If no published incarnation exists, returns.
4. If the pinned policy does not match the region, returns.
5. Enqueues `EnsurePinnedShardLoaded` with `keyspace_id` and the published
   incarnation.

The handler re-reads current rfengine region info before scheduling. If the
region is still pinned but the version advanced within the same incarnation,
the worker may replace the stale observation with the newer identity and
schedule only the newest attempt.

### Read path

`kv_get` and `kv_scan` keep the current behavior:

- pinned missing shard -> `server_is_busy` and enqueue best-effort load
- non-pinned missing shard -> current `region_not_found` behavior remains
  unchanged

The queued load carries the request's region version and the current published
incarnation. `ReplicationService` therefore needs read-only access to the
published incarnation map in addition to the current `kv`, `raft`, and
`scheduler` wiring. This keeps read-triggered pinned loads correct under lazy
mode without broadening lazy load to non-pinned data.

`kv_scan` continues to clamp the requested range to the target region before
applying the pinned policy. The incarnation fence must not change that
behavior.

## Register-on-Miss and Pending Registers

When lazy load is enabled and `handle_register` misses the shard:

1. Look up current region info from rfengine.
2. Validate that the region still exists and the request epoch matches.
3. Read the current incarnation from authoritative worker state.
4. Enqueue `PendingRegister { conn_id, request, keyspace_id, keyspace_incarnation }`.
5. Schedule or join an in-flight shard load for the same identity.

Pending register deduplication remains keyed by `(conn_id, request_id)`, but
lifecycle handling changes:

- same request + same identity -> deduplicate
- same region + newer identity -> old pending register is completed with
  `epoch_not_match` or `region_not_found`; it is not reused across identities

On keyspace removal, pending registers for that keyspace are drained
immediately with `region_not_found`. The worker does not attempt to preserve
them across explicit remove/re-add.

`PendingRegister` intentionally stores `keyspace_id`. This keeps the remove
path simple and allows the worker to drain pending state by keyspace without
re-reading rfengine for every queued request.

## In-Flight Shard Loads and Supersession

Per-region deduplication must become identity-aware.

For a new load request on `region_id`:

- if the existing in-flight state has the same identity, coalesce
- if the existing in-flight state has an older identity, replace it with a new
  `attempt_token`
- if the new request is older than the in-flight identity, ignore it

Identity ordering is:

1. higher `keyspace_incarnation` is always newer
2. within one incarnation, higher `region_version` is newer

Stale completion behavior:

1. `attempt_token` mismatch -> drop immediately
2. identity mismatch -> drop immediately
3. current region missing -> fail pending registers with `region_not_found`
4. current incarnation missing -> fail pending registers with `region_not_found`
5. same incarnation but newer region version -> fail pending registers with
   `epoch_not_match`
6. prepare timeout or local load error -> fail pending registers with
   `server_is_busy`

A stale successful prepare must not call `load_region_shard` as a best-effort
side effect. Materializing data on behalf of a superseded identity obscures
ownership and complicates retry reasoning. The active attempt is solely
responsible for materialization.

## Delegate Installation and Request Initialization

A delegate is created only from a loaded shard and always records the current
keyspace incarnation.

Rules:

- `handle_register_with_shard` rejects any request whose shard version does not
  match.
- If a delegate exists with the same `region_id` but a different identity:
  - same keyspace incarnation, different version -> remove stale delegate and
    send `epoch_not_match`
  - different incarnation -> remove stale delegate and send `region_not_found`
- `SpawnScanLocks`, `SpawnRegisterHandler`, `ResumeRegister`, `RegisterResult`,
  and `ScanLocksResult` all require exact delegate identity match before
  mutating state. The queued messages themselves carry that identity so a stale
  `SnapAccess` or request result cannot create or mutate a delegate from a
  newer lifecycle.
- Existing `InitId` and `snap_version` fences remain unchanged and still guard
  duplicate or stale initialization work inside one delegate identity.

This keeps lazy load, register retry, and scan-lock completion consistent even
when topology changes while initialization is in progress.

## Applied, Admin, Destroy, and Convergence

### Applied

`handle_applied` must never rely on a fatal assertion for stale events.

Producer requirement:

- `CdcApplyObserver` already builds `Applied` from `SnapAccess`, so it can
  derive `keyspace_id` from the loaded shard and read the published
  incarnation at enqueue time.

Required behavior:

1. Compare the event identity with the delegate identity.
2. Exact match -> deliver/buffer events and update resolver state.
3. Incarnation mismatch -> drop the event batch.
4. Same incarnation but stale version -> remove the stale delegate and send a
   retry-oriented topology error.

This keeps the steady-state fast path to integer comparisons only. No new
engine lookup is required in the exact-match case.

### AppliedAdmin

`handle_applied_admin` keeps its current responsibility for split/merge
reporting and stale-delegate cleanup, but the cleanup becomes identity-aware.
An older admin message must never remove a newer delegate from a re-added
lifecycle.

Producer requirement:

- `AppliedAdmin` does not currently carry lifecycle context. The implementation
  must add producer-side keyspace lookup before enqueue so the admin message can
  snapshot the current incarnation instead of consulting the current worker
  state later.
- If producer-side keyspace lookup cannot determine a matching published
  incarnation, the admin message is advisory only: it may report topology, but
  it must not evict a delegate across lifecycles. `send_resolved_ts` remains
  the fallback convergence path.

### RegionDestroyed

`DestroyedRegionObserver` captures the published incarnation when available and
includes it in `RegionDestroyed`.

`handle_region_destroyed` only removes a delegate or lazy-load state when the
destroy signal matches the installed identity. Older destroy signals become
no-ops.

`RegionDestroyed` is a merge-source logical destroy signal, not a universal
physical-cleanup signal. It supplements explicit keyspace removal and
`send_resolved_ts` revalidation; it does not replace them.

### send_resolved_ts

Incarnation fencing prevents stale work from entering. `send_resolved_ts`
remains the convergence path for topology changes that bypass the normal admin
cleanup path, especially merge-target version changes and skip-apply cases.

During `send_resolved_ts`, for each delegate:

1. Read current merged-engine progress.
2. Confirm the region is synced.
3. Confirm the loaded shard still matches `(region_id, region_version)`.
4. Confirm the keyspace publication still matches
   `delegate.keyspace_incarnation`.
5. Only then advance resolved-ts or resume blocked requests.

If the delegate fails revalidation:

- publication missing or incarnation mismatch -> remove delegate and send
  `region_not_found`
- shard missing or version mismatch in the same incarnation -> remove delegate
  and send `epoch_not_match`

`send_resolved_ts` must not silently skip a stale delegate and leave it
installed for a later path to discover.

## Error Handling and Client-Visible Outcomes

The design keeps retry semantics simple and deterministic:

- `region_not_found`
  - keyspace explicitly removed
  - region destroyed
  - work belongs to an unpublished incarnation
- `epoch_not_match`
  - region version advanced within the same keyspace incarnation
  - blocked/pending register resumes against a newer region version
- `server_is_busy`
  - local shard-load timeout
  - local prepare/load failure
  - read-triggered pinned load waiting for a new load attempt

Error selection is based on the newest live identity, not the age of the stale
work item that observed the failure.

## Validation

The existing tests remain the starting point:

- `tests/cloud_engine/cdc/lazy_register.rs`
- `tests/cloud_engine_failpoints/cases/test_cdc/ensure_pinned.rs`
- `tests/cloud_engine/cdc/kv_get_scan.rs`

This design requires additional coverage for the currently missing ABA and
convergence cases:

| Case | Expected behavior |
| --- | --- |
| Remove/re-add during queued pinned load | Old `EnsurePinnedShardLoaded` and old completion are dropped by incarnation mismatch |
| Remove/re-add during pending register | Pending register from old lifecycle ends with `region_not_found` and is never resumed under the new lifecycle |
| Newer region version supersedes in-flight load | Old completion is dropped; newer attempt owns materialization |
| Stale `Applied` batch | No assertion; batch is dropped or delegate is evicted based on identity mismatch type |
| Stale `AppliedAdmin` / `RegionDestroyed` after re-add | Older signal cannot remove a newer delegate |
| `send_resolved_ts` after merge-target version advance | Stale delegate is actively removed and client receives `epoch_not_match` |
| Lazy pinned read after keyspace revoke | Trigger does not re-open admission once publication is removed |

These tests should be concentrated around the current implementation hot spots
in:

- `components/replication_worker/src/worker.rs`
- `components/replication_worker/src/worker/lazy_load.rs`
- `components/replication_worker/src/delegate.rs`

## Performance

The design is intentionally small on the hot path.

- Memory:
  - replace one `DashSet` entry per active keyspace with one `DashMap` entry
    holding a `u64`
  - add one `u64` incarnation field to delegates, pending registers, and
    in-flight loads
- CPU:
  - exact-match fast paths use only integer comparisons
  - slow-path revalidation is confined to lazy-load admission, shard-load
    completion, admin/destroy cleanup, and `send_resolved_ts`
  - producer-side publication lookups are required when enqueueing
    read-triggered pinned loads and apply/admin topology messages
- Latency:
  - no additional synchronous engine lookup is added to the steady `Applied`
    exact-match path
  - no extra copying is introduced for event rows or scan buffers
  - stale async completions are discarded early, which reduces wasted shard
    materialization work under retry storms

The design therefore closes the cross-lifecycle ABA gap without broadening
shard loading or adding heavy synchronization to normal CDC event delivery.
