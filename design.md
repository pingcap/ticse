# Design: Active Resolve for Txn File Locks Blocking Region Split

## Background

Txn file transactions are tracked at region granularity while they are alive. The reason is documented in `doc/features/txn_file.md`: the scheduler latch for txn file writes is region-scoped, so the region id must not change before the transaction is committed or rolled back.

Because of that invariant, split is blocked whenever the source shard still has txn file locks:

- `components/rfstore/src/store/peer_fsm.rs`, `PeerMsgHandler::validate_split_region`
- `components/rfstore/src/store/peer.rs`, `Peer::preprocess_pending_splits`
- `components/kvengine/src/split.rs`, `Engine::split` (`assert!(!old_data.has_txn_file_locks())`)

Txn file locks are stored in `ShardMeta::txn_file_locks` and represented by `kvengine::TxnFileLocks` in `components/kvengine/src/util.rs`. The structure only records:

- `start_ts`
- `lock_val_prefix`

`lock_val_prefix` is the encoded txn lock prefix. `TxnFileLocks` does not store an actual lock key because txn file lock resolution is region-scoped: the key in the reconstructed `LockInfo` is only used to route the request to the correct region. This is already documented in `TxnFileLocks::get_key_errors`.

The current repository has four split-related checkpoints that matter here:

1. Explicit split requests call `PeerMsgHandler::validate_split_region` in `components/rfstore/src/store/peer_fsm.rs`.
2. PD half-split responses go through `PeerMsgHandler::on_schedule_half_split_region` in the same file.
3. Automatic split checks in `PeerMsgHandler::on_split_region_check_tick` and `split_by_iterate` also end up sending `PdTask::AskBatchSplit` through the shared helper `schedule_ask_split`.
4. Replicated split preprocess uses `Peer::preprocess_pending_splits` in `components/rfstore/src/store/peer.rs` as the final deterministic safety gate.

## Problem

If txn file locks are left behind for too long, split keeps failing. A large region then remains unsplit and can accumulate write/read pressure, which is a direct performance problem.

The current behavior is correct but passive:

- the split path reports the lock and retries later
- no background cleanup is triggered from the split path itself
- stale txn file locks can therefore block split for an unnecessarily long time

There is also an avoidable efficiency issue in the current split flow. `validate_split_region` rejects explicit split requests immediately, but the leader-local paths that schedule `PdTask::AskBatchSplit` do not check txn file locks first. As a result, stale txn file locks can keep generating useless PD round-trips before `preprocess_pending_splits` rejects the split again.

## Goals

- Keep the existing split safety invariant unchanged.
- Proactively resolve old txn file locks when split observes them.
- Make the active resolve path best-effort and non-blocking for the split request.
- Reuse the existing online lock resolution path instead of inventing a new resolver.
- Keep the design simple and localized.

## Non-goals

- Do not allow split to proceed while txn file locks still exist.
- Do not add side effects to the replicated preprocess path.
- Do not add a general background scanner over all regions.
- Do not change merge behavior in this work.

## Current Split Flow

Today, the code paths are not fully aligned:

```ascii
explicit split request
        |
        v
validate_split_region
        |
        +-- no txn file locks --> schedule AskBatchSplit to PD
        |
        `-- txn file locks exist --> return KeyErrors

PD half-split / auto split check / split_by_iterate
        |
        v
schedule_ask_split
        |
        `-- today: no txn file lock check, still sends AskBatchSplit to PD

later, if a split proposal is proposed/applied:

replicated preprocess
(preprocess_pending_splits)
        |
        `-- final safety gate, rejects split again if locks still exist
```

Two properties must remain true:

1. Any side effect must stay out of `preprocess_pending_splits`, because that path is replay-sensitive and must stay deterministic.
2. Split safety must continue to rely on the existing lock invariant and the final preprocess gate, not on timing assumptions in the background resolver.

## Proposed Design

### Overview

Add a dedicated background worker that receives old txn file lock infos and calls the normal online lock resolution path. The split path remains fail-fast for the current request, but leader-local split code opportunistically enqueues cleanup for locks older than a configurable threshold.

The high-level behavior stays the same:

```ascii
split observes txn file locks
        |
        +-- explicit split: return existing KeyErrors
        +-- auto/half split: skip AskBatchSplit
        +-- select locks whose age >= threshold
        +-- enqueue best-effort resolve task
        `-- wait for the next split retry

background worker
        |
        `-- TransactionClient::resolve_locks(...)
```

### Key Design Decisions

#### 1. Trigger active resolve only from leader-local split code, but cover all leader-local split entry points

Active resolve should be triggered from:

- `PeerMsgHandler::validate_split_region`
- the shared leader-local PD scheduling helper currently named `schedule_ask_split`, which is reached from:
  - `PeerMsgHandler::on_schedule_half_split_region`
  - `PeerMsgHandler::on_split_region_check_tick`
  - `PeerMsgHandler::split_by_iterate`

It must not be triggered from:

- `Peer::preprocess_pending_splits`

Reason:

- `schedule_ask_split` is the actual common gate before `PdTask::AskBatchSplit` is sent for automatic and half-split paths. Restricting active resolve to `on_schedule_half_split_region` and `validate_split_region` would still miss the auto-split path in `on_split_region_check_tick` / `split_by_iterate`, which means stale locks would continue to generate useless PD round-trips.
- `validate_split_region` remains the correct place for explicit split requests because it already owns the error response path.
- `preprocess_pending_splits` must stay a pure safety gate. Adding worker scheduling there would introduce side effects into a replicated/replay-sensitive path.

The implementation should therefore centralize the leader-local "can we ask PD to split?" logic instead of open-coding active resolve in only one caller.

#### 2. Keep split rejection behavior unchanged

If txn file locks exist:

- `validate_split_region` still returns `Error::KeyErrors(...)`.
- leader-local PD scheduling paths still do not make the current split succeed. They only avoid scheduling a PD split request when the shard is already known to be blocked.

Active resolve is best-effort cleanup for the next retry. It must not turn the current split attempt into a synchronous resolve-lock RPC path.

#### 3. Use lock age derived from `LockInfo.lock_version`

`TxnFileLocks` does not store a real "last update" timestamp. The only stable
timestamp it carries is `start_ts`, which becomes `LockInfo.lock_version` after
reconstruction.

Eligibility should therefore be:

- `lock_age_ms = TimeStamp::physical_now().saturating_sub(TimeStamp::new(lock_version).physical())`
- resolve when `lock_age_ms >= threshold`

This age is heuristic, but that is acceptable because it only decides whether to enqueue background work. Correctness still comes from the normal resolve-lock protocol:

- if the transaction is already committed or rolled back, it will be cleaned up
- if the transaction is still live, it remains unresolved

#### 4. Reuse the online `resolve_locks` path with the same server-side client mode already used elsewhere in this repository

The worker should reuse the same pattern as `components/replication_worker/src/lib.rs::kv_scan_lock_impl` and `ReplicationService::new`:

- build `TransactionClient` with `TransactionClient::new_with_config_api_v2_no_prefix(...)`
- use the same security and gRPC client configuration style as `ReplicationService::new`
- convert `kvrpcpb::LockInfo` to `tikv_client::transaction::ProtoLockInfo`
- use `caller_start_ts = 0` to avoid pushing `min_commit_ts`
- call `TransactionClient::resolve_locks(..., OPTIMISTIC_BACKOFF)`

The `api_v2_no_prefix` client mode is important here. The split-side code reconstructs `LockInfo.key` from region split keys / bucket keys / shard keys that already include the API V2 keyspace prefix in raw form. The no-prefix client mode matches that server-side usage and avoids adding or stripping keyspace prefixes incorrectly.

This is the right online behavior because the pinned `tikv-client` revision in this repository already:

- checks txn status for all encountered locks, not only TTL-expired ones
- resolves committed transactions
- resolves rolled-back transactions
- leaves live locks in the returned `live_locks` list
- handles async commit metadata
- propagates `LockInfo.is_txn_file`

This is safer than reusing the offline lock resolver logic from backup/restore code.

#### 5. Reuse the existing txn-file lock encoding, but avoid unnecessary parse/allocate work on blocked split paths

The persisted representation in `TxnFileLocks` is already correct and should remain unchanged.

However, `TxnFileLocks::get_key_errors(raw_key)` is not the right primitive for the new scheduling path:

- it builds `KeyError` wrappers even though the worker needs `LockInfo`
- it parses every lock and allocates a copied key for every lock
- in `validate_split_region`, using it for both scheduling and the final error response would parse the same locks twice

The cleaner production-ready shape is:

- add a `TxnFileLocks` helper that reconstructs `Vec<kvrpcpb::LockInfo>` directly from `lock_val_prefix`
- keep `get_key_errors(raw_key)` implemented on top of that helper, so existing callers stay simple
- let split-side code derive both:
  - the full `KeyErrors` response
  - the eligible lock list for active resolve

That keeps the persisted format unchanged while avoiding needless intermediate objects on the blocked-split path.

#### 6. Check in-flight dedup before rebuilding lock infos

Repeated split retries against the same region are expected. Once a resolve task is already running for a region, the leader-local split path should stop early before reconstructing `LockInfo` objects again.

This matters for performance because:

- `TxnFileLocks` only stores `lock_val_prefix`, so reconstructing `LockInfo` requires parsing each lock prefix
- auto split checks can hit the same region repeatedly while a long-running transaction is still live

The fast path should therefore be:

1. Check whether the region already has an in-flight resolve task.
2. If yes, log/metric as deduped and return.
3. Only then reconstruct `LockInfo` values for the eligible locks and schedule the worker task.

The scheduler wrapper still performs schedule-time dedup for correctness, but the split path should avoid paying the reconstruction cost when it can already see that the region is in flight.

## Detailed Design

### 1. New Config

Add one rfstore config field in `components/rfstore/src/store/config.rs`:

- `txn_file_lock_active_resolve_threshold: ReadableDuration`
- default: `30s`

Behavior:

- `0s` disables active resolve
- non-zero keeps live-toggle behavior without restarting the worker

This field belongs in rfstore config because the decision is made in leader-local split code. It should be read through the existing `VersionTrack<Config>` path, so online config updates naturally affect future split attempts without restarting the worker.

### 2. New Task and Scheduler Wrapper

Use the existing worker framework in `tikv_util::worker`. No generic worker framework change is required.

Add a new rfstore worker task type, for example in `components/rfstore/src/store/worker/txn_file_lock_resolve.rs`:

- `ResolveTxnFileLocksTask`

Recommended fields:

- `region_id: u64`
- `source: ResolveSource`
  - `AutoSplit`
  - `HalfSplit`
  - `ValidateSplit`
- `locks: Vec<kvrpcpb::LockInfo>`

Add a thin wrapper around `Scheduler<ResolveTxnFileLocksTask>`:

- store the underlying scheduler
- store `Arc<dashmap::DashSet<u64>>` for region-level in-flight dedup

Required behavior:

- expose a cheap `is_inflight(region_id)` check so split code can skip lock reconstruction when the region is already being resolved
- enqueue at most one task per region at a time
- if `schedule()` fails, remove the region id from the in-flight set
- when the worker finishes, remove the region id from the in-flight set

Region-level dedup is enough for the first version:

- split retry storms mostly target the same hot region
- one task already resolves all eligible old locks currently visible in that region
- there is no need to keep per-transaction dedup state in rfstore

No extra cool-down is required in the first version. After a task finishes, a later split retry may enqueue again if the locks are still live. That keeps the state model simple and is acceptable because the client backoff is small and the task queue is bounded.

### 3. TxnFileLocks Reconstruction Helper

Extend `components/kvengine/src/util.rs` with a helper along these lines:

- `TxnFileLocks::get_lock_infos(raw_key: &[u8]) -> crate::Result<Vec<kvrpcpb::LockInfo>>`

Expected behavior:

- parse each stored `lock_val_prefix`
- reconstruct `LockInfo` using the provided `raw_key`
- preserve existing fields needed by the resolver, including `is_txn_file`

Then keep `TxnFileLocks::get_key_errors(raw_key)` as a convenience wrapper that converts those `LockInfo` objects to `KeyError`.

This keeps the storage format unchanged and gives the split path a direct way to produce worker input without going through `KeyError`.

### 4. Split-side Helper

Add a small helper in `PeerMsgHandler` to avoid duplicating the logic across split paths. It should operate on an encoded probe key and a `ResolveSource`.

Suggested behavior:

1. If `shard_meta.has_txn_file_locks()` is false, return immediately.
2. If the resolve scheduler reports `is_inflight(region_id)`, stop early.
3. Decode the encoded probe key to raw bytes exactly once.
4. Scan `TxnFileLocks::get_locks().keys()` to identify the `start_ts` values whose age exceeds the threshold.
5. If none are old enough, stop.
6. Reconstruct `LockInfo` only for those eligible `start_ts` values.
7. Enqueue the resulting `LockInfo` list to the background worker.

This helper is best-effort:

- scheduling failure only logs and increments a metric
- it must not change split correctness

For `validate_split_region`, the implementation should parse the lock infos once and derive both:

- the full `Error::KeyErrors(...)` response for all current txn file locks
- the eligible subset for background resolve

That avoids reparsing the same lock prefixes twice in one request.

### 5. Changes in the Leader-local Split Scheduling Paths

The leader-local PD scheduling helper should become the common active-resolve gate. The cleanest way is to teach `schedule_ask_split(...)` to:

1. Accept a `ResolveSource` (for the auto/half-split cases).
2. Inspect `shard_meta.has_txn_file_locks()` before sending `PdTask::AskBatchSplit`.
3. If locks exist:
   - call the split-side helper above
   - skip `PdTask::AskBatchSplit`
   - log that split scheduling is skipped because txn file locks exist
4. If no locks exist, keep the existing `PdTask::AskBatchSplit` path unchanged.

This automatically covers all current leader-local scheduling callers:

- `on_schedule_half_split_region`
- `on_split_region_check_tick`
- `split_by_iterate`

This correction is important. Without it, the design would still miss the common auto-split path that currently reaches `schedule_ask_split` directly.

### 6. Changes in `validate_split_region`

Current behavior:

- validate split keys
- check leader / epoch / initial flush
- if txn file locks exist, build `KeyErrors` from the first split key and return `Error::KeyErrors`

New behavior:

1. Keep all existing validation logic.
2. When txn file locks exist:
   - decode the first split key to raw bytes
   - enqueue active resolve for old locks if eligible
   - build and return the full existing `Error::KeyErrors(...)`

Important:

- the returned `KeyErrors` still contain all current txn file locks, not only the ones older than the threshold
- the threshold only applies to background cleanup, not to split rejection
- if split key decoding or lock parsing fails, keep the existing validation error behavior and do not schedule background work

### 7. `preprocess_pending_splits` Stays Unchanged

`Peer::preprocess_pending_splits` must continue to reject split when txn file locks exist. This remains the final safety gate.

No worker scheduling should happen there.

Reason:

- preprocess runs in a replicated/replay-sensitive stage
- active resolution is not part of deterministic split state transition

An explanatory comment is useful here because the leader-local paths will now already have active resolve logic.

### 8. Worker Runner

The runner should live outside rfstore. The cleanest placement is `cloud_server`:

- `cloud_server` already owns PD endpoints and security config
- `cloud_server` can add the `tikv-client` dependency without leaking it into rfstore
- rfstore then only depends on a scheduler/task type, not on client RPC details

Recommended new module:

- `components/cloud_server/src/txn_file_lock_resolver.rs`

Runner responsibilities:

1. Own a current-thread tokio runtime inside the runner object.
   - no extra runtime thread pool is needed
   - the worker thread can call `runtime.block_on(...)`
2. Build one `tikv_client::TransactionClient` from:
   - `config.pd.endpoints`
   - `SecurityConfig`
   - the same gRPC client tuning already used in `components/replication_worker/src/lib.rs::ReplicationService::new`
3. Construct the client with `TransactionClient::new_with_config_api_v2_no_prefix(...)`.
4. Receive `ResolveTxnFileLocksTask`.
5. Convert `kvrpcpb::LockInfo` to `tikv_client::transaction::ProtoLockInfo`.
6. Call:
   - `resolve_locks(client_locks, TxnTimestamp::from_version(0), OPTIMISTIC_BACKOFF)`
7. Log counts:
   - total locks
   - resolved locks
   - still-live locks
   - errors
8. Clear the region from the in-flight set in a finally-style path.

Notes:

- `region_id` in the task is for logging, metrics, and dedup only. Routing must rely on `lock.key`, because the resolver client performs fresh region lookup from the key.
- the worker must not retry forever. If live locks remain, the next split attempt can enqueue another task after the current one completes.

### 9. Server Wiring

Recommended ownership model:

- `cloud_server` creates and owns the worker lifecycle
- rfstore receives only a cloneable scheduler wrapper

Concretely:

1. In `components/cloud_server/src/tikv_server.rs`:
   - create `LazyWorker::new_with_pending_capacity(...)`
   - start the txn file lock resolve runner
   - push the worker into `self.to_stop`
2. Thread the scheduler wrapper through:
   - `components/cloud_server/src/node.rs`
   - `components/rfstore/src/store/store_fsm.rs`
   - `GlobalContext`
3. `PeerMsgHandler` uses the scheduler from `self.ctx.global`

This keeps rfstore focused on split logic and avoids giving rfstore direct ownership of another process-wide network client.

## Correctness and Failure Handling

### Safety

Safety remains unchanged because:

- split still fails while txn file locks exist
- `preprocess_pending_splits` still rejects split as the final guard
- the worker only accelerates cleanup of locks that are already candidates for normal online resolution

### Key encoding and region routing

The active resolver must use a raw key that already includes the API V2 keyspace prefix. This matches the keys produced by current split code:

- split keys are encoded versions of outer shard keys
- bucket keys are encoded outer keys
- `get_suggest_split_key` in `components/kvengine/src/shard.rs` returns outer keys

The worker must therefore use the no-prefix transactional client mode. If the client were to add or strip keyspace prefixes again, lock resolution would be routed incorrectly.

### Stale tasks, leader changes, and region cache changes

Tasks can become stale between enqueue and execution, but this is safe:

- while txn file locks exist, split still cannot pass the final preprocess gate
- the resolver looks up the current region from `lock.key`, not from the original `region_id`
- if the lock is already gone, the online resolve path simply observes that and does nothing harmful

### Clock skew

The threshold uses local wall-clock time and `start_ts.physical()`. That can be imperfect under clock skew, but this only affects when a task is enqueued. It does not affect correctness because the real decision is still made by the transaction status / resolve-lock protocol.

### Parse failures

If split-key decoding fails or `lock_val_prefix` cannot be parsed:

- keep the current split failure behavior
- do not enqueue active resolve
- log the failure prominently

This is not a case where best-effort cleanup should hide the underlying metadata problem.

### Worker failure

If task scheduling fails because the worker is full or stopped:

- keep the original split rejection / split-skip behavior
- log a warning
- increment a metric

If RPC resolution fails:

- log the error
- clear the region from the in-flight set
- let future split attempts retry

### Large numbers of locks

The first version should send all eligible old locks for the region in one task. This is acceptable because:

- `validate_split_region` already materializes all blocking txn file locks for the error path today
- `TxnFileLocks` is keyed by `start_ts`, so the task cardinality is the number of live txn file transactions in the region, not the number of keys in the txn file
- the queue is bounded
- dedup prevents concurrent requeueing for the same region

If this later becomes a problem, task chunking can be added without changing the split-side API.

## Observability

Add lightweight rfstore metrics, for example:

- `tikv_rfstore_txn_file_active_resolve_schedule_total{source,result}`
  - `scheduled`
  - `deduped`
  - `no_eligible_lock`
  - `full`
  - `stopped`
  - `parse_error`
- `tikv_rfstore_txn_file_active_resolve_task_duration_seconds`
- `tikv_rfstore_txn_file_active_resolve_locks_total{result}`
  - `resolved`
  - `live`
  - `error`

Logging should include:

- region id
- source (`auto_split` / `half_split` / `validate_split`)
- eligible lock count
- min/max lock age
- resolved/live counts

## Implementation Plan by File

- `components/rfstore/src/store/config.rs`
  - add `txn_file_lock_active_resolve_threshold`
  - set default to `30s`

- `components/kvengine/src/util.rs`
  - add `TxnFileLocks::get_lock_infos(raw_key)`
  - keep `get_key_errors(raw_key)` as a wrapper over the shared reconstruction logic

- `components/rfstore/src/store/worker/mod.rs`
  - export the new task/scheduler wrapper module

- `components/rfstore/src/store/worker/txn_file_lock_resolve.rs` (new)
  - define `ResolveTxnFileLocksTask`
  - define the deduping scheduler wrapper

- `components/rfstore/src/store/store_fsm.rs`
  - add the scheduler wrapper to `GlobalContext`
  - thread it through `RaftBatchSystem::spawn`

- `components/cloud_server/src/node.rs`
  - accept and pass the scheduler wrapper into rfstore startup

- `components/cloud_server/src/tikv_server.rs`
  - create/start the worker
  - own shutdown via `to_stop`

- `components/cloud_server/src/txn_file_lock_resolver.rs` (new)
  - implement the runner using `TransactionClient::resolve_locks`
  - build the client in `api_v2_no_prefix` mode

- `components/rfstore/src/store/peer_fsm.rs`
  - add the split-side helper
  - update the shared leader-local PD scheduling helper so it gates auto-split / half-split scheduling
  - update `validate_split_region`

- `components/rfstore/src/store/peer.rs`
  - keep `preprocess_pending_splits` behavior unchanged
  - optionally add a short comment explaining why active resolve is not triggered there

## Test Plan

### Unit tests

Extend `components/rfstore/src/store/tests/test_peer_fsm.rs`.

1. `test_validate_split_region`
   - existing `Error::KeyErrors` assertion must remain
   - add a fake resolve-lock scheduler
   - verify that an old txn file lock enqueues one resolve task
   - verify that a young txn file lock does not enqueue a task

2. `test_half_split_region`
   - when txn file locks exist, `PdTask::AskBatchSplit` is not scheduled
   - when the lock age exceeds the threshold, a resolve task is scheduled
   - when the lock is younger than the threshold, no resolve task is scheduled

3. Common leader-local split scheduling gate
   - exercise the helper used by `schedule_ask_split`
   - verify that auto-split scheduling also skips `PdTask::AskBatchSplit` and enqueues at most one resolve task while in flight

4. Dedup test
   - repeated split attempts for the same region while one task is in flight enqueue at most one resolve task
   - the in-flight fast path skips rebuilding lock infos

The existing rfstore test scaffolding already supports injecting a custom `PdTask` scheduler into `RaftContext` via `new_test_raft_ctx`. The same pattern should be used for the new resolve scheduler.

### Integration tests

Extend `tests/cloud_engine/transaction/txn_file.rs`, preferably around `test_txn_file_split_merge`.

Recommended cases:

1. Expired txn file lock blocks split, active resolve cleans it up
   - configure a very small threshold
   - create a file-based transaction that leaves a txn file lock behind
   - wait until the lock is old enough and can be rolled back by normal `CheckTxnStatus` / `resolve_locks`
   - trigger split through both:
     - explicit split (`try_split`)
     - PD-driven split (`try_split_by_pd`)
   - verify the first attempt is blocked
   - retry until split succeeds without an explicit manual cleanup step

2. Live long-running txn is not forcefully removed
   - configure a very small threshold
   - create a live txn file lock that is still within TTL or otherwise still live
   - trigger split repeatedly
   - verify active resolve runs, but split remains blocked until the transaction is actually committed or rolled back

These tests prove both correctness directions:

- stale/expired locks are cleaned up automatically
- live locks still protect split

## Alternatives Considered

### A. Trigger active resolve only from `validate_split_region` and `on_schedule_half_split_region`

Rejected.

That misses the common auto-split path that goes through `schedule_ask_split` from `on_split_region_check_tick` and `split_by_iterate`. The result would still be repeated useless PD split scheduling while stale txn file locks exist.

### B. Trigger active resolve from `preprocess_pending_splits`

Rejected.

That path is the wrong place for side effects. It is a deterministic safety gate and should stay that way.

### C. Put the worker implementation inside rfstore

Rejected.

The runner needs PD endpoints, security config, and `tikv-client`. Keeping those concerns in `cloud_server` keeps rfstore focused on split logic and local scheduling.

### D. Reuse backup/restore lock resolution logic

Rejected.

This feature runs on the normal online split path. It should reuse the standard transaction resolve-lock protocol, not an offline specialized resolver.

### E. Reconstruct `KeyError` first and derive worker input from it

Rejected.

That adds avoidable parsing and allocation on blocked split paths and becomes especially wasteful if `validate_split_region` also needs the full `KeyErrors` response. Reconstructing `LockInfo` directly is simpler for the worker and cheaper on the split path.

### F. Add a separate cool-down state machine per region

Rejected for the first version.

Region-level in-flight dedup is enough to prevent concurrent storms, and the existing client backoff is already small. A cool-down layer would add more state and more corner cases without being required for correctness.

## Summary

The design keeps split safety unchanged and adds a small, targeted background cleanup path:

- leader-local split code detects old txn file locks
- the current split attempt still fails or is skipped as it does today
- a dedicated background worker resolves eligible locks through the normal online client path
- `preprocess_pending_splits` remains the final side-effect-free guard

The most important implementation correction is to gate the shared leader-local `schedule_ask_split` path, not only `validate_split_region` and `on_schedule_half_split_region`. With that correction, the design covers the real split entry points in the current repository, stays simple, and is ready for production implementation.
