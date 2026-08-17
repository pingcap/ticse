# Keyspace Foreground Write Hard Cap Design

## Background

In TiKV shared-pool, Essential, and Premium deployments, many tenants/keyspaces share the same TiKV scheduler, raft, WAL, memtable, apply, and RocksDB resources. The first stability requirement on the write path is narrow and explicit: on a single TiKV node, one tenant/keyspace must not consume unbounded local foreground write resources.

This document focuses on the v1 hard cap:

- on one TiKV node, one keyspace's long-term admitted foreground write byte rate must not exceed a configured value, for example `50MiB/s`;
- the same keyspace's long-term admitted command-derived key write rate must also stay under a configured value;
- a single system-legal large request may exceed the per-second refill budget instantaneously, but the excess is recorded as debt and repaid before later requests from that keyspace continue;
- the hard cap has an independent switch and can run without any other write admission policy;
- admission is checked once at the scheduler write entry, after txn-file command conversion and before latch acquisition, so the write path does not gain multiple independent queues or rejection points.

Adaptive write-pressure control, LSM-aware dynamic capacity, and cluster-level tenant write quota are future extensions. They are not part of the v1 hard-cap mechanism described in the main body.

## Goals

1. Enforce a store-local long-term bytes/sec hard cap for each keyspace on each TiKV node.
2. Enforce a store-local long-term keys/sec hard cap for each keyspace on each TiKV node.
3. Perform admission before latch acquisition and before taking a scheduler task slot.
4. Provide an independent hard-cap switch and both observe/enforce modes.
5. Scale runtime state with active keyspaces instead of all configured keyspaces.
6. Support hot updates for thresholds, burst settings, wait budget, and mode.

## Non-Goals

1. This design does not provide cross-store or cluster-level fairness. The cap is store-local and keyspace-local.
2. This design does not derive a dynamic physical safe write capacity. The configured cap is an absolute product/operator limit.
3. This design does not introduce per-keyspace write pools. The physical scheduler/write execution pool remains shared.
4. This design does not replace existing scheduler pending/inflight protection, client retry, region balance, store scale-out, or cluster-level capacity management.
5. This design does not merge bytes/sec and keys/sec into one abstract unit. The two dimensions stay explicit and explainable.

## Terms

- **Tenant**: equivalent to keyspace in this document. Runtime state is keyed by `keyspace_id`.
- **Store-local cap**: a configured value applies independently on each TiKV node. A keyspace may consume up to this cap on every node that serves its write traffic.
- **Foreground write**: a client write request entering TiKV's scheduler write path.
- **Hard-cap gate**: an absolute per-store, per-keyspace bytes/sec and keys/sec limiter.
- **Admission permit**: the reservation held by an admitted request. The permit reconciles or drops exactly once when the request completes, is canceled, or fails.
- **Keys**: write keys estimated from command keys/mutations. TiKV cannot always see SQL row counts directly, so v1 uses command-derived key count as the estimator. This value is not an exact SQL row count; it is a key/mutation dimension closer to TiKV scheduler, latch, raft/apply fixed costs.

## Overview

The foreground write hard-cap path is:

```text
write request
  -> extract admission input
       keyspace_id
       estimated_write_bytes
       estimated_write_keys
       deadline
  -> existing hard protection
       global pending bytes
       per-keyspace pending bytes
       scheduler too-busy / recovery rejection
  -> normalize write command
       build TxnFileCommand when needed
  -> write hard-cap admission, after normalization and before task slot/latch
       per-keyspace byte bucket
       per-keyspace key bucket
       per-keyspace pending queue
       normalized dominant-cost virtual-time dispatch
  -> create WriteAdmissionPermit
  -> get_task_slot / new_task_context
  -> latch acquire
  -> execute / try_spawn
  -> process_write
  -> permit.reconcile(actual_bytes, actual_keys)
```

There is only one write-path checkpoint. The hard cap does not run another admission point after latch acquisition or inside process-write. This avoids multiple queues, multiple timeout semantics, and duplicate token charging.

### Admission Hook Placement

Hard-cap admission must be hooked inside `Scheduler::schedule_command`, after the command has been normalized, not near the existing `too_busy` check in `run_cmd`.

`TxnFileCommand` is built inside `schedule_command` from a normal write command, then the converted `Command::TxnFile` re-enters `schedule_command`. If the hard-cap hook is placed in `run_cmd` or before this conversion, txn-file traffic is estimated from the pre-conversion shape or bypasses the converted-command gate.

The implementation order is fixed:

```text
schedule_command(...)
  -> if cmd.can_build_txn_file():
       build TxnFileCommand
       schedule_command(Some(cid), txn_file_cmd, ...)
       return
  -> apply write-hard-cap admission on the converted/current command
  -> get_task_slot / new_task_context
```

Admission input must come from the converted command. `Command::write_bytes()`, `estimate_write_keys()`, and large-request accounting all run at this point.

### Bypass Policy

v1 hard cap applies only to ordinary foreground tenant writes. The following commands bypass the hard-cap gate by default, while still emitting low-cardinality bypass metrics:

- read/read-phase commands where `cmd.readonly() == true`;
- system, internal, cleanup, or high-priority write commands where `cmd.priority() == High`;
- commands already rejected by recovery, shutdown, or region validation.

This matches the existing `need_flow_control()` semantics and avoids accidentally throttling GC, resolve, split/merge, or internal cleanup paths with tenant hard caps. If a future product profile needs to cap a high-priority tenant write class, it should be an explicit allowlist/denylist configuration rather than part of v1 defaults.

### Controller Layers

1. **Existing hard protection**: keep the current global/per-keyspace pending write bytes, scheduler too-busy checks, and recovery rejection.
2. **Hard-cap buckets**: each active keyspace owns one byte bucket and one key bucket.
3. **Active-keyspace scheduler**: queue by keyspace and dispatch the ready keyspace with the smallest normalized dominant-cost virtual time, so one throttled keyspace cannot block other ready keyspaces and large requests pay proportionally more fairness cost than small requests.
4. **Permit lifecycle**: reserve estimated bytes/keys, then reconcile actual bytes/keys on completion. Estimation error becomes token return or bucket debt.

### Modes

| Hard cap | Mode | Behavior |
| --- | --- | --- |
| off | any | Keep existing behavior. |
| on | observe | Compute would-wait / would-reject only; do not delay, queue, or reject. |
| on | enforce | Enforce byte/key token bucket admission; queue or return `SchedTooBusy` when needed. |

When `hard-cap.enabled = true`, the controller is instantiated. The v1 hard-cap controller does not depend on future extension components.

## Hard Cap Model

Each active keyspace owns two independent token buckets:

```text
hard_byte_bucket[keyspace_id]
hard_key_bucket[keyspace_id]
```

The separation is intentional:

- byte rate protects WAL, memtable memory, raft log bytes, and large-value traffic;
- key rate protects scheduler, latch, raft/apply, and other fixed costs from many small writes;
- both dimensions remain directly visible to product and operations teams.

Admission normally succeeds only if both buckets can reserve the estimated amount:

```text
allow = try_reserve_hard_cap(estimated_write_bytes, estimated_write_keys)
```

`try_reserve_hard_cap` must perform the two-bucket check + reserve under the controller lifecycle lock / same admission critical section. The implementation may first check that both buckets have enough tokens and then deduct both, or it may roll back the first reservation if the second bucket reservation fails. Either way, it must not leave a partial state where only the byte bucket or only the key bucket was charged.

Oversized requests are the only exception to the normal "enough tokens" rule. A request whose estimated byte or key cost is larger than the corresponding bucket capacity is still a valid request if the existing storage system accepts it. The hard-cap controller does not define a separate single-request size limit. Instead, when the request is the head request for its keyspace, the bucket has no outstanding debt, and the bucket is fully refilled, the controller may reserve the request by letting the bucket balance go negative. The negative balance is bucket debt; later refill repays debt before adding available tokens. While debt exists, subsequent requests from that keyspace cannot keep extending the debt without first waiting for refill.

In enforce mode, both dimensions are required. `hard-cap.enabled = true` means the byte line and key line are both active hard limits. If a future deployment profile needs only one dimension, it should use an explicit per-dimension switch instead of treating threshold `0` as unlimited.

### Bucket Refill

For each active keyspace:

```text
byte_refill_rate = max-bytes-per-sec
key_refill_rate  = max-keys-per-sec

byte_capacity = byte_refill_rate * byte-burst-seconds
key_capacity  = key_refill_rate  * key-burst-seconds
```

Recommended defaults:

```text
refill-interval = 100ms
max-bytes-per-sec = "50MiB"
max-keys-per-sec = 0
byte-burst-seconds = 1.0
key-burst-seconds = 1.0
```

`max-keys-per-sec = 0` is allowed only while `hard-cap.enabled = false`, so the default config can stay dormant. Before enabling hard cap, product or operators must set a positive key cap.

Buckets refill continuously from elapsed time and compute an exact next-ready wake time. `refill-interval` is retained for configuration compatibility and validation, but no longer controls write scheduling; it is not a virtual-time round or quantum and does not change normalized fairness cost.

### Large Requests

The hard cap is a rate limit, not a request-size limit. v1 does not add a hard-cap-specific max request size config. Request legality remains owned by existing storage mechanisms, for example raft entry size validation for normal proposals and txn-file/chunk handling for large transactions.

When a system-legal request is larger than the current bucket capacity, the controller admits it only through the queue-head overdraw rule. Monitoring may additionally classify a request as large when it exceeds one second of configured quota:

```text
large_byte_request = estimated_write_bytes > max-bytes-per-sec
large_key_request  = estimated_write_keys  > max-keys-per-sec

byte_overdraw_request = estimated_write_bytes > byte_capacity
key_overdraw_request  = estimated_write_keys  > key_capacity

if request is keyspace queue head
   AND relevant bucket has no debt
   AND relevant bucket is full
   AND all non-overdraw dimensions are ready:
    admit and record debt
else:
    wait until the condition is true, or fail with SchedTooBusy after effective_wait
```

For example, with `max-bytes-per-sec = 50MiB` and `byte-burst-seconds = 1.0`, an idle keyspace with a full 50MiB byte bucket may admit a 200MiB txn-file request. The byte bucket becomes `-150MiB`, and later refill must repay that debt before the same keyspace can admit more byte-consuming writes. The long-term admitted rate stays capped, but the request can create an intentional instantaneous write-resource peak. Such requests must be counted in dedicated metrics and logged so operators can see when instantaneous demand exceeds the configured refill budget.

## Admission Semantics

### Fast Path

The fast path can dispatch immediately only when every hard-cap dimension is ready, or when the request qualifies for the large-request overdraw rule:

```text
hard_cap_ok =
  hard-cap disabled
  OR (
    byte dimension is normally ready or large-request overdraw-ready
    AND key dimension is normally ready or large-request overdraw-ready
    AND same keyspace pending queue is empty
  )

dispatch_now =
  existing hard protection ok
  AND hard_cap_ok
  AND pending/inflight caps ok
```

`same keyspace pending queue is empty` means there is no older request from the same keyspace already waiting in the hard-cap pending queue for tokens or dispatch. If that keyspace already has pending backlog, a new request must enter the same keyspace FIFO queue even when it currently has enough tokens; it must not bypass older queued requests through the fast path. This preserves ordering within one keyspace. Backlog in other keyspaces does not block this keyspace's fast path.

Even on the fast path, once `WriteAdmissionPermit` is created, both the byte bucket and key bucket must reserve or overdraw for the current request's `estimated_write_bytes` / `estimated_write_keys`. The fast path is not a bypass path.

### Queue Path

If a request cannot pass the fast path and hard-cap queued caps allow it, it enters the pending queue for its keyspace. All keyspace queues share the same hard-cap controller and dispatch loop.

The hard-cap queue sits before `get_task_slot` / `new_task_context`, so queued requests do not enter the existing `running_write_bytes` / `running_write_bytes_by_keyspace` accounting. The controller must own explicit queue bounds:

```text
max-queued-requests
max-queued-bytes
max-queued-keys
max-queued-requests-per-keyspace
max-queued-bytes-per-keyspace
max-queued-keys-per-keyspace
```

Queued state is split by ownership. The scheduler registry owns the non-cloneable execution payload, while the controller queue owns only admission metadata:

```text
scheduler.queued_write_admission[cid] = QueuedWrite {
  command,
  callback,
  prepared_latches,
  tracker,
  trace_context,
}

controller.QueuedWriteAdmission {
  cid,
  deadline,
  keyspace_id,
  estimated_write_bytes,
  estimated_write_keys,
  enqueue_time,
}
```

The scheduler must publish `QueuedWrite` before calling controller `submit`. An immediate Admit or Reject removes that entry and returns its ownership to the submitting path; Queued leaves it registered for a later action. This ordering closes the interval in which concurrent permit completion, timer drain, or config update could pop the controller item before its command/callback owner existed. The scheduler-map lock is released before `submit`, so it never nests with the controller lifecycle lock. Every controller action can therefore remove exactly one registered owner before scheduling or rejecting it.

Enqueue increments global and per-keyspace queued request, byte, and key counters. Dispatch, timeout, shutdown, and cancel must each remove those counters exactly once and execute the callback exactly once. The callback must never be left ownerless, and shutdown must fail queued requests instead of dropping them silently.

If the global queued cap is full, or a keyspace-level queued cap is full, return the existing `SchedTooBusy`. The hard-cap reason is metrics/log-only and does not extend the client-visible error.

The dispatch loop wakes on:

- byte bucket refill;
- key bucket refill;
- permit completion releasing inflight accounting;
- config hot update changing a limit.

For a queued request, the next eligible dispatch time is the latest time at which both token dimensions are normally ready or overdraw-ready:

```text
wait_until = max(
  byte_bucket.next_ready_or_overdraw_ready_at(estimated_write_bytes),
  key_bucket.next_ready_or_overdraw_ready_at(estimated_write_keys),
)
```

The request is dispatched only when both dimensions are ready. For a request larger than bucket capacity, "ready" means the bucket has repaid any prior debt and refilled to full capacity, so the request can create one new debt record. This prevents a keyspace from chaining unlimited large-request overdraw debt.

### Controller Actions and Locking

The hard-cap controller owns mutable admission state, but it must not execute external side effects while holding the lifecycle lock. In particular, it must not execute callbacks, call back into `Scheduler::schedule_command`, enter `get_task_slot` / `new_task_context`, spawn tasks, or wait on timers while the lifecycle lock is held.

Every controller entrypoint should follow the same pattern:

1. acquire the lifecycle lock;
2. validate and update controller state, including bucket tokens, queued counters, pending/inflight counters, debt, and config generation;
3. build one or more explicit `WriteAdmissionAction` values;
4. release the lifecycle lock;
5. execute the actions outside the lock.

The concrete action names are implementation details, but v1 needs these action classes:

```text
AdmitWithPermit(command, callback, prepared_latches, permit)
AdmitWithoutPermit(command, callback, prepared_latches)
Reject(callback, SchedTooBusy, reason)
WakeAt(deadline)
```

`AdmitWithPermit` continues the normal scheduler path after hard-cap enforcement. `AdmitWithoutPermit` is used for bypassed requests, observe/off mode, and queued requests drained during a mode transition to observe/off. `Reject` executes the callback with the existing client-visible `SchedTooBusy`, while the hard-cap reason remains metrics/log-only.

This separation is required to avoid re-entrant deadlocks and callback ownership bugs. State transitions and counter changes are atomic with respect to other hard-cap operations; scheduler re-entry and callback execution happen only after the lock is released.

### Keyspace-Level Fairness

The controller must not place all queued requests into one global FIFO. A global FIFO creates cross-keyspace head-of-line blocking: if the head request belongs to a keyspace without tokens, ready requests from other keyspaces are blocked behind it.

v1 uses active-keyspace admission state plus one pending queue per keyspace. The top-level scheduler uses **normalized dominant-cost virtual time**:

```text
active_keyspaces: map<keyspace_id, ActiveKeyspaceAdmissionState>
virtual_time_floor: monotonic join frontier for new/reactivated keyspaces

ActiveKeyspaceAdmissionState {
  pending_queue,
  hard_byte_bucket,
  hard_key_bucket,
  virtual_time,     # unsigned wide integer; never truncates oversized debt
  pending_bytes,
  pending_keys,
  pending_count,
  inflight_bytes,
  inflight_keys,
  inflight_count,
}
```

Dispatch rules:

- each keyspace owns its byte bucket and key bucket; one keyspace cannot consume another keyspace's hard-cap tokens;
- within one keyspace, v1 `pending_queue` is FIFO. The hard-cap controller does not reorder requests inside a keyspace by command priority, deadline, or estimated cost. Command priority is preserved for the existing scheduler after admission; it is not used to reorder the per-keyspace hard-cap queue. Later requests from the same keyspace must not bypass the head request;
- the top-level dispatch loop scans non-empty keyspaces and chooses the one with the smallest `virtual_time`. The implementation reuses the common minimum-virtual-time selection rule from `tikv_util::fairness`, while the write controller retains ownership of queues, buckets, counters, and its single lifecycle lock;
- after selecting a keyspace, the controller checks only that keyspace's head request. If its byte or key bucket is blocked, the loop records `min(bucket_ready_at, admission_deadline)`, skips that keyspace for the current scan, and continues looking for another ready keyspace. It returns the earliest recorded wake time only when all non-empty keyspaces are blocked (or after a bounded action batch);
- token reservation, FIFO pop, virtual-time charge, pending/inflight accounting, and permit creation are one atomic transition under the write-admission lifecycle lock. Returned `Admit` and `Reject` actions, callbacks, and scheduler re-entry execute outside that lock;
- `VT_SCALE` is one second of normalized service. Costs use configured per-second byte/key quotas directly, independent of the token bucket's continuous refill timing:

```text
VT_SCALE = 1_000_000

byte_cost = ceil(estimated_write_bytes * VT_SCALE / max(max-bytes-per-sec, 1))
key_cost  = ceil(estimated_write_keys  * VT_SCALE / max(max-keys-per-sec, 1))

dominant_cost = max(
  byte_cost,
  key_cost,
)

virtual_time = saturating_add(virtual_time, dominant_cost)
```

- implementation uses ceiling division, fixed-point `u128` virtual time, and saturating arithmetic rather than floating-point state on the hot path. There is no per-request size limit and no read-path-style one-second maximum virtual-time lag: an oversized write adds its entire dominant cost, and later work from that keyspace carries the complete fairness debt;
- all enforce-mode admissions, including requests that pass the empty-queue fast path, charge virtual time while reserving tokens. The fast path remains work-conserving: it does not wait behind unrelated keyspaces when the keyspace has no backlog and its own buckets are ready. Once work queues under contention, prior fast-path charges determine its fair position;
- a new or reactivated keyspace starts at the monotonic system virtual-time floor, defined by the smallest active virtual time without allowing the floor to move backward. It therefore receives neither historical punishment nor unbounded catch-up credit after an idle period;
- when all keyspaces use the same caps, this gives equal dominant-resource fairness. If future per-keyspace cap overrides exist, the keyspace's refill rates already act as weights through the cost denominator; no second multiplier is applied;
- each dispatch loop iteration should emit a bounded number of actions to keep the lifecycle lock hold time predictable;
- if a keyspace already has pending backlog, new requests from the same keyspace must enter its per-keyspace queue and must not bypass through the fast path.

The byte bucket and key bucket still enforce hard limits independently; virtual time only orders dispatch across keyspaces and does not turn bytes/sec and keys/sec into one product-visible quota. Requests larger than bucket capacity may reserve from a full bucket and create token debt. A later request from that keyspace must wait for token debt, while the full virtual-time charge independently preserves cross-keyspace fairness.

The scheduler does not use "least recent consumption first" as the v1 primary policy. That policy depends on a lookback window: a short window causes oscillation, while a long window penalizes tenants for past bursts for too long; an idle tenant that becomes active again may also receive too much priority because its recent consumption is near zero. It also needs sorting or a heap and has no natural stable ordering for the two-dimensional bytes/keys cost. Recent bytes/keys consumption is still useful as a metric, debug signal, or future scheduler tie-breaker, but it is not the v1 primary dispatch algorithm.

The fairness provided by v1 on one TiKV node is:

- hard-cap token isolation: tenant A cannot steal tenant B's byte/key quota;
- dispatch opportunity isolation: a throttled keyspace at the queue head cannot block ready keyspaces;
- dominant-cost dispatch fairness: a keyspace with large byte-heavy or key-heavy requests advances farther in virtual time than a keyspace with small requests;
- configured-weight fairness: if future per-keyspace cap overrides exist, the byte/key bucket refill rates become the weights.

It does not promise cross-store or cluster-level fairness, and it does not promise low latency when the sum of all keyspace caps exceeds physical node capacity.

### Timeout and Rejection

The hard cap uses one wait budget:

```text
effective_wait = min(max-admission-wait, remaining_request_deadline)
```

Default:

```text
max-admission-wait = "10ms"
```

If the request still cannot be admitted before `effective_wait`, return the existing client-visible `SchedTooBusy` / `ServerIsBusy`. v1 does not extend the storage error type or protobuf reason; clients still see the current fixed scheduler-busy semantics.

The internal hard-cap reason is metrics/log-only and should enumerate the complete label set from v1:

- `write_hard_cap_bytes`
- `write_hard_cap_keys`
- `write_hard_cap_both`
- `write_hard_cap_large_request_bytes`
- `write_hard_cap_large_request_keys`
- `write_hard_cap_large_request_both`

If multiple dimensions are tight, metrics/logs record the first dimension that prevents admission before the deadline, and debug logs include all blocked dimensions. Large-request reasons are recorded when a request is admitted or queued with estimated cost above the per-second refill budget; they do not imply rejection. If product later requires a client-visible hard-cap reason, storage error/protobuf mapping must be designed separately instead of only changing this controller.

### Observe Mode

`mode = "observe"` must be behavior-neutral. The controller computes estimated bytes, estimated keys, would-wait time, would-overdraw / would-large-request reason, and shadow bucket state, but it does not queue, reject, delay, or reserve real hard-cap tokens.

Observe mode is only for calibrating the key estimator and product thresholds. Apart from metrics/log overhead, write-path behavior should match current behavior.

### Mode Transition Semantics

Mode changes are hot config updates and are applied under the same lifecycle lock as admission, dispatch, permit reconcile/drop, and idle cleanup. The controller still uses the action pattern above: mode changes update controller state under the lock, then execute any queued request actions outside the lock.

The transition rules are:

- `off` or `observe` to `enforce`: there is no real hard-cap pending queue to inherit. New ordinary foreground writes after the config generation change use real byte/key buckets and create permits. Already admitted writes that did not have a permit are not retroactively charged.
- `enforce` to `observe` or `off`: hard-cap delay and rejection stop immediately for new requests. Under the lifecycle lock, drain all hard-cap queued requests, remove their queued request/byte/key counters exactly once, and return `AdmitWithoutPermit` actions for them. Execute those actions outside the lock. Drained requests do not create hard-cap permits.
- `observe` to `off`: shadow accounting can be dropped immediately because observe mode has no real queue and no real permits.
- `off` to `observe`: initialize only shadow bucket state. Do not queue, reject, delay, or create real permits.

Existing permits created before a mode change must still reconcile or drop exactly once. Switching from `enforce` to `observe` or `off` does not discard active keyspace state while old permits are still inflight or while debt remains. If `enforce` is enabled again before those permits finish, new enforced requests operate on the same active keyspace state and see the preserved inflight/debt. Idle state can retire only after pending/inflight are both 0, debt is cleared, and the TTL expires.

## Permit Lifecycle

The hard-cap permit contains two token reservations:

```text
WriteAdmissionPermit {
  keyspace_id,
  config_generation,
  estimated_write_bytes,
  estimated_write_keys,
  hard_byte_permit: TokenPermit,
  hard_key_permit: TokenPermit,
  reconciled: AtomicBool,
}
```

On normal completion:

```text
permit.reconcile(actual_write_bytes, actual_write_keys)
```

Rules:

- `reconcile()` and `drop()` must be guarded by a one-shot flag so inflight accounting and tokens are released exactly once.
- Create `WriteAdmissionPermit` only after both the byte bucket and key bucket have reserved successfully; the two-bucket check + reserve must have atomic semantics and must not expose partially charged tokens.
- If actual bytes/keys are lower than estimated values, return the over-reserved tokens.
- If actual bytes/keys are higher than estimated values, do not block completion. Record the delta as bucket debt, so later refill repays debt before adding available tokens.
- If the request is canceled before execution, `drop()` returns the full estimated byte/key reservation and does not update estimator EWMA.
- If the request waits on latch acquisition, keep the permit. Latch wait is a normal path, not a failure.
- `config_generation` is only for metrics/logging and diagnosis. A permit does not hold an independent old-generation bucket; reconciliation returns to the current keyspace admission state and applies token return or debt under the lifecycle lock.

The hard cap reuses `ActiveKeyspaceAdmissionState` pending/inflight accounting:

```text
pending_bytes
pending_keys
pending_count
inflight_bytes
inflight_keys
inflight_count
```

## Estimation and Reconciliation

### Estimated Bytes

v1 uses the existing `Command::write_bytes()` path, which is already used by scheduler pending-write accounting and storage metrics.

For converted commands such as `TxnFileCommand`, run admission on the converted write command so estimation matches the actual write shape.

### Estimated Keys

Add an admission-only helper:

```text
estimate_write_keys(cmd: &Command) -> u64
```

Recommended v1 mapping:

| Command kind | Estimated keys |
| --- | ---: |
| `Prewrite` / `PrewritePessimistic` | `mutations.len()` |
| `Commit` / `Rollback` | `keys.len()` |
| `AcquirePessimisticLock` / `AcquirePessimisticLockResumed` | `keys.len()` |
| `PessimisticRollback` | `keys.len()` |
| `PessimisticRollbackReadPhase` | read phase; it does not enter the hard-cap gate, and any generated write command is admitted when it re-enters the scheduler |
| `ResolveLockLite` | `resolve_keys.len()` |
| `ResolveLock` | if concrete resolve keys are available, `resolve_keys.len()`; for txn-file resolve, use txn-file visible key/lock count; otherwise fallback |
| `ResolveLockReadPhase` | read phase; it does not enter the hard-cap gate, and any generated write command is admitted when it re-enters the scheduler |
| `Cleanup` / `TxnHeartBeat` / `CheckTxnStatus` / `CheckSecondaryLocks` | `1`, unless the command is bypassed by the high-priority/system allowlist |
| `TxnFileCommand` | estimate after conversion; prefer visible key/lock count exposed by txn-file chunk/iterator metadata, otherwise `max(1, write_bytes / key-estimate-fallback-bytes)` |
| Raw batch put/delete | batch key count |
| Single-key raw/txn write | `1` |
| Range commands | visible key/range count, fallback `1` |
| Unknown write command | `max(1, write_bytes / key-estimate-fallback-bytes)` |

The helper must use saturating arithmetic. For foreground writes that consume scheduler/write resources, it should not return `0`.

The mapping must run after `Command` has finished txn-file conversion. If a read phase command later produces a write `NextCommand`, that write command runs hard-cap admission when it re-enters `schedule_command`.

### Actual Keys

TiKV cannot always get exact SQL row counts for every command kind. v1 reconciles keys with the same command-derived key count used during admission. If later command execution exposes a more accurate actual key/mutation count, or the SQL layer passes logical row counts to TiKV, that value can be used for reconciliation and command-kind estimator calibration. Unless SQL row counts are passed through, this dimension should be understood as keys/sec, not exact SQL row-rate.

## Configuration

```toml
[resource-control.write-admission]
max-admission-wait = "10ms"
active-keyspace-ttl = "60s"
max-queued-requests = 10000
max-queued-bytes = "512MiB"
max-queued-keys = 1000000
max-queued-requests-per-keyspace = 1000
max-queued-bytes-per-keyspace = "64MiB"
max-queued-keys-per-keyspace = 100000

[resource-control.write-admission.hard-cap]
enabled = false

# Store-local per-keyspace absolute limits.
max-bytes-per-sec = "50MiB"
# Must be set to a positive product value before enabling hard cap.
max-keys-per-sec = 0

refill-interval = "100ms"
byte-burst-seconds = 1.0
key-burst-seconds = 1.0

# Fallback for commands whose key count cannot be inferred exactly.
key-estimate-fallback-bytes = "1KiB"

mode = "enforce"  # "observe" | "enforce"
```

Validation:

- `max-bytes-per-sec >= 0`
- `max-keys-per-sec >= 0`
- queued request, byte, and key caps must be positive;
- if `hard-cap.enabled = true`, both `max-bytes-per-sec` and `max-keys-per-sec` must be positive;
- burst seconds must be positive;
- `refill-interval` must be positive;
- `key-estimate-fallback-bytes` must be positive;
- `mode` must be `observe` or `enforce`.

Hot update:

- threshold, burst, fallback, and mode changes should support hot update;
- mode changes follow the explicit transition rules in "Mode Transition Semantics", including draining queued requests outside the lifecycle lock when enforcement is turned off;
- reconfiguration increments the hard-cap config generation, but generation is not an independent capacity pool;
- v1 should update active keyspace bucket parameters in place and serialize admission, reconfiguration, permit reconcile/drop, and idle cleanup under the same lifecycle lock;
- new requests and old permits operate on the same active keyspace state. Lowering a cap must not create a new full-token bucket that lets new requests immediately consume a full new burst;
- in-place update preserves available tokens, inflight, pending, and debt, then clamps available tokens to the new capacity;
- idle state retires only after pending/inflight are both 0, debt is cleared, and the TTL expires.

### Configuration Ownership and Hot-Update Path

The runtime controller is owned by the storage txn scheduler. It needs access to `Command`, `SchedulerTaskCallback`, task slots, and scheduler shutdown lifecycle, so it should not live inside the read/CPU resource-control worker.

The config namespace may remain `[resource-control.write-admission]` because this is a resource-control policy. The implementation must explicitly bridge hot updates:

```text
resource_control::ConfigManager
  -> validate [resource-control.write-admission]
  -> publish typed ResourceEvent::UpdateWriteAdmission(...)
  -> storage scheduler subscriber
  -> Scheduler::update_write_admission_config(...)
```

The storage scheduler holds the controller and applies new config under the lifecycle lock. Write hard-cap does not reuse existing read/CPU token buckets; it only shares resource-control config publication and observability ownership.

## Observability

Metrics should expose low-cardinality aggregate signals by default, with optional Top-N keyspace detail.

Suggested metrics:

```text
tikv_write_hard_cap_admission_total{result,reason}
tikv_write_hard_cap_wait_duration_seconds{reason}
tikv_write_hard_cap_estimated_bytes_total
tikv_write_hard_cap_estimated_keys_total
tikv_write_hard_cap_actual_bytes_total
tikv_write_hard_cap_actual_keys_total
tikv_write_hard_cap_debt{dimension="bytes|keys"}
tikv_write_hard_cap_large_request_total{dimension="bytes|keys"}
tikv_write_hard_cap_large_request_cost{dimension="bytes|keys"}
tikv_write_hard_cap_overdraw_amount{dimension="bytes|keys"}
tikv_write_hard_cap_active_keyspaces
tikv_write_hard_cap_config_generation
```

Optional Top-N/debug metrics:

```text
tikv_write_hard_cap_keyspace_rate{keyspace_id,dimension="bytes|keys"}
tikv_write_hard_cap_keyspace_pending{keyspace_id,dimension="bytes|keys"}
tikv_write_hard_cap_keyspace_inflight{keyspace_id,dimension="bytes|keys"}
tikv_write_hard_cap_keyspace_tokens{keyspace_id,dimension="bytes|keys"}
```

For Essential or high-density deployments, full per-keyspace metrics should not be exported by default. Export Top-N plus `others`, or enable full keyspace labels only in debug mode.

The `reason` label is fixed as a complete v1 enum:

```text
write_hard_cap_bytes
write_hard_cap_keys
write_hard_cap_both
write_hard_cap_large_request_bytes
write_hard_cap_large_request_keys
write_hard_cap_large_request_both
write_hard_cap_queue_full
write_hard_cap_keyspace_queue_full
write_hard_cap_bypass
```

These reasons are metrics/log-only and do not change the client-visible `ServerIsBusy` reason.

Structured logs should include:

```text
keyspace_id
reason
estimated_write_bytes
estimated_write_keys
available_byte_tokens
available_key_tokens
max_bytes_per_sec
max_keys_per_sec
large_request_dimensions
overdraw_bytes
overdraw_keys
debt_bytes_after_admit
debt_keys_after_admit
wait_ms
deadline_remaining_ms
config_generation
```

Dashboards should include a visible large-request panel: rate/count of admitted large requests, max/P99 large-request cost compared with `max-bytes-per-sec` and `max-keys-per-sec`, current debt and estimated debt repayment time, and Top-N keyspaces producing large-request overdraw. This panel is required because large requests can intentionally exceed the configured per-second refill budget at execution time while still preserving the long-term hard cap through debt.

## Relationship With Existing Scheduler Protection

Existing scheduler hard protection remains active:

- global running write bytes;
- per-keyspace running write bytes;
- scheduler too-busy checks;
- recovery rejection and region/key validation.

The new hard-cap admission should run before `get_task_slot` / `new_task_context`. Queued admission requests therefore do not occupy task slots and do not inflate `running_write_bytes`.

The hard cap does not replace pending/inflight caps. Token buckets control long-term rate; pending and inflight caps control queue memory and admitted concurrency.

## Rollout Plan

### Phase 0: Observe Mode

- Implement the hard-cap admission controller and shadow buckets.
- Configure `hard-cap.enabled = true` and `mode = "observe"`.
- Do not queue or reject.
- Record would-wait, would-overdraw, large-request metrics, estimated bytes, estimated keys, and command-kind estimator quality.
- Calibrate `max-keys-per-sec` and key estimation against real workloads.

### Phase 1: Enforce Mode

- Enable `mode = "enforce"` with conservative caps.
- Verify that one keyspace on one TiKV node is capped over time by configured bytes/sec and keys/sec. Single large requests may exceed the per-second refill budget instantaneously, but they must create debt, block later admission for that keyspace, and appear in large-request metrics/logs.
- Verify fixed client-visible `SchedTooBusy` behavior plus metrics/log hard-cap reasons.
- Verify hot update for raising and lowering byte/key caps.

### Phase 2: Production Rollout

- Confirm default config and override sources separately for Essential and Premium.
- Keep metrics low-cardinality by default; enable Top-N/debug keyspace labels only when needed.
- Tune key estimator, large-request observability, and alert thresholds based on observe/enforce results.

## Test Plan

Unit tests:

1. Byte bucket enforces `max-bytes-per-sec` for one keyspace.
2. Key bucket enforces `max-keys-per-sec` independently from bytes.
3. A normal request passes only when both byte and key buckets have tokens.
4. A system-legal byte-heavy request larger than `max-bytes-per-sec` can be admitted from a full bucket, creates byte debt, and records large-request metrics/logs.
5. A system-legal key-heavy request larger than `max-keys-per-sec` can be admitted from a full bucket, creates key debt, and records large-request metrics/logs.
6. `permit.reconcile()` returns overestimated bytes/keys exactly once.
7. Underestimated bytes/keys create debt and do not block completion.
8. `permit.drop()` releases reservations exactly once.
9. Hot update lowering caps updates bucket parameters in place, preserves inflight/debt, clamps available tokens to the new capacity, and does not create a full-token new bucket.
10. Observe mode does not delay, reject, or mutate real tokens.
11. `TxnFileCommand` runs admission only after conversion; the pre-conversion command does not also charge hard-cap tokens.
12. Queued request timeout / shutdown / cancel release queued counters and execute callback exactly once.
13. Switching from enforce mode to observe/off drains queued requests, removes queued counters exactly once, creates no new permits for drained requests, and dispatches them outside the lifecycle lock.
14. Controller entrypoints return explicit actions and never execute callbacks or re-enter the scheduler while holding the lifecycle lock.
15. Normalized dominant cost charges byte-heavy requests by the byte dimension and key-heavy requests by the key dimension, using ceiling division.
16. Among ready heads, cumulative virtual time selects the next keyspace; a blocked minimum-virtual-time keyspace is skipped without blocking a ready peer.
17. When all non-empty keyspaces are token-blocked, dispatch returns their earliest bucket/deadline wake time.
18. An oversized request records its full `u128` virtual-time debt without a one-second lag clamp, and later dispatches repay that ordering debt.
19. New and reactivated keyspaces join the monotonic virtual-time floor and cannot gain unbounded catch-up priority after idling.
20. Per-keyspace `pending_queue` is FIFO; later smaller, higher-priority, or earlier-deadline requests from the same keyspace do not bypass the head request inside the hard-cap controller.
21. Every enforce-mode fast-path admission charges virtual time atomically with token reservation; hot rate updates and observe/enforce/off transitions preserve counters, debt, and permit reconciliation.
22. Scheduler ownership is registered before controller queue visibility; a concurrent config drain between `submit` returning Queued and the caller handling that result still consumes the command/callback exactly once, while immediate Admit/Reject return tracker/trace/callback ownership and leave no registry entry.

Integration tests:

1. One heavy-write keyspace is capped at `50MiB/s` on one store.
2. One small-key high-QPS keyspace is limited by keys/sec even when byte rate is low.
3. On the same store, one capped heavy keyspace cannot consume another keyspace's hard-cap tokens.
4. Queue timeout returns the existing `SchedTooBusy` / `ServerIsBusy`, while metrics/log reason is correct.
5. Admission wait does not hold latch or scheduler task slot.
6. Observe mode records would-throttle metrics without rejecting.
7. Hot update changes byte/key thresholds without restarting TiKV.
8. One keyspace flooding the hard-cap admission queue only rejects that keyspace, or new requests when the global queue is full; it does not block other ready keyspaces.
9. High-priority/system/internal write commands bypass hard cap and emit only bypass metrics.
10. With equal caps and mixed request costs, a keyspace issuing large byte-heavy requests advances farther in virtual time than a keyspace issuing small requests, so dispatch share is cost-aware instead of request-count round-robin.
11. With equal byte rates but different key counts, a key-heavy keyspace is charged by the key dimension and cannot dominate small-key tenants through request-count scheduling.
12. A large txn-file write, for example 200MiB under a 50MiB/s cap, is admitted when the keyspace is idle, creates debt, appears in large-request monitoring, and throttles subsequent writes from the same keyspace until debt is repaid.

Performance checks:

- hard cap disabled: no measurable scheduler write fast-path regression;
- hard cap observe mode: only low-cost estimation and shadow accounting are added;
- hard cap enforce mode but idle: O(1) active-state lookup and cheap token checks;
- hard cap enforce mode with many active keyspaces: the shared fairness rule scans the active-keyspace `HashMap`, while a bounded action batch keeps lifecycle lock hold time predictable;
- Essential density: active-keyspace admission state handles thousands of configured keyspaces, with resident state bounded by active keyspaces.

## Future Extensions

The following capabilities may reuse the same pre-latch admission checkpoint, but they are not part of the v1 hard-cap mechanism:

1. **Pressure-driven cost gate**: when WAL, memtable, L0, pending compaction, apply backlog, or other write-path pressure rises, a shared-capacity gate can dynamically reduce total admitted foreground write traffic. It should be an independent gate outside the hard cap and keep its own switch.
2. **LSM-aware dynamic capacity**: dynamically lower effective refill rates when physical safe write capacity is below the product hard cap.
3. **Cluster-level tenant write quota**: if global quota is needed, PD service_limit, TiKVGroup config, or a dedicated quota service should publish smooth per-store refill rates instead of treating store-local hard cap as global quota.
4. **More accurate key / actual write accounting**: if command execution can expose more accurate actual key/mutation counts, use them for estimator calibration and debt reconciliation; if exact SQL rows are needed later, the SQL layer should pass row counts explicitly.
5. **Large-request chunking or execution shaping**: large batches, `TxnFileCommand`, or import-like writes may later use recoverable chunking/re-admission or write-path shaping if instantaneous resource peaks need to be reduced. This is separate from v1 hard-cap admission debt.

Future extensions must preserve the core invariant: the scheduler write entry has one admission checkpoint. Multiple gates may share active-keyspace state, pending queues, and permit lifecycle, but they must not add a second independent admission queue later in the write path.

## Open Questions

1. Product needs accurate default `max-keys-per-sec` values for Essential and Premium. This design provides the mechanism but does not choose the business value.
2. Should per-keyspace overrides come from PD service_limit / TiKVGroup config, or is a uniform per-store cap enough for v1?
3. Should SQL row count be passed to TiKV to support exact SQL logical-row rate, or is the v1 key/mutation count as keys/s sufficient?
4. What default alert thresholds should large-request monitoring use for Essential and Premium?
