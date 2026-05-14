# Design: Remove Persisted Changefeed State from replication_worker

## Background

`replication_worker` provides a CDC-compatible event stream backed by a local `merged_engine` replay. It also fronts TiCDC OpenAPI requests under `/cdc/...` and manages GC safepoints so upstream GC does not advance beyond what active changefeeds can tolerate.

At a high level, changefeeds live in TiCDC, while `replication_worker` provides the capture-compatible endpoints and GC coordination:

```
                     (control plane: OpenAPI)
  operator/client  ------------------------------.
     (curl/SDK)                                   \
                                                  v
                                           replication_worker
                                          (HTTP /cdc/* router)
                                                  |
                                                  | forwards
                                                  v
                                             TiCDC (rep-cdc)
                                        (changefeed metadata)

                     (data plane: CDC event feed)
                                             TiCDC (rep-cdc)
                                                  |
                                                  | gRPC ChangeData
                                                  v
                                           replication_worker
                                         (merged_engine replay)
```

Two kinds of GC protection are involved:

1. **Per-changefeed start-ts protection**: during changefeed creation, `replication_worker` sets a short-lived PD *keyspace service safepoint* so the changefeed `start_ts` remains available while the changefeed initializes.
   - Code: `components/replication_worker/src/safepoint.rs:77` (`ensure_changefeed_start_ts_safety`)

2. **Keyspace-level ongoing protection**: a timer periodically queries TiCDC for changefeed checkpoints and updates the PD keyspace service safepoint to the minimal checkpoint-ts among GC-blocking changefeeds, extending the TTL continuously.
   - Code: `components/replication_worker/src/safepoint.rs:431` (`sync_all_changefeeds_from_ticdc`)

TiCDC OpenAPI v2 semantics used here:

- List changefeeds: `GET /api/v2/changefeeds` supports `state` query (`all|normal|stopped|error|failed|finished`). If omitted, TiCDC returns only `normal`, `stopped`, or `failed` by default.
  - Docs: TiCDC OpenAPI v2, “Query the replication task list” (`GET /api/v2/changefeeds`)
- Delete changefeed: `DELETE /api/v2/changefeeds/{changefeed_id}` is idempotent.
  - Docs: TiCDC OpenAPI v2, “Remove a replication task”

## Current Behavior (Persisted Changefeed State)

### Persisted state

Per-keyspace metadata is persisted in the `merged_engine` manifest as opaque bytes (`manifest.keyspace_states`). `replication_worker` serializes `KeyspaceStates` as JSON and stores it with `MergedEngine::set_keyspace_states`.

`KeyspaceStates` currently includes a persisted changefeed map:

- Code: `components/replication_worker/src/lib.rs:206`
- Field: `KeyspaceStates.feeds: HashMap<String, String>`
  - Key: `changefeed_id`
  - Value: original create-changefeed request JSON (string)

This persisted `feeds` map is used by:

1. **Create changefeed idempotency (worker-side)**
   - Code: `components/replication_worker/src/worker.rs:733`
   - On `CdcMsg::NewTask`, the worker inserts into `states.feeds` (Vacant) and persists to the manifest.
   - If the same `changefeed_id` is seen again (Occupied), it treats the request as a retry and reuses the persisted request body.

2. **Safepoint manager bootstrapping**
   - Code: `components/replication_worker/src/worker.rs:272`
   - The worker builds `KeyspaceChangefeeds::new(...)` from `KeyspaceStates.feeds.keys()` so the safepoint runner has an initial list of feeds to manage.
   - Code: `components/replication_worker/src/safepoint.rs:228`

3. **Keyspace removal guard**
   - Code: `components/replication_worker/src/worker.rs:2289`
   - `handle_remove_keyspace_service` rejects keyspace removal when `KeyspaceStates.feeds` is non-empty unless `force=true`.

### Why this is problematic

The code and maintainer guide already acknowledge an inconsistency risk between `replication_worker` local state and TiCDC:

- Keyspace removal warning and `force` workaround:
  - Code: `components/replication_worker/src/worker.rs:2286`
- Safepoint runner comment: TiCDC is the source of truth but `feeds` is used to reduce requests:
  - Code: `components/replication_worker/src/safepoint.rs:212`

Persisting `KeyspaceStates.feeds` causes additional production issues:

- **Dual sources of truth**: changefeed existence is persisted in `merged_engine` while TiCDC is the real owner of changefeeds.
- **Restart correctness depends on a local cache**: if the persisted feed list diverges from TiCDC (operator actions, partial failures, TiCDC restarts), safepoint management and keyspace removal checks can be wrong.
- **Complicated lifecycle coupling**: creating/removing a changefeed updates three systems (TiCDC, replication-worker manifest, safepoint manager) which increases the chance of partial updates.

## Goals and Non-Goals

### Goals

1. Remove persisted changefeed state from `merged_engine` manifest (`KeyspaceStates.feeds`).
2. Make TiCDC the single source of truth for changefeed existence.
3. Keep safepoint management correct and timely:
   - Start with a TiCDC sync when the safepoint runner starts.
   - Refresh TiCDC state when create/delete requests are processed.
4. Keep the keyspace removal safety check, but base it on TiCDC instead of local persisted state (retain `force`).

### Non-Goals

- Changing TiCDC behavior or API contracts.
- Making changefeed creation fully idempotent at the HTTP layer (TiCDC `POST /changefeeds` is not idempotent).
- Introducing a new persistent store for changefeed metadata.

## Proposed Design

### 1) Data model changes: stop persisting changefeeds

Change `KeyspaceStates` so it no longer persists changefeed information.

Implementation options (choose the simplest during implementation):

- **Option A (preferred)**: remove `feeds` from `KeyspaceStates` entirely.
  - Backward compatibility: old manifests that still contain `feeds` will deserialize with the field ignored (Serde default behavior, assuming no `deny_unknown_fields`).
- **Option B**: keep `feeds` as an in-memory field but mark it `#[serde(skip)]` so it is never serialized/deserialized.

After this change:

- `MergedEngine::set_keyspace_states` continues to persist keyspace service discovery fields (`pd_url`, `cdc_addr`, k8s sts names).
- Changefeed create/delete no longer mutates manifest state.

### 2) Safepoint manager: TiCDC-driven feed inventory

Safepoint management must no longer depend on a pre-seeded list from `KeyspaceStates.feeds`.

#### 2.1 Query completeness: always list `state=all`

Internal safepoint logic must not rely on TiCDC’s default list filtering (which omits some states). All internal checks should use:

```
GET /api/v2/changefeeds?state=all
```

This is required for correctness in two places:

- Safepoint updates must see all GC-blocking states (`normal`, `stopped`, `error`, `failed`).
- Keyspace removal must ensure *no* changefeeds exist (including `finished`).

Implementation detail:

- `KeyspaceStates.cdc_addr` is stored as an authority string (no scheme). Both the safepoint runner
  and the keyspace removal guard should build the request URI via
  `SecurityManager::build_uri(...)`.
- In the current code, the safepoint runner lists changefeeds via
  `components/replication_worker/src/safepoint.rs:get_changefeeds_from_ticdc`. This call site must
  append `?state=all` to avoid relying on TiCDC default filtering.

#### 2.2 Feed classification for GC safepoint

From TiCDC documentation (“Changefeed state transfer”):

- GC-blocking states: `normal`, `stopped`, `error`, `failed`.
- Non-blocking state: `finished`.

The TiCDC list response surface used by replication_worker is
`ReplicationTaskItem { id, state, checkpoint_tso, ... }`.
- Code: `components/replication_worker/src/ticdc_util.rs:60`

When consuming `state`:

- Treat `finished` as non-blocking for GC safepoint purposes.
- Treat any other known state as GC-blocking.
- Treat unknown/new states as GC-blocking (conservative) to avoid advancing GC past an
  unrecognized but still-active feed.

For safepoint calculation:

1. Fetch all changefeeds (`state=all`).
2. Filter out `finished` for safepoint purposes.
3. Validate `checkpoint_tso` before using it for safepoint math:
   - If any GC-blocking changefeed has `checkpoint_tso == 0`, treat the keyspace sync as
     incomplete and do not update or remove the existing keyspace safepoint for that keyspace.
     Rationale: setting safepoint to `0` would freeze GC, while removing safepoint without a valid
     checkpoint risks unsafe GC advancement.
4. Apply existing “expired” logic to the remaining GC-blocking set:
   - A changefeed is considered expired when `now - checkpoint_tso > gc_ttl`.
5. If there are any non-expired, GC-blocking changefeeds:
   - Update keyspace service safepoint to `min(checkpoint_tso)` and extend TTL.
6. If there are no GC-blocking changefeeds (empty after filtering):
   - Remove the keyspace safepoint (`remove_keyspace_service_safe_point`).
   - Note: the current implementation only removes safepoints when all known feeds are marked
     expired, and does not remove on an empty list. The empty-list removal must be implemented to
     ensure safepoints are released after all changefeeds are deleted.
     - Current code location: `components/replication_worker/src/safepoint.rs:551`
7. If there are GC-blocking changefeeds but all of them are expired:
   - Keep the existing behavior for expired feeds:
     - Set replication-PD GC safepoint (`update_service_safe_point` with service id `gc_worker`) to
       `max(expired.checkpoint_tso)`.
       - Code: `components/replication_worker/src/safepoint.rs:update_rep_pd_gc_safepoint`
     - Remove the keyspace service safepoint so GC is not held back by an expired feed.

This keeps GC aligned with active replication, releases safepoints promptly when no feeds exist, and
avoids holding GC back due to finished or expired changefeeds.

Safety rule: only remove a keyspace safepoint when the TiCDC list request succeeded. On
timeout/unreachable/parse failure, keep the existing safepoint unchanged.

#### 2.3 Startup behavior: initial sync

At safepoint runner start, perform an immediate TiCDC sync (instead of waiting for the first timer tick).

Two minimal patterns are acceptable:

- Schedule an explicit `SyncAllKeyspaces` task immediately after `ServiceSafepointManager::new`.
- Or invoke a one-shot sync in runner initialization (non-blocking preferred).

Implementation note: the current runner only calls sync from `RunnableWithTimer::on_timeout`.
- Code: `components/replication_worker/src/safepoint.rs:745`
Without an explicit initial sync, safepoints may remain stale for up to one
`sync_safepoint_interval` after restart.

#### 2.4 Refresh on changefeed create/delete

Replace worker-driven “add/remove changefeed” bookkeeping with TiCDC refresh triggers:

- When `replication_worker` processes `CdcMsg::NewTask` (create), trigger a refresh of that keyspace’s changefeed list.
- When it processes `CdcMsg::RemoveTask` (delete), trigger a refresh of that keyspace’s changefeed list.

The refresh trigger is intentionally best-effort; periodic sync remains the eventual consistency fallback.

Implementation detail: prefer a per-keyspace refresh task over reintroducing a local changefeed cache.
One minimal approach is to extend `ServiceSafepointTask` with:

- `SyncAllKeyspaces`
- `SyncKeyspace { keyspace_id }`

and coalesce repeated `SyncKeyspace` tasks per keyspace (optional).

### 3) Worker changes

#### 3.1 Create changefeed: remove persisted retry body

Current behavior stores `changefeed_id -> request_body` and reuses it on retries.

New behavior:

1. Keep existing start-ts validation/update logic (`handle_start_ts`).
2. Keep `ensure_changefeed_start_ts_safety` call.
3. Do **not** write anything into keyspace persisted state.
4. Dispatch the request to TiCDC as today.
5. Trigger a safepoint-manager refresh for the keyspace (best-effort).

Implementation note: to make the refresh more likely to observe the new feed, schedule the refresh
after the TiCDC `POST /api/v2/changefeeds` request completes (including the
`CDC:ErrChangeFeedAlreadyExists` case), rather than immediately before dispatch.

This removes changefeed persistence while keeping the safety guarantees.

#### 3.2 Remove changefeed: remove local deletion bookkeeping

Current behavior deletes in TiCDC (scheduler) and then removes from `KeyspaceStates.feeds` (worker) and persists.

New behavior:

- Keep the scheduler flow that forwards the delete request to TiCDC.
- Change `CdcMsg::RemoveTask` handling to:
   - Trigger a keyspace refresh in the safepoint manager.
   - Avoid mutating/persisting keyspace states.

Because the scheduler sends the TiCDC `DELETE` request before emitting `CdcMsg::RemoveTask`, this
refresh will usually observe the post-delete state.

#### 3.3 Remove keyspace: verify emptiness via TiCDC, keep `force`

Replace the local `KeyspaceStates.feeds` check with a TiCDC-based check.

Definition: “no changefeed” means the TiCDC list result is empty when queried with `state=all`.

Flow:

1. Query TiCDC for the keyspace (`GET /api/v2/changefeeds?state=all`).
2. If the list is non-empty:
   - If `force=false`, reject keyspace removal.
   - If `force=true`, proceed (and log that the removal is forced).
3. Proceed with existing removal logic:
   - unregister safepoint manager keyspace (`sp_mgr.remove_keyspace(keyspace_id)`)
   - remove local region delegates/state and remove keyspace from `merged_engine`.

Implementation note: the TiCDC query should be bounded by the existing safepoint sync timeout (`SafepointConfig.sync_ticdc_timeout`) to avoid stalling the worker indefinitely.

Error-handling details:

- If `force=false` and the TiCDC list query fails (timeout/unreachable/parse error), reject keyspace
  removal. This prevents removing local state while leaving remote changefeeds in an unknown state.
- If `force=true` and the TiCDC list query fails, proceed but log that the TiCDC check could not be
  performed.
- When rejecting due to a non-empty list, include a short summary in logs and in the returned error
  message (e.g. up to N feed IDs and their `state`) to make operational debugging actionable.

### 4) Compatibility and rollout

#### Manifest compatibility

- Old manifests may contain a serialized `feeds` field.
- After removal, deserialization should ignore it.
- On the next keyspace state persist event (e.g. add keyspace / k8s address overwrite), the manifest will be rewritten without `feeds`.

#### Behavioral compatibility

- External APIs remain the same (`/cdc/api/v2/changefeeds`, `/cdc/keyspace`).
- Changefeed create retry behavior changes only in that request bodies are no longer cached/forced to match the first attempt.
- Keyspace removal becomes more reliable (TiCDC-based) and reduces the need for `force` in the steady state.

## Operational Considerations

### Failure handling

- If TiCDC list queries fail (timeout/unreachable), safepoint refresh should log and keep the previous safepoint value (or leave it unchanged). It should not remove safepoints based on incomplete information.
- Keyspace removal should fail fast when `force=false` and TiCDC cannot be queried; `force=true` preserves the existing escape hatch.

### Load control

- Refresh triggers should be deduplicated per keyspace (optional). `ServiceSafepointRunner` processes
  scheduled tasks serially, but runs network IO on the tokio runtime; redundant refresh tasks are
  mostly wasted work rather than correctness risk.
- Periodic sync remains the primary mechanism and should continue to use `sync_safepoint_interval` and `sync_ticdc_timeout`.

## Acceptance Criteria

This change is considered complete when all conditions hold:

1. `KeyspaceStates` persisted data no longer contains changefeed information.
2. `ServiceSafepointManager` can fully reconstruct safepoint behavior after restart using only TiCDC queries.
3. Creating and deleting changefeeds no longer mutates `merged_engine` manifest.
4. Keyspace removal rejects non-empty TiCDC changefeed lists when `force=false`, and allows it when `force=true`.
5. Existing integration coverage (`tests/random/test_replication.rs`) continues to pass after implementation.
