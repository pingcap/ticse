# Design: Fix issue 4776 — prevent keyspace restore from producing empty snapshots

## Summary

Issue 4776 is a correctness bug in the **native BR keyspace restore-from-backup pipeline**: under some backups, restore produces **empty `restore_shard` snapshots** (no SST files), and applying those snapshots on the target cluster **wipes the keyspace**.

The immediate trigger is replaying a committed `restore_shard` raft entry during *backup-side preprocessing*, which incorrectly advances `ShardMeta.data_sequence` to the entry index and suppresses later recovery/flush steps that are required to materialize data into SSTs.

This design introduces an explicit `PreprocessScene` in `rfstore` and uses it to:

- **Reject preprocessing of `restore_shard`** during *keyspace restore-from-backup backup-side preprocessing* (`components/native_br/src/restore_keyspace.rs::BackupCluster::preprocess_shard`), returning a **dedicated error**.
- **Propagate that error** to `native_br::restore_keyspace`, and **retry** with another backup in `tests/random/test_native_br.rs`.
- **Allow preprocessing of `restore_shard`** in merged-engine replication (`components/merged_engine/src/lib.rs::MergedEngine::sync_merged`) and in online raftstore preprocessing, preserving existing behavior.

An RCA with detailed log pointers exists at `target/rca.md`. This design doc is self-contained and does not require it.

---

## Background

### What “keyspace restore-from-backup” does

The native BR keyspace restore pipeline (`components/native_br/src/restore_keyspace.rs::restore_keyspace`) reconstructs a keyspace from backup data and then restores it to the target keyspace by sending `restore_shard` snapshots to TiKV stores.

At a high level (simplified):

```
Backup (rfengine WAL + shard meta)
  |
  v
BackupCluster::new()
  - load_shards()
    - (may) preprocess raft logs to advance metadata
  - setup_kv_engine()
  - resolve locks
  - flush shards (must create SSTs)
  - truncate_ts (PITR)
  - gather_all_tables() (collect SSTs from ShardMeta.files)
  - generate_snapshots() -> restore_shard ChangeSets
  |
  v
restore_snapshots() -> store-side apply_restore_shard()
```

Two important properties:

1. `gather_all_tables()` only includes data represented by **SST files recorded in `ShardMeta.files`**. It does not encode “data only in raft/WAL/memtables”.
2. Therefore, the pipeline must ensure shards that contain relevant data are **recovered and flushed** so that SSTs exist and are discoverable via `ShardMeta.files`.

### What `restore_shard` means in normal online operation

`restore_shard` is an engine-meta change set used to replace a shard with a new snapshot:

- Server-side apply path: `components/kvengine/src/apply.rs::apply_restore_shard`
  - Builds a new `Shard` and populates snapshot tables via `create_snapshot_tables(...)`.
  - Sets `write_sequence` to the committed log index (`cs.sequence`).
- Meta apply path: `components/kvengine/src/meta.rs::ShardMeta::apply_restore_shard`
  - Rebuilds meta from the change set and sets `data_sequence = cs.sequence`.

In the online case, advancing `data_sequence`/`write_sequence` is correct because the snapshot tables are actually created locally.

---

## Problem

In the **backup-side preprocessing** stage of keyspace restore, we replay committed raft entries to update metadata and drive later recovery/flush.

Today, preprocessing also handles `restore_shard` change sets by calling:

- `components/rfstore/src/store/peer.rs::PreprocessRef::preprocess_change_set` →
  `preprocess_restore_shard(...)` (which sets `snap.data_sequence = entry.index`) and then
  `ShardMeta::apply_change_set(&cs)`, which for restore_shard ends up at
  `components/kvengine/src/meta.rs::ShardMeta::apply_restore_shard` (sets `data_sequence = cs.sequence`).

However, during **keyspace restore-from-backup**, preprocessing does **not** create snapshot tables for `restore_shard`. It only updates rfengine state and `ShardMeta`.

This breaks a key invariant:

> After preprocessing, `ShardMeta.data_sequence` may advance as if the shard has durable data up to that index, but the corresponding data is not materialized into SSTs in the backup-side KV engine.

### Failure mechanism (condensed)

```
preprocess (replay restore_shard)          recovery / flush / snapshot gen
----------------------------------        --------------------------------
apply_restore_shard in meta:
  data_sequence := entry.index   --->  recovery uses [applied+1, preprocessed+1)
                                        applied == preprocessed -> replays nothing
need_flush computed from
  last_index > data_sequence?    --->  need_flush becomes false -> no flush
                                        gather_all_tables sees no SSTs
                                        generate empty restore_shard snapshots
                                        applying empty snapshots wipes keyspace
```

Relevant code paths (current behavior):

- Backup-side preprocessing range and progress persistence:
  - `components/native_br/src/restore_keyspace.rs::PeerPreprocessor::new` sets `preprocessed_index = shard.meta.data_sequence`.
  - `components/native_br/src/restore_keyspace.rs::BackupCluster::preprocess_shard` replays `[preprocessed_index+1, commit+1)` and then persists `raft_state.last_preprocessed_index = preprocessed_index`.
- Flush decision:
  - `components/native_br/src/restore_keyspace.rs::create_backup_shard` computes `need_flush` from `raft_last_index > meta.snapshot.data_sequence` (plus the initial-flush case when `meta.has_parent()`).
  - `components/native_br/src/restore_keyspace.rs::BackupCluster::flush_shards` flushes only `shards_need_flush`.
- Recovery replay bounds:
  - `components/rfstore/src/store/recover.rs::RecoverHandler::recover_with_apply_ctx` replays raft entries in `[shard.get_write_sequence()+1, raft_state.last_preprocessed_index+1)`.

A concrete reproduction and an extended log timeline are available in `target/rca.md` (optional).

---

## Goals / non-goals

### Goals

- Prevent native BR keyspace restore from producing **empty snapshots** due to preprocessing `restore_shard` in a context where snapshot tables are not created.
- Make the behavior explicit and testable by encoding “what scene are we preprocessing for?”.
- Keep changes small, localized, and safe: prefer a conservative guardrail over a large semantic rework.
- Preserve existing behavior for:
  - Online raftstore preprocessing.
  - Merged-engine replication (`sync_merged`) which may need to preprocess `restore_shard`.

### Non-goals

- Fully supporting keyspace restore from backups that contain committed-but-unmaterialized `restore_shard` entries.
- Redesigning recovery/flush bounds, or extending snapshot generation to include non-SST state (e.g. txn-file refs).
- Changing `restore_shard` semantics in TiKV online apply paths.

---

## Proposed solution

### 1) Make preprocessing “scene” explicit

Add an explicit `scene` to `PreprocessContext` so preprocessing policy is decided by the caller explicitly (rather than being inferred indirectly). The `scene` also carries the handles available in that mode (kvengine, router):

- Location: `components/rfstore/src/store/peer.rs::PreprocessContext`

Proposed API:

```rust
pub enum PreprocessScene<'a> {
    /// Normal online preprocessing in raftstore.
    Online {
        kv: &'a kvengine::Engine,
        router: &'a RaftRouter,
    },
    /// Offline preprocessing / replay of committed raft entries (native BR restore
    /// preprocessing, merged-engine replication, etc).
    OfflineReplay {
        router: Option<&'a RaftRouter>,
        /// When true, preprocessing `restore_shard` is rejected with a dedicated
        /// error to avoid producing empty restore snapshots in native BR restore.
        reject_restore_shard: bool,
    },
}

pub struct PreprocessContext<'a> {
    // existing fields ...
    pub scene: PreprocessScene<'a>,
}
```

Rationale:

- Offline flows reuse rfstore preprocessing, but they have different safety requirements. For this issue, we need “offline replay, but reject restore_shard in native BR restore preprocessing” while keeping merged-engine behavior unchanged.
- Encoding this as `OfflineReplay { reject_restore_shard: bool }` keeps the API compact while still making the policy decision explicit and testable.

Scene assignment (call sites):

- `components/rfstore/src/store/peer.rs::PreprocessContext::from_raft_context` → `PreprocessScene::Online { kv: .., router: .. }`
- `components/native_br/src/restore_keyspace.rs::BackupCluster::preprocess_shard` → `PreprocessScene::OfflineReplay { router: None, reject_restore_shard: true }`
- `components/merged_engine/src/lib.rs::MergedEngine::sync_merged` → `PreprocessScene::OfflineReplay { router: Some(..), reject_restore_shard: false }`
- `components/merged_engine/src/preprocessor.rs::RecoverTxnFileLocksContext::as_ref` → `PreprocessScene::OfflineReplay { router: None, reject_restore_shard: false }`

In this fix, `scene` is used only to gate preprocessing of `restore_shard` (see next section). All other preprocessing behavior remains unchanged.

### 2) Reject preprocessing `restore_shard` in keyspace restore-from-backup

Add a gate in `rfstore` preprocessing:

- Location: `components/rfstore/src/store/peer.rs::PreprocessRef::preprocess_change_set`

Behavior:

- If the change set has `restore_shard` **and** `ctx.scene` is
  `PreprocessScene::OfflineReplay { reject_restore_shard: true, .. }`, return
  `PreprocessResult::Rejected` with a **dedicated error**.
- The rejection must happen **before** calling `preprocess_restore_shard(...)`, `ShardMeta::apply_change_set(...)`, or writing any `peer_state`/`engine_meta` keys into `ctx.raft_wb`.

Notes on correctness:

- `PreprocessRef::preprocess_committed_entry` updates `*preprocessed_index = entry.index` before calling into `preprocess_change_set`. Therefore, native BR must treat this rejection as **fatal** and must not persist `last_preprocessed_index` or apply `ctx.raft_wb` (see next section). Otherwise it would persist progress past an entry that was intentionally not applied.
- Performance: this adds a single `if` in `preprocess_change_set` (only executed for engine-meta logs). No additional allocations occur on the success path; the error value is only constructed in the rejection case.

Dedicated error (rfstore layer):

- Location: `components/rfstore/src/errors.rs::Error`
- New variant (name illustrative):
  - `Error::PreprocessRestoreShardRejected { region_id: u64, log_index: u64, log_term: u64 }`

This is intentionally conservative: keyspace restore-from-backup cannot safely “half-apply” a `restore_shard` entry (advancing sequences without building snapshot tables). Failing fast avoids silent data loss.

### 3) Propagate the error to `native_br::restore_keyspace`

Update backup-side preprocessing to treat this dedicated error as fatal and return it to the caller:

- Location: `components/native_br/src/restore_keyspace.rs::BackupCluster::preprocess_shard`
  - Construct preprocessing context with `scene = PreprocessScene::OfflineReplay { router: None, reject_restore_shard: true }`.
  - When iterating entries:
    - If preprocessing returns `PreprocessResult::Rejected` with the dedicated rfstore error, stop and return a **dedicated native_br error**.
    - Do not continue iterating entries.
  - On this error path, do **not**:
    - Set `raft_state.last_preprocessed_index`.
    - Call `preprocess_ref.write_raft_state(&mut ctx)`.
    - Apply `ctx.raft_wb` into the backup-side `RfEngine`.
  This avoids persisting a partially-preprocessed view (or persisting a `last_preprocessed_index` that includes an entry that was rejected).

Dedicated error (native_br layer):

- Location: `components/native_br/src/error.rs::Error`
- New variant (name illustrative):
  - `Error::PreprocessRestoreShardRejected { keyspace_id: u32, region_id: u64, log_index: u64, log_term: u64 }`

This error indicates “this backup is not safe to restore keyspace from; choose another backup”, not “retry the same operation”.

### 4) Retry in the random native BR test

Treat the new native_br error as retriable in the random test harness:

- Location: `tests/random/test_native_br.rs::spawn_restore_keyspace`
- On `Err(Error::PreprocessRestoreShardRejected { .. })`:
  - Log a warning and `continue 'next_restore` (pick another backup).

This matches existing retry patterns for “bad/empty/broken backup” (e.g. `BackupEmptyForKeyspace`, `WalChunkIntegrityError`).

### 5) Keep merged-engine behavior: allow preprocessing `restore_shard`

Merged-engine replication uses raftstore preprocessing logic to interpret committed entries while syncing.

Update its preprocessing context creation to:

- Location: `components/merged_engine/src/lib.rs::MergedEngine::sync_merged`
- Use `scene = PreprocessScene::OfflineReplay { router: Some(..), reject_restore_shard: false }`.

This preserves the current merged-engine behavior: offline replay continues to preprocess `restore_shard` during `sync_merged` (it uses `reject_restore_shard: false`).

---

## Why this fixes the bug

For keyspace restore-from-backup, the unsafe sequence is:

1. Preprocessing applies `restore_shard`, advancing `data_sequence` without creating the snapshot tables.
2. Recovery/flush is suppressed, so no SSTs exist.
3. Snapshot generation is empty and wipes data on apply.

By rejecting `restore_shard` preprocessing in this scene, the pipeline never reaches the “empty snapshot” state. Instead, it fails fast with an explicit error that the caller/test harness can handle by selecting another backup.

This is strictly safer than continuing with partial/inconsistent preprocessing and risking silent data loss.

---

## Testing plan

1. Update random test harness retry logic:
   - `tests/random/test_native_br.rs::spawn_restore_keyspace` handles the new error and retries on a different backup.
2. Add targeted unit tests (recommended):
   - In `rfstore`, a small test that feeds a `restore_shard` change set into `preprocess_change_set` and asserts:
     - `scene = PreprocessScene::Online { .. }` → allowed.
     - `scene = PreprocessScene::OfflineReplay { reject_restore_shard: false, .. }` → allowed.
     - `scene = PreprocessScene::OfflineReplay { reject_restore_shard: true, .. }` → rejected with the dedicated error.
3. Optional regression test:
   - Construct a minimal backup fixture containing a committed `restore_shard` in the preprocessing range and assert keyspace restore returns the dedicated error instead of producing empty snapshots.

---

## Observability / operational considerations

- Log at `warn` level when rejecting preprocessing of `restore_shard` in keyspace restore, including:
  - keyspace id, region id, log index, and backup name (at native_br layer).
- Add a counter metric (optional but recommended):
  - `native_br_restore_preprocess_restore_shard_rejected_total`
  - This helps detect how often backups fall into this unsupported/unsafe category.

---

## Compatibility and risk assessment

- **Behavior change**: keyspace restore-from-backup may now fail on certain backups that contain `restore_shard` entries requiring preprocessing.
  - This is an explicit tradeoff: failing fast is preferred over restoring incorrect/empty data.
  - The error message should direct operators/tests to “retry with another backup (typically older)”.
- **Merged-engine safety**: merged-engine uses `scene = PreprocessScene::OfflineReplay { reject_restore_shard: false, .. }` to preserve current behavior and avoid unintentionally blocking `restore_shard` preprocessing.
- **Online raftstore safety**: online preprocessing uses `scene = PreprocessScene::Online { .. }`, so behavior is unchanged.

---

## Alternatives considered

1. **Support `restore_shard` in keyspace restore preprocessing** by also materializing snapshot tables during preprocessing.
   - Requires plumbing snapshot file availability and applying snapshot-table creation on the backup side.
   - Higher complexity and risk; not aligned with “minimal safe fix”.
2. **Change recovery/flush bounds** to be robust against `data_sequence` being advanced by meta-only operations.
   - Would require revisiting invariants in `RecoverHandler` and `need_flush` computation (`create_backup_shard`).
   - Risky and easy to get wrong; likely broader than issue 4776.
3. **Adjust `preprocess_committed_entry` to not advance `preprocessed_index` on rejection**.
   - Helps some cases, but does not solve the fundamental mismatch that `restore_shard` in this scene cannot be applied safely.
