# Design: Remove Apply-Path `TxnChunkManager` Lookup for `TxnFileRef` (Issue #4752)

## Summary

Issue `#4752` is caused by live rfstore apply work calling `TxnChunkManagerCore::get()` from the synchronous apply path. `get()` blocks on a Tokio `RwLock` in `components/kvengine/src/txn_chunk_manager.rs`, so `Node::stop()` can hang while waiting for apply workers to quiesce.

Fix direction stays same as first draft:

- materialize `TxnFile` before paused entry resumes
- carry that `TxnFile` through local rfstore messages only
- attach it to `kvengine::WriteBatch`
- let `Engine::write_txn_file_ref()` consume attached `TxnFile` instead of looking it up again

Raft log encoding, protobuf payload, and persisted shard property format stay unchanged.

Main changes from first draft:

- online path always prepares, not only on chunk-cache miss
- prepared txn files are kept in log-index order and pruned by watermark
- stale prepared state and pending-file GC bookkeeping are cleaned on snapshot / restore paths
- fallback scope is documented correctly: recovery, native_br lock resolution, merged-engine replay, and direct kvengine callers still use fallback

## Current Behavior

### Online write path today

`TxnFile` already exists on scheduler side:

- `src/storage/txn/scheduler.rs::build_and_scheduler_txn_file_cmd`
- `src/storage/txn/commands/txn_file.rs::TxnFileCommand::try_from`

After proposal, live apply still falls back to `TxnFileRef` only:

```ascii
scheduler
  -> build TxnFileCommand(TxnFile)
  -> propose custom raft log carrying only TxnFileRef

rfstore preprocess
  -> merge TxnFileRef into ShardMeta
  -> maybe schedule PrepareTxnFile only when chunks missing

rfstore apply
  -> exec_txn_file_ref()
  -> WriteBatch property TXN_FILE_REF
  -> Engine::write()
  -> Engine::write_txn_file_ref()
  -> TxnChunkManager::load_txn_file_from_ref(..., is_prepared = true)
  -> TxnChunkManager::get()  // sync block_on(async lock)
```

Relevant code locations:

- `components/rfstore/src/store/peer.rs::preprocess_txn_file_ref`
- `components/rfstore/src/store/apply.rs::handle_prepare_txn_file`
- `components/rfstore/src/store/apply.rs::handle_resume_txn_file`
- `components/rfstore/src/store/apply.rs::exec_txn_file_ref`
- `components/kvengine/src/write.rs::Engine::write_txn_file_ref`
- `components/kvengine/src/txn_chunk_manager.rs::TxnChunkManager::load_txn_file_from_ref`
- `components/kvengine/src/txn_chunk_manager.rs::TxnChunkManager::get`

### Recovery / restore / replication paths today

These paths are different and must be kept correct:

- Offline recovery replay:
  - `components/rfstore/src/store/recover.rs::RecoverHandler::recover_with_apply_ctx`
  - pre-prepares txn chunks before replaying `TxnFileRef`
- Native BR lock resolution:
  - `components/native_br/src/lock.rs::LockResolver::apply`
  - calls `rfstore::store::apply_custom_log_in_recover`
  - does **not** pre-materialize `TxnFile` before `Engine::write()`
- Merged-engine replication replay:
  - `components/merged_engine/src/lib.rs::MergedEngine::sync_merged`
  - preprocess scene is `PreprocessScene::MergedEngine`
  - `PreprocessContext::kv()` is `None`, so no `ApplyMsg::PrepareTxnFile` is scheduled
  - replay therefore still reaches kvengine fallback
- Direct kvengine tests / manual callers:
  - build `WriteBatch` directly and rely on current fallback

The first draft only called out offline recovery. That was incomplete.

### Root cause

Two code paths together create shutdown stall:

1. `TxnChunkManager::prepare_txn_chunks()` holds per-chunk async write locks across DFS read / handoff.
2. Resumed synchronous apply later calls `TxnChunkManager::get()`, which does `block_on(entry.chunk_data.read())`.

Even though apply was already paused for chunk preparation, resumed apply still depends on async-lock-based manager state. That dependence is exact bug to remove from live rfstore apply.

## Goals

- Remove all live rfstore apply-path dependence on `TxnChunkManager::get()` / `load_txn_file_from_ref()`.
- Keep Raft log encoding, protobuf payload, and persisted shard property format unchanged.
- Keep the design localized and easy to reason about.
- Preserve existing txn-file semantics:
  - `ShardMeta::txn_file_locks`
  - `ShardData::lock_txn_files`
  - `TXN_FILE_REF` property persistence
  - write-CF memtable injection for committed txn files

## Non-goals

- Reworking `TxnChunkManager` lock primitives in this change.
- Changing scheduler-side txn-file flow.
- Removing all `block_on()` usage from non-apply code paths such as recovery.

## Proposed Design

### 1. Carry `TxnFile` in local rfstore messages

Change process-local message types only:

- `PeerMsg::PrepareTxnFileResult { entry_index, peer_id, txn_file: TxnFile }`
- `ApplyMsg::ResumeTxnFile { commit_index, txn_file: TxnFile }`

`TxnFile` is cheap to pass here because it is `Arc`-backed (`components/kvengine/src/table/txn_file.rs`).

No Raft payload change. No persisted format change.

### 2. Online preprocess always schedules prepare/resume

`components/rfstore/src/store/peer.rs::preprocess_txn_file_ref` must always enqueue `ApplyMsg::PrepareTxnFile` when `ctx.kv()` is available.

Current `all_chunks_exists()` fast path must be removed for live rfstore apply. Cache-hit decision is not enough anymore, because correctness requirement is now:

```ascii
if entry will run on live rfstore apply thread
  then exact TxnFile must already be attached before entry resumes
```

Keep current early return when `ctx.kv()` is `None`:

- `PreprocessScene::Restore`
- `PreprocessScene::MergedEngine`

Those callers continue using kvengine fallback.

### 3. Prepare worker materializes full `TxnFile`

`components/rfstore/src/store/apply.rs::handle_prepare_txn_file` keeps same pause/resume model, but worker now does both steps:

1. `prepare_txn_chunks(txn_file_ref.chunk_ids, encryption_key)`
2. `load_txn_file_from_ref(region_id, txn_file_ref.shard_ver, &txn_file_ref, true, encryption_key)`

Then send:

- `PeerMsg::PrepareTxnFileResult { entry_index, peer_id, txn_file }`

This keeps all `TxnChunkManager` work on dedicated worker pool, not on live apply thread.

### 4. Applier keeps prepared txn files in log-index order

Do **not** use exact-match `HashMap<u64, TxnFile>`.

Problem with exact-match map:

- normal consume works
- snapshot / restore can jump `applied_index`
- stale prepared entries `<= applied_index` must be dropped in bulk
- GC bookkeeping for those dropped entries must also be cleaned

Use small ordered queue instead:

- `prepared_txn_files: VecDeque<(u64 /* log index */, TxnFile)>`

Properties:

- queue is per-region and expected to stay small
- exact consume order is monotonic by Raft log index
- stale bulk-drop becomes simple: pop front while `idx <= watermark`
- out-of-order worker completion is still handled by inserting in sorted order

Insertion rule in `handle_resume_txn_file()`:

- insert `(commit_index, txn_file)` into deque at sorted position
- linear insert is acceptable because queue is tiny and txn-file path is specialized

Consume rule in `exec_custom_log(TxnFileRef)`:

- pop all prepared entries with `idx < ctx.exec_log_index` and drop them as stale
- pop entry with `idx == ctx.exec_log_index` and use it
- stop once front index is `> ctx.exec_log_index`

This matches actual invariant better than exact-key lookup.

### 5. Prune by watermark, not by full clear

Need helper on `Applier`, conceptually:

- `discard_prepared_txn_files_le(ctx, watermark)`

Behavior:

- pop and drop all prepared txn files with `log_index <= watermark`
- if shard still exists, call
  `Engine::cleanup_unapplied_pending_files(shard, watermark, PendingFileType::TxnFile)`

Why cleanup is required:

- `handle_prepare_txn_file()` already calls
  `Engine::track_unapplied_pending_files_txn_file(...)`
- if prepared txn file is skipped later, write path defer hook will never run for that index
- without explicit cleanup, `Shard::unapplied_pending_files` can retain stale chunk ids and keep txn-chunk GC blocked

This helper must be used in all watermark-jump paths:

- stale `ResumeTxnFile` (`applied_index >= commit_index`)
- snapshot apply result path after `apply_state` is updated from snapshot
- any full state reset path must discard all prepared txn files and pending-file bookkeeping with watermark `u64::MAX`
  - re-registration
  - unsafe destroy

### 6. Snapshot / restore handling

This is most important edge case missed by first draft.

When snapshot restore finishes, `apply_state.applied_index` can jump forward.
At that moment:

- prepared txn files with `log_index <= applied_index` are stale
- prepared txn files with `log_index > applied_index` may still be valid and must be kept

So snapshot path must **not** reset whole prepared queue.

Instead:

```ascii
apply snapshot / restore
  -> update apply_state from snapshot
  -> discard prepared_txn_files with idx <= applied_index
  -> keep prepared_txn_files with idx > applied_index
```

Relevant code path:

- `components/rfstore/src/store/apply.rs::apply_prepared_change_set`
- snapshot case already derives `RaftApplyState::from_snapshot(...)`

This same rule covers "restore snapshot" note in issue discussion.

### 7. `exec_txn_file_ref()` attaches prepared file only on real write path

Change `exec_custom_log()` / `exec_txn_file_ref()` flow to pass prepared file separately:

```ascii
exec_custom_log(TxnFileRef at index N)
  -> take prepared txn file for N from deque
  -> exec_txn_file_ref(..., prepared_txn_file)
```

Inside `exec_txn_file_ref()`:

- keep current duplicate / primary-key side-effect logic unchanged
- only if function is going to set `TXN_FILE_REF` property:
  - `wb.set_prepared_txn_file(prepared_txn_file)`
  - `wb.set_property(TXN_FILE_REF, ...)`

Why late attachment is better:

- duplicate / ignored entries already have early-return branches
- empty or ignored write should drop prepared file immediately
- next `WriteBatch` reuse stays obviously correct

### 8. `WriteBatch` gains attached prepared txn file

Add to `components/kvengine/src/write.rs`:

- `prepared_txn_file: Option<TxnFile>`

Required API:

- `reset()` clears it
- `set_prepared_txn_file(txn_file)`
- `take_prepared_txn_file() -> Option<TxnFile>`

No external interface change needed because `Engine::write()` already takes `&mut WriteBatch`.

### 9. Rebase attached `TxnFile` after final `SnapVersion` is known

This part in first draft was correct and must stay.

`Engine::update_write_batch_snap_version()` mutates serialized `TxnFileRef.version` just before apply. Attached in-memory `TxnFile` must be updated to same final view.

Current version rule:

- `TxnCtx::from_txn_file_ref()` uses `commit_ts` when `user_meta` exists
- otherwise uses `txn_file_ref.version`

So attached prepared file needs helper on `TxnFile`, for example:

- `clone_with_ref(&self, txn_file_ref: &TxnFileRef) -> Result<TxnFile>`

Behavior:

- rebuild `TxnCtx` from updated `TxnFileRef`
- reuse already-loaded `TxnChunk` handles
- preserve `TxnFileId { shard_id, shard_ver, start_ts }`

Cost stays small:

- one small vector clone of chunk handles
- no DFS read
- no row-level copy

### 10. `Engine::write()` consumes attached file first, fallback second

Change `Engine::write_txn_file_ref()` shape to:

- parse final `TxnFileRef` from property bytes
- if `WriteBatch.prepared_txn_file` is present:
  - rebase it from final `TxnFileRef`
  - use it directly
- else:
  - keep existing fallback through `TxnChunkManager::load_txn_file_from_ref()`

Resulting flow:

```ascii
online rfstore apply
  -> PrepareTxnFile worker builds TxnFile
  -> ResumeTxnFile carries TxnFile
  -> exec_txn_file_ref attaches TxnFile to WriteBatch
  -> Engine::write()
     -> update_write_batch_snap_version()
     -> write_txn_file_ref(..., prepared_txn_file.take())
     -> no TxnChunkManager lookup on live apply thread
```

### 11. Fallback scope after change

Fallback stays intentionally for these callers:

- `components/rfstore/src/store/recover.rs::RecoverHandler::recover_with_apply_ctx`
- `components/rfstore/src/store/recover.rs::apply_custom_log_in_recover`
- `components/native_br/src/lock.rs::LockResolver::apply`
- `components/merged_engine/src/lib.rs::MergedEngine::sync_merged`
- direct kvengine tests that build `WriteBatch` manually

So updated statement is:

- live **online rfstore apply** should not hit fallback anymore
- recovery / restore / replication side paths still may

That matches current repository structure.

## Detailed Flow After Change

### Online rfstore apply

```ascii
Raft preprocess
  -> merge TxnFileRef into ShardMeta
  -> enqueue ApplyMsg::PrepareTxnFile for every live TxnFileRef

Apply worker
  -> pause at log index N
  -> txn-chunk worker:
       prepare chunks
       build TxnFile from TxnFileRef
       track pending txn-file chunk ids for GC safety
       send PrepareTxnFileResult { N, peer_id, txn_file }

Raft worker / peer FSM
  -> convert to ResumeTxnFile { N, txn_file }

Apply worker
  -> if applied_index >= N: discard stale result and clean pending-file bookkeeping
  -> else insert prepared txn file into ordered deque
  -> unpause N
  -> apply log N
     -> pop prepared entries <= N
     -> exact N entry becomes attached WriteBatch.prepared_txn_file
     -> Engine::write()
        -> assign final SnapVersion to property + attached TxnFile
        -> write_txn_file_ref() consumes attached TxnFile
        -> cleanup pending txn-file bookkeeping <= N
```

### Snapshot / restore interaction

```ascii
prepared deque: [(91, ...), (94, ...), (101, ...)]
apply snapshot -> applied_index becomes 100

after prune:
  drop 91
  drop 94
  keep 101
```

This is reason ordered deque + watermark prune is needed.

## Correctness Notes

### No protocol or persistence change

- Raft log still carries only `TxnFileRef`
- `TXN_FILE_REF` property encoding stays unchanged
- `ShardMeta::txn_file_locks` behavior stays unchanged

### Live apply no longer blocks on `TxnChunkManager`

After change, online rfstore apply should no longer call:

- `TxnChunkManager::get()`
- `TxnChunkManager::load_txn_file_from_ref()`

Those remain only in fallback paths listed above.

### Duplicate / stale handling stays safe

- stale `PrepareTxnFileResult` still filtered by `peer_id`
- stale `ResumeTxnFile` still filtered by `applied_index >= commit_index`
- stale prepared deque entries are dropped by watermark prune
- duplicate `TxnFileRef` apply still follows current `exec_txn_file_ref()` behavior

Prepared `TxnFile` is process-local cache only. Dropping stale entries is safe.

### Pending-file GC bookkeeping stays correct

Prepared txn chunks are tracked before apply to prevent GC racing with paused apply.
That tracking must now be cleaned on both:

- normal successful write path
- stale / skipped paths

Without this, prepared-but-never-applied txn chunks can stay in
`Shard::unapplied_pending_files` and remain GC-protected forever.

### Versioning stays correct

Attached `TxnFile` must be rebased from final serialized `TxnFileRef`.

Implication:

- prewrite / heartbeat / check-txn-status lock files use final `SnapVersion`
- commit / rollback files still use `commit_ts` from `user_meta`

This preserves current `TxnCtx` invariant exactly.

## Code Touch Points

- `components/rfstore/src/store/msg.rs`
  - extend `PrepareTxnFileResult`
  - extend `ResumeTxnFile`
- `components/rfstore/src/store/peer.rs`
  - always enqueue `ApplyMsg::PrepareTxnFile` for online scene
  - keep merged-engine / restore behavior unchanged
  - update `build_prepared_msg_for_replication()` to pass through `TxnFile`
- `components/rfstore/src/store/peer_fsm.rs`
  - forward `TxnFile` from peer message to apply message
- `components/rfstore/src/store/apply.rs`
  - build `TxnFile` in `handle_prepare_txn_file`
  - store prepared txn files in ordered deque
  - prune prepared txn files by watermark
  - clean stale pending-file bookkeeping
  - clear all prepared txn-file state on re-registration / destroy
  - attach prepared txn file only on real `TxnFileRef` write path
- `components/kvengine/src/write.rs`
  - extend `WriteBatch`
  - rebase attached `TxnFile` in `update_write_batch_snap_version()`
  - consume attached `TxnFile` first in `write_txn_file_ref()`
- `components/kvengine/src/table/txn_file.rs`
  - add helper to rebuild `TxnFile` from updated `TxnFileRef` while reusing chunks

## Testing Plan

### Unit tests

1. Peer FSM forwarding
   - extend `components/rfstore/src/store/tests/test_peer_fsm.rs::test_on_prepared_txn_file`
   - verify `TxnFile` is forwarded into `ApplyMsg::ResumeTxnFile`

2. Online kvengine write uses attachment, not manager lookup
   - build prepared `TxnFile`
   - attach to `WriteBatch`
   - remove chunk from `TxnChunkManager`
   - verify `Engine::write()` still succeeds
   - file: `components/kvengine/src/tests/test_txn_file.rs`

3. Rebase after final `SnapVersion`
   - attach prewrite `TxnFile` with placeholder version
   - after `Engine::write()`, verify resulting lock txn file uses final applied `SnapVersion`

4. Ordered deque behavior
   - insert prepared txn files out of order
   - consume at exact index
   - verify lower stale entries are dropped, higher entries kept

5. Snapshot prune + pending-file cleanup
   - populate prepared deque and `unapplied_pending_files`
   - simulate snapshot apply that jumps `applied_index`
   - verify entries `<= applied_index` are dropped and GC bookkeeping cleared

6. Fallback coverage
   - keep direct `WriteBatch` test without attached `TxnFile`
   - keep / add recover-style test that still succeeds through fallback

### Integration / regression

1. Issue `#4752` reproduction
   - verify node shutdown no longer blocks behind apply waiting on `TxnChunkManager::get()`

2. Txn-file lifecycle
   - prewrite
   - heartbeat / check-txn-status lock update
   - commit
   - rollback

3. Snapshot / restore regression
   - ensure stale prepared txn files do not survive snapshot apply and do not keep GC bookkeeping pinned

## Alternatives Considered

### Keep exact-match `HashMap<u64, TxnFile>`

Works for happy-path consume, but weak for watermark pruning:

- needs extra scan / retain on snapshot jumps
- does not model ordered consumption naturally
- makes "drop all `<= log_index`" less explicit

Ordered deque matches actual access pattern better.

### Replace async locks in `TxnChunkManager`

Would address symptom, but keeps live apply coupled to chunk-manager internals and widens change scope to scheduler, recovery, and worker flows.

### Make `TxnChunkManager` APIs fully async and await in apply

Still leaves txn-file materialization inside live apply critical path. Preferred design keeps live apply consumptive only: when entry resumes, `TxnFile` is already ready.

## Final Recommendation

Implement local attachment path end-to-end for live online rfstore apply:

- `PrepareTxnFileResult(txn_file)`
- `ResumeTxnFile(txn_file)`
- ordered `Applier.prepared_txn_files`
- watermark-based prune and stale cleanup
- `WriteBatch.prepared_txn_file`
- `Engine::write_txn_file_ref(..., prepared_txn_file)`

Keep fallback for recovery / restore / replication side paths.

This keeps external formats stable, removes live apply dependence on `TxnChunkManager`, handles snapshot and stale-entry edge cases correctly, and avoids leaking pending txn-file GC bookkeeping.
