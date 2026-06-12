# Design: Support Txn File in Internal CDC Component

## 1. Background

### 1.1 File Based Transaction (Txn File)

File Based Transaction is a feature that pre-builds all data of a transaction as one or more **txn chunks** stored in DFS. Instead of writing row-by-row through the normal Percolator data path, clients upload txn chunks to DFS and submit chunk references in the prewrite request. This reduces write amplification and apply overhead for large transactions.

The core data structure is `TxnFileRef`. It carries the transaction start timestamp, chunk IDs, lock value prefix, user meta, shard version, and key bounds. During raft apply, `TxnFileRef` is processed as `CustomRaftLogType::TxnFileRef`. The apply path attaches the prepared in-memory `TxnFile` to the `WriteBatch` when available, stores the serialized `TxnFileRef` in the `TXN_FILE_REF` write-batch property, and lets kvengine update `ShardData::lock_txn_files` and committed memtable data.

Key references:

- Feature doc: `doc/features/txn_file.md`
- Protobuf: `components/kvenginepb/src/changeset.proto` (`TxnFileRef`, `TxnFileRefs`)
- Request conversion: `components/cloud_server/src/raftkv.rs` (`modifies_to_requests`)
- Apply path: `components/rfstore/src/store/apply.rs` (`exec_txn_file_ref`, `exec_custom_log`, `wb_to_requests`)
- Write path: `components/kvengine/src/write.rs` (`write_txn_file_ref`)
- Lock metadata: `components/kvengine/src/util.rs` (`TxnFileRefExt`, `TxnFileLocks`)
- Lock visibility during reads: `components/kvengine/src/read.rs` (`SnapAccess::new_table_iterator`)

### 1.2 Internal CDC Component

The internal CDC component (`components/cdc/`) observes raft apply output through the raftstore coprocessor command-observer path and streams row events to downstream TiCDC clients. The current pipeline is:

```text
Raft apply
  -> wb_to_requests(wb)
  -> CmdBatch
  -> CoprocessorHost::on_flush_applied_cmd_batch
  -> CdcObserver::on_flush_applied_cmd_batch
  -> Task::MultiBatch
  -> Endpoint
  -> Delegate::on_batch
  -> Delegate::sink_data / sink_txn_put
  -> EventRow -> Downstream::sink_event -> gRPC
```

Key structures:

- `CdcObserver`: a `CmdObserver`, `RoleObserver`, and `RegionChangeObserver`; it is the only internal CDC observer today.
- `Delegate`: per-region CDC state, including `lock_tracker` (`Key -> MiniLock`) for resolved-ts.
- `Downstream`: per-subscription state, including `lock_heap` (`start_ts -> count`) for resolved-ts advancement.
- `Initializer`: performs incremental scan and lock bootstrap for new subscriptions.

The existing `CdcObserver::new` comment in `components/cdc/src/observer.rs` explicitly requires a FIFO scheduler because internal CDC events are strongly ordered. This ordering requirement is the main constraint for txn-file CDC support.

### 1.3 Current Txn-File Apply Behavior

Txn-file requests are not encoded as normal row modifications. In `components/cloud_server/src/raftkv.rs`, `modifies_to_requests` checks `WriteData.txn_file`; when it is present, it emits a custom request with `builder.set_txn_file(&txn_file.txn_file_ref)` and returns immediately.

During apply, `components/rfstore/src/store/apply.rs` handles `CustomRaftLogType::TxnFileRef` as follows:

1. `exec_custom_log` calls `self.take_prepared_txn_file(log_index)` and then `exec_txn_file_ref`.
2. `exec_txn_file_ref` may write primary-key transaction-status metadata into `EXTRA_CF` for commit or rollback visibility.
3. `exec_txn_file_ref` serializes the `TxnFileRef` into a `TxnFileRefs` property and stores it in `TXN_FILE_REF` on the write batch.
4. If a prepared `TxnFile` is available, it is attached to the write batch with `wb.set_prepared_txn_file(txn_file)`.
5. `ctx.engine.write(wb, ...)` calls `kvengine::Engine::write_txn_file_ref`.
6. `write_txn_file_ref` consumes the prepared txn file or loads it from `TxnChunkManager`, merges live locks into `ShardData::lock_txn_files`, removes them on commit/rollback, and adds committed txn-file data to the writable memtable.
7. `kvengine::Engine::write` restores `wb.properties` after applying properties, so `TXN_FILE_REF` is still visible to code that runs after `engine.write`.

Txn-file locks are not normal `LOCK_CF` puts. They are stored in `ShardData::lock_txn_files` and exposed to lock scans by the `LOCK_CF` iterator. In `components/kvengine/src/read.rs`, `SnapAccess::new_table_iterator` prepends `TxnFileIterator` sources when scanning `LOCK_CF`, so `CloudReader::scan_locks_from_storage` can see live txn-file locks during CDC initialization.

### 1.4 Problem

Internal CDC does not currently interpret `TXN_FILE_REF`. This creates three correctness gaps:

1. **Committed txn-file rows are not emitted.** `wb_to_requests` only converts standard CF entries (`WRITE_CF`, `LOCK_CF`, `EXTRA_CF`) into raft command requests. The committed row payload is in the txn file represented by `TXN_FILE_REF`, not in ordinary write-batch entries. Therefore no committed row events are produced for downstream CDC.

2. **New txn-file locks after initialization are not tracked.** Initializer lock scans can see txn-file locks because `LOCK_CF` iteration merges `ShardData::lock_txn_files`, but new txn-file prewrites after initialization do not appear as `LOCK_CF` puts in `CmdBatch`. Without explicit handling, `Delegate::push_lock` is never called for those locks.

3. **Txn-file locks are not untracked on commit or rollback.** For a txn-file commit or rollback, ordinary `CmdBatch` entries do not contain per-key commit/rollback records for all keys in the file. Without explicit handling, `Delegate::pop_lock` is never called for txn-file keys, so resolved-ts can remain blocked indefinitely or lock-heap counts can become inconsistent.

The existing `EXTRA_CF` conversion does not solve this. `wb_to_requests` converts `EXTRA_CF` primary transaction-status entries into synthetic `WRITE_CF` requests. For commit status, the synthetic write uses `WriteType::Lock`; `components/cdc/src/delegate.rs::decode_write` intentionally skips `WriteType::Lock`, so this synthetic request does not produce row events and does not pop locks.

### 1.5 Detailed Root Cause of #5353

The panic `lock_count_modify should never be negative` in `components/cdc/src/delegate.rs` is caused by CDC lock-heap accounting becoming inconsistent with the actual lock lifecycle.

For txn-file transactions, the inconsistency is not specific to pessimistic locks:

- Txn-file prewrite state is represented by `TXN_FILE_REF` and `ShardData::lock_txn_files`, not ordinary `LOCK_CF` puts.
- Initializer can track existing txn-file locks from `LOCK_CF` scans because kvengine exposes live txn-file locks through merged lock iterators.
- Commit and rollback are also represented by `TXN_FILE_REF`; the current CDC path does not expand the txn file and therefore does not call `pop_lock` for each txn-file key.
- `EXTRA_CF` synthetic `WriteType::Lock` entries are skipped by `decode_write`, so they do not untrack locks.

Therefore a CDC delegate can start with txn-file locks in `lock_tracker` and `lock_heap`, but never receive matching untrack operations. This blocks resolved-ts and can later trip the negative-count assertion if a subsequent sequence of observed events decrements a heap entry that CDC already failed to maintain correctly.

Pessimistic-lock cleanup is a separate apply-side path. In `exec_txn_file_ref`, if the stored txn-file lock has a non-zero `for_update_ts`, `delete_pessimistic_locks_from_txn_file` writes `LOCK_CF` delete entries. Internal CDC currently skips non-`Put` requests in `sink_data`, and it also skips non-`Put/Delete` lock types when decoding `LOCK_CF` puts. This cleanup path must not be used as the primary explanation for #5353 because txn-file CDC can break even when pessimistic locks are disabled.

### 1.6 Reference: Replication Worker

The replication worker (`components/replication_worker/`) already supports txn files, but its architecture is different from internal CDC.

The replication worker owns an `ApplyObserver` (`components/replication_worker/src/apply_observer.rs`) that observes raw `WriteBatch` contents, checks `wb.get_property(TXN_FILE_REF)`, loads the txn file, and builds CDC-compatible events. It preserves ordering by buffering per-region async work in join handles and flushing the apply observer at well-defined boundaries, including before register scans and before advancing replay progress.

This implementation is a useful reference for txn-file decoding, key filtering, lock tracking, old-value fetching, and failure behavior. It is **not** a direct wiring model for internal CDC because internal CDC already has an ordered `CmdBatch` pipeline. Adding a second event source beside `Task::MultiBatch` would create an ordering risk unless it were fully serialized with the existing command-observer flush path.

## 2. Design

### 2.1 Architecture Overview

The high-level idea is to make txn-file changes visible to internal CDC as first-class ordered CDC input while reusing the existing CDC delegate, downstream, memory-quota, and resolved-ts machinery.

The safe integration point is the existing apply-to-`CmdBatch` path, not a new internal CDC `ApplyObserver`.

```text
Raft apply: CustomRaftLogType::TxnFileRef
  -> exec_txn_file_ref stores TXN_FILE_REF property on WriteBatch
  -> kvengine::write applies txn-file state and restores wb.properties
  -> wb_to_requests emits ordinary CF requests; wb_to_cdc_extras emits a typed txn-file record
  -> CmdBatch is flushed by CoprocessorHost::on_flush_applied_cmd_batch
  -> CdcObserver schedules Task::MultiBatch
  -> Delegate::on_batch processes normal requests and txn-file records in log order
```

This keeps all CDC-visible changes for a region in one FIFO stream. Normal writes, txn-file locks, txn-file commits, txn-file rollbacks, admin events, initialization barriers, old-value reads, memory accounting, and downstream filtering continue to use the existing internal CDC ordering model.

### 2.2 Non-Goal: New Internal CDC ApplyObserver

Internal CDC should not add a separate `ApplyObserver` for txn-file events.

`exec_custom_log` currently calls `observer.on_apply(...)` after `ctx.engine.write(wb, ...)` but before `wb_to_requests(wb, ...)`. The existing `CmdBatch` is flushed later from `Applier::handle_tasks` through `CoprocessorHost::on_flush_applied_cmd_batch`. A new CDC apply observer that schedules `Task::TxnFileEvent` directly would produce a second asynchronous event source that races with `Task::MultiBatch`.

That ordering is risky for production CDC:

- A txn-file event could be delivered before or after adjacent normal writes depending on async txn-file loading latency.
- The current CDC endpoint assumes ordered `Task::MultiBatch` input for a region.
- Resolved-ts lock accounting depends on seeing track/untrack operations in the same order as writes.
- Replication worker avoids this problem with explicit per-region observer flushing; internal CDC does not currently have equivalent flush boundaries around the command-observer path.

Therefore the implementation must keep txn-file CDC events inside the existing `CmdBatch` stream.

### 2.3 CDC Txn-File Command Representation

Add an internal CDC-only representation for txn-file apply records. It must be carried through `CmdBatch` at the exact raft-log position that produced the `TXN_FILE_REF` property.

The representation should extend the raftstore coprocessor `Cmd` model with a typed CDC extension rather than encoding txn-file data as fake KV commands:

```rust
pub enum CdcExtra {
    TxnFileRef(TxnFileCdcRecord),
}

pub struct TxnFileCdcRecord {
    pub region_version: u64,
    pub txn_file_ref: TxnFileRef,
}

pub struct Cmd {
    pub index: u64,
    pub term: u64,
    pub request: RaftCmdRequest,
    pub response: RaftCmdResponse,
    pub cdc_extras: Vec<CdcExtra>,
}
```

`Cmd` already carries `index` and `term`, and `CmdBatch` already carries `region_id`; the txn-file record only needs the applied `region_version` plus the `TxnFileRef`. Keeping the record on `Cmd` avoids duplicating log metadata and makes ordered processing straightforward in `Delegate::on_batch`.

If changing `Cmd` is too invasive, an equivalent CDC-only envelope may be added beside each command in `CmdBatch`, but it must still be indexed by the same command position. The important requirement is semantic clarity: txn-file CDC records must not be disguised as ordinary `PutRequest`s because they require txn-file expansion, special lock tracking, commit/rollback interpretation, and different failure handling.

`components/rfstore/src/store/apply.rs::wb_to_requests` should remain the ordinary-CF converter. A small helper should be added next to it, for example `wb_to_cdc_extras(wb, region_version)`, that reads `wb.get_property(TXN_FILE_REF)` after `kvengine::Engine::write`. This placement is important because `write_txn_file_ref` consumes prepared txn-file data but restores the serialized property at the end of `Engine::write`.

The apply flow should become:

```text
exec_custom_log builds WriteBatch
  -> kvengine::Engine::write(wb, ...)
  -> wb_to_requests(wb, keyspace_id)        // ordinary WRITE/LOCK/EXTRA CF requests
  -> wb_to_cdc_extras(wb, region_version)   // typed TXN_FILE_REF record only
  -> Cmd { request.requests, cdc_extras }
  -> CmdBatch
```

Requirements:

- Preserve per-log ordering with ordinary `Request` entries generated from the same `WriteBatch`.
- Accept exactly one `TxnFileRef` in the `TXN_FILE_REF` property for the current apply path; malformed protobuf or an unexpected ref count must become a typed CDC error that fails the affected delegate.
- Keep `EXTRA_CF` synthetic requests unchanged for compatibility, but make CDC explicitly ignore txn-file primary-status synthetic `WriteType::Lock` entries so they do not accidentally affect lock tracking.
- Do not emit duplicate row events for txn-file committed data from both the txn-file record and synthetic `EXTRA_CF` entries.
- Update `CmdBatch::size()` so memory accounting includes the serialized txn-file reference bytes. It must not account for expanded txn-file payload bytes because expansion is deferred and bounded separately.

### 2.4 Txn-File Event Kind Detection

Txn-file event kind is derived from `TxnFileRef`:

- **Lock / prewrite / heartbeat**: `txn_file_ref.is_locked()` is true. The lock prefix is parsed with `txn_types::parse_non_shared_lock(txn_file_ref.get_lock_val_prefix())` to obtain `lock.ts`, `txn_source`, and current lock metadata.
- **Commit**: `txn_file_ref.get_commit_or_rollback()` returns commit. `UserMeta::from_slice(txn_file_ref.get_user_meta())` provides `start_ts` and `commit_ts`.
- **Rollback**: `txn_file_ref.get_commit_or_rollback()` returns rollback. `UserMeta` provides `start_ts` and `commit_ts == 0`.

`components/kvenginepb/src/changeset.proto` defines `TxnFileRef.version` as `data_sequence` for lock-CF state and `commit_ts` for write-CF state. CDC must not infer commit timestamp from `version` for lock records. For commit records, the iterator value version and `UserMeta.commit_ts` should match; a mismatch is a delegate-failing consistency error.

Heartbeat and `CheckTxnStatus` updates for an existing live txn-file lock are treated as lock events with the same `start_ts`. Re-tracking the same key/start_ts must be idempotent: it may update `MiniLock` metadata, but it must not increase lock counts if the key was already tracked with the same start timestamp.

### 2.5 Txn-File Expansion Location

Txn-file expansion should happen in the CDC endpoint/delegate stage, not on the raft apply hot path.

The new txn-file CDC-extra helper should only deserialize the small `TxnFileRefs` protobuf and attach the `TxnFileRef` metadata to the ordered CDC command. It must not iterate the txn file or load chunks from DFS.

`Delegate::on_batch` should handle txn-file records after the stale `cdc_id` check and in the same loop that processes ordinary command requests. For each `Cmd`, CDC must process the normal requests and the txn-file extras in the order recorded on that command, then move to the next command. Later commands for the same region must not overtake a txn-file load or expansion.

`Delegate` does not currently own a kvengine handle, so txn-file loading context must be passed with the ordered CDC task. `CdcObserver::on_flush_applied_cmd_batch` already owns `Engine` and creates the old-value callback from a region snapshot. It should also attach a small txn-file loader context to `Task::MultiBatch`, for example:

```rust
pub struct TxnFileLoaderContext {
    pub region_id: u64,
    pub region_version: u64,
    pub txn_chunk_manager: TxnChunkManager,
    pub encryption_key: Option<EncryptionKey>,
}
```

The context should be captured from the same shard snapshot boundary used for old-value reads. The delegate uses it only when it encounters a txn-file record. Before loading, the delegate must check the command observe id and the record's region version; stale batches should be dropped without issuing DFS reads.

The expansion should reuse the proven replication-worker logic:

1. Get a snapshot/access handle for the region at the applied shard version.
2. Load the txn file with `TxnChunkManager::load_txn_file_from_ref(region_id, region_version, &txn_file_ref, false, encryption_key)` when needed. Use `is_prepared = false` because CDC cannot rely on the prepared object consumed by apply and must be able to prepare chunks from DFS/local cache.
3. Iterate with `TxnFileIterator` and `SkipOpTxnFileIterator::new(iter, true, true)` so lock-only and check-not-exist operations are skipped when generating user-visible CDC rows or lock-tracker entries.
4. Skip index keys using the same table-key check used by `wb_to_requests` and replication worker.
5. For lock events, call `push_lock` for each user-visible key.
6. For commit events, build committed `EventRow`s and call `pop_lock` for each user-visible key.
7. For rollback events, call `pop_lock` for each user-visible key and emit no row events.

The delegate already performs old-value reads for ordinary committed rows through `OldValueCallback`. Txn-file committed rows should use the same old-value callback path so old values are read from the same snapshot captured by `CdcObserver::on_flush_applied_cmd_batch`.

If txn-file loading is offloaded to a blocking pool, the endpoint must await the result before processing later commands for the same region, or it must maintain a per-region ordered work queue with explicit sequence barriers. A simple first implementation may perform blocking loads through a bounded `spawn_blocking` pool and await them from `on_batch`, because it preserves correctness and keeps raft apply outside the IO path.

### 2.6 Handling Prepared Txn Files and DFS Loading

The apply path prepares txn files before the actual apply entry resumes. During normal live apply, `exec_txn_file_ref` attaches the prepared `TxnFile` to the write batch and `kvengine::write_txn_file_ref` consumes it. After `kvengine::write`, internal CDC should not rely on retrieving that prepared object from the write batch.

Instead, CDC should treat `TxnFileRef` as the durable reference and load the txn file through `TxnChunkManager` during delegate processing. This is the same fallback path kvengine uses for recovery and direct callers. It avoids sharing consumed write-batch state across components and keeps the CDC design robust across live apply, recovery, and replay paths.

Txn-file chunk lifetime is protected by rfstore/kvengine pending-file tracking while apply is waiting for async preparation. CDC runs after the write has already applied, so it must not introduce a new ownership model for pending files. If CDC needs a chunk that has been evicted from the local prepared cache, it must call `TxnChunkManager::load_txn_file_from_ref` with `is_prepared = false` and let the manager prepare the chunk from DFS/local storage again. Missing chunks after that point are treated as a CDC region failure, not as an empty transaction.

Performance requirements:

- Do not load txn chunks in `wb_to_requests` or `ApplyObserver::on_apply`.
- Use blocking/offloaded IO for DFS loading if the delegate path is moved onto async runtime work; do not block the CDC endpoint indefinitely on large DFS reads.
- Bound memory with the existing CDC memory quota. Large txn-file commits should be streamed into batches no larger than `CDC_EVENT_MAX_BYTES`, as ordinary row conversion does.
- Avoid copying keys and values more than necessary. Iterate txn-file data once per event and move row data into `EventRow` only for keys that pass range/index filtering.
- Add metrics for txn-file CDC load latency, expansion latency, emitted rows, tracked locks, untracked locks, failures, and skipped stale records.

### 2.7 Lock Tracking Semantics

Txn-file locks must participate in the existing `Delegate::lock_tracker` and downstream `lock_heap` just like ordinary prewrite locks.

`MiniLock` currently stores `ts` and `txn_source`. Add `is_txn_file: bool` only if implementation needs to distinguish txn-file locks for diagnostics or special handling. It is not required for the lock-heap algorithm itself because the heap is keyed by `start_ts` and count. If added, the flag must be preserved in initializer scan results and in pending lock-track updates.

Rules:

- `push_lock(key, MiniLock { ts: start_ts, ... })` is called for txn-file lock events.
- `pop_lock(key, start_ts)` is called for txn-file commit and rollback events.
- Repeated lock events for the same key/start_ts are idempotent and do not increase lock counts.
- Repeated lock events for the same key with a newer `lock_val_prefix` but the same `start_ts` may refresh `MiniLock` metadata such as `txn_source`; they must not change downstream lock counts.
- `LockTracker::Preparing` must coalesce pending deltas by key instead of blindly appending duplicate `Track` records. The final prepared state must be equivalent to applying the initializer scan and then the ordered delta stream once. In particular, repeated txn-file heartbeat or `CheckTxnStatus` lock records for the same key/start_ts must not create duplicate pending lock counts after scan completion.
- Commit or rollback for an untracked txn-file lock is tolerated in the same way as ordinary CDC `pop_lock`: it returns zero modifications and does not decrement downstream heaps.
- Downstream `lock_heap` updates must continue to happen only for rows/records whose key is inside the downstream observed range.
- The existing negative-count assertion in `Delegate::sink_downstream_tidb` must remain a hard invariant. The txn-file path must make duplicate untrack idempotent before it reaches downstream heap accounting.

### 2.8 Initializer Lock Scan

Initializer already scans locks with `CloudReader::scan_locks_from_storage`. Because kvengine merges live txn files into `LOCK_CF` iteration, existing live txn-file locks appear in this scan.

Update initializer lock conversion to preserve txn-file metadata if `MiniLock` gains an `is_txn_file` field:

```rust
for (key, lock_or_shared) in key_locks {
    let lock = match lock_or_shared {
        Either::Left(lock) => lock,
        Either::Right(_) => continue,
    };
    if matches!(lock.lock_type, LockType::Put | LockType::Delete) {
        let mini_lock = MiniLock::new(lock.ts, lock.txn_source, lock.is_txn_file);
        locks.insert(key, mini_lock);
    }
}
```

If `MiniLock` remains unchanged, no initializer data-model change is required. The important correctness requirement is that txn-file locks discovered by scan and txn-file lock/unlock records observed later use the same key encoding and `start_ts` so `push_lock` and `pop_lock` match.

### 2.9 Commit Event Construction

For txn-file commit records, CDC must emit committed row events equivalent to ordinary committed writes.

For each non-index key in the txn file:

- `EventRow.key` is the raw row key expected by downstream CDC.
- `EventRow.value` is the committed value from the txn file iterator.
- `EventRow.start_ts` comes from `UserMeta.start_ts`.
- `EventRow.commit_ts` comes from the iterator value version. It must be validated against `UserMeta.commit_ts` from `TxnFileRef.user_meta`.
- `EventRow.type` is `Committed`.
- `EventRow.op_type` is `Put` for non-empty value and `Delete` for empty value.
- `old_value` is fetched at `commit_ts.prev()` using the existing old-value callback path.

Rows must go through the same downstream filtering as ordinary rows:

- Skip index keys.
- Respect `ObservedRange`.
- Respect loop filtering and txn source filtering.
- Split large event batches by `CDC_EVENT_MAX_BYTES`.

The implementation should avoid constructing an intermediate `Vec<Request>` or `HashMap<Key, RowInBuilding>` for the entire txn file. For txn-file commits, stream each accepted row through a bounded rows builder, flush to downstreams when the current batch reaches `CDC_EVENT_MAX_BYTES`, then continue iteration. For rollback, do not allocate `EventRow` at all.

### 2.10 Rollback and Heartbeat Handling

Rollback records must only untrack locks. They must not emit rollback row events to downstream TiCDC because downstream clients drop previous prewrite state and internal CDC already filters rollback rows in ordinary commit scanning.

Heartbeat or `CheckTxnStatus` lock-prefix updates keep the transaction live. They should refresh tracked lock metadata if necessary but must not create duplicate lock counts. If the lock tracker is still preparing during initializer scan, the pending update list should preserve event order so the final prepared map is scan result plus ordered deltas.

### 2.11 Ordering Guarantees

Ordering is the most important design constraint.

Required invariant:

> For a region, every CDC-visible effect from a raft apply entry must enter the internal CDC endpoint through the same ordered `CmdBatch` stream.

Implementation implications:

- `TXN_FILE_REF` records are appended to the same `Cmd` that represents the apply log that produced them, or to an equivalent ordered position in that `CmdBatch`.
- The CDC endpoint processes normal requests and txn-file records in the exact order stored in `CmdBatch`.
- Any async txn-file loading must not allow later commands for the same region to overtake the txn-file record. If loading is offloaded, the endpoint must either await completion before continuing that region's later commands or maintain a per-region ordered work queue.
- Resolved-ts advancement must observe txn-file lock/unlock updates before advancing past the corresponding timestamps.

The design intentionally avoids a separate `Task::TxnFileEvent` scheduled outside `Task::MultiBatch`, because such a task could arrive before or after adjacent normal writes depending on scheduler and DFS latency.

### 2.12 Error Handling

Txn-file CDC errors can cause data loss if silently ignored. They must fail the affected delegate and notify downstreams with a retryable region error when possible.

Error policy:

- **Malformed `TXN_FILE_REF` property**: log region ID, region version, log index, and parse error; stop the delegate.
- **Unexpected number of refs**: require exactly one ref for the current apply path; stop the delegate if violated.
- **Malformed `UserMeta` or lock prefix**: log region ID, region version, log index, start_ts, field length, and parse error; stop the delegate.
- **Txn-file load/decrypt failure**: log region ID, region version, log index, start_ts, chunk IDs, and source error; stop the delegate so TiCDC re-registers and reinitializes from a consistent checkpoint.
- **Txn chunk missing after fallback preparation**: treat as a txn-file load failure. Do not assume the prepared object still exists, and do not skip the transaction.
- **Commit timestamp mismatch**: if `UserMeta.commit_ts` does not match the iterator value version for a committed row, stop the delegate because emitted CDC rows would be ambiguous.
- **Commit/rollback without a corresponding lock**: tolerate at lock-tracker level, but emit debug/metric evidence because it can happen after initialization races or duplicate apply.
- **Region version mismatch**: drop stale txn-file records only if they are proven stale by observe ID or region version; otherwise fail the delegate to force re-registration.
- **Old-value read failure**: handle consistently with ordinary old-value failures.
- **Memory quota exceeded while expanding or sending**: stop the affected delegate or downstream using the same policy as ordinary CDC send/memory failures; do not partially emit a transaction and continue silently.

Do not `panic!` in the CDC endpoint for recoverable per-region CDC failures. Panics are acceptable in apply code only for storage invariants that imply replica corruption; CDC should prefer delegate failure and client retry.

### 2.13 Performance Considerations

The raft apply hot path must remain lightweight.

Hot-path work in `wb_to_requests`:

- Convert ordinary `WRITE_CF`, `LOCK_CF`, and `EXTRA_CF` entries exactly as today.

Hot-path work in the new txn-file CDC-extra helper:

- Check whether `TXN_FILE_REF` exists.
- Parse a small `TxnFileRefs` protobuf.
- Attach a compact `TxnFileRef` record to the ordered CDC command.

Non-hot-path work in CDC delegate/ordered worker:

- DFS loading through `TxnChunkManager`.
- Txn-file iteration.
- Old-value reads.
- Event row allocation and downstream batching.

Memory and copy minimization:

- Do not materialize all keys twice. For commit, one pass should build rows and collect only the key/start_ts information needed for `pop_lock`.
- For rollback, do not allocate `EventRow`; only iterate keys and untrack locks.
- Filter index keys and out-of-range keys before allocating downstream row payloads.
- Reuse existing event batching limits to avoid very large gRPC events.
- Avoid cloning `TxnFileRef` more than once per command; move the parsed ref into the typed CDC extra.
- Avoid holding CDC sink memory while sleeping for DFS rate limiting. Rate-limit or offload file loading before allocating event buffers.

### 2.14 Component Changes

#### `components/rfstore/src/store/apply.rs`

- Keep `wb_to_requests` as the ordinary CF-to-request converter.
- Add a small `wb_to_cdc_extras` helper that parses `TXN_FILE_REF` after `kvengine::Engine::write` and returns typed txn-file CDC records for the current command.
- Populate `Cmd::cdc_extras` in `apply_raft_log` at the same time `req.requests` is populated, before the command is pushed into `CmdBatch`.
- Keep existing `EXTRA_CF` conversion for compatibility, but document that synthetic `WriteType::Lock` entries from txn-file primary status are not txn-file row events.
- Preserve the current command-observer flush boundary in `Applier::handle_tasks`.

#### `components/raftstore/src/coprocessor/mod.rs`

- Extend `Cmd` or an adjacent per-command internal envelope so CDC can carry typed txn-file records without encoding them as fake `PutRequest`s.
- Keep `CmdBatch::size()` memory accounting conservative by including ordinary request bytes plus serialized txn-file reference bytes, not expanded txn-file payload size.

#### `components/cdc/src/delegate.rs`

- Add txn-file record handling in `Delegate::on_batch` while preserving command order.
- Reuse `push_lock`, `pop_lock`, `sink_downstream_tidb`, and old-value callback logic.
- Load txn files through the loader context carried by `Task::MultiBatch`; do not add long-lived kvengine ownership to `Delegate`.
- Add `is_txn_file` to `MiniLock` only if needed for diagnostics or correctness checks; otherwise avoid expanding the data model.
- Make `LockTracker::Preparing` idempotent for duplicate txn-file lock records by coalescing ordered pending deltas per key/start_ts.
- Add a bounded streaming rows builder for txn-file commit expansion so large txn files do not require one in-memory row map for the whole transaction.
- Make txn-file load/parse failures stop the delegate instead of silently skipping records.

#### `components/cdc/src/endpoint.rs`

- Extend `Task::MultiBatch` with the txn-file loader context needed by delegate-side expansion.
- Keep task processing per region ordered; if txn-file loading is offloaded, later same-region records must wait behind the offloaded result.
- Free `CmdBatch::size()` memory as today when accepting the batch, then charge expanded txn-file event buffers through the existing sink/downstream memory paths.

#### `components/cdc/src/observer.rs`

- Keep `CdcObserver` as the single internal CDC event ingress through `Task::MultiBatch`.
- Attach txn-file loader context when scheduling `Task::MultiBatch`, using the same region snapshot boundary as old-value reads. The context must include `TxnChunkManager`, region ID, region version, and the snapshot encryption key.

#### `components/cdc/src/initializer.rs`

- Preserve `lock.is_txn_file` in `MiniLock` if that field is added.
- Otherwise keep the existing scan behavior, verifying that txn-file scan keys match keys produced by txn-file record expansion.

#### New internal CDC ApplyObserver

- Do not add one. Txn-file CDC must stay inside the existing `CmdBatch` / `Task::MultiBatch` stream.

### 2.15 Testing Strategy

1. **Delegate unit tests**
   - Txn-file lock event tracks keys and updates lock counts once.
   - Repeated lock/heartbeat for same key/start_ts is idempotent.
   - Txn-file commit emits committed rows and untracks locks.
   - Txn-file rollback untracks locks and emits no rows.
   - Commit/rollback without a tracked lock does not create negative heap counts.

2. **Ordering tests**
   - Normal write before txn-file commit before normal write is delivered in that order.
   - Txn-file loading delay does not allow later same-region CDC events to overtake it.
   - Initializer scan plus concurrent txn-file lock/unlock deltas produces a consistent lock tracker.

3. **Integration tests in `tests/cloud_engine/`**
   - Txn-file prewrite -> commit -> CDC receives committed events.
   - Txn-file prewrite -> rollback -> CDC receives no committed rows and resolved-ts advances.
   - Mixed normal writes and txn-file writes produce ordered CDC output.
   - Reproduce #5353 with pessimistic locks disabled to verify the actual root cause is fixed.

4. **Failpoint tests in `tests/cloud_engine_failpoints/`**
   - Txn-file load failure causes delegate failure/re-registration instead of silent data loss.
   - Delayed txn-file expansion preserves ordering with later same-region events.

5. **Random tests**
   - Enable txn-file CDC cases in random CDC coverage and verify no `lock_count_modify should never be negative` panic.

## 3. Implementation Order

1. Add the ordered CDC txn-file record type to the `Cmd`/`CmdBatch` path.
2. Add the `TXN_FILE_REF` parser/helper that appends typed txn-file records to the corresponding ordered command.
3. Implement delegate-side txn-file expansion for lock, commit, rollback, and heartbeat.
4. Wire old-value reads and downstream filtering through the existing CDC row pipeline.
5. Add optional `MiniLock::is_txn_file` propagation only if needed by implementation/tests.
6. Add unit tests for lock accounting and event conversion.
7. Add integration/failpoint tests for ordering, resolved-ts, failures, and #5353 reproduction.
8. Run targeted CDC/txn-file tests, `make format`, and `make clippy` for Rust changes.

## 4. Edge Cases and Resolutions

### 4.1 `EXTRA_CF` Synthetic WRITE Entries

`EXTRA_CF` entries from txn-file primary status are converted by `wb_to_requests` into synthetic `WRITE_CF` entries with `WriteType::Lock` for commit status and `WriteType::Rollback` for rollback status. These entries are not row changes for txn-file payload data.

The txn-file CDC record is authoritative for txn-file row events and lock untracking. Synthetic `EXTRA_CF` entries should remain ignored by normal `decode_write` behavior unless future requirements explicitly need primary-status CDC events.

### 4.2 Pessimistic-Lock Cleanup

If a txn-file lock has `for_update_ts != 0`, `exec_txn_file_ref` deletes pessimistic locks collected from the txn file. Internal CDC currently skips `CmdType::Delete` in `sink_data`, and pessimistic lock puts are not tracked as row-changing locks. This cleanup path is not the foundation of txn-file CDC correctness.

The txn-file CDC design should work with pessimistic locks disabled and enabled. When enabled, pessimistic cleanup remains an apply-side storage cleanup; txn-file CDC lock tracking is driven by txn-file lock/commit/rollback records.

### 4.3 Region Split and Merge

Txn-file locks block split and merge through `ShardMeta::txn_file_locks`. If a region is still split or merged because of stale metadata or recovery, existing CDC region-change handling deregisters delegates and forces downstream re-registration. The new delegate's initializer scan will rebuild lock state from storage, including txn-file locks exposed by `LOCK_CF` iteration.

### 4.4 Duplicate or Stale Txn-File Records

Duplicate apply records can appear during replay or recovery. Lock tracking must be idempotent:

- Repeated lock records for the same key/start_ts do not increment heap counts.
- Repeated commit/rollback records after a lock has already been removed do not decrement heap counts.
- Observe ID and region version checks continue to discard stale `CmdBatch` input.

### 4.5 Large Txn Files

Large txn files can contain many keys and values. CDC must avoid loading or expanding them on the raft apply hot path. Delegate-side expansion must use existing memory quota and event-size batching. If a single txn file is too large to fit CDC memory quota, the delegate should fail the region and force retry/re-registration rather than partially emitting events.

Expansion must be interruption-safe at the region level. A txn-file command is either fully expanded and delivered in order, or the delegate fails before later same-region commands are processed. The implementation must not emit the first part of a large txn-file commit, encounter quota/load failure, and then continue with later commands.

### 4.6 Old Values

Old values for committed txn-file rows are read at `commit_ts - 1`, matching ordinary CDC behavior. The old-value snapshot should be captured in `CdcObserver::on_flush_applied_cmd_batch`, as it is for ordinary `Task::MultiBatch`, so old values are not lost to GC while the endpoint processes the batch.

### 4.7 Txn-File Chunk GC and Pending-File Races

Txn-file chunks can be present in local prepared storage, DFS, or both. Existing rfstore/kvengine code protects chunks while apply is waiting for preparation and cleans up pending-file tracking after apply progress or applier re-registration. Internal CDC must not weaken those guarantees.

Rules:

- CDC never owns prepared txn-file objects and never removes txn chunks.
- CDC fallback loading must tolerate the prepared object being gone and must ask `TxnChunkManager` to prepare from durable storage.
- If durable loading fails because a chunk is missing, unreadable, or fails decryption, fail the delegate and let TiCDC re-register. Silent skip would lose rows or leave locks untracked.
- Failpoint coverage should include races around `before_track_pending_files`, `after_load_local_files`, `before_cleanup_unapplied_pending_files`, and `before_rename_tmp_to_txn`.

### 4.8 Register, Region Change, and Retry Semantics

Internal CDC already treats region changes as retry boundaries: role changes, split, merge, and destroy deregister delegates or downstreams so TiCDC can re-register with current region metadata. Txn-file CDC must use the same behavior.

Rules:

- Drop stale `CmdBatch` input before loading txn files when `cdc_id` does not match the delegate.
- Region version mismatch in a non-stale txn-file record fails the delegate rather than trying to reinterpret the txn file under a newer shard.
- Initializer scan plus ordered pending lock deltas remains the source of truth when a downstream registers while txn-file prewrite/commit/rollback records are concurrently observed.
- Resolved-ts must not advance past txn-file locks discovered by initializer scan or by ordered txn-file lock records.
- Unsafe recovery or region destroy paths must clean active CDC delegates before local state is cleared, matching existing CDC cleanup patterns.

## 5. Summary

Txn-file CDC support should be implemented by making `TXN_FILE_REF` visible inside the existing ordered internal CDC command-batch stream. The design must not add a separate internal CDC `ApplyObserver`, because that introduces an asynchronous event source beside `Task::MultiBatch` and can disorder normal writes, txn-file rows, and lock tracking.

The production-ready implementation keeps raft apply lightweight, expands txn files in the CDC delegate under existing ordering and memory controls, tracks/untracks txn-file locks through the existing lock tracker, emits committed row events only from authoritative txn-file records, and treats malformed or unloadable txn-file data as a per-region CDC failure rather than silent data loss.
