# Graceful Handling of Missing Snapshot Files

## Summary

Issue [#6107](https://github.com/tidbcloud/cloud-storage-engine/issues/6107) reports 28 intermittent process panics grouped into seven reproduced call stacks. They originate from lazy SST index, old-index, filter, and transaction-file hash-index or data-block reads that reach `FdCache::get` after a retained table object can no longer reopen its local path. The stacks include synchronous and asynchronous scans, pessimistic locking, prewrite and commit-record checks, and Raft apply.

The fix introduces one typed error at each ownership boundary:

```text
FdCache:                 LocalFileNotFound { file_id, path }
snapshot-aware boundary: SnapshotExpired { region_id, file_id, path }
upper layer:             errorpb::Error.data_is_not_ready
```

Only `io::ErrorKind::NotFound` from opening a cached local-file path follows this mapping. Checksum, format, permission, encryption, DFS, and other I/O failures retain their existing identities.

Table readers and `table::Iterator` movement become fallible in place. Movement returns `Result`, ordinary exhaustion remains `Ok` plus `valid() == false`, and composite iterators propagate a child failure before removing or switching away from that child. `SnapAccess` exposes `try_*` point and iterator operations that convert table errors with snapshot context. Existing infallible `SnapAccess` methods remain explicit panic adapters with a TODO referencing #6107 until their callers are migrated. The non-panic guarantee in this change applies to the migrated request-serving paths; explicitly unmigrated apply and background callers remain temporary fail-stop paths.

## Problem

`FdCache::get` opens a local path after a descriptor-cache miss (`components/kvengine/src/table/file.rs`, `FdCache::get`). `IoContext::table_ctx` converts every open failure to `table::Error::Io(String)`, erasing `io::ErrorKind::NotFound` (`components/kvengine/src/error.rs`, `IoContext::table_ctx`). The error is then consumed by infallible lazy loaders:

- SST index and old-index: `components/kvengine/src/table/sstable/sstable.rs`, `SsTable::load_index` and `SsTable::load_old_index`.
- SST filter: `components/kvengine/src/table/sstable/sstable.rs`, `SsTable::get_filter`.
- SST data and old-version blocks: `components/kvengine/src/table/sstable/iterator.rs`, `TableIterator::load_current_block` and `TableIterator::load_old_version_block`.
- Transaction hash index and data blocks: `components/kvengine/src/table/txn_file.rs`, the hash-index loader and transaction iterator block loader.

`SnapAccess` keeps immutable table metadata and table objects, but it does not lease their physical local paths (`components/kvengine/src/read.rs`, `SnapAccessCore`). A cached open descriptor remains usable after unlink. After descriptor eviction, however, the same retained table object reopens its old path and can receive ENOENT. The issue artifacts prove the deferred reopen failure; the exact unlinking event is not visible in every artifact. Existing compaction and CDC fixes confirm that table retirement and local-file GC can outlive retained readers, but they do not provide a general lease for all snapshots.

Today `SnapAccess::get` returns `Item` and its iterator operations return values directly (`components/kvengine/src/read.rs`, `SnapAccessCore::get`, iterator constructors, and `read::Iterator`). Consequently, a lazy-load error is either converted to panic or can be mistaken for an ordinary miss/end-of-scan.

## Goals

- Preserve structured local-file-not-found identity at `FdCache`.
- Propagate all table lazy-load failures without panic through the `SnapAccess` point and scan paths.
- Make iterator movement failures compiler-visible at the operation that caused them; callers must not infer errors from a later `valid()` check.
- Convert `LocalFileNotFound` into `SnapshotExpired` only at `SnapAccessCore` or at `GlobalLatches` while it operates on a snapshot-derived `TxnFileLatchTarget`.
- Return snapshot expiration as the typed `data_is_not_ready` region error so the request can be retried with a fresh snapshot.
- Preserve temporary fail-stop behavior for callers not migrated to the fallible `SnapAccess` path through explicit adapters.
- Cover synchronous and asynchronous reads and every failure class reported by #6107.

## Non-goals

- Pin local files for the lifetime of every snapshot or change local-file GC policy.
- Refetch a retired local path from DFS. The table belongs to an expired snapshot; a retry must acquire current metadata rather than resurrect stale metadata.
- Reclassify arbitrary ENOENT as snapshot expiration outside the two explicitly snapshot-aware boundaries: `SnapAccessCore`, and `GlobalLatches` operating on a snapshot-derived `TxnFileLatchTarget`.
- Change the on-disk table format or the wire protocol.
- Change blob, columnar, FTS, vector-index, remote-snapshot preparation, or unrelated corruption semantics. Implementations and row-reader call sites of the shared iterator trait are compile-migration scope, but their storage-specific behavior is unchanged.
- Migrate every existing `SnapAccess` caller in this change.

## Detailed Design

### 1. Preserve local-file-not-found identity in the table layer

Remove the unconstructed `table::Error::NotFound` variant (`components/kvengine/src/table/table.rs`, `table::Error`). Logical key misses remain ordinary miss results or invalid iterator states rather than table errors. Compile-migrate its two status-server match arms in `components/cloud_server/src/status_server/mod.rs`: direct local-table inspection endpoints map `LocalFileNotFound` to HTTP 404, while other table errors retain their existing HTTP error mapping.

Add a context-bearing variant to `table::Error` (`components/kvengine/src/table/table.rs`, `table::Error`):

```rust
LocalFileNotFound {
    file_id: u64,
    path: PathBuf,
}
```

In `FdCache::get`, match the result of `std::fs::File::open` before applying `table_ctx`:

- `ErrorKind::NotFound` becomes `table::Error::LocalFileNotFound`.
- Every other error keeps the existing `table::Error::Io` conversion.

Capture `path.to_path_buf()` only in the `NotFound` arm. The successful cache-hit and open paths perform no path allocation. Returning from the guarded cache-miss arm drops the cache insertion guard normally; a failed open must not leave a reserved cache entry or block a later retry.

`LocalFileNotFound` is emitted only by the deferred local open in `FdCache::get`, so it identifies physical local-path absence rather than logical key absence, DFS errors, or a missing `TxnFileLatchTarget`.

Add unit tests in `components/kvengine/src/table/file.rs` that remove a `LocalFile` path before the first or post-eviction open and assert the file ID and path in `LocalFileNotFound`. Use a test-only open failpoint/injection to return a deterministic non-ENOENT `io::Error`; permission-based filesystem tests are unreliable under privileged test users. Assert that this error remains `Io`, and that a later open can acquire the cache guard after either failure.

### 2. Make table loading and iterator movement fallible

Use the bounds-validation and propagation lessons from draft PRs #4653, #4686, #4699, and #4705, but do not copy their incomplete panic adapters or error-to-boolean fallbacks. Change the existing table APIs in place:

- Change `load_index`, `load_old_index`, `get_filter`, `SsTable::new_iterator`, `SsTable::get`, and `SsTable::get_newer` to return `table::Result`. `TableIterator` construction currently loads the main index, so construction failure is returned before exposing an iterator; current/old data blocks remain lazy and fail from the movement that first loads them.
- Remove panic from SST current-block and old-version-block loading and return the original table error.
- Change transaction hash-index and data-block paths to return `table::Result`. In particular, `TxnFile::get_value` returns `table::Result<(u8, table::Value)>`, while `contains_key`, `key_hash_exists`, and their chunk-level helpers return `table::Result<bool>`. Preserve short-circuiting on successful misses. If hash-index fallback seeks the iterator, the seek error wins over “not found”.
- Change SST overlap probes to return `table::Result<bool>`: `check_overlap_by_seek`, `has_overlap`, `has_overlap_loose`, `has_any_overlap`, and `L0Table::has_data_in_bound`. Propagate actual probe failures through flush and compaction so the task aborts and follows its existing retry/re-plan path. Preserve `Ok(true)` where `has_overlap_loose` deliberately avoids probing an asynchronous table; that conservative policy is not an error fallback.
- Propagate fallible index loading through `get_remote_segments`, shard helpers, apply/flush/compaction helpers, and row readers that directly consume SST/L0 iterators.
- Keep lazy loading. Do not pre-open all files or all `ConcatIterator` children; eager validation would change read cost and would not lease a path against later unlink.

Change the shared `table::Iterator` contract (`components/kvengine/src/table/table.rs`, `table::Iterator`) to:

```rust
#[maybe_async]
fn next(&mut self) -> table::Result<()>;

#[maybe_async]
fn next_with_stats(&mut self, stats: &mut IterStats) -> table::Result<()>;

#[maybe_async]
fn next_version(&mut self) -> table::Result<bool>;

#[maybe_async]
fn next_version_with_stats(
    &mut self,
    stats: &mut IterStats,
) -> table::Result<bool>;

fn rewind(&mut self) -> table::Result<()>;
async fn rewind_async(&mut self) -> table::Result<()>;

fn seek(&mut self, key: InnerKey<'_>) -> table::Result<()>;
async fn seek_async(&mut self, key: InnerKey<'_>) -> table::Result<()>;
```

The default `seek_to_version` and `next_all_version` helpers also become exact fallible APIs:

```rust
#[maybe_async]
async fn seek_to_version(
    &mut self,
    version: u64,
    stats: &mut IterStats,
) -> table::Result<bool>;

#[maybe_async]
async fn next_all_version(&mut self) -> table::Result<()>;
```

`next_with_stats` records only after `self.next().await?`; `next_version_with_stats` records only after `self.next_version().await?`. The async rewind and seek defaults return the synchronous result without discarding it. `valid`, `key`, and `value` remain allocation-free state accessors.

The movement contract is:

- A newly constructed iterator is unpositioned and invalid until a successful `rewind` or `seek`.
- `Ok(())` followed by `valid() == false` means empty input, range exhaustion, or EOF. Calling `next` again at EOF remains `Ok(())` and invalid.
- `next_version` returns `Ok(true)` only after selecting an older version of the same key. `Ok(false)` means that no older version exists and the iterator remains valid on the current key.
- Any `Err` is terminal for that iterator instance. Before returning the first error, invalidate the iterator, clear owned externally visible key/value state, and store that error. Because movement returns an owned `table::Error`, the first failing movement stores the original and returns one failure-path clone; every later movement returns another clone of the stored first error without touching the source or changing state. It must never turn the failure into `Ok` plus invalidity.
- `key()` and `value()` may be used only when construction and the most recent movement returned `Ok` and `valid()` is true. Their existing borrowed-value lifetime remains unchanged: a borrowed view is valid only until the next movement call and must not be used after that call returns `Err`.
- Callers must propagate, perform a typed conversion, or return/retry with a new snapshot. Deliberate panic is allowed only inside the public `SnapAccess` compatibility wrappers in section 4.

Remove `table::Error::Eof`. Its current uses in SST and transaction block iterators represent cursor bounds, not operational failures. Replace those sentinels with explicit index/validity state so every `Err` means a real failure and no layer needs to filter EOF out of `Result`. Remove `TableIterator::error()` after overlap callers consume movement results directly; a later `valid()` check must never be the error channel.

The four dispatch macros remain pure sync/async dispatchers and return the selected branch's `Result`; they never unwrap. Callers use `next!(iter).await?` or `next!(iter)?`, while the internally-awaiting dispatch forms use `next_async!(iter)?`. Boolean contexts become, for example, `while next_version!(iter).await?` and `if next_version_async!(iter)?`.

`MergeIterator`, `AsyncMergeIterator`, `ConcatIterator`, and transaction iterator wrappers propagate a child `Err` before resetting cached child state, interpreting `valid() == false`, changing heap order, removing a heap child, advancing to another table, or switching chunks (`components/kvengine/src/table/merge_iterator.rs`, `components/kvengine/src/concat_iterator.rs`, and `components/kvengine/src/table/txn_file.rs`). Only `Ok` followed by invalidity permits a transition or ordinary EOF.

`ConcatIterator` must treat a replacement child transactionally:

```text
candidate table index
  -> construct candidate child
  -> rewind candidate child
  -> on Err: terminate parent; do not publish candidate
  -> on Ok: publish child and index together
```

The same prepare-then-publish rule applies when seeking selects a different table. Infallible memtable and empty iterators return `Ok` directly. Debug-only dump helpers become fallible or deliberately panic with context; they may not discard movement results.

Compile-migrate every direct table-iterator consumer and implementation, including SST, transaction, merge, concat, both memtable backends, columnar row iterators, FTS join iterators, empty/test iterators, and their direct callers. Functions with an existing result type propagate with `?`, and subsystem boundaries convert to their typed error. Direct table consumers do not receive a panic compatibility adapter; only the existing public `SnapAccess` methods described in section 4 may retain temporary panic behavior. Silently discarding a movement `Result` or using `let _ =` is forbidden. Compile both generated `is_sync` and `is_async` modes with `unused_must_use` denied, and run Clippy with `clippy::let_underscore_must_use` denied so both implicit and explicit result discards fail validation.

### 3. Define snapshot expiration in kvengine

Add to `kvengine::Error` (`components/kvengine/src/error.rs`, `kvengine::Error`):

```rust
SnapshotExpired {
    region_id: u64,
    file_id: u64,
    path: PathBuf,
}
```

Two snapshot-aware boundaries have enough context to reinterpret a table-local `LocalFileNotFound`:

- `SnapAccessCore` owns the region identity for point and iterator reads.
- `GlobalLatches` owns `Lock.region_id` and checks the snapshot-derived `TxnFileLatchTarget` while admitting transaction commands.

Add one explicit conversion helper in kvengine that takes ownership of a `table::Error`, requires a `region_id`, and is used only at these boundaries:

- `table::Error::LocalFileNotFound` becomes `kvengine::Error::SnapshotExpired`.
- Any other `table::Error` becomes the existing `kvengine::Error::TableError`.

Taking ownership moves the `PathBuf` from `LocalFileNotFound` into `SnapshotExpired`; do not clone the path during the first conversion.

Do not add a general `From<table::Error>` rule for snapshot expiration: most code outside these two boundaries lacks the lifecycle context required for that interpretation.

Make the transaction-latch chain fallible without panic:

```text
TxnFile::key_hash_exists                     -> table::Result<bool>
TxnFileLatchTarget::key_hash_exists          -> table::Result<bool>
RegionTxnLatch::conflict_with_txn_latch      -> table::Result<bool>
GlobalLatches::acquire                       -> kvengine::Result<bool>
```

The three outcomes are distinct:

```text
Ok(true)   all latches acquired
Ok(false)  ordinary contention; waiter state is valid
Err(error) admission failed; never reinterpret as contention
```

`TxnFileLatchTarget::Missing` remains `Ok(false)` from `key_hash_exists`: it means the snapshot contains no live txn-file target, not that a local path disappeared.

`GlobalLatches::acquire` performs the fallible txn-file conflict check before the current invocation mutates region counters, sets `count_added`, appends `waiting_tasks`, or enqueues ordinary hash latches. It converts `LocalFileNotFound` with `Lock.region_id`; all other table errors retain their identity. This ordering avoids a rollback abstraction for the new error path.

Initial scheduling and wakeup have different cleanup because wakeup may carry partial ownership from an earlier contention attempt:

- **Initial acquire error:** the task context and callback exist, but `count_added == false`, `owned_count == 0`, and no waiter/ordinary latch was inserted. Drop the task-slot guard and complete through the existing no-release error path. The task-context owner dequeues the context and consumes its callback exactly once.
- **Wakeup acquire error:** the retained lock may already own a prefix of ordinary latches or region accounting. `acquire_lock_on_wakeup` returns the error through its existing `(region_id, StorageError)` channel; completion uses the normal error path so `owned_count` and `count_added` state is released and successors are awakened.

Latch cleanup does not remove or reinsert lock-wait-manager entries; those have a separate owner and existing cancellation rules. A retry builds a new command, fresh snapshot-derived `TxnFileLatchTarget`, task context, and lock. It never refreshes or reuses the failed waiter's old snapshot target.

### 4. Add a fallible `SnapAccess` read surface

Add exact fallible counterparts in `components/kvengine/src/read.rs`:

```text
try_get(...)                       -> kvengine::Result<Item<'_>>
try_get_non_txn_file_lock(...)     -> kvengine::Result<Item<'_>>
try_multi_get(...)                 -> kvengine::Result<Vec<Item<'_>>>
try_get_newer(...)                 -> kvengine::Result<Item<'_>>
try_has_newer(...)                 -> kvengine::Result<bool>
try_contains_in_older_table(...)   -> kvengine::Result<bool>
try_new_iterator(...)              -> kvengine::Result<Iterator>
try_new_iterator_skip_blob(...)    -> kvengine::Result<Iterator>
try_new_delta_iterator(...)        -> kvengine::Result<Iterator>
Iterator::try_next(...)            -> kvengine::Result<()>
Iterator::try_seek(...)            -> kvengine::Result<()>
Iterator::try_rewind(...)          -> kvengine::Result<()>
Iterator::try_set_range(...)        -> kvengine::Result<bool>
```

The existing `get`, `get_non_txn_file_lock`, `multi_get`, `get_newer`, `has_newer`, `contains_in_older_table`, iterator constructors, and iterator movement methods call their `try_*` counterpart and panic with operation, region, and source-error context. Each wrapper carries `TODO(#6107)` so remaining migrations are searchable. The wrappers contain no read logic of their own and never convert an error into a miss or EOF. This preserves the requested temporary behavior for apply, maintenance, replication, CDC, import, diagnostic, and test paths not converted by this change.

The internal `get_value` path returns `table::Result<table::Value>`. It propagates filter, index, old-index, block, and transaction-file failures instead of manufacturing an invalid value. `try_multi_get` stops at the first error and returns no partial vector.

The `kvengine::read::Iterator` wrapper propagates each inner movement `Result` immediately through the snapshot-context conversion helper. On `Err`, it clears public key/value and blob state before returning the converted kvengine error. The inner table iterator stores the first table error, so repeated wrapper movement converts the same cloned table error with the same region context and never reports EOF. This rule applies to generated sync and async methods. `valid()` remains `bool`; callers may interpret `false` as EOF only after construction and the preceding `try_*` movement returned `Ok`.

`new_memtable_iterator` remains infallible because it contains no file-backed source. `try_new_delta_iterator` is fallible because its stable-table children can load files. A fallible constructor returns no iterator if required metadata/index loading fails; lazy block errors still come from the first movement that needs the block. Blob resolution through `Iterator::val()` remains outside this design; the new `try_*` contract covers only the issue-reported `FdCache` table paths and does not claim to remove unrelated blob failures.

### 5. Propagate through storage readers

Migrate request-serving `CloudStore` and `CloudReader` call sites to the new `try_*` methods and use `?` after every affected point or iterator operation:

- Point reads and value-cache double checks: `src/storage/txn/cloud_store.rs`, `CloudStore` point-read methods.
- Lock checks and ordinary scanners: `src/storage/txn/cloud_store.rs`, lock-check and scanner methods.
- Delta scans and old-value reads: `src/storage/txn/cloud_store.rs`, delta and old-value methods.
- MVCC point/conflict/lock reads and cached iterators: `src/storage/mvcc/reader/cloud_reader.rs`.
- Direct RFStore GET: `components/rfstore/src/store/read.rs`, `ReadExecutor::get_value`.
- Transaction scheduler latch admission: propagate `GlobalLatches::acquire` failures on both initial scheduling and wakeup instead of treating them as contention.

All scanner forms must propagate construction, seek, rewind, forward/reverse movement, version movement, lock-merge, delta, and EXTRA_CF errors. In the `Both` EXTRA_CF validation mode, an error from either full or pruned execution wins; do not compare a partial result with the other execution.

Storage and local coprocessor paths that can return a region error must use the fallible surface. Response behavior remains endpoint-specific:

- RFStore command batches are all-or-error: the first expiration replaces the entire command response, including responses accumulated for earlier subrequests, and no snapshot payload is attached.
- Unary coprocessor and checksum requests are all-or-error: discard all buffered data and return only the region error.
- Coprocessor batch tasks are independently all-or-error: the failed task contains no data and carries its region error; completed sibling tasks remain valid.
- Local coprocessor streaming remains prefix-visible. An error discards the current unreturned chunk and is emitted as the next region-error response. Chunks already sent cannot be retracted, and the server must not retry or fall back after any chunk has been externally emitted.
- Remote DAG execution is complete-body unary; a returned snapshot-expiration region error is not a transport failure and does not trigger remote retry or local fallback. Relax the `remote_handle_request` debug assertion in `src/coprocessor/remote_dispatcher.rs` that currently assumes a successful remote protobuf response cannot contain `region_error`. Such a response remains `Ok(Response)`, bypasses transport retry and local fallback, and is forwarded unchanged. Remote streaming is not implemented and gains no new contract here.

Other `SnapAccess` consumers, including Raft apply (`components/rfstore/src/store/apply.rs`, `get_lock_for_commit`), replication, CDC/resolved-ts, import, backup, check-table, diagnostics, and remote preparation, continue through the explicit panic-compatible methods unless they already have a correct typed task/retry error. They never receive a raw `LocalFileNotFound`: `SnapAccess` first classifies it as `SnapshotExpired`, then the compatibility wrapper panics with that typed context.

Raft apply is deliberately not mapped to `DataIsNotReady`: it is not an RPC retry boundary, and its current error model only supports encryption apply pause. Its existing “refresh snapshot and retry” branch handles an ordinary empty/stale lookup, not a lazy-load error. A future apply migration requires an apply-native pause/retry design. Consequently, process survival in this change is guaranteed only for migrated request-serving paths.

### 6. Convert snapshot expiration to `DataIsNotReady`

The upper boundary, not kvengine, constructs the region error. This keeps kvengine independent of RPC retry policy.

For direct RFStore GET, migrate `ReadExecutor::get_value` to `try_get`, pass the request peer ID from `RaftCmdRequest.header.peer.id`, and map `kvengine::Error::SnapshotExpired` to the existing RFStore variant:

```rust
rfstore::Error::DataIsNotReady {
    region_id,
    peer_id: request_peer_id,
    safe_ts: 0,
}
```

`safe_ts` is zero because snapshot expiration has no safe-timestamp frontier; zero explicitly means “no usable readiness timestamp”. Do not invent a timestamp or reuse the file-retention duration.

For transactional and coprocessor storage paths, add `mvcc::ErrorInner::CloudKvEngine(#[from] kvengine::Error)` in `src/storage/mvcc/mod.rs` instead of using the existing stringifying `From<table::Error>` conversion. The chain is:

```text
kvengine::Error::SnapshotExpired
  -> mvcc::ErrorInner::CloudKvEngine
  -> txn::ErrorInner::Mvcc
  -> storage::ErrorInner::Txn
```

No step may box or stringify the error. Storage already has `storage::ErrorInner::CloudKvEngine`; add the MVCC variant above rather than duplicating the storage variant. Add explicit `SnapshotExpired` matches in `extract_region_error_from_error` (`src/storage/errors.rs`, `extract_region_error_from_error`) for:

- direct `storage::ErrorInner::CloudKvEngine`, for storage operations that propagate kvengine errors directly;
- `storage::ErrorInner::Txn -> txn::ErrorInner::Mvcc -> mvcc::ErrorInner::CloudKvEngine`, for `CloudStore` point and scan operations.

If a migrated call site wraps MVCC errors in another existing typed variant, add the corresponding explicit arm rather than relying on `StdError::source` traversal. Construct `errorpb::DataIsNotReady` with the snapshot's real region ID and zero for unavailable peer ID and `safe_ts`. The typed protobuf field, rather than its message text, drives client retry behavior.

The coprocessor DAG storage path does not pass through `extract_region_error_from_error`: `TikvStorage` converts `txn::Error` directly to `coprocessor::Error`. Extend `impl From<MvccError> for coprocessor::Error` in `src/coprocessor/error.rs` to match `mvcc::ErrorInner::CloudKvEngine(kvengine::Error::SnapshotExpired { .. })` and construct `coprocessor::Error::Region(DataIsNotReady)`. The existing transaction-error conversion continues delegating nested MVCC errors to this implementation. Without this explicit arm, the generic conversion stringifies the MVCC error as `Other` and the client does not receive a retryable region error. For streaming, this conversion governs the failed response item only and does not imply whole-stream atomicity.

Other kvengine errors retain their existing generic storage/engine mapping. Existing missing-shard or version-mismatch behavior remains `StaleCommand`; it is distinct from a snapshot acquired successfully and expiring during a read.

## Error Flow

```text
FdCache cache miss
        |
        v
File::open(local path)
        |
        +-- ENOENT ----------> table::Error::LocalFileNotFound
        |                              |
        |                              +-- SnapAccessCore(region_id)
        |                              |        |
        |                              |        v
        |                              |   kvengine::Error::SnapshotExpired
        |                              |        |
        |                              |        +-- try_* request path
        |                              |        |       |
        |                              |        |       +-- RFStore
        |                              |        |       |     -> rfstore::Error::DataIsNotReady
        |                              |        |       |
        |                              |        |       +-- storage / MVCC / txn
        |                              |        |             -> errorpb.data_is_not_ready
        |                              |        |             -> coprocessor::Error::Region
        |                              |        |
        |                              |        +-- compatibility method
        |                              |              -> panic with typed context + TODO(#6107)
        |                              |
        |                              +-- GlobalLatches(Lock.region_id)
        |                                       -> SnapshotExpired
        |                                       -> scheduler storage error
        |
        +-- other failure ----> existing table error identity and handling
```

## Compatibility and Rollout

- No data migration, feature flag, or rolling-upgrade protocol is required.
- New enum variants are internal Rust API changes. The shared iterator change is a repository-wide atomic source migration: all implementations and direct callers must compile together even though not every public `SnapAccess` caller migrates to `try_*` in this change.
- `DataIsNotReady` is an existing protobuf field and client-recognized retry signal.
- Existing `SnapAccess` panic wrappers allow the change to land without converting every maintenance/background caller at once. Each wrapper is temporary and searchable by `TODO(#6107)`; direct table-iterator callers still require compile-time migration because the shared trait changes in place.
- The migrated request-serving guarantee is request failure without process panic plus a typed retry signal. Apply and explicitly classified background compatibility callers remain fail-stop until they gain native retry/error models.
- Log the region ID and file ID at the upper conversion or panic boundary. Paths may appear in failure logs but must not be metric labels.
- Successful movement adds no new explicit heap allocation or key/value copy and preserves the current sync/async dispatch shape. It does add `Result` discriminant handling and can enlarge errors or generated futures. Capture the path only on ENOENT and move it during conversion. Terminal iterators make one failure-path clone to both retain and return the first owned error, then one clone for each repeated movement; these clones do not affect the successful-read allocation guarantee.
- Compare scan, reverse-scan, version-scan, and seek-scan benchmarks before and after the implementation. A statistically meaningful same-environment regression or any new per-movement allocation blocks release pending investigation; do not respond with speculative boxing or a second iterator-result abstraction.

## Validation

### Unit tests

- `FdCache`: ENOENT preserves file ID/path; deterministic non-ENOENT injection remains ordinary I/O; failed opens release the cache guard so a later open can proceed.
- SST: constructor-time index failure and movement-time old-index, filter, current-block, and old-version-block failures are returned and never interpreted as absence/EOF.
- Transaction file: hash-index and block failures are returned; a successful hash-index fallback still returns the correct value, while a fallback seek failure wins over “not found”.
- Composite iterators: a child failure is returned before cache reset, heap removal/reordering, table publication, or chunk transition; only successful invalidity is treated as EOF. `ConcatIterator` never publishes a candidate child/index before successful construction and rewind.
- Direct table consumer: a compaction-style iterator that fails after yielding data returns the error instead of reporting partial successful output.
- Iterator contract: construction starts invalid; ordinary exhaustion and repeated `next` return `Ok` while invalid; the first `Err` leaves the iterator terminal and invalid with cleared state; repeated `next`, `next_version`, `seek`, and `rewind` return the same stored error without another child access.
- Default helpers and dispatch: stats helpers record only after successful movement, `seek_to_version`, `next_all_version`, and debug dump helpers preserve the original error, and all four sync/async dispatch macros return errors unchanged.
- Overlap probes: an index or seek failure propagates through `SsTable`, L0, flush, and compaction instead of becoming conservative overlap. The deliberate no-probe asynchronous `has_overlap_loose -> Ok(true)` policy remains unchanged.
- Transaction latches: hash-index ENOENT returns `SnapshotExpired` from both initial acquire and wakeup paths and never becomes `false`, contention, or panic. Initial failure leaves counters/queues/waiters empty and uses no-release completion; wakeup failure releases prior partial ownership, wakes successors, and delivers the callback exactly once. `TxnFileLatchTarget::Missing` remains an ordinary non-conflict.
- `SnapAccess`: point get, forward/reverse scan, version iteration, and sync/async paths convert only `LocalFileNotFound` to `SnapshotExpired`.
- Upper conversion: direct storage and nested MVCC/txn `SnapshotExpired` produce `errorpb.data_is_not_ready`; other table errors do not.
- RFStore batching: an earlier successful subrequest followed by expiration produces one error-only command response with no accumulated responses or snapshot payload.
- Coprocessor: unary/checksum discard all data on expiration; a failed batch task has no data while sibling tasks remain valid; streaming discards the current unreturned chunk, preserves already-emitted prefix chunks, emits the region error next, and performs no retry/fallback after emission; remote expiration is not retried as a transport failure.
- Compatibility adapters: an intentionally unmigrated caller panics with operation, region, and typed `SnapshotExpired` context, proving that it does not silently convert the error to a miss while keeping the process-survival guarantee scoped to migrated paths.

### Failpoint integration tests

Add tests under `tests/cloud_engine_failpoints/` because file-removal and cache-manipulation failpoints are global:

1. Build an old snapshot that references an SST or transaction file.
2. Complete a metadata transition, such as compaction/flush, that replaces that table, and acquire a fresh snapshot that references the replacement files.
3. Expire/remove the old table's FD-cache entry and unlink only the retired old path.
4. Exercise each issue-reported lazy-load class through a migrated request-serving point, scan, MVCC, or transaction-latch path, covering synchronous and asynchronous execution.
5. Assert the old request returns `data_is_not_ready` with the real region ID, peer ID where available, and `safe_ts = 0`; the process remains alive.
6. Retry through the already-created fresh snapshot and assert the read succeeds from replacement metadata/files.

Retain regression coverage showing that an already-open FD can continue reading an unlinked file. This behavior is valid and means expiration may be observed only after descriptor eviction.

### Build, lint, and performance gates

Compile both generated iterator modes and deny discarded results:

```bash
cargo check -p kvengine --no-default-features --features is_sync
cargo check -p kvengine --no-default-features --features is_async
RUSTFLAGS="-Dunused_must_use" cargo check -p kvengine --no-default-features --features is_sync
RUSTFLAGS="-Dunused_must_use" cargo check -p kvengine --no-default-features --features is_async
cargo clippy -p kvengine --no-default-features --features is_sync -- \
  -Dunused_must_use -Dclippy::let_underscore_must_use
cargo clippy -p kvengine --no-default-features --features is_async -- \
  -Dunused_must_use -Dclippy::let_underscore_must_use
```

Compile affected workspace targets, including kvengine, rfstore, storage/coprocessor, CDC/replication/background callers, and tests, so every shared-trait implementation and direct caller is migrated. Run targeted tests rather than the entire workspace test suite:

```bash
cargo test -p kvengine --lib table -- --nocapture
cargo test -p kvengine --lib txn_file -- --nocapture
cargo test -p tests --test cloud_engine_failpoints \
  --features failpoints,testexport <new_test_filter> -- --nocapture
cargo test -p tests --test cloud_engine \
  --features testexport <affected_test_filter> -- --nocapture
make format
make clippy
```

Treat Clippy warnings and discarded-result lints as failures. Compare existing kvengine/storage forward, reverse, version, and seek-scan benchmarks before and after on the same host/toolchain/configuration. Reject any new per-movement allocation; investigate any statistically meaningful throughput or latency regression before release.

## Prior Work

- PR #5478 retains compaction input descriptors and propagates compaction errors across a local-GC race.
- PRs #5635/#5639 bound CDC incremental-scan lifetime before local-file GC.
- Draft PRs #4653, #4686, #4699, and #4705 provide partial iterator, SST, filter, and transaction-index error propagation patterns.

These changes are implementation precedents, but none defines the complete `LocalFileNotFound -> SnapshotExpired -> DataIsNotReady` contract proposed here:

- #4653 leaves movement and old-index panic hazards and has no complete test matrix.
- #4686 demonstrates typed point-read propagation but retains conservative error-to-boolean behavior that this design rejects.
- #4699 handles checksum failure and fallback, not all malformed transaction-index/data-block cases.
- #4705 provides the strongest SST bounds-validation pattern but retains panicking table-layer adapters that this design removes.
- #5478 protects compaction inputs only; it does not lease retained `SnapAccess` paths.
- #5635 uses cooperative CDC deadline checkpoints and cannot cancel an already-running read. #5639 is its release-branch cherry-pick, not a separate implementation.
