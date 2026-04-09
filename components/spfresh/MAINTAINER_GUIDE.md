# SPFresh Maintainer Guide

This document records non-obvious design choices, invariants, and maintenance workflows for `components/spfresh`.

Status: reflects current behavior in this repository. If you change an invariant or storage/state-machine behavior, update this document in the same patch.

## 1. Scope and reading strategy

This guide focuses on:

- correctness-critical invariants,
- state transitions and concurrency behavior,
- storage encoding and transaction semantics,
- cache behavior and common pitfalls.

Suggested read order for new maintainers:

1. `src/lib.rs`
2. `src/index.rs`
3. `src/partition_meta.rs`
4. `src/encoding.rs`
5. `src/fixup/worker.rs`
6. `src/fixup/split.rs`
7. `src/kvstore.rs` and `src/kvtxn.rs`
8. `src/searcher.rs` and `src/search_set.rs`
9. `src/index_manager.rs`

## 2. Component boundaries

`spfresh` owns:

- vector index logic (insert/search/delete/routing),
- background fixup orchestration and split execution,
- TiKV-backed store/transaction adapters,
- process-local index lifecycle management.

`spfresh` does not own:

- query planner / SQL semantics,
- external index-config schema encoding format,
- distributed task orchestration outside this crate.

## 3. Data model and KV layout

### 3.1 Tree model

- A partition is the basic storage/search unit.
- Leaf partitions store user vectors keyed by `ChildKey::VectorKey`.
- Interior partitions store child partition centroids keyed by `ChildKey::PartitionKey`.
- Levels increase from leaf to root (`LEAF_LEVEL == 1`).
- Root partition key is fixed (`ROOT_KEY == 1`).

### 3.2 Partition metadata split

Partition metadata is intentionally split across multiple keys (`encoding::PartitionMetaItem`):

- `State` (`item=0`): authoritative state-machine record (`level`, state details, timestamp).
- `Centroid` (`item=1`): centroid blob (raw `f32` vector in storage/ROT space; never quantized).
- `Hints` (`item=2`): frequently updated `(data_version, count_hint)`.

On-disk key/value shape (see `src/encoding.rs` for the exact encoding):

- Key: `[index_prefix][partition_key:u64][level=INVALID_LEVEL(0)][item:u8]`
- Values:
  - `State`: `level:u32 | state:u32 | target1:u64 | target2:u64 | source:u64 | timestamp_nanos:u64`
  - `Centroid`: `centroid_len:u32 | centroid_f32_bytes...`
  - `Hints`: `data_version:u64 | count_hint:u32 | reserved:u32`

Important: there is intentionally no legacy metadata key
`[index_prefix][partition_key:u64][level=0]`. That would be a prefix of the
item keys, and TiKV split logic does not support one KV key being a prefix of
another.

Why split:

- avoid rewriting large centroid blobs when only state/hints change,
- isolate lock/CAS record (`State`) from high-churn hint updates,
- keep caching/version checks cheap via `Hints.data_version`.

### 3.3 Canonical lock/CAS key

`PartitionMetaItem::State` is the canonical lock/CAS key for partition-level state transitions.
Do not introduce alternate "authoritative" metadata records.

In addition:

- All state transitions validate-and-update the `State` record under a pessimistic lock on this key.
- When updating partition state/metadata, also update `Hints` (even with a delta of `0`) so
  `Hints.data_version` changes and process-local caches can be invalidated reliably.

### 3.4 Index metadata keys

`index_meta::IndexMetaItem` currently includes:

- `MaxPartitionId`: partition ID allocator state,
- `IndexConfig`: raw serialized config blob for consistency checks,
- `AppliedBaseTs`: latest base-table timestamp applied into the index,
- `IndexState`: incremental CDC lifecycle state (`Building`/`Ready`/`NeedsRebuild`),
- `IncrementalOwnerLease`: current incremental CDC owner ID plus lease expiry timestamp.

### 3.5 Vector KV keys and values

Vector entries live under the same index prefix:

- Interior partitions store child centroids:
  - Key: `[index_prefix][partition_key][level][child_partition_key:u64]`
  - Value: encoded `f32` bytes (centroid in storage/ROT space)
- Leaf partitions store user vectors:
  - Key: `[index_prefix][partition_key][level][primary_key_bytes]`
  - Value: encoded leaf payload in storage/ROT space:
    - Current format is SPFresh RaBitQ (see `quantize::rabitq`, encoded by
      `encode_leaf_value_rabitq`), a fixed-size absolute-vector quantization (1-bit sign + 6-bit
      magnitude per dim) so split/merge can move/copy raw value bytes by `child_key`.
    - Treat this as a repo-local `RaBitQ7`, not a paper-equivalent RaBitQ implementation:
      the payload also stores per-vector `vl`, `rough_bias`, and `rough_error`. `vl` is the
      least-squares scale for the already-chosen sign/magnitude codes (not merely the initial
      `max_abs/63` quant step), so the stored norm/error describe the tightest reconstruction
      representable by that payload. The runtime leaf search path then expands the bitstreams into
      flattened signed magnitudes before calling the `dot_f32_i8*` kernels with the original `f32`
      query.
    - Consequence: "try 1-bit / 3-bit" is not a small `EX_BITS` tweak in the current design.
      It would require a new payload format, in-memory leaf layout, query-time kernel, and bound
      derivation; simply shrinking the stored magnitudes does not automatically reduce the current
      leaf-search RAM/CPU hot path.

- Leaf partition payloads are stored as RaBitQ7-quantized bytes in storage/ROT space; exact distances require fetching original vectors from the base table (rerank) when needed.

Read-path decoding notes:

- When loading partitions via `scan`, `encoding::decode_vector_value_owned` may retain the raw value
  buffer and store vectors as bytes-backed `Vector` values when alignment permits. This avoids an
  extra `Vec<f32>` allocation and memcpy in cache-miss / warmup paths.
- Leaf partitions that store RaBitQ payloads do not keep full vectors in memory. The in-memory
  `Partition` representation uses `LeafRabitqPartition` (parallel arrays of quantized fields/codes).
  Background fixups (split/merge) that need exact distances/centroids fetch base-table vectors
  from TiKV table rows (outside the index prefix) and then transform them into storage/ROT space
  (see `tikv_row_vector`).
- If callers need to mutate a decoded vector, `Vector::as_mut_slice` will materialize the bytes-backed
  representation into an owned `Vec<f32>`.

## 4. State machine and fixups

### 4.1 Partition states in active use

`partition_meta::PartitionState` includes:

- `Ready`
- `Splitting`
- `Merging`
- `Updating`
- `DrainingForSplit`
- `AddingLevel`
- `DeletingForSplit`

Operation gates are centralized on state helpers (`allow_add`, `allow_remove`, `allow_merge`, `can_skip_remove`).

### 4.2 Split flow (implemented)

Split is implemented as idempotent steps (see `fixup/split.rs`), roughly:

1. `Ready -> Splitting` (allocate two targets).
2. Create target partitions as `Updating`.
3. Wire targets into parent/root path.
4. `Splitting -> DrainingForSplit` and move/copy vectors.
5. Finalize:
   - non-root path: source becomes `DeletingForSplit`, then removed from parent (metadata tombstone retained),
   - root path: root becomes `AddingLevel` and level increases.
6. Target partitions transition to `Ready` and may trigger follow-up split scheduling.

Copy steps are allowed to refresh a target's expected metadata once if the
target stayed on the same level and still `allow_add()`s. This only tolerates
same-partition-key CAS drift such as `Updating -> Ready`; it must not cross
into a different `Updating(source)`.

Key behavior:

- steps are idempotent and race-safe,
- temporary duplicates are expected during copy-then-delete phases,
- search correctness depends on `SearchSet` de-duplication.

Maintainer notes:

- Root vs non-root differs only in finalization:
  - root: enters `AddingLevel` and increases its level (root key stays `1`),
  - non-root: source enters `DeletingForSplit`, is removed from its parent, and a metadata tombstone remains.
- Safety valve: the source partition is only cleared when **both** targets exist, are `Updating`, and
  have `state_details.source == source_partition_key` (plus level checks). Otherwise the split must abort
  to avoid deleting vectors that were not copied.
- `single_step=true` (used in tests) advances only one protocol step and suppresses implicit recursive follow-up split enqueueing.

### 4.3 Merge flow (implemented for non-root partitions)

Merge is implemented as an incremental non-root-only fixup:

1. `Ready -> Merging`, but only if the source has another same-level `Ready` sibling.
2. Move vectors (leaf payload vectors or interior centroids) to the closest same-level sibling that currently allows inserts.
3. Once the source is empty, remove its child reference from the parent and leave the source metadata
   tombstoned in `Merging`.

Maintainer notes:

- Root partitions are not mergeable; they have no same-level sibling target.
- Insert fallback for `Merging` partitions is resolved from the current parent/sibling set rather than
  persisting merge targets in metadata.
- Deletes must continue to search `Merging` partitions; unlike split draining, merge moves vectors rather
  than leaving durable duplicate coverage behind.
- Merge fixups use the same retry/backoff pattern as split for retryable metadata conflicts.

### 4.4 Split scheduling policy

`Index::should_enqueue_split_fixup` allows enqueue when:

- partition is oversized and `Ready`, or
- partition is in split-related state long enough to be considered stalled.

Queue behavior (`fixup/processor.rs`):

- deduplicates by `(FixupType, partition_key)`,
- bounded by `max_fixups`,
- overflow is dropped intentionally and tracked by metrics.
- publishes pending-count changes to async waiters; bulk-ingest callers can use
  `FixupProcessor::wait_pending_count_at_most` to wait for backlog relief
  without polling.
- unexpected fixup failures apply a per-key cooldown with exponential backoff (to avoid rapid re-enqueue loops under
  persistent bugs/misconfiguration); suppressed enqueues are tracked as dropped reason `cooldown`.

Retry behavior (`fixup/split.rs`):

- Split fixups treat `FixupError::RetryableAborted` as retryable and retry the protocol in-place with backoff (plus jitter).
  This is important for forward progress under concurrent foreground inserts/searches and avoids leaving partitions stuck
  in intermediate states (e.g. `Updating`).
- `FixupError::Aborted` is treated as a no-op success (the fixup is retired).

## 5. Write paths

### 5.1 Insert

`Index::insert`:

- transforms query to storage space (ROT, plus cosine normalization),
- routes to target partition via search,
- writes via `Txn::add_to_partition` (overwrites if the key exists; hint updates are best-effort),
- optionally enqueues split fixup using projected post-commit count.

`Index::search_for_insert` is a routing-only API for callers that write KV rows themselves. It also performs an
inconsistent leaf scan (outside the current transaction) to decide whether the target partition may need a split.

### 5.2 Batch insert

`Index::batch_insert` is a two-phase path:

1. Route all records first (no metadata locks held).
2. Apply writes using `Txn::add_to_partitions_batch` with deterministic metadata-lock order.

Record batches contain encoded vector values that are already in storage (ROT) space.
Split/fixup code often moves/copies raw encoded bytes to avoid decode/re-encode.
The initial routing pass also caches each record's exact transformed vector;
reroute paths must reuse that cache instead of decoding approximate RabitQ leaf
bytes or re-running ROT/normalization on rejected records.

If any partition is missing/disallows add:

- transactional layer returns `AddToPartitionsBatchOutcome::Retry`,
- no vector writes are applied,
- caller reroutes rejected partitions and retries.

This all-or-retry contract is critical.

### 5.3 Delete

`Index::delete` is best effort.

- It may fail to locate a vector and return `false`.
- Dangling references can temporarily remain under concurrency/fixup races.
- `Merging` partitions are still searched for delete until they are empty and detached from the tree.

## 6. Search path

`Searcher` performs top-down beam traversal of the tree.

- It can produce multiple batches with partial ordering guarantees.
- Non-ready root states are handled explicitly (`searcher.rs`).
- `SearchSet` performs final ranking and de-dup by `ChildKey`.

Important user-facing behavior:

- `SearchSet::max_results` defaults to `0`; callers must set it.
- Returning vectors is controlled by `SearchSet::include_vectors` (interior results can return centroid vectors; leaf results never return vectors—fetch exact row vectors from TiKV/table storage when needed for rerank/return).
- Leaf results may be approximate when leaf partitions store quantized payloads:
  - `Partition::search` for quantized leaf partitions computes a rough `query_distance` plus
    `SearchResult.error_bound`.
  - Leaf results never include vectors; callers must fetch base-table vectors to rerank or return
    exact row vectors.
- Quantized leaf search keeps partition-local top candidates by child index before pushing into the
  global `SearchSet`.
  - Rationale: avoid cloning `ChildKey::VectorKey(Bytes)` for candidates that will be discarded
    locally anyway.
  - Invariant: each partition only needs to contribute its own top `SearchSet::max_results`
    candidates, because a worse candidate from the same partition cannot enter the global top-k once
    that partition already has `k` better candidates.

## 7. ROT and metric invariants

All persisted vectors are in transformed (ROT) space.

Normalization behavior:

- `Cosine`: transformed query and insert vectors are normalized; routing centroids are stored as unit vectors.
- `InnerProduct`: routing centroids are normalized (spherical routing), leaf vectors are not globally normalized by default.
- `L2Squared`: no normalization.

For spherical metrics (`Cosine` and `InnerProduct`), note that `PartitionMetadata.centroid` is a mean centroid
and is not guaranteed to be unit-normalized; only routing centroids stored inside partitions are normalized.

Do not mix original-space and ROT-space vectors in the same partition payload.

## 8. Transactions and caches

### 8.1 Store opening modes

- `KvStore::new`: may initialize allocator metadata; does not enable process cache by default.
- `KvStore::open_existing`: read-only open path that avoids initialization side effects and does not enable process cache by default.

### 8.1.1 Transaction modes

`KvStore` exposes two transaction runners:

- `run_transaction`: pessimistic write transaction, with process-local caching disabled. Txn-local partition caching is disabled by default and is enabled explicitly by bulk paths (e.g. `Index::batch_insert`).
- `run_snapshot_transaction_at`: read-only snapshot transaction at an explicit `read_ts`, with process-local caching enabled and txn-local caching disabled.

Snapshot reads can be executed at a caller-chosen MVCC timestamp (e.g. a statement `start_ts`).
When using `PartitionCache`, entries are validated by `Hints.data_version`, so snapshot reads at
older timestamps generally do not hit the process-local cache (but they remain correctness-safe).

### 8.2 Root creation

Root partition metadata is created lazily in write/locking paths when absent (`KvTxn::create_root_partition`).
Read-only fetches (`for_update=false`) of a missing root return `PartitionNotFound`.

### 8.3 Cache model

`KvTxn` uses one of three strategies per transaction:

- process cache (`PartitionCache`) for snapshot searches,
- txn-local cache (`TxnPartitionCache`) for bulk write routing within a single txn (e.g. `Index::batch_insert`),
- no partition caching (default for other write transactions).

Process and txn caches are intentionally not enabled together.

Direct `KvStore` constructors do not install a process-local cache by default.
When SPFresh is hosted in `tikv-worker`, one shared `PartitionCache` is owned
by the process-local `IndexManager` and reused across indexes.
The cache entry key includes
`(keyspace_id, table_id, index_id, partition_key, exclude_leaf_vectors)`
and total capacity comes from worker config.

The current process cache implementation is intentionally read-optimized:

- entries live in a concurrent `DashMap`,
- `get` only performs map lookup, `Hints.data_version` validation, and sets a
  per-entry reference bit (only on false->true transitions to reduce write
  contention),
- insertion/eviction serializes on a small mutex-protected state block,
- eviction uses per-level second-chance FIFO queues, scanned from low level to
  high level, so partitions closer to the root are protected more strongly.

Queue membership is approximate by design. Stale queue items (for removed keys,
replaced keys, or entries whose level changed) are skipped lazily during
eviction rather than being cleaned up eagerly on the read path.

Cache-hit validation additionally checks:

- `Hints.data_version`.

Snapshot-cache lookups batch-read `Hints` for version validation only when an
in-memory cache entry exists for that partition key (unless a caller explicitly
disables validation for read-only, immutable-index workloads via
`Txn::set_search_process_cache_validation(false)`). Cold-cache misses fetch
`State+Centroid+Hints` together before scanning vectors.

`Hints.data_version` is set to the transaction start timestamp version when writing hints, and is bumped on:

- vector mutations (add/remove),
- state transitions (e.g. state updates that write `Hints` with a delta of `0`).

### 8.4 Count hints

`Hints.count_hint` is a best-effort size signal for scheduling and threshold checks.
It is not an exact source of truth.

### 8.5 Lock ordering and deadlock avoidance

- Multi-partition operations lock `PartitionMetaItem::State` keys (not centroid/hints keys).
- Prefer `batch_get_for_update`-based helpers (e.g. `get_partition_states_with_lock`) and deterministic key sorting
  (`Txn::add_to_partitions_batch`) to avoid deadlocks between concurrent writers.

## 9. IndexManager invariants

`index_manager::IndexManager` enforces one active in-process instance per `(keyspace_id, table_id, index_id)`.

- `get_or_init`: may initialize missing index-config value.
- `get_or_load`: read-only loading path; validates existing config and returns `IndexNotFound` if config is missing.

Both paths validate index config consistency and ensure `spfresh` metrics are registered on load.

## 10. Observability and debugging

Useful hooks:

- `FixupProcessor::pending_count`
- `FixupProcessor::queue_state`

Metrics are in `src/metrics.rs` (fixup queue, enqueue overflow, dropped reasons including `cooldown`,
split duration histogram `tikv_spfresh_split_fixup_duration_seconds`, batch-insert reroute path counter
`tikv_spfresh_batch_insert_reroute_records_total`, partition cache, index manager calls/latency).

For data-driven tests:

- DDT files live under `tests/testcase/`.
- Set `SPFRESH_DDT_UPDATE=1` to rewrite expected output blocks.

## 11. Common pitfalls

- Assuming merge fixups are implemented.
- Forgetting to set `SearchSet::max_results`.
- Assuming `IndexOptions` has `Default`.
- Treating `count_hint` as exact count.
- Assuming partition state transitions do not change `Hints.data_version` (they do).
- Running concurrent `cargo` commands in this repository (lock contention).

## 12. Change checklist

When changing `spfresh`, verify:

1. State-machine behavior remains coherent (`partition_meta.rs`, fixup paths, tests).
2. Encoding/decoding stays consistent (`encoding.rs` and corresponding tests).
3. Batch insert still satisfies all-or-retry semantics.
4. Cache invalidation/versioning remains correct for writes and split transitions.
5. Relevant docs are updated:
   - `components/spfresh/README.md`
   - `components/spfresh/AGENTS.md`
   - `components/spfresh/MAINTAINER_GUIDE.md`
