# Unified Memory Management Proposal

Status: draft

This proposal summarizes the current memory-control state around remote
coprocessor execution, file bytes, IA segment cache, block cache, meta file
cache, and adjacent derived caches. It proposes a unified accounting model that
keeps the current fast paths but makes ownership, admission, and observability
consistent.

Related work:

- [cloud-storage-engine#5006](https://github.com/tidbcloud/cloud-storage-engine/pull/5006): cop-worker CacheFs strict memory quota on the `dedicated` branch.
- [cloud-storage-engine#5021](https://github.com/tidbcloud/cloud-storage-engine/pull/5021): bound IA remote read memory.
- [cloud-storage-engine#5048](https://github.com/tidbcloud/cloud-storage-engine/pull/5048): port coprocessor endpoint memory quota.
- [cloud-storage-engine#5423](https://github.com/tidbcloud/cloud-storage-engine/pull/5423): copy cached SST index/filter and avoid fill-cache inserts for scan-only reads.
- [cloud-storage-engine#5444](https://github.com/tidbcloud/cloud-storage-engine/pull/5444): account IA segment bytes with strict file quota.

## Problem Statement

The codebase now has several independent memory protection mechanisms:

- Request-level admission for coprocessor execution.
- Snapshot/file loading guards in cloud worker remote coprocessor.
- Cache weight limits for block, metadata, IA, columnar, vector, and FTS caches.
- Strict quotas attached to downloaded file bytes in some paths.
- IA segment live bytes admitted by strict file quota, with IA cache capacity
  still controlling segment residency.

Each mechanism is locally reasonable, but their accounting boundaries differ:

- A cache cap only sees bytes while an entry is resident in the cache.
- A request guard sees only bytes estimated at request admission time.
- A file-byte quota sees actual `Bytes` clones only if the quota guard is held by
  the same owner as the bytes.
- An accounting guard held by a cache entry is released too early if a request
  keeps a cloned `Bytes` after the entry is evicted or moved.
- Some reads use mmap/local files and should not be counted as heap-resident
  bytes in the same way as downloaded `Bytes`.

The recurring failure mode is "the bytes live longer than the container that
accounted them". The fix should make the owned memory guard follow the bytes,
not the cache map entry.

## Current Inventory

### Coprocessor Endpoint Memory Quota

PR #5048 adds `server.end-point-memory-quota` to the TiKV coprocessor endpoint.
The endpoint owns a `MemoryQuota` and request execution allocates an
`OwnedAllocated` before spawning work into the read pool. The current admission
estimate includes request metadata such as resource tags, tracker state,
remote-dispatch precharge bytes, and the future's stack object size. Rejection
maps to `ServerIsBusy` so the client can retry.

This is a request-concurrency gate, not an exact RSS model. It does not fully
cover response payloads, indirect heap captured by futures, all remote-dispatch
range duplication, or file/cache bytes loaded after admission. It is still
valuable because it bounds the number of heavy in-flight requests.

Current code index:

- `src/coprocessor/endpoint.rs`: `Endpoint::memory_quota`,
  `read_pool_spawn_with_memory_quota_check`.
- `src/coprocessor/config_manager.rs`: online update for
  `end_point_memory_quota`.
- `src/server/config.rs`: default is max(500 MiB, 12.5% of system memory).

### Cloud Worker Remote Cop MemoryLimiter

Cloud worker remote coprocessor constructs `SnapAccess` from request body
pieces: cop request protobuf, memtable bytes, and snapshot/change-set bytes.
`SnapAccess::construct_snapshot` acquires a `MemoryLimiterGuard` and the server
holds it until coprocessor execution finishes.

With IA disabled, the snapshot guard estimates table bytes from the snapshot
metadata. With IA enabled, it avoids that estimate to prevent double-counting
because IA data blocks are fetched lazily through the IA manager and caches.

Current code index:

- `components/cloud_worker/src/server.rs`: `handle_remote_coprocessor` and
  `handle_remote_coprocessor_internal`.
- `components/kvengine/src/read.rs`: `SnapAccess::construct_snapshot`.
- `components/cloud_worker/src/lib.rs`: `memory_upper_threshold` derives the
  cloud-worker `MemoryLimiter` cap.

Current limitation:

- The full HTTP request body is already resident before snapshot construction.
- The guard is approximate; it does not automatically follow later `Bytes`
  clones in file/cache paths.

### IA Disabled Strict File Memory Quota

PR #5423 and adjacent work make the IA-disabled cloud-worker file path use
`strict_file_memory_quota`. `Shard::prepare_file` reserves bytes before
downloading an SST when `FileMeta::size_hint_for_download()` is available. The
downloaded bytes are wrapped with `Bytes::from_owner(FileWithQuota { ... })`,
so the quota is released only after the last `Bytes` clone drops.

This is the right ownership model for heap-resident whole-file bytes.

Current code index:

- `components/cloud_worker/src/lib.rs`: `strict_file_memory_quota` defaults to
  80% and has a 2 s wait timeout.
- `components/kvengine/src/shard.rs`: IA-disabled `prepare_file`.
- `components/kvengine/src/dfs/mod.rs`: `FileWithQuota` and
  `reserve_quota_async`.
- `components/kvengine/src/meta.rs`: `FileMeta::size_hint_for_download`.

Current limitation:

- It covers only file types with a size hint. No-hint fallbacks are tracked by
  `kv_engine_strict_file_memory_quota_nohint_fallback_total`.
- It is a separate quota from cloud-worker `MemoryLimiter`; both are derived
  manually from process memory.

### Dedicated Branch CacheFs Strict Quota

PR #5006 applies the same `Bytes::from_owner(FileWithQuota { ... })` pattern to
the `dedicated` branch CacheFs/cop-cache. It closes three CacheFs blind spots:

- Cached-but-unreferenced bytes: cache resident entries.
- Evicted-but-referenced bytes: in-flight tasks still holding clones.
- Insert-rejected bytes: downloaded bytes that moka did not keep.

The important lesson is portable: cache capacity and memory safety quota must
be separate. Cache capacity drives replacement and hit ratio. Strict quota
tracks actual live bytes until the last clone drops.

Current cloud-engine status:

- The exact `CacheFs` implementation from #5006 is not present on current
  `cloud-engine`.
- The same accounting pattern exists in IA-disabled strict file bytes and should
  be reused rather than reimplemented per cache.

### IA Segment Memory

PR #5021 originally added IA remote-read memory admission with an IA-specific
semaphore. #5444 changes the target model: IA remote segment reads reserve from
the cloud-worker `strict_file_memory_quota`, and the returned segment bytes are
wrapped with `Bytes::from_owner(FileWithQuota { ... })`.

The IA S3-FIFO cache capacity is still the residency and replacement budget.
For example, if IA memory cache is configured around 10% of the process/pod
budget, that 10% continues to decide how many segments stay in memory. Extra
live bytes caused by concurrent requests, remote-read handoff, or L0 SST files
held by in-flight cop requests are limited by `strict_file_memory_quota` rather
than by the IA cache capacity itself.

`LocalSegmentMap` uses `DashMap` so remove/replace drops map-held values
promptly, but quota is released only when the last clone of the accounted
`Bytes` drops.

Current code index:

- `components/cloud_worker/src/lib.rs`: passes `strict_file_memory_quota` into
  the IA manager.
- `components/kvengine/src/ia/manager.rs`: reserves strict file quota before
  remote segment DFS IO.
- `components/kvengine/src/ia/types.rs`: `FileSegmentData::InMem`.
- `components/kvengine/src/ia/queue.rs`: S3-FIFO handoff to local store.

Current limitation:

- IA segment live bytes and IA-disabled whole-file bytes now share the same
  hard quota, but metrics should still separate the source labels so operators
  can see whether pressure comes from whole-file downloads, IA segment
  concurrency, or metadata.
- The current shared quota has no per-source soft reservation. A large burst of
  data segments can still compete with metadata unless the next phase adds
  labels/reservations.

### Block Cache

The kvengine block cache currently uses quick-cache and a weighted capacity.
After #5423, the block cache stores `CacheItem::Block(Bytes)`,
`CacheItem::Filter(Arc<BinaryFuse8>)`, and `CacheItem::Index(Arc<Index>)`.
The weight includes key size, cache item overhead, and the value's estimated
size.

Important improvements from #5423:

- `load_index(fill_cache)` and `load_old_index(fill_cache)` avoid inserting
  indexes on cache-neutral reads.
- Cached index/filter data is copied when the source `Bytes` is shared, so a
  cached index/filter does not pin a whole `InMemFile`.
- IA-disabled analyze/checksum/compaction paths can use `fill_cache=false`, so
  they avoid filling the cop block cache.
- Cloud-worker `MemoryLimiter` subtracts `cop_block_cache_size` only when IA is
  enabled, because only that mode should fill the cop block cache on the remote
  DAG path.

Current code index:

- `components/kvengine/src/table/sstable/sstable.rs`: `BlockCache`,
  `CacheItem`, `load_index(fill_cache)`, filter/index copy-on-shared-buffer.
- `components/cloud_worker/src/lib.rs`: IA-conditional block-cache reservation
  in the `MemoryLimiter` cap.

Current limitation:

- The quick-cache weight cap does not follow clones after eviction. If a block
  is evicted while an iterator still holds its `Bytes`, the cache cap no longer
  accounts those bytes.
- This is less dangerous than whole-file bytes, but it is still the same
  lifecycle class: cache-resident accounting is not live-byte accounting.

### Meta File Cache

Cloud worker creates `meta_file_cache` with capacity
`cop_block_cache_size / 4`. It is a quick-cache keyed by file id and stores
`Arc<dyn File>`. The weight is `File::mem_size() + 8`.

For IA files, the cached `IaFile` holds:

- A table meta file (`Arc<dyn File>`).
- Segment offsets.
- An IA manager handle.

`IaFile::mem_size()` counts table meta file size plus segment-offset metadata,
not remote data blocks. This means meta-file cache is a metadata budget, not a
data-block budget.

Current code index:

- `components/kvengine/src/context.rs`: `new_meta_file_cache`,
  `MetaFileCacheWeighter`.
- `components/cloud_worker/src/lib.rs`: `meta_file_cache_size`.
- `components/kvengine/src/shard.rs`: IA `prepare_file` uses
  `meta_file_cache.get_or_insert_async`.
- `components/kvengine/src/ia/ia_file.rs`: `IaFile::mem_size`.

Current limitation:

- The cache cap only counts while the entry is resident. Request-owned
  `Arc<dyn File>` can outlive eviction.
- Meta bytes are small relative to data bytes, but issue #5402 showed
  `meta_file` can remain alive outside `meta_file_cache` if in-flight SSTable
  refs hold it.

### Derived Caches

Columnar, vector, FTS, object cache, and native BR cache use separate
quick-cache or local cache mechanisms:

- `ColumnarMetaCache`: default capacity is system memory / 500.
- `ColumnarFileCache`: item count plus approximate `file.mem_size()`.
- `VectorIndexCache`: capacity from vector config; removes entries when IA
  segments become invalid.
- `FtsCache`: capacity from config; stores mmap guards and intentionally does
  not count OS page-cache bytes as cache weight.
- `ObjectCache`: quick-cache over object key and `Bytes`.

These caches should be included in process-level budget reporting, but they
should not all be forced into the same hard quota immediately. Some values are
heap `Bytes`; some are mmap-backed; some are metadata handles.

## Design Principles

1. Cache capacity is not memory safety.
   Cache capacity controls residency and hit ratio. Hard memory quota controls
   whether a process can admit more heap-resident bytes.

2. The quota guard must follow the bytes.
   If a value is represented as `Bytes`, store the allocation guard in the
   `Bytes::from_owner` owner whenever clones can outlive the cache entry.

3. Request admission and data-byte admission are different layers.
   Request guards should bound concurrent work. Data-byte guards should bound
   heap-resident file/block/segment bytes.

4. Metadata and data bytes need separate budgets.
   `meta_file_cache`, SST index/filter, columnar metadata, and FTS metadata
   should not steal all budget from data blocks, and data blocks should not
   evict critical metadata blindly.

5. Mmap/page-cache bytes are not heap bytes.
   We should track them for observability, but not charge them the same way as
   downloaded heap `Bytes`.

6. Error semantics must be typed.
   Memory pressure intended for retry should propagate as a typed retryable
   error. String matching in server handlers should be removed.

## Proposed Architecture

### 1. Add a Common Memory Pool Abstraction

Introduce a shared abstraction in `tikv_util::memory` or a small kvengine
resource module:

```rust
pub struct MemoryPool {
    name: &'static str,
    quota: Arc<MemoryQuota>,
    wait_policy: WaitPolicy,
}

pub enum WaitPolicy {
    FailFast,
    Wait { timeout: Duration },
}

pub struct MemoryReservation {
    pool: Arc<MemoryQuota>,
    bytes: usize,
}
```

The abstraction should provide:

- `try_reserve(bytes) -> Result<MemoryReservation, MemoryQuotaExceeded>`.
- `reserve_async(bytes) -> Result<MemoryReservation, MemoryQuotaTimeout>`.
- Consistent metrics by `pool` label:
  - capacity
  - in_use
  - wait_seconds
  - reject_total
  - nohint_fallback_total, where applicable

This should wrap the existing `MemoryQuota` and `OwnedAllocated` rather than
replacing them in one large refactor.

### 2. Add an Accounted Bytes Helper

Add one helper used by both strict file bytes and IA segment bytes:

```rust
struct AccountedBytesOwner {
    bytes: Bytes,
    reservation: MemoryReservation,
}

impl AsRef<[u8]> for AccountedBytesOwner {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

fn accounted_bytes(bytes: Bytes, reservation: MemoryReservation) -> Bytes {
    Bytes::from_owner(AccountedBytesOwner { bytes, reservation })
}
```

This replaces ad hoc wrappers:

- `dfs::FileWithQuota`
- current IA segment reuse of `dfs::FileWithQuota` from #5444
- future metadata/block-cache owners when needed

The helper should be private at first if public API stability is a concern, but
there should be exactly one implementation pattern.

### 3. Introduce a Process Budget Manager

Cloud worker should derive named pools from one process budget:

```text
memory_upper_threshold
  remote_cop_request_pool
  file_bytes_pool
    whole_file_downloads
    ia_segment_live_bytes
    meta_file_live_bytes
  ia_cache_residency_cap
  block_cache_residency_cap
  meta_file_cache_residency_cap
  derived_cache_pool
  runtime_reserve
```

The first version can keep existing config fields and only centralize
derivation/logging:

- `memory_upper_threshold`
- `cop_block_cache_size`
- `strict_file_memory_quota`
- IA `mem_cap` / small queue cap as a cache residency cap, not a live-bytes
  hard quota
- meta file cache size
- derived cache capacities

The manager should log one startup budget table and export capacity/in-use
metrics per pool. This will immediately expose overcommit such as
`memory_upper_threshold + block_cache + meta_file_cache` accidentally summing
past pod memory.

### 4. Share File-Byte Quota, Keep Cache Caps Separate

Do not merge `strict_file_memory_quota` directly into the current
`MemoryLimiter`. They solve different problems:

- `MemoryLimiter`: request snapshot/in-flight admission, fail-fast guard.
- `strict_file_memory_quota`: live heap file bytes, waits and retries.
- IA segment cache cap: S3-FIFO residency/replacement target, for example the
  existing 10% IA memory cache budget.
- Meta/block cache caps: residency and hit-ratio controls with optional
  live-byte accounting.

The recommended convergence is "one manager, one shared file-byte quota, and
multiple cache residency caps". `strict_file_memory_quota` should account
whole-file bytes, IA segment bytes, and eventually heap metadata bytes. Source
labels or child counters should remain separate for observability and future
soft reservations.

### 5. Make Retryable Memory Errors Typed

Add typed errors such as:

```rust
Error::MemoryQuotaWaitTimeout {
    pool: &'static str,
    requested_size: u64,
    waited_ms: u64,
}
```

Then convert them through kvengine/coprocessor/cloud-worker layers without
losing the type. The current string matching in cloud-worker server handlers
should become a temporary compatibility fallback only.

### 6. Apply AccountedBytes by Lifecycle Risk

Migrate in this order:

1. IA segment request handles.
   #5444 reserves `strict_file_memory_quota` for IA segment bytes and makes L0
   request handles clone the accounted bytes.

2. IA-disabled whole-file bytes.
   Keep using the same strict file quota and `Bytes::from_owner` pattern.

3. Meta file bytes.
   When `IaFile::prepare_table_meta` returns heap `Bytes`, account those bytes
   under the same strict file quota before wrapping them in `InMemFile`. Cache
   eviction should not release the reservation while a snapshot still owns the
   IA file. Keep separate source metrics and consider a small metadata reserve.

4. Block cache heap values.
   Keep quick-cache for replacement, but optionally store accounted `Bytes` for
   block values produced by decompression/local reads. This prevents
   evicted-but-held blocks from escaping the cache budget. This should be gated
   carefully because hot scans can create many small blocks and extra admission
   waits may affect latency.

5. Derived heap caches.
   Convert only entries that are heap-resident and large enough to matter.
   Mmap-backed entries should stay under cache weight/validity tracking and
   process observability, not heap hard quota.

## Proposed Pool Defaults

The exact numbers should be validated with workload tests, but the ownership
model should look like this:

```text
cloud_worker.memory_upper_threshold = 80% pod memory

runtime_reserve                    = 20% pod memory
remote_cop_request_pool            = memory_upper_threshold - known cache pools
file_bytes_pool                    = 60%-80% depending on IA disabled mode
  whole_file_downloads             = source label
  ia_segment_live_bytes            = source label
  meta_file_live_bytes             = source label / optional reserve
ia_cache_residency_cap             = existing IA memory cache target, e.g. 10%
block_cache_residency_cap          = cop_block_cache_size
meta_file_cache_residency_cap      = cop_block_cache_size / 4, or explicit
derived_cache_pool                 = existing per-cache caps
```

Compatibility plan:

- Keep all existing fields initially.
- Add derived budget logging and warnings when configured pools overcommit.
- Only after observing production metrics should we introduce a new structured
  config block for pool overrides.

## Migration Plan

### Phase 0: Land IA Segment Strict-Quota Accounting

Land #5444:

- Route IA segment live bytes through `strict_file_memory_quota`.
- Reuse `FileWithQuota` for IA segment `Bytes`.
- Keep IA cache capacity as S3-FIFO residency/replacement control.
- Add regression coverage where an L0 file held by an in-flight request keeps
  quota after the segment moves from InMem to InStore.

### Phase 1: Common AccountedBytes Helper

Add a small helper and migrate:

- `dfs::FileWithQuota`
- IA segment `FileWithQuota` usage from #5444
- future meta-file accounted bytes

Keep behavior unchanged. This is a refactor with tests proving clone/drop
semantics.

### Phase 2: Typed Memory Pressure Errors

Replace string matching in cloud-worker server handlers:

- `strict file memory quota wait timeout`
- `cachefs strict memory quota wait timeout`

with typed errors propagated through kvengine and coprocessor layers.

### Phase 3: Budget Inventory and Metrics

Add one process-level budget report:

- Startup log table for all pools and configured caps.
- Metrics:
  - `kv_engine_memory_pool_capacity_bytes{pool=...}`
  - `kv_engine_memory_pool_in_use_bytes{pool=...}`
  - `kv_engine_memory_pool_wait_seconds{pool=...}`
  - `kv_engine_memory_pool_reject_total{pool=...,reason=...}`

Map current metrics to pools during migration, then deprecate duplicated names
only after dashboards are updated.

### Phase 4: Metadata Pool

Account IA table-meta heap bytes under a metadata pool:

- Reserve before DFS/local read when the size is known.
- Wrap returned meta bytes with `AccountedBytes`.
- Keep `meta_file_cache` quick-cache weight for replacement.

This closes the issue class where a meta file stays alive outside
`meta_file_cache`.

### Phase 5: Block Cache Live-Byte Accounting

Prototype accounted block-cache values behind a config flag:

- Quick-cache capacity still controls replacement.
- A block-cache memory pool controls live heap block bytes.
- Evicted-but-held blocks keep their reservation until all clones drop.

Measure:

- Remote DAG latency.
- Full scan/checksum behavior.
- Wait/reject rate.
- RSS vs configured pool usage.

### Phase 6: Config Convergence

Once production data is available, introduce one explicit cloud-worker memory
budget section while preserving old fields as compatibility aliases.

Example shape:

```toml
[cloud-worker.memory-pools]
remote-cop-requests = "auto"
file-bytes = "80%"
ia-cache-residency = "10%"
block-cache-residency = "20%"
meta-file-cache-residency = "5%"
meta-file-reserve = "auto"
derived-cache = "auto"
runtime-reserve = "20%"
```

This should be a compatibility layer around the same named pools, not a second
implementation.

## Validation Plan

Unit tests:

- Accounted bytes release reservation only after the last clone drops.
- Cache eviction does not release live-byte reservation while a request handle
  exists.
- No-hint fallback increments the correct pool metric.
- Typed memory timeout survives conversion through kvengine and cloud-worker
  error layers.

Integration/failpoint tests:

- Remote cop IA-disabled full scan with strict file quota pressure returns
  retryable 503, not 500.
- Remote cop IA-enabled L0 segment read keeps strict file quota while
  request-owned segment files are alive.
- Meta file cache eviction does not undercount request-held metadata bytes.

Soak tests:

- TPCC/full scan remote cop with IA enabled and disabled.
- IMPORT INTO checksum/analyze with `fill_cache=false`.
- High-concurrency remote DAG with block cache enabled.
- Mixed workloads where one keyspace pressures file bytes and another uses
  metadata-heavy IA files.

Operational checks:

- RSS should stay below pod limit with predictable headroom.
- Sum of named pool in-use values should explain most heap growth.
- Wait/reject metrics should identify the pool causing 503s.

## Open Questions

- Should block-cache live-byte accounting be enabled by default, or first run
  as metrics-only to understand clone escape volume?
- Should metadata pool capacity be tied to `cop_block_cache_size / 4` or get an
  explicit config knob?
- Should `strict_file_memory_quota` expose per-source soft reservations for
  whole-file downloads, IA segment live bytes, and metadata bytes?
- How should request-body and response-body bytes be accounted without adding
  another full copy or delaying HTTP body reads too much?

## Recommendation

Use a staged convergence:

1. Land IA segment strict-quota accounting (#5444).
2. Add a common `AccountedBytes` helper and migrate existing wrappers.
3. Add typed retryable memory quota errors.
4. Add process-level named pool reporting while keeping current config fields.
5. Account metadata bytes next, because the issue class is already observed.
6. Prototype block-cache live-byte accounting behind a flag before enabling it
   by default.

This path keeps the current performance-sensitive cache designs intact while
making memory safety depend on live ownership rather than cache residency.
