# Performance Optimizations and Tuning

This document summarizes key performance optimizations in kvengine and the
primary knobs used to tune them.

## 1. Caches

Global caches reduce latency and object-store traffic:

- BlockCache for SST/L0 data blocks.
- FdCache for open file descriptors.
- ColumnarMetaCache for columnar metadata sections.
- Optional ValueCache for hot point-get values with SnapVersion validation.
- Vector and FTS caches for derived index reads.
- Meta file cache for quick access to table metadata when IA is enabled.

See `components/kvengine/src/engine.rs`, `context.rs`, and `value_cache.rs`.

## 2. Memtable and Allocation

- Memtables use a shared arena across CFs to reduce allocation churn.
- SkipList is used for ordered in-memory storage.
- Maximum memtable size is capped to avoid arena block exhaustion.

See `components/kvengine/src/table/memtable/` and `config.rs`.

## 3. SSTable Layout Optimizations

- L0 tables can contain multiple CFs in one physical file to reduce file count.
- L1+ tables separate current and old versions into different blocks to reduce
  read amplification for latest reads.
- BinaryFuse8 filters accelerate negative lookups.
- For small values in the bottom level, filters may be skipped to avoid
  overhead.

See `components/kvengine/src/table/sstable/`.

## 4. Blob and Prefetch

Large values are stored in BlobTables to reduce write amplification. Reads can
prefetch blob data to improve tail latency.

See `components/kvengine/src/table/blobtable/`.

## 5. Flow Control and Backpressure

kvengine throttles write throughput and load to protect tail latency:

- StoreLimiter and RegionLimiter adjust write speed based on memtable/L0 usage.
- DfsLoadLimiter bounds concurrent DFS loads.
- Low-space threshold can reject operations when disk is tight.

See `components/kvengine/src/limiter.rs` and `config.rs`.

## 6. Concurrency Strategy

- Flush uses a dedicated worker with a Tokio runtime (CPU/3 threads).
- Compaction runs in a dedicated worker and may offload to remote compactor.
- Recovery and DFS load concurrency are bounded by configured limits.

See `components/kvengine/src/engine.rs`, `flush.rs`, and `prepare.rs`.

## 7. Remote Offloading

Remote compaction reduces on-node CPU and IO pressure while keeping
ChangeSet-based determinism. It also supports fallback to local compaction
when configured.

See `components/kvengine/src/compaction.rs`.

## 8. Practical Tuning Knobs

Common performance-affecting settings:

- `block_cache_type` and cache sizes (block, value, columnar meta).
- `max_mem_table_size` and flow-control limits.
- `flush_split_l0` (latency vs file count trade-off).
- `compaction_tombs_ratio` / `compaction_tombs_count`.
- IA cache sizes and dynamic capacity.
- DFS load concurrency per core/request.

See `components/kvengine/src/config.rs` and `options.rs`.
