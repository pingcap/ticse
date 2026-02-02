# Read Path, Snapshots, and Iterators

This document describes how kvengine builds snapshots and executes reads across
memtables and persistent tables.

## 1. SnapAccess and Snapshot Construction

`SnapAccess` is the primary read facade. It captures a consistent view of a
shard at a specific SnapVersion by referencing:

- Memtables (newest to oldest)
- L0 tables (newest to oldest)
- L1+ levels (non-overlapping, level order)
- Optional columnar/vector/FTS state when enabled

Snapshots can be built from:

- Live shard state (`SnapAccess::new`).
- A ChangeSet + memtable data (used for remote coprocessor reads).

Remote snapshot construction enforces memory limits via `MemoryLimiter` and
supports multiple memtable data formats (V1/V2).

See `components/kvengine/src/read.rs` and `components/kvengine/src/context.rs`.

## 2. Read Timestamp Selection

- If a read_ts is provided, it is used directly.
- Managed CFs may inject a managed safe ts.
- Non-managed CFs use the memtable SnapVersion to stay consistent with the
  snapshot that produced them.

This prevents mixed-version reads across managed and non-managed data.

## 3. Point-Get Order

Read order is deterministic:

1) Lock txn files (LOCK_CF only)
2) Memtables (newest to oldest)
3) L0 tables (newest to oldest)
4) L1+ tables (level order, non-overlapping)

This ordering guarantees the latest visible version is returned and matches
MVCC rules.

## 4. Iterator Stack

kvengine uses a layered iterator design:

- `TableIterator` scans one SST/L0 file.
- `ConcatIterator` concatenates a sorted level (non-overlapping files).
- `MergeIterator` merges multiple sorted iterators across levels and sources.

Iterators support version traversal via `next_version()` to expose older MVCC
versions of the same key.

See `components/kvengine/src/table/merge_iterator.rs` and
`components/kvengine/src/concat_iterator.rs`.

## 5. Async vs Sync Iterators

Some tables are async-backed (IA or remote). Iterator traits provide both sync
and async variants of `next`/`next_version`, and callers must check
`is_next_sync` / `is_next_version_sync` before choosing a path.

This allows the same iterator logic to be used for local and remote reads.

## 6. BlobRef Resolution

Large values can be stored in BlobTable and referenced by `BlobRef` in the main
LSM. Read path resolves BlobRef on demand and can prefetch blob data to reduce
tail latency.

See `components/kvengine/src/table/blobtable/`.

## 7. Value Cache

An optional ValueCache stores the latest visible value per (shard, keyspace,
key). Cache entries carry a valid SnapVersion and are validated on shard
changes to prevent stale reads.

Cache rules:

- If cached version is newer than read start_ts, bypass cache.
- If shard SnapVersion has advanced, validate by reading L0/L1+.
- Double-check mode optionally revalidates even on cache hit.

See `components/kvengine/src/value_cache.rs`.

## 8. Columnar and Derived Reads

When columnar read is enabled, SnapAccess exposes columnar readers that
interoperate with schema files and columnar metadata caches. Vector and FTS
readers are layered on top of columnar data.

See `components/kvengine/src/table/columnar/` and `table/fts/`.
