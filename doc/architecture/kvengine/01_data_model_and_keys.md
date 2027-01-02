# Data Model, Keys, and File Metadata

This document describes key encoding, MVCC layout, value format, and file
metadata as implemented in kvengine.

## 1. Key Encoding and Keyspaces

kvengine stores *InnerKey* in the LSM while APIs accept *outer keys*.

- Outer keys in API v2 contain a keyspace prefix.
- `InnerKey::from_outer_key` strips keyspace information so the LSM ordering is
  stable and compatible with TiDB encodings.
- Shard ranges are tracked as `ShardRange` with exclusive end keys.
- `inner_key_off` stores the offset for keyspace prefix handling; it is used to
  safely split/merge shards with different keyspace boundaries.

Relevant code:

- `components/kvengine/src/table/table.rs` (InnerKey)
- `components/kvengine/src/shard.rs` (ShardRange, inner_key_off)
- `components/kvengine/src/meta.rs` (range reconstruction)

## 2. Range Semantics

- All range end keys are exclusive.
- Global end-of-range is represented by a sentinel value.
- `DataBound` wraps `InnerKey` bounds and is used for overlap checks and table
  selection.

This affects split/merge and compaction selection because all file overlap
checks rely on `DataBound` comparisons.

## 3. MVCC Layout and Column Families

kvengine uses three CFs:

- WRITE_CF (managed)
- LOCK_CF (non-managed)
- EXTRA_CF (managed)

Key MVCC rules:

- Managed CFs require non-zero versions in WriteBatch entries.
- LOCK_CF uses version 0 in WriteBatch and is rewritten to SnapVersion when
  persisted.
- User meta encodes `(start_ts, commit_ts)` in a compact binary format.

See:

- `components/kvengine/src/mvcc.rs` (UserMeta, CF constants)
- `components/kvengine/src/write.rs` (version validation and rewriting)

## 4. Value Encoding

The on-disk/in-memory value encoding is:

```
| meta | user_meta_len | version | user_meta | value |
| 1B   | 1B            | 8B      | N bytes   | M bytes |
```

- `meta` includes flags such as delete and blob-ref.
- `user_meta` holds MVCC metadata (UserMeta).
- `value` may be an inline value or a BlobRef.

See `components/kvengine/src/table/table.rs` for `Value` and encoding helpers.

## 5. File Types and Metadata

kvengine stores multiple file types, each tracked by `FileMeta`:

- SST (row-store, L0 and L1+ levels)
- Blob (large value storage)
- Columnar (analytic storage)
- Vector index
- FTS (packed and dedicated)
- Schema file
- Txn chunk files (lock data)

File type and level determine how the file is opened and placed in shard data.
ChangeSet preparation loads files and maps them into the appropriate in-memory
objects.

See:

- `components/kvengine/src/meta.rs` (FileMeta)
- `components/kvengine/src/apply.rs` (ChangeSet file install)
- `components/kvengine/src/dfs/mod.rs` (file naming and DFS layout)

## 6. Versions and SnapVersion

kvengine uses multiple version counters that must remain consistent:

- `write_sequence`: raft index of applied WriteBatch.
- `meta_seq`: raft index of applied ChangeSet.
- `base_version`: per-shard offset used to avoid regressions after split/merge.
- `data_sequence`: raft index of data in the newest L0.
- `SnapVersion = base_version + data_sequence` tags memtables and files.

SnapVersion is attached to memtables and persisted tables to ensure snapshot
consistency and correct ordering across flush/compaction.

See `components/kvengine/src/shard.rs` and `components/kvengine/src/meta.rs`.
