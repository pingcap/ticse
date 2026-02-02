# Compaction, Background Scheduling, and Derived Formats

This document describes compaction scheduling, priority rules, and the
pipelines for derived formats (columnar, vector index, FTS).

## 1. Compaction Scheduler and Priority

Compaction is driven by a dedicated background runner that consumes
`CompactMsg` events. It serializes decisions and avoids conflicting file
selection.

Priority types include:

- L0 and L1+ compaction
- Major compaction (manual or automatic)
- Destroy range, truncate_ts, trim_over_bound
- Lock/extra CF GC
- Columnar conversion and compaction
- Vector index update (incremental or rebuild)
- FTS maintenance

Priorities carry scores; some operations are treated as max priority
(destroy range, truncate). Columnar/vector/FTS priorities can override row
priorities to keep derived data consistent.

See `components/kvengine/src/compaction.rs` and `components/kvengine/src/shard.rs`.

## 2. Row-Store Compaction

- L0 compaction merges overlapping L0 files into L1.
- L1+ compaction merges a level with overlapping files in the next level.
- Major compaction merges all levels into a target level, used for aggressive
  GC or manual triggers.

Tombstone-based GC is triggered by ratio or count thresholds and uses a
keyspace-level safe point.

## 3. Remote Compaction

Compaction may be offloaded to a remote compactor service:

- Requests are JSON-serialized and versioned.
- Encryption key material is exported when required.
- The remote compactor returns a ChangeSet, applied via the normal raft path.
- Fallback to local compaction is supported when configured.

See `components/kvengine/src/compaction.rs` (CompactionClient).

## 4. Columnar Pipeline

Columnar storage is derived from row data and gated by schema files:

- L0 row data is converted to columnar files during compaction priority
  `L0ToColumnar` when schema is available.
- Columnar levels (L0/L1/L2) preserve MVCC ordering via SnapVersion.
- Columnar major compaction may rebuild from row SST when schema or table id
  sets change.

Schema updates are applied via ChangeSet and update `columnar_table_ids` to
control what tables are eligible for conversion and major compaction.

See `components/kvengine/src/table/columnar/` and `components/kvengine/src/meta.rs`.

## 5. Vector Index Pipeline

Vector indexes are derived from columnar data:

- Each vector index is tied to (table_id, index_id, col_id).
- Files are ordered by SnapVersion and file id for deterministic reads.
- Updates can be incremental or full rebuild based on delta size, file count,
  or schema changes.

Detailed behavior is documented in `doc/architecture/kvengine_vector_index.md`.

## 6. Full-Text Search (FTS) Pipeline

FTS uses a multi-level file layout:

- L0 (PackedFile): built quickly from columnar L0 files.
- L1 (PackedFile): merged from multiple L0 files for fewer reads.
- L2 (DedicatedFile): single logical partition, optimized for query.

FTS maintains:

- `tracked_indexes` to decide incremental vs full build.
- `l0_snap_version` watermark to track indexed columnar L0s.
- `pending_columnar_l0_ids` to prevent incorrect coverage assumptions.

FTS compaction and rebuilds are driven by compaction priority and use ChangeSet
application for determinism.

See `components/kvengine/src/table/fts/`.

## 7. Derived File Changes and ChangeSet

All derived-format changes (columnar/vector/FTS) are represented as ChangeSets.
Preparation loads referenced files from DFS and apply installs them into shard
state deterministically.

See `components/kvengine/src/prepare.rs` and `components/kvengine/src/apply.rs`.
