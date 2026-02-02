# kvengine Overview and Core Invariants

This document describes kvengine's system context, component boundaries, and
core invariants. It is based on the current implementation in
`components/kvengine`.

## 1. System Context

kvengine is the storage state machine for TiKV's raftstore (rfstore). It sits
between raft apply and persistent storage, and is responsible for applying
committed raft log entries into a sharded LSM-tree plus derived formats
(columnar, vector index, FTS) while keeping replicas deterministic.

Key boundaries:

- rfstore owns replication, consensus, and log order.
- kvengine owns deterministic application of changes and background IO.
- DFS owns durable object storage; kvengine decides which data to load and when.
- Background work (flush/compaction/derived formats) produces ChangeSets that
  are replicated through raft before being applied.

These boundaries are enforced by design: file layout changes must be described
by ChangeSets and applied in sequence on all replicas.

## 2. High-Level Architecture

### 2.1 Engine and EngineCore

`Engine` is the external API and wraps `EngineCore` with a meta change listener.
`EngineCore` owns global resources and background workers:

- Caches: BlockCache, FdCache, ColumnarMetaCache, optional ValueCache.
- DFS handle plus compaction client.
- Shard registry and keyspace -> shard mapping.
- Background workers: flush, compaction, and free-mem.

See `components/kvengine/src/engine.rs` for open/load/worker lifecycle.

### 2.2 Shard as Unit of Consistency

`Shard` is the unit of concurrency and consistency. It corresponds to a raft
region and owns an independent LSM-tree over a key range.

- `Shard` holds metadata (id/ver/range/properties/seq counters) and current
  in-memory state protected by an `RwLock<ShardData>`.
- `ShardData` holds memtables, L0/Ln tables, columnar levels, vector indexes,
  FTS levels, blob tables, and txn file locks.
- `ShardMeta` is the persisted summary for recovery and snapshot.

See `components/kvengine/src/shard.rs` and `components/kvengine/src/meta.rs`.

### 2.3 ChangeSet and Determinism

All LSM structure mutations must be represented as a ChangeSet and replicated
through raft. Examples include flush, compaction, destroy-range, split/merge
initial flush, ingest, columnar/FTS/vector updates, and storage-class changes.

The apply path enforces:

- Sequence ordering (reject duplicates and stale sequences).
- Shard version match.
- Post-apply refresh of shard state and metadata sequence.

See `components/kvengine/src/apply.rs` and `components/kvengine/src/prepare.rs`.

## 3. Core Invariants (Must Hold)

These are the most important correctness invariants across the codebase.

1) Shard is the unit of consistency
- Each shard is an independent LSM tree bound to a key range.
- Split/merge must preserve range-consistent files.

2) Deterministic metadata updates
- Any LSM or derived-file change must be expressed as a ChangeSet and applied
  in the same order on all replicas.

3) Version monotonicity
- `write_sequence` tracks raft log index of WriteBatch apply.
- `meta_seq` tracks raft log index of ChangeSet apply.
- `SnapVersion = base_version + data_sequence` tags memtables and files.
- Memtable SnapVersion must be monotonic per shard.

4) Properties are state
- Shard properties are persisted and influence background scheduling and
  read/write behavior. Some properties must be persisted before advancing
  data sequence (for example, TXN_FILE_REF).

These invariants are documented in more depth in
`components/kvengine/MAINTAINER_GUIDE.md`.

## 4. Module Map

Primary modules and their responsibility boundaries:

- `engine.rs`: Engine/EngineCore lifecycle, worker startup, shard registry.
- `shard.rs`: shard state, properties, pending ops, split/merge helpers.
- `write.rs`: WriteBatch semantics, memtable switch, property handling.
- `read.rs`: SnapAccess, read ordering, snapshot construction.
- `flush.rs`: memtable flush to L0, initial flush, ChangeSet creation.
- `compaction.rs`: compaction selection, remote compaction, derived data update.
- `meta.rs`: ShardMeta persistence and metadata reconstruction.
- `prepare.rs`: ChangeSet preparation and file loading from DFS.
- `table/*`: SST/Blob/Columnar/Vector/FTS formats and iterators.
- `dfs/*`: DFS abstraction and backends.
- `ia/*`: infrequent-access tier, cache manager, auto transitions.
- `limiter.rs`: flow control and load limiting.

The rest of the docs in this directory go deeper on these areas.
