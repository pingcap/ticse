# Recovery, Split/Merge, DFS, and Tiering

This document covers shard recovery, split/merge lifecycle, DFS interaction, and
infrequent-access (IA) tiering behavior.

## 1. Recovery and Startup

On startup, kvengine rebuilds shard state from persisted metadata:

- `EngineCore::read_meta` loads `ShardMeta` records.
- Parent shards are loaded first when children reference them.
- Recovery uses concurrency limits (`RECOVERY_CONCURRENCY`) and a DFS load
  limiter to avoid OOM.
- Tiny metadata (MetaPack) can be used to avoid full footer reads on startup.
- Blacklisted files are tracked to avoid repeated load of known-bad files.

See `components/kvengine/src/engine.rs` and `components/kvengine/src/meta.rs`.

## 2. Split Flow

Split is a ChangeSet-driven operation and follows a deterministic flow:

1) Force memtable switch and clear background tasks.
2) Create new shards with new ranges and inherited properties.
3) Share parent memtables, L0s, L1+ tables, blob tables, columnar files,
   vector indexes, and FTS files by range overlap.
4) Trigger initial flush to give each new shard independent L0 files.
5) Filter columnar table ids by table id range derived from shard bounds.

File sharing avoids expensive recomputation and is followed by initial flush
for shard independence.

See `components/kvengine/src/split.rs`.

## 3. Merge Flow

Merge is guarded by preconditions:

- Both shards must be initial-flushed.
- No pending txn file locks.
- No unconverted columnar L0s.
- Consistent encryption key and storage class specs when in same keyspace.

Merge steps:

- `prepare_merge` switches memtables and creates a new shard version.
- `commit_merge` combines data and properties, updates range bounds, advances
  base_version to avoid SnapVersion regressions.
- Data may be cleared when keyspace boundaries differ to avoid ordering issues.
- `rollback_merge` creates a new shard version and marks it initial flushed.

See `components/kvengine/src/split.rs`.

## 4. DFS Layer

kvengine accesses persistent storage via the DFS trait:

- DFS provides async create/read/remove and optional object-store APIs.
- File naming is deterministic and includes type and hash distribution.
- Local directories are distributed by hash; file locking prevents concurrent
  usage of the same directory.

See `components/kvengine/src/dfs/mod.rs`.

## 5. Infrequent-Access (IA) Tiering

IA mode keeps only metadata locally and fetches data blocks on demand:

- IA files exist for SST, columnar, vector, blob, and FTS file types.
- Segment offsets align remote fetch to block boundaries.
- IaManager caches remote segments using an S3-FIFO policy and enforces memory
  and disk caps.
- IaAutoFile supports dynamic transition between storage classes based on
  configured rules.

Storage class updates are applied via ChangeSet and can reload tables with new
class specs.

See `components/kvengine/src/ia/`.
