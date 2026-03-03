# KVEngine Understanding

## Q: Which LSM engine is used in this branch?

**RocksDB** is the primary LSM engine, with **Titan** as a key-value separation plugin.

- Cargo.toml dependencies point to TiKV's `rust-rocksdb` fork (`components/engine_rocks/Cargo.toml`, `components/kvengine/Cargo.toml`)
- README.md credits RocksDB: *"Thanks RocksDB for their powerful storage engines."*
- Titan is bundled as a RocksDB plugin (`libtitan_sys` in `Cargo.lock`) for key-value separation — stores large values in separate blob files to reduce write amplification
- Configured via `[rocksdb.titan]` sections in `etc/config-template.toml`
- The engine abstraction layer in `components/engine_rocks/src/lib.rs`: *"Implementation of engine_traits for RocksDB"*

Additionally, a custom **`kvengine`** component (`components/kvengine/`) implements a cloud-native storage layer with LSM-tree sharding on top of RocksDB, designed for object storage backends like S3.

---

## Q: What is the kvengine component?

`kvengine` is a **custom cloud-native LSM storage engine built from scratch** — it does not wrap RocksDB. It sits between Raft consensus and object storage (S3, Azure, etc.).

### Architecture Highlights

**Shard-Based LSM Design:**
Each shard is an independent LSM tree managing a contiguous key range, with its own:
- MemTables (lock-free skip lists)
- L0 files (overlapping SSTs from flush)
- L1-L3 files (sorted, non-overlapping)
- Columnar files, vector indexes, and FTS indexes

Shards can split and merge, initially sharing files (copy-on-write style) until an "initial flush" makes them independent.

**Cloud/Object Storage as Primary Backend (`src/dfs/`):**
- Supported: S3, Azure Blob, Aliyun OSS, Tencent COS
- Storage classes: `STANDARD`, `STANDARD_IA`, `GLACIER_IR`, `INTELLIGENT_TIERING`
- IA tiering: only metadata kept locally for cold files; data fetched on-demand

**Multi-Format Storage:**
- Row (LSM) — transactional workloads
- Columnar — analytical/OLAP queries with predicate pushdown
- Vector Index — ANN search via `usearch`
- Full-Text Search — powered by `tantivy`

### Write & Read Paths

**Write:** `WriteBatch -> Raft Commit -> MemTable (skiplist) -> Flush to L0 SST -> Upload to DFS`

**Read:** `SnapAccess -> TxnFiles -> MemTables (newest first) -> L0 -> L1+ levels`, using BinaryFuse8 bloom filters and MVCC version checks.

### MVCC / Transactions

Three column families:
- **Write CF** — committed values with `(start_ts, commit_ts)`
- **Lock CF** — active transaction locks
- **Extra CF** — transaction status, auxiliary data

Large lock payloads stored in separate TxnFiles to prevent memtable bloat.

### Novel Design Choices

| Feature | Description |
|---|---|
| Remote Compaction | Offloaded to remote services; results applied via Raft as ChangeSets |
| Deterministic Metadata (ChangeSets) | All LSM structure changes go through Raft for replica consistency |
| IA Tiering | Cold files store only metadata locally; data fetched from S3 on demand |
| Shard Concurrency | Independent shards avoid global locks |
| Flow Control | Store-level and per-shard limiters throttle writes based on memtable/L0 pressure |
| TinyMeta / MetaPack | Compact SST metadata for fast recovery |

### Key Source Files

| File | Purpose |
|---|---|
| `src/engine.rs` | Main engine, shard registry, worker threads |
| `src/shard.rs` | Shard (independent LSM tree per key range) |
| `src/write.rs` | Write path (WriteBatch -> MemTable) |
| `src/read.rs` | Read path (point gets, scans, snapshots) |
| `src/compaction.rs` | LSM compaction + remote compaction |
| `src/dfs/` | Cloud storage abstraction (S3, Azure, etc.) |
| `src/ia/` | Infrequent access tiering |
| `src/table/sstable/` | Custom SSTable format |
| `src/table/memtable/` | Skip list + arena allocator |
| `src/table/columnar/` | Column-oriented storage |
| `src/table/vector_index/` | ANN vector search |
| `src/table/fts/` | Full-text search indexing |

---

## Q: Is there any difference in querying API for the different storage formats?

**No — the same gRPC Coprocessor API is used for all storage formats.** Routing happens transparently based on query metadata and data availability.

### Unified API

All queries arrive as standard TiKV Coprocessor DAG requests (`REQ_TYPE_DAG = 103`). The `tipb::DagRequest` contains a `TableScan` executor with optional hints that control format routing.

### Format Selection via `used_columnar_indexes` on `TableScan`

| Hint Present | Storage Format Used |
|---|---|
| `AnnQueryInfo` | Vector index (ANN similarity search) |
| `FtsQueryInfo` | Full-text search index |
| Neither, but columnar data exists | Columnar MVCC reader |
| None of the above | Row-based LSM scan (always available) |

Implemented in `build_columnar_scanner()` (`components/tidb_query_executors/src/util/columnar_scanner.rs`).

### Fallback Chain

```
Coprocessor DAG Request (same gRPC call)
    |
    +- Has AnnQueryInfo?  -> Vector Index Reader
    |       | (if no index)
    +- Has FtsQueryInfo?  -> FTS Reader
    |       | (if no index -> brute-force columnar scan)
    +- read_columnar enabled + columnar data exists?  -> Columnar MVCC Reader
    |       | (if no columnar data)
    +- Row-based Scanner (always works)
```

Engine-level flag `read_columnar` (`components/kvengine/src/options.rs`) gates whether columnar reads are attempted.

### Hybrid Reads

The `ColumnarMvccReader` is hybrid — recent data in MemTables and L0 is still row-format (not yet converted), so it reads:
- **MemTable + L0:** row-format data
- **L1 + L2:** columnar-format data

This is transparent to the caller.

---

## Q: What type of queries/columnar predicates does the columnar format support?

### Columnar File Format

Custom format (not Arrow or Parquet), optimized for TiKV's MVCC + LSM architecture.

**Structure:**
```
[Pack data for all columns] | [Table Metadata/Index] | [Properties] | [TableOffsets] | [Footer]
```

### Packs

Horizontal slices of up to **8,192 rows** per pack, stored per-column:
- Fixed-size types (int, float, date, etc.) normalized to 8 bytes
- Variable-size types (strings, JSON, vectors) use offsets array + concatenated data
- Each pack independently **LZ4 compressed** with CRC32 checksums
- Max pack data size: 256 KB

### Row-to-Columnar Conversion

Happens during **background compaction** (L0 SSTs -> columnar files):
1. `ColumnarRowTableReader` wraps row SST iterators, decodes rows on-the-fly
2. Multiple readers merged and MVCC-compacted (removes old versions below `safe_ts`)
3. Output written as columnar files at L1/L2

Columnar levels:
- **L0:** Unconverted row-format SSTs (read in row mode)
- **L1:** Small columnar files
- **L2:** Large merged columnar files with min-max statistics

### Predicate Pushdown (`components/kvengine/src/table/columnar/filter.rs`)

**Comparison operators:** `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `IS NULL`

**Logical operators:** `AND`, `OR`, `NOT`

Only **column-vs-literal** comparisons are pushable (not column-vs-column).

### Pack Skipping via Min-Max Index

Each pack stores min/max statistics per column. Before loading any pack data from S3, a rough check determines if the pack can possibly contain matching rows:

```
Query: SELECT * FROM users WHERE age > 30

Pack 0: min=10, max=25  -> SKIP (impossible to match)
Pack 1: min=28, max=45  -> LOAD (might contain matches)
Pack 2: min=50, max=80  -> LOAD (definitely matches)
```

**Min-max supported for:** integers, floats, dates, timestamps, durations

**Not supported for:** strings, JSON, decimals, enums (collation/encoding complexity)

Can skip 50-90% of data with good filters — critical when data lives on S3.

### MVCC in Columnar Reads

The `ColumnarMvccReader` applies transaction visibility natively:
- Versions stored descending; first visible version per key returned
- Skips rows where version > read_ts, duplicate handles, and tombstones

### Column Pruning

Only columns referenced in the query are loaded from storage.

### I/O Optimizations

| Optimization | How |
|---|---|
| Pack skipping | Min-max index eliminates irrelevant packs before I/O |
| Column pruning | Only requested columns loaded |
| Segment caching | Small packs grouped into 256KB cached segments to reduce S3 API calls |
| Parallel prefetch | Multiple packs fetched concurrently from S3 |
| Vectorized processing | 1024 rows per batch through executor pipeline |

---

## Q: How is columnar data written? Through Raft, during compaction, or something else?

**Columnar data is derived from row data asynchronously** via background compaction. It is NOT written through Raft directly. Only the metadata (ChangeSet) goes through Raft.

### Full Lifecycle

```
PHASE 1: Normal Row Write (Raft)
  User Write -> Raft Proposal -> Commit -> MemTable (all replicas)

PHASE 2: Flush (all replicas, metadata via Raft)
  MemTable full -> Flush to L0 SST -> ChangeSet through Raft
  If schema exists & columnar_table_ids not empty:
    L0 added to col_levels.unconverted_l0s

PHASE 3: Columnar Conversion (Leader only initiates)
  Compaction worker detects unconverted_l0s
  -> trigger_l0_to_columnar()  (compaction.rs:2184)
  -> convert_row_file_to_columnar_file()  (compaction.rs:5939)
    1. Load schema from DFS
    2. Load L0 SST files from DFS
    3. For each table_id in columnar_table_ids:
       - ColumnarRowTableReader reads row SSTs, decodes on-the-fly
       - ColumnarFileBuilder writes columnar packs
    4. Persist columnar files to DFS (S3)
  -> Returns ChangeSet (metadata only: file IDs, sizes, levels)

PHASE 4: Metadata Replication (Raft)
  Leader proposes ChangeSet -> Raft replicates -> ALL replicas apply
  All replicas update col_levels, remove converted L0s from unconverted_l0s
  Actual columnar files on shared DFS (S3) — accessible to all replicas
```

### Who Does What

- **Leader only**: Triggers compaction worker, performs (or delegates) the actual conversion
- **All replicas**: Receive and apply ChangeSet metadata through Raft
- **Shared DFS (S3)**: Columnar files written once, readable by all replicas

### Three Triggers for Columnar File Creation

1. **L0ToColumnar** — unconverted L0 SSTs accumulate after flush
2. **Schema update** — new tables added to `columnar_table_ids`, triggers `trigger_columnar_major_compaction_from_sst()` (compaction.rs)
3. **Periodic compaction** — merging existing columnar L0->L1->L2 files (ColumnarL0, ColumnarL1 priorities)

### Remote Compaction Support

Columnar conversion can be offloaded to a remote compactor service (`compaction.rs:254`):

1. Leader sends `CompactionRequest` via HTTP POST to remote compactor
2. Remote service reads L0 SSTs from S3, converts to columnar, writes back to S3
3. Returns ChangeSet metadata to leader
4. Leader proposes ChangeSet through Raft
5. Falls back to local compaction if remote fails (configurable via `allow_fallback_local`)

### What Goes Through Raft vs DFS

| Data | Path |
|---|---|
| Row writes (user data) | Raft -> MemTable -> Flush -> L0 SST on DFS |
| Columnar file content (GBs) | Written directly to DFS by compaction worker |
| ChangeSet metadata (file IDs, sizes, levels) | Raft (small, keeps Raft log lean) |

### Key Files

| File | What |
|---|---|
| `kvengine/src/compaction.rs:2184` | `trigger_l0_to_columnar()` — initiates conversion |
| `kvengine/src/compaction.rs:5939` | `convert_row_file_to_columnar_file()` — actual conversion |
| `kvengine/src/compaction.rs:254` | `CompactionClient.compact()` — local vs remote decision |
| `kvengine/src/apply.rs:1327` | `apply_columnar_compaction()` — applies ChangeSet metadata |
| `kvengine/src/meta.rs:840` | Tracks unconverted L0s when flush happens |
| `rfstore/src/store/peer_fsm.rs:2108` | `propose_change_set()` — proposes ChangeSet through Raft |
| `rfstore/src/store/apply.rs:1608` | Applies ChangeSet on all replicas |

---

## Q: Do column predicates (pack skipping / min-max) work for row storage too?

**No. Column predicate pushdown only works on columnar storage, not on row storage.**

### Row Storage: No Predicate Pushdown

Row SSTables store data as `key -> encoded_row_bytes`. The storage layer sees opaque byte values — it has no awareness of individual columns or their types. There are no per-column statistics or indexes on the row format.

The read path for row storage:
1. `RangesScanner` scans all rows in key range from LSM tree
2. `TableScanExecutor` (`tidb_query_executors/src/table_scan_executor.rs`) decodes every row
3. `SelectionExecutor` (`tidb_query_executors/src/selection_executor.rs`) evaluates WHERE predicates **in memory, after all rows are already read and decoded**
4. Non-matching rows discarded after decoding

The only storage-level filter for row SSTs is the **BinaryFuse8 bloom filter** (`kvengine/src/table/sstable/sstable.rs`), but it only checks **key hashes** — "is this key present in this SSTable?" It knows nothing about column values.

### Columnar Storage: Predicate Pushdown with Pack Skipping

Columnar files store each column separately with per-pack min-max statistics (`MinMaxIndex`), enabling value-based filtering before reading data:
1. `FilterOperator` (`kvengine/src/table/columnar/filter.rs`) parses WHERE clause into pushable predicates
2. For each pack (~8K rows), min-max statistics checked **before any I/O**
3. Packs where predicate is impossible (e.g., `max_age <= 30` for `WHERE age > 30`) skipped entirely
4. Only qualifying packs loaded from S3

### Side-by-Side Comparison

| Aspect | Row Storage | Columnar Storage |
|---|---|---|
| Predicate pushdown to storage | None | Yes (min-max pack skipping) |
| Where filtering happens | Executor layer (after full row decode) | Storage layer (before I/O) |
| Bloom filter | BinaryFuse8 on key hash only | N/A (uses min-max instead) |
| Data skipping granularity | SSTable level (key-based) | Pack level (~8K rows, value-based) |
| Column pruning | No (full row always decoded) | Yes (only requested columns loaded) |

### Example: `SELECT * FROM users WHERE age > 30`

**Row path:** Every row in range read from LSM, decoded, then filtered in `SelectionExecutor`.

**Columnar path:** Packs where `max_age <= 30` skipped at storage layer. Only packs that might contain matching rows are loaded and decoded.

---

## Improvement Investigation: Row Storage Statistics & Predicate Pushdown

See [KVEngine-row-storage-improvement.md](KVEngine-row-storage-improvement.md) for the initial investigation findings covering:
- Current row SST metadata (no column awareness)
- Feasibility of predicate pushdown via per-block min-max
- Compaction-time statistics collection (infrastructure 95% exists)
- Per-column bloom filter trade-offs
- Granularity analysis (per-SST vs per-block vs per-row-group)
- Table vs index row data
- Gap analysis vs current ANALYZE TABLE
- Recommended phased implementation plan

**Note**: The investigation file has been updated to reflect subsequent decisions (schema elimination, companion stats files, Bernoulli samples strategy). The authoritative implementation plan is in [KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md](KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md).

---

## Q: What is missing from compaction-time stats vs current ANALYZE TABLE?

**Very little is truly missing.** The goal is to improve ANALYZE's data gathering (which currently does expensive full table scans), not to replace ANALYZE.

**Fully providable by compaction:** Index histogram/CMSketch/TopN/NDV, table column histogram/NDV/NULL counts/row counts/byte sizes, per-block min-max, Bernoulli key samples.

**Closeable gaps:**
- **CMSketch encoding**: ANALYZE applies encoding transforms (INT→VARINT, string→collation sort key) before hashing. Same transforms must be applied during compaction — the codec functions already exist.
- **Column groups**: Multi-column correlation FMSketch requires decoding full rows. `ColumnarRowTableReader` already does this during columnar compaction.
- **Cross-SST merging**: Per-SST stats need aggregation. Histogram/FMSketch/CMSketch are all mergeable.

**Not actually gaps:**
- MVCC consistency: post-compaction GC output is effectively a consistent snapshot (see caveat below)
- Schema availability: `ColumnarRowTableReader` proves this works
- Full row access: compaction sees complete key+value pairs

---

## Q: How do per-SST compaction stats differ from MVCC snapshot-based ANALYZE?

### The Core Difference

**ANALYZE** reads at a consistent `start_ts` snapshot — one version per key, deleted rows skipped, point-in-time view.

**Compaction** iterates all versions, applies GC (keep latest ≤ `safe_ts`, drop older), and writes survivors to output SSTs.

### Where to Collect Stats — AFTER GC Dedup

Stats must be collected at the `sst_builder.add()` call in `compact_for_cf()` — this is **after** GC deduplication. At that point each key appears exactly once, tombstones have been dropped, and the surviving data matches what a snapshot at `safe_ts` would see.

Collecting stats **before** GC (e.g., in L0 SSTs from flush) inflates row counts, NDV, and histograms by counting every version of every key.

### Impact by Statistic Type

| Statistic | Collection after GC | Accuracy vs ANALYZE |
|---|---|---|
| Per-block min-max | Safe at ANY point — wider range is conservative (never misses data) | Correct for pushdown |
| Row count | After GC: matches snapshot semantics | Close match |
| Histogram | After GC: one version per key, no tombstones | Close match |
| NDV (FMSketch) | After GC: no phantom distinct values from old versions | Close match |
| TopN / CMSketch | After GC: no inflated frequencies | Close match |

### L0 SSTs from Flush (No GC Applied)

L0 contains raw transaction output — ALL versions. Strategy: collect all stats (including aggregate) using **latest-version-only filtering** — track `last_key`, only count the first (latest) version per key. MergeIterator presents versions in descending order, so the first encountered is always the latest.

### GC Dedup Is Level-Local Only

`compact_for_cf()` only sees data from the levels being compacted:
- L0→L1: sees L0 + overlapping L1. Does NOT see L2/L3.
- L1→L2: sees selected L1 + L2. Does NOT see L3/L4.

This means **phantom rows** can exist: a row in L1 that has been deleted by a tombstone in L2 (which L0→L1 compaction never sees). Phantom rows are:
- Invisible to reads (read path checks all levels, tombstone wins)
- Temporary (resolved when L1→L2 compaction runs)
- Cause minor inflation in per-SST stats (bounded by delete rate between compaction cycles)

For **predicate pushdown min-max**: phantom rows only widen ranges — conservative, never incorrect.
For **ANALYZE stats merge**: must merge level-aware (higher level supersedes lower, subtract tombstones in overlapping ranges).

### Remaining Minor Divergence

Rows with `version > safe_ts` (very recent commits) are counted in compaction stats but wouldn't be visible to an ANALYZE at an older `start_ts`. In practice `safe_ts` lags by only the GC lifetime (~10 minutes), so this divergence is minimal.

---

## Q: What other issues come from using per-SST stats as basis for ANALYZE?

Beyond MVCC concerns, several additional issues exist:

1. **Schema evolution**: `ALTER TABLE ADD COLUMN` means older SSTs lack the new column. Stats show it as 100% NULL, NDV=0. Self-heals as SSTs are recompacted. Mitigation: track schema_version per SST, flag old-schema SSTs as `uncovered` for traditional ANALYZE fallback.

2. **Mixed table + index data in same SST**: Both table records (`_r`) and index records (`_i`) are in WRITE_CF and can share an SST. Normal secondary indexes have one entry per row (same cardinality), but stats must still be separated — table column stats and index stats serve different optimizer purposes, and index keys only contain indexed columns. Stats collector MUST separate by table_id/index_id.

3. **Cold table staleness**: Compaction is volume-triggered (score > 1.0), not time-based. Cold tables never compact → stats could be arbitrarily old. For read-only tables this is fine (data hasn't changed). For tables with ongoing deletes: flag as stale.

4. **Inconsistent safe_ts across SSTs**: SSTs compacted at different times have different GC points. Moderate impact — bounded by GC lifetime (~10 min).

5. **Histogram merge quality**: Merging per-SST histograms is lossy vs single-pass. Mitigate with larger per-SST bucket counts (4x target).

6. **Column group evolution**: Multi-column NDV definitions must be known at compaction time. New groups after compaction → fallback to scan.

See [KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md](KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md) for full analysis and mitigations.

---

## Q: Can stored Bernoulli key samples enable proper sampling-based ANALYZE without full table scan?

**Yes — this is the core insight that resolves all per-SST aggregate stats issues.**

### The Problem with Per-SST Aggregate Stats

Merging per-SST Histograms/CMSketch/FMSketch for ANALYZE has fundamental issues:
- **MVCC inconsistency**: compaction stats see post-GC data, not an ANALYZE-time snapshot
- **Phantom rows**: level-local GC means deleted rows can persist in output stats
- **Schema evolution**: old SSTs lack new columns, skewing merged stats
- **Histogram merge quality**: merging pre-built histograms is lossy compared to single-pass
- **Column groups**: multi-column correlation stats require full row access at stats-building time

### The Bernoulli Key Samples Solution

During compaction/flush, store a random sample of keys in the companion stats file:

1. Hash each key → deterministic `random_value: u64`
2. If `random_value % sample_denominator < sample_numerator`, store `(key, random_value, commit_ts)` as a sample
3. At ANALYZE time:
   - Collect sampled `(key, random_value, commit_ts)` from companion stats files for all SSTs in the region
   - Deduplicate across SSTs (same key in multiple levels → keep one, prefer highest `commit_ts`)
   - **Point-read each sampled key at its `commit_ts`** — this reads the exact version that was sampled, preventing bias from later updates
   - Build Histogram, CMSketch+TopN, FMSketch, column groups from the sample set
   - Scale counts by `1/sample_rate` for cardinality estimates

**Why store `commit_ts`**: Without it, a point read at ANALYZE `start_ts` would read the latest version of the key, which may be a newer value written after the compaction that selected this sample. This causes sampling bias (updated rows over-represented) and incorrect distribution. With `commit_ts`, the handler reads the exact version that was sampled.

### Why This Solves Everything

| Issue | How samples + point reads solve it |
|---|---|
| MVCC consistency | Point reads at stored `commit_ts` — reads exact sampled version, no bias from later updates |
| Phantom rows | Point read returns nothing for deleted keys → naturally excluded |
| Schema evolution | Values decoded at ANALYZE time with current schema — always correct |
| Cold table staleness | Values read fresh; only sample set is from compaction time |
| Histogram merge quality | Single-pass histogram over all samples — optimal bucket boundaries |
| Column groups | Computed at ANALYZE time from full row samples — always available |

### Performance

For a 100GB table with 1% sample rate: reads ~1GB via point reads instead of scanning 100GB. Point reads are random I/O, but with S3 parallelism, block cache, and prefetch this is vastly faster than full sequential scan.

Storage overhead: ~4.6 KB per stats file at 1% rate with 10K rows/SST (~30 byte key + 8 byte random_value + 8 byte commit_ts per sample) — negligible.

### Implications for the Plan

With stored samples as the primary ANALYZE strategy, per-SST aggregate stats (Histogram/CMSketch/FMSketch) become optional — useful only for quick approximate estimates (e.g., auto-analyze triggers). The required per-SST data simplifies to:
1. Per-block min-max (for predicate pushdown)
2. Bernoulli key samples (for optimized ANALYZE)
3. Basic aggregate counters (row count, null count, total size)

See Task 2D and Task 4 in [KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md](KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md) for implementation details.

---

## Q: Is schema (SchemaFile) needed for statistics collection during compaction?

**No — full SchemaFile is unnecessary.** The key/value encodings are self-describing enough for statistics collection without schema propagation.

### Key/Value Encoding Self-Description

| Encoding | Column IDs? | Type info? | Schema needed? |
|---|---|---|---|
| **Table record values (v1)** | Yes — `[VAR_INT_FLAG, col_id]` before each value | Yes — datum type flag byte (INT_FLAG, UINT_FLAG, FLOAT_FLAG, etc.) | **No** |
| **Table record values (v2)** | Yes — `non_null_ids` / `null_ids` arrays | **No** — raw bytes without type flags | **Partially** — need column type to interpret v2 bytes |
| **Index keys** | No — positional (but `index_id` in key prefix) | Yes — each datum has type flag in memory-comparable encoding | **No** |
| **Index values** (when storing data) | Yes — same as table record values | Same as above | Same as above |

### What This Means

- **Table PK**: In the key (`t<table_id>_r<handle>`), cannot change — no schema needed.
- **Table record v1 values**: Fully self-describing. Each column encoded as `[VAR_INT_FLAG, col_id] [type_flag, value]`. The datum type flag tells you INT vs UINT vs FLOAT etc. Can extract, compare, and compute min/max without any schema.
- **Table record v2 values**: Column IDs are in the encoding (can count nulls, find columns by ID), but values are raw bytes WITHOUT type flags. To interpret 4 bytes, you need to know: is it INT, FLOAT, or DATE? This requires external type info.
- **Index keys**: `split_datum()` in `datum.rs` can find datum boundaries purely from the type flag byte. Each datum is self-describing for type. No schema needed.
- **Bernoulli key samples**: Just store raw keys — zero decoding at compaction time. Decoding happens at ANALYZE time when TiDB point-reads with full schema knowledge.

### V2 Row Format Details

V2 format (`tidb_query_datatype/src/codec/row/v2/row_slice.rs`) stores:
- Version byte `0x80` (CODEC_VERSION = 128)
- `non_null_ids` array — column IDs of non-null columns
- `null_ids` array — column IDs of null columns
- `offsets` array — byte offsets to each value
- `values` array — packed values (NO type flags)

The conversion function `write_v2_as_datum()` in `compat_v1.rs` explicitly requires `FieldTypeAccessor` parameter — confirming that v2 values cannot be interpreted without external type info.

### Impact on Plan

**Task 1 (Schema Availability) eliminated.** Instead:
- For v1 values and index keys: min/max computed using self-describing type flags
- For v2 values: min/max deferred until a lightweight `(column_id → datum_type)` mapping is available (much simpler than full SchemaFile)
- For Bernoulli samples, counters (row count, null count): no type info needed at all
- If TiDB sends column IDs for table data and index IDs for indexes, that's all the storage engine needs

---

## Q: Should statistics be stored inside the SST file or in a separate companion file?

**Separate companion file — this is significantly cleaner and safer.**

### Existing File Type Pattern

The codebase already manages 8 different file types per shard with the same DFS infrastructure:

| Extension | FileType enum | Purpose |
|---|---|---|
| `.sst` | `Sst = 0` | SSTable data |
| `.txn` | `TxnChunk = 1` | Transaction chunks |
| `.schema` | `Schema = 2` | Schema definitions |
| `.col` | `Columnar = 3` | Columnar data |
| `.blob` | `Blob = 4` | Blob tables |
| `.vec` | `VectorIndex = 5` | Vector indexes |
| `.ftspack` | `FtsPackedFile = 6` | FTS packed files |
| `.ftsded` | `FtsDedicatedFile = 7` | FTS dedicated files |

Adding `.stats` as `Stats = 8` follows this established pattern. Path: `{prefix}/stats/{:02x}/{:016x}.stats`.

### Why Companion Files Beat SST Format Changes

1. **Zero SST format risk** — no footer v2, no magic number change, no `table_format_version` bump. Old and new code read the same SSTs identically.
2. **Can retrofit existing SSTs** — a background job can generate stats files for already-compacted SSTs without rewriting them. Eliminates the "all SSTs must be recompacted before pushdown works" cold-start problem.
3. **Independent evolution** — adding new stat types later changes only the stats file format, never the SST format.
4. **Simpler SST builder/reader** — `Builder` and `SSTable` code stays completely untouched. No changes to `builder.rs` or `sstable.rs`.
5. **Smaller blast radius** — a bug in stats serialization cannot corrupt SST data.

### How It Works

- Companion stats file gets its own file ID from `id_allocator`
- Tracked via `bool has_stats` flag on `TableCreate` in `changeset.proto` (stats file shares the SST's file ID — no separate ID needed)
- When SST is deleted via `TableDelete`, cleanup also marks companion stats file for GC
- **Atomicity**: Upload `.stats` and `.sst` in parallel → propose ChangeSet only after both complete (ChangeSet is what makes files visible — upload order irrelevant). If stats upload fails, set `has_stats = false` → graceful degradation (SST works as today, no pushdown)
- **Stats file layout**: `[Header] [Block Stats Section] [Samples Section] [Counters Section] [Section Index] [Footer]`

### Addressing Concerns

| Concern | Resolution |
|---|---|
| Two files to manage | Stats file shares SST's file ID; `bool has_stats` on `TableCreate` is all that's needed |
| Extra DFS round-trip | Stats files are small (~100KB). One GET. Cached after first load. |
| Orphaned stats files | `TableDelete` handler marks stats file (same ID) for GC. Periodic scan catches stragglers. |
| Remote compaction | Same pattern — upload `.stats` alongside `.sst`, include `stats_file_id` in returned ChangeSet |

See Task 2A in [KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md](KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md) for full implementation details.
