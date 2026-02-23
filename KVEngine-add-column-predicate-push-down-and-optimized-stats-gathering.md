# Plan: Column Predicate Pushdown & Optimized Statistics Gathering for Row Storage

## Context

The kvengine row storage has zero column awareness — SSTs store only key-level bloom filters and file-level metadata (min/max key, entry count). All WHERE clause filtering happens at the executor layer after every row is read and decoded. Meanwhile, the columnar storage already has per-pack min-max predicate pushdown. ANALYZE TABLE currently requires expensive full table scans via coprocessor.

This plan adds:
1. Column-level statistics collection during compaction (serving both ANALYZE and pushdown)
2. Predicate pushdown for row storage scans
3. Optimized ANALYZE that reads pre-computed stats instead of full table scans

## Repositories

| Repo | Changes |
|---|---|
| `cloud-storage-engine` | Statistics collection, companion stats files, row predicate pushdown, ANALYZE optimization |
| `tipb` (github.com/pingcap/tipb) | New protobuf messages for sampled ANALYZE request/response |
| `tidb` (github.com/pingcap/tidb) | Modified ANALYZE to request sampled stats, fallback to full scan |

---

## Task 1: ~~Schema Availability~~ → Eliminated

**Original plan**: Make `SchemaFile` available during compaction for non-columnar tables.

**Why this is unnecessary**: The key/value encodings are self-describing enough that full schema propagation is not needed:

- **Table record values (v1 format)**: Each column is encoded as `[VAR_INT_FLAG, col_id] [type_flag, value]`. The datum type flag (INT_FLAG, UINT_FLAG, FLOAT_FLAG, etc.) provides the type directly. Column IDs are embedded — no schema needed.
- **Table record values (v2 format)**: Column IDs are stored in `non_null_ids` / `null_ids` arrays. Values are raw bytes WITHOUT type flags. Decoding v2 values requires knowing the column type externally.
- **Index keys**: `t<table_id>_i<index_id><datum1><datum2>...`. Each datum in the key uses memory-comparable encoding with a self-describing type flag byte. `split_datum()` can find datum boundaries without schema. The `index_id` is in the key prefix.
- **Bernoulli key samples**: Just store raw keys — no decoding at compaction time. Decoding happens at ANALYZE time when TiDB does point reads with full schema knowledge.

**What's needed instead of full schema**:
- For **per-block min/max on v1 table values**: nothing — self-describing
- For **per-block min/max on v2 table values**: a lightweight `(column_id → datum_type)` mapping
- For **index key stats**: nothing — self-describing datums with type flags
- For **Bernoulli samples**: nothing
- For **row count / null count**: nothing — column IDs are in both v1 and v2 encodings

**Lightweight type mapping for v2**: Instead of full SchemaFile, TiDB sends a small `Vec<(column_id, datum_type)>` through the existing ChangeSet DDL flow. This could be a new field on ChangeSet or a small config pushed alongside DDL. This is dramatically simpler than propagating full schema to all non-columnar shards.

**Alternative**: Defer v2 per-block min/max to a later phase. Index keys and v1 table values already benefit from pushdown without any type mapping. Over time, compaction could normalize stats encoding. The Bernoulli samples strategy (primary ANALYZE optimization) needs zero type info at compaction time regardless.

---

## Task 2: Companion Stats Files & Statistics Collection During Compaction

**Goal**: Collect column-level statistics during SST construction (flush + compaction) and persist them in **companion stats files** alongside each SST.

**Repo**: `cloud-storage-engine`

### 2A: Companion Stats File (replaces SST format extension)

Instead of modifying the SST file format (new footer, new sections, version bump), statistics are stored in a **separate companion file** per SST. This follows the existing pattern of multiple file types per shard (`.sst`, `.col`, `.vec`, `.schema`, `.blob`, `.ftspack`, `.ftsded`).

**Advantages over modifying SST format:**
1. **Zero SST format risk** — no footer changes, no magic number change, no `table_format_version` bump. Old and new code read the same SSTs identically.
2. **Can retrofit existing SSTs** — a background job can generate stats files for already-compacted SSTs without rewriting them. No "all SSTs must be recompacted" cold-start problem.
3. **Independent evolution** — adding new stat types later changes only the stats file format, not the SST format.
4. **Simpler SST builder/reader** — `Builder` and `SSTable` code stays completely untouched.
5. **Smaller blast radius** — a bug in stats serialization cannot corrupt SST data.

**File type registration:**

| Item | Value |
|---|---|
| Extension | `.stats` |
| FileType enum | `Stats = 8` (new variant in `dfs/mod.rs`) |
| DFS path | `{prefix}/stats/{:02x}/{:016x}.stats` |
| File ID | Same ID as the companion SST (no extra allocation needed) |

**ChangeSet tracking** — extend `TableCreate` in `changeset.proto`:

```protobuf
message TableCreate {
  uint64 ID = 1;
  uint32 level = 2;
  int32 CF = 3;
  bytes smallest = 4;
  bytes biggest = 5;
  uint32 meta_offset = 7;
  bool has_stats = 8;  // NEW — companion .stats file exists with same ID
}
```

When an SST is deleted via `TableDelete`, the cleanup code also marks the companion stats file (same ID, `FileType::Stats`) for GC (same lazy mtime-based deletion used today). No separate ID tracking needed.

**Atomicity**: Upload `.stats` and `.sst` files in parallel, then propose ChangeSet only after both complete. The ChangeSet is what makes files visible — upload order is irrelevant. If stats upload fails, set `has_stats = false` and proceed — graceful degradation (no pushdown for that SST, same as today).

**Stats file internal layout:**
```
[Header (version, flags, section count)]
[Block Stats Section]          — per-block min/max for predicate pushdown
[Samples Section]              — Bernoulli key samples for ANALYZE
[Counters Section]             — row count, null count, total size per column_id/index_id
[Section Index (offsets)]
[Footer (magic, checksum)]
```

**Files to create/modify:**

| File | Change |
|---|---|
| `components/kvengine/src/table/stats_file.rs` | **NEW** — `StatsFile` struct with `read()`, `write()`, section accessors. Self-contained format with version, magic, checksum. |
| `components/kvengine/src/dfs/mod.rs` | Add `Stats = 8` to `FileType` enum; add path generation for `.stats` files |
| `components/kvenginepb/src/changeset.proto` | Add `bool has_stats = 8` to `TableCreate` |
| `components/kvengine/src/apply.rs` | On `TableDelete`, also mark companion stats file for GC |
| `components/kvengine/src/shard.rs` | Load stats files when opening SSTs; cache stats metadata in memory |

### 2B: Per-Block Statistics (for predicate pushdown)

Collected per 64KB block during SST construction:

**Per block, per column** (for numeric/temporal columns):
- `min_value: i64/u64/f64` (8 bytes)
- `max_value: i64/u64/f64` (8 bytes)
- `has_null: bool` (1 bit)
- `has_value: bool` (1 bit)

**Column identification**: Statistics are keyed by `column_id` (from the self-describing encoding). For v1 table values, the column_id and datum type flag are both in the encoding. For index keys, stats are keyed by `(index_id, position)` since index datums are positional but self-describing for type.

**Format**: Reuse `MinMaxIndex` structure from `kvengine/src/table/columnar/columnar.rs:211-419` — it already has `ColumnBuffer` with min/max pairs, `has_null_marks`, `has_value_marks`, and `parse()`/`write_to()` serialization. Store one `MinMaxIndex` per column in the block statistics section of the companion stats file.

**Overhead**: ~18 bytes/column/block. For 20 columns, 256 blocks: ~92 KB per stats file (~0.6% of 16MB SST).

**Which columns get min-max**:
- Table record values (v1): all numeric/temporal columns encountered (type determined from datum flag: INT_FLAG, UINT_FLAG, FLOAT_FLAG, DURATION_FLAG)
- Table record values (v2): only if lightweight type mapping is available (deferred — see Task 1 discussion)
- Index key datums: all positional datums (type determined from datum flag in memory-comparable encoding)
- NOT strings, JSON, decimals (collation complexity, same as columnar)

**New files:**

| File | Purpose |
|---|---|
| `components/kvengine/src/table/stats_file/block_stats.rs` | `BlockStatsCollector` struct — wraps per-column `MinMaxIndex` builders; methods: `observe_row(key, value_bytes)`, `finish_block()`, `serialize()`, `deserialize()` |

**Key reuse**: Import `MinMaxIndex`, `ColumnBuffer`, `FilterOperator`, `FilterOpResult` from `kvengine/src/table/columnar/`. The rough_check() logic is identical.

### 2C: Per-SST Counters

Basic aggregate counters per SST (lightweight, no complex merging):

**Per column_id:**
- `row_count: u64` — rows where this column appears
- `null_count: u64` — rows where this column is NULL
- `total_size: u64` — total bytes for this column's values

**Per index_id:**
- `row_count: u64` — index entries for this index
- Key range (min/max encoded key)

**Per table_id:**
- `row_count: u64` — total table records
- Key range (min/max handle)

These are cheap to collect (no encoding transforms, no complex data structures) and useful for basic estimates and auto-analyze triggers.

### 2D: Bernoulli Key Samples (Core Strategy for Optimized ANALYZE)

**This is the primary mechanism for optimized ANALYZE** — it solves the MVCC consistency, schema evolution, phantom row, and histogram merge quality issues that plague per-SST aggregate stats.

**How it works:**
- During compaction (and flush), for each surviving row, compute a deterministic random value: `random_value = farmhash::fingerprint64(key)`
- If `random_value % sample_denominator < sample_numerator`, store the key as a sample
- Store per sampled key: `(key: Vec<u8>, random_value: u64, commit_ts: u64)`
- Store samples in the Samples Section of the companion stats file

**Why store `commit_ts`:**
The `commit_ts` records the exact version that was sampled during compaction. Without it, a point read at ANALYZE `start_ts` would read the **latest** version of the key — which may be a newer version written after the compaction that selected this sample. This causes two problems:
1. **Sampling bias**: Updated rows are over-represented (sampled once for the old value, but point-read returns the new value which may also be independently sampled)
2. **Incorrect distribution**: The sample set should reflect the data distribution at compaction time; reading newer versions skews histograms and NDV

With `commit_ts`, the ANALYZE handler can point-read the **exact version** that was sampled: `snap.get(WRITE_CF, key, commit_ts)`. If that version has been GC'd (older than `safe_ts`), the sample is simply skipped — acceptable since GC'd data is no longer relevant.

**Why deterministic random values matter:**
- **Consistent sub-sampling**: to get fewer samples, filter by `random_value < lower_threshold` without re-reading SSTs
- **Cross-SST dedup**: same key in multiple SSTs (L0 overlap) produces same random_value → easy dedup
- **Reproducibility**: same key always produces same sample decision
- **Higher-level filtering**: TiDB can request a sub-sample (e.g., 0.1% from a 1% sample) by further filtering on random_value

**Storage overhead** (at 1% sample rate, ~30 byte avg key + 8 byte random_value + 8 byte commit_ts):
- 10,000 rows per SST → ~100 samples → ~4.6 KB per stats file
- 1,800 SSTs per shard → ~6.8 MB per shard — negligible

**ANALYZE flow using stored samples:**
```
ANALYZE TABLE t (using pre-computed samples):
  1. Collect sampled (key, random_value, commit_ts) from all SSTs in each region
  2. Deduplicate (same key in multiple SSTs → keep one, by random_value)
  3. Point-read each sampled key at its commit_ts (reads exact sampled version!)
     - Key not found / GC'd / deleted → skip
     - Key found → decode full row with CURRENT schema
  4. Build Histogram, CMSketch+TopN, FMSketch, column groups from samples
     - Same algorithms as current ANALYZE
     - Same encoding transforms (VARINT, collation sort keys)
  5. Scale counts by 1/sample_rate for cardinality estimates
```

**Why this solves all previously identified issues:**

| Issue | How samples + point reads solve it |
|---|---|
| MVCC snapshot consistency | Point reads at stored `commit_ts` — reads exact sampled version |
| Schema evolution (new columns) | Point reads decode with current schema — new columns handled correctly |
| Phantom rows (cross-level tombstones) | Point reads traverse all levels — tombstones correctly applied |
| Cold table staleness | Values read fresh; only sample set is from compaction time |
| Histogram merge quality | Single-pass histogram over all samples — optimal bucket boundaries |
| Column groups | Computed at ANALYZE time from full row samples — always available |
| Encoding transforms | Applied at ANALYZE time, not compaction time — always correct |

**For a 100GB table with 1% sample rate**: reads ~1GB via point reads instead of scanning 100GB. Point reads are random I/O, but with S3 parallelism, block cache, and prefetch this is vastly faster than full sequential scan.

**Per-SST aggregate stats (Histogram/CMSketch/FMSketch) become optional:**
With stored samples as the primary ANALYZE strategy, per-SST aggregate stats serve as an additional optimization for quick approximate estimates (e.g., auto-analyze triggers), but are no longer required for ANALYZE correctness. This simplifies Task 2 significantly — the required per-stats-file data is:
1. Per-block min-max (for predicate pushdown) — Task 2B
2. Bernoulli key samples (for optimized ANALYZE) — Task 2D
3. Row counts, null counts, total sizes (for basic estimates) — Task 2C

Per-SST Histogram/CMSketch/FMSketch can be deferred to a later phase or made optional.

### 2E: Hook into Compaction Pipeline

**CRITICAL: MVCC-Aware Collection**

Statistics must be collected **after** GC deduplication to match ANALYZE snapshot semantics. The hook point is at the `sst_builder.add()` call in `compact_for_cf()` — only rows that survive GC reach this point:

```
compact_for_cf() iteration:
  for each KV pair:
    [1] MVCC GC logic (existing) — skip_same_key, tombstone drop
    [2] If row survives GC and is NOT a tombstone:
        → feed to BlockStatsCollector (per-block min-max)
        → feed to SstStatsCollector (counters + sample collector)
    [3] sst_builder.add(key, val)   ← stats collected HERE, after GC
```

This ensures:
- Each key counted exactly once (latest version ≤ safe_ts)
- Deleted rows not counted (tombstones already dropped or skipped)
- Statistics match what a snapshot read at `safe_ts` would see

**L0 SSTs from flush (no GC)**: Collect all stats using latest-version-only filtering:
- Track `last_key` in the stats collector; MergeIterator presents versions in descending order (highest first)
- Only count the first (latest) version per key; skip older versions
- This gives snapshot-like semantics without actual GC

**GC Dedup Scope — Level-Local Only**:

`compact_for_cf()` only sees data from the levels being compacted:
- L0→L1: MergeIterator covers L0 + overlapping L1. Does NOT see L2/L3.
- L1→L2: Covers selected L1 + L2. Does NOT see L3/L4.

This means **phantom rows** can exist in compaction output — a row in L1 that has been deleted by a tombstone in L2. These phantom rows:
- Are invisible to reads (read path checks all levels, tombstone wins)
- Are temporary (resolved when L1→L2 compaction runs)
- Cause minor inflation in per-SST counters (but NOT in Bernoulli samples + point reads, which resolve tombstones at read time)

**Index vs Table handling:**
- Detect from key prefix: `check_record_key()` vs `check_index_key()` (both in `tidb_query_datatype/src/codec/table.rs`)
- Table records (v1): read datum type flags from value encoding → feed per-column min/max and counters
- Table records (v2): feed counters (column_id from non_null_ids/null_ids); min/max deferred unless type mapping available
- Index records: split datums from key using `split_datum()` (self-describing) → feed per-index min/max and counters
- Both: feed Bernoulli sample collector (raw key only, no decoding)

**Sampling control:**
- Per-block min-max: must observe EVERY row (no sampling — need exact min/max)
- Bernoulli key samples: configurable rate (e.g., 1%)
- Counters: observe every row (cheap — just increment counters)

**After SST is built**: serialize stats → write companion stats file (same file ID as the SST) → upload to DFS → set `has_stats = true` in `TableCreate`.

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/compaction.rs` | In `compact_for_cf()` at the `sst_builder.add()` call (~line 5078+): feed surviving rows to stats collectors. After SST is built, serialize stats file (same ID), upload to DFS, set `has_stats = true` on `TableCreate`. |
| `components/kvengine/src/flush.rs` | Same hooks during memtable flush with latest-version-only filtering. Upload companion stats file alongside L0 SST. |

### 2F: Remote Compaction Support

Remote compaction already uploads SSTs to DFS and returns metadata in ChangeSet. The companion stats file follows the same pattern:

1. Remote compactor builds SST + collects stats (same code path as local compaction)
2. Remote compactor uploads both `.sst` and `.stats` files to DFS
3. Remote compactor sets `has_stats = true` in `TableCreate` within the returned ChangeSet
4. Applier processes ChangeSet normally — stats file ID is just another metadata field

No special handling needed beyond what's already in the compaction pipeline. If the stats file upload fails, `has_stats = false` → graceful degradation.

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/compaction.rs` | Remote compaction code path: upload stats file (same ID) alongside SST, set `has_stats = true` in returned ChangeSet |

### 2G: Retrofitting Existing SSTs (Optional Background Job)

A unique advantage of companion stats files: a background job can generate stats for SSTs that were already compacted, **without rewriting them**.

**Algorithm:**
1. Find SSTs without companion stats files (`has_stats == false`)
2. Read the SST, iterate all blocks
3. Collect block min/max, counters, and Bernoulli samples
4. Write companion stats file, upload to DFS
5. Propose a lightweight ChangeSet that sets `has_stats = true` for the existing SST

This eliminates the cold-start problem where pushdown is unavailable until all SSTs are recompacted.

### Testing for Task 2

**Unit tests:**
- `stats_file.rs`: Write and read stats file — verify all sections parse correctly
- `block_stats.rs`: Build BlockStatsCollector, feed known rows, verify min/max per block per column
- Verify v1 datum type flags are correctly used for min/max (INT_FLAG → i64, UINT_FLAG → u64, etc.)
- Verify index key datums are split and tracked correctly using `split_datum()`
- Backward compat: SSTs without companion stats files → no errors, no pushdown

**Integration tests:**
- Write data → trigger compaction → verify companion stats file is created and uploaded to DFS
- Verify `has_stats` is set in ChangeSet
- SST deletion → verify companion stats file is also marked for GC
- Remote compaction: verify stats file is created and uploaded alongside SST

**Benchmarks (Criterion):**
- `kvengine/benches/compaction_stats.rs`: Measure compaction throughput with vs without stats collection
- Target: <20% overhead for stats collection during compaction
- Measure stats file upload latency (should be negligible — small files)

### Dependencies
None — Task 1 (schema) has been eliminated. Self-describing encodings provide sufficient type information for v1 values and index keys. V2 table value min/max is deferred.

---

## Task 3: Row Storage Predicate Pushdown

**Goal**: Use per-block min-max statistics from companion stats files to skip blocks during row storage scans.

**Repo**: `cloud-storage-engine`

### 3A: Load Stats Files for Pushdown

When a scan has pushdown predicates, load the block stats from companion stats files for the SSTs being scanned.

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/shard.rs` | When opening SSTs, optionally load companion stats file metadata. Lazy load: only read block stats section when a scan requests pushdown. |
| `components/kvengine/src/table/stats_file.rs` | Add `block_stats()` accessor that reads/caches the block stats section on demand |

**Caching strategy**: Stats file metadata (section offsets) loaded at SST open time. Block stats section loaded on first pushdown scan and cached (LRU eviction for memory control). For S3-backed SSTs, the stats file is a separate small object (~100KB) — one GET request.

### 3B: Block Skipping in SST Iterator

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/table/sstable/sstable.rs` | Add method `rough_check_block(block_idx, block_stats, filter: &FilterOperator) -> FilterOpResult` that checks block min-max against the filter. Reuse `FilterOperator::rough_check_pack()` logic from `columnar/filter.rs`. |
| `components/kvengine/src/table/sstable/iterator.rs` | Add optional `FilterOperator` + block stats reference to iterator. In `next()` / `seek()`, before loading a block, call `rough_check_block()`. If result is `FilterOpResult::None`, skip to next block. |

**Reuse from columnar:**
- `FilterOperator` and `FilterType` from `kvengine/src/table/columnar/filter.rs`
- `MinMaxIndex::check_*` methods for comparing values against stats
- Move shared filter types to a common module (e.g., `kvengine/src/table/filter.rs`) or make columnar filter module public

### 3C: Wire Predicates Through Row Read Path

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/read.rs` | Extend `SnapAccessCore` scan methods to accept optional `FilterOperator`. Pass to SST iterators for each level, along with the block stats from companion stats files. |
| `components/tidb_query_executors/src/util/scan_executor.rs` | When building row scanner (non-columnar path), extract predicates from `TableScan.pushed_down_filter_conditions`, parse with `TableScanCtx::to_filter_operator()`, pass to storage layer. |
| `components/tidb_query_executors/src/table_scan_executor.rs` | Pass `FilterOperator` through to underlying scanner/storage when columnar is not available. |

**Predicate flow (new path):**
```
TiDB sends TableScan with pushed_down_filter_conditions
  → Coprocessor DAG handler
  → build_columnar_scanner() returns None (no columnar data)
  → Fall through to row-based BatchTableScanExecutor
  → Parse pushed_down_filter_conditions → FilterOperator   ← NEW
  → Pass FilterOperator to RangesScanner / storage layer   ← NEW
  → SST iterator loads block stats from companion stats file ← NEW
  → Check per-block min-max before loading each block       ← NEW
  → Blocks with no possible matches are skipped             ← NEW
```

### 3D: MemTable and L0 Handling

- **MemTables**: No block stats available — scan fully (no degradation vs today)
- **L0 SSTs**: Stats available if companion stats file exists — skip blocks when possible
- **L1+ SSTs**: Stats available if companion stats file exists — skip blocks when possible
- Graceful fallback: if SST has no companion stats file (`has_stats == false`), scan all blocks (current behavior)

### Testing for Task 3

**Unit tests:**
- Build SST with known data → generate companion stats file → create FilterOperator for `col > X` → verify correct blocks are skipped
- Test all FilterTypes: Equal, NotEqual, Less, LessEqual, Greater, GreaterEqual, In, NotIn, IsNull
- Test compound filters: AND, OR, NOT
- Test graceful fallback: SST without stats file → no blocks skipped, no errors

**Integration tests (new file: `tests/integrations/coprocessor/test_row_predicate_pushdown.rs`):**
- Insert data with known value distribution across blocks
- Execute TableScan with pushed_down_filter_conditions
- Verify correct results (correctness)
- Verify block skip metrics (performance) — add counters for blocks_checked / blocks_skipped

**Benchmarks:**
- `kvengine/benches/row_predicate_pushdown.rs`: Scan with various selectivities (1%, 10%, 50%, 90%)
- Compare: no pushdown vs pushdown on same data
- Measure on local storage and simulated S3 latency

### Dependencies
- Task 2 (companion stats files with block statistics)

---

## Task 4: Optimized ANALYZE Using Stored Samples

**Goal**: ANALYZE uses stored Bernoulli key samples from companion stats files to do point reads instead of full table scans. This provides MVCC-consistent, schema-correct statistics at a fraction of the I/O cost.

### Primary Strategy: Sample-Based ANALYZE

```
ANALYZE TABLE t (optimized):
  1. TiKV: Collect sampled (key, random_value, commit_ts) from companion stats files
  2. TiKV: Deduplicate (same key in multiple SSTs → keep one, prefer highest commit_ts)
  3. TiKV: Point-read each sampled key at its commit_ts (reads exact sampled version)
     - Key not found / GC'd / deleted → skip
     - Key found → return key + full row value
  4. TiDB (or TiKV coprocessor): Build statistics from samples
     - Histogram, CMSketch+TopN, FMSketch, column groups
     - Same algorithms and encoding transforms as current ANALYZE
     - Scale counts by 1/sample_rate for cardinality estimates
```

**For a 100GB table with 1% sample rate**: reads ~1GB via point reads instead of scanning 100GB.

### 4A: New tipb Messages

**Repo**: `tipb` (github.com/pingcap/tipb)

**New proto messages:**
```protobuf
message AnalyzeSampledReq {
    int64 table_id = 1;
    repeated int64 index_ids = 2;
    repeated int64 column_ids = 3;
    repeated ColumnGroupDef column_groups = 4;
    int32 bucket_size = 5;
    int32 top_n_size = 6;
    int32 cmsketch_depth = 7;
    int32 cmsketch_width = 8;
    int32 sketch_size = 9;             // FMSketch size
    int32 stats_version = 10;          // V1 or V2
    double target_sample_rate = 11;    // Desired sample rate (can sub-sample from stored rate)
}

message AnalyzeSampledResp {
    // Option A: TiKV returns raw samples, TiDB builds stats
    repeated RowSample samples = 1;     // Sampled key+value pairs
    int64 total_row_count = 2;          // Estimated total rows (from per-SST counters)
    double actual_sample_rate = 3;      // Actual rate achieved
    repeated KeyRange uncovered_ranges = 4;  // Ranges with no samples (SSTs without stats files)

    // Option B: TiKV builds stats from samples and returns them directly
    // (same format as existing ANALYZE responses)
    AnalyzeColumnsResp columns_resp = 5;
    repeated AnalyzeIndexResp index_resps = 6;
    bool stats_built_by_tikv = 7;       // Which option was used
}
```

**Design choice — Option A vs B:**
- **Option A (TiKV returns raw samples)**: Simpler TiKV implementation. TiDB has full control over stats building. More network transfer.
- **Option B (TiKV builds stats)**: Less network transfer. Reuses existing ANALYZE collectors in TiKV. More complex TiKV code.
- **Recommended**: Support both. Default to Option B (less network). Fall back to Option A for column groups or custom stats that TiKV doesn't know about.

### 4B: New Coprocessor Handler

**Repo**: `cloud-storage-engine`

**Files to modify:**

| File | Change |
|---|---|
| `src/coprocessor/mod.rs` | Add `REQ_TYPE_ANALYZE_SAMPLED: i64 = 106` |
| `src/coprocessor/endpoint.rs` | Add match arm for REQ_TYPE_ANALYZE_SAMPLED → new handler |

**New file:**

| File | Purpose |
|---|---|
| `src/coprocessor/statistics/sampled_analyze.rs` | `SampledAnalyzeHandler` — collects samples from companion stats files, deduplicates, point-reads at start_ts, optionally builds stats |

**Handler algorithm:**
1. Get snapshot at `start_ts` (same as current ANALYZE)
2. For each SST in the shard's levels, read the Samples Section from the companion stats file
3. Deduplicate across SSTs: same key (by random_value) → keep one (prefer highest `commit_ts`)
4. If `target_sample_rate < stored_sample_rate`: sub-sample by filtering `random_value < target_threshold`
5. For each sampled `(key, commit_ts)`, point-read at `commit_ts`:
   - `snap.get(WRITE_CF, key, commit_ts)` — reads exact version that was sampled
   - Skip if GC'd, deleted, or not found
   - For table records: decode full row with current schema
   - For index records: decode index key columns
6. **Option B**: Feed decoded rows to existing ANALYZE collectors (Histogram, CMSketch, FMSketch, TopN)
7. **Option A**: Return raw samples to TiDB
8. Report `uncovered_ranges` for SSTs without companion stats files

**Key reuse**: The point-read path is identical to existing `CloudStore::get_inner()`. The stats building reuses existing `SampleBuilder::collect_columns_stats()` logic from `analyze.rs`.

### 4C: TiDB Changes

**Repo**: `tidb` (github.com/pingcap/tidb)

**Changes needed:**
1. **New request builder**: Build `AnalyzeSampledReq` for ANALYZE TABLE
2. **Try sampled first**: Send REQ_TYPE_ANALYZE_SAMPLED → if `uncovered_ranges` is empty, use results directly
3. **Partial fallback**: If `uncovered_ranges` is non-empty, do traditional ANALYZE scan only for those ranges, merge results
4. **Full fallback**: If TiKV doesn't support the new request type (old version), fall back to traditional full scan
5. **Configuration**: Add system variable `tidb_analyze_use_stored_samples` (default ON)
6. **Sample rate tuning**: Allow `ANALYZE TABLE t WITH sample_rate = 0.01` to request specific sub-sampling from stored samples

**Key files** (approximate — would need TiDB repo exploration):
- `statistics/handle/handle_hist.go` — ANALYZE execution
- `statistics/handle/analyze.go` — ANALYZE request building
- `store/tikv/coprocessor.go` — request sending

### Secondary Strategy: Per-SST Aggregate Stats (Optional, Deferred)

Per-SST Histogram/CMSketch/FMSketch (the complex cross-level merge approach) becomes **optional**. It can serve as:
- Quick approximate estimates for auto-analyze trigger decisions (detect when data distribution changes)
- Fallback for regions where sample-based approach is unavailable
- But is NOT required for ANALYZE correctness — samples + point reads handle that

### Testing for Task 4

**Unit tests (cloud-storage-engine):**
- `sampled_analyze.rs`: Collect samples from multiple stats files, deduplicate, verify correct sample set
- Point-read with deleted keys → verify they are skipped
- Sub-sampling: request lower rate than stored → verify correct filtering by random_value

**Integration tests:**
- Write data → compaction (stats files generated) → request REQ_TYPE_ANALYZE_SAMPLED → verify response matches traditional ANALYZE results within acceptable error bounds
- Partial coverage: mix SSTs with and without stats files → verify uncovered_ranges reported
- Full fallback: old TiKV without sampled analyze support → TiDB falls back gracefully

**Accuracy tests:**
- Compare sampled ANALYZE vs traditional full-scan ANALYZE for identical data
- Measure: histogram bucket boundary deviation, NDV estimation error, TopN accuracy
- Acceptable thresholds: <5% NDV error, >95% TopN overlap

### Dependencies
- Task 2 (companion stats files with Bernoulli samples)
- tipb proto changes must be released before TiDB changes

---

## Task 5: Testing & Benchmarking Framework

### 5A: Test Infrastructure

**New test helpers (cloud-storage-engine):**

| File | Purpose |
|---|---|
| `components/kvengine/src/tests/test_stats_file.rs` | Unit tests for StatsFile read/write, section parsing |
| `components/kvengine/src/tests/test_block_stats.rs` | Unit tests for BlockStatsCollector with various data types |
| `components/kvengine/src/tests/test_row_pushdown.rs` | Unit tests for row predicate pushdown with FilterOperator |
| `tests/integrations/coprocessor/test_row_predicate_pushdown.rs` | End-to-end predicate pushdown tests |
| `tests/integrations/coprocessor/test_sampled_analyze.rs` | End-to-end sampled ANALYZE tests |

**Extend existing test helpers:**

| File | Change |
|---|---|
| `components/test_coprocessor/` | Add helpers for building TableScan with `pushed_down_filter_conditions`; add helper for building tipb::Expr trees for common predicates (e.g., `col > 5`, `col IN (1,2,3)`) |

### 5B: Benchmarks

| Benchmark | What it measures |
|---|---|
| `kvengine/benches/compaction_stats.rs` | Compaction throughput: baseline vs with block stats + samples collection |
| `kvengine/benches/row_predicate_pushdown.rs` | Scan latency with pushdown at various selectivities (1%, 10%, 50%, 90%) |
| `kvengine/benches/analyze_sampled.rs` | ANALYZE latency: traditional full scan vs sampled approach |

**Metrics to track:**
- Compaction throughput (MB/s) with/without stats collection
- Stats file upload latency (should be negligible)
- Scan latency reduction from pushdown (by selectivity)
- Block skip rate (blocks skipped / blocks checked)
- ANALYZE speedup (wall time: sampled vs full scan)

### 5C: Observability

**New metrics to add:**

| Metric | Type | Description |
|---|---|---|
| `tikv_row_pushdown_blocks_checked` | Counter | Total blocks evaluated for predicate pushdown |
| `tikv_row_pushdown_blocks_skipped` | Counter | Blocks skipped due to min-max filtering |
| `tikv_stats_file_collection_duration` | Histogram | Time spent collecting stats during compaction |
| `tikv_stats_file_upload_duration` | Histogram | Time spent uploading companion stats files |
| `tikv_analyze_sampled_requests` | Counter | Sampled ANALYZE requests received |
| `tikv_analyze_sampled_fallbacks` | Counter | Requests that required partial/full fallback |
| `tikv_analyze_sampled_keys_read` | Counter | Total sampled keys point-read during ANALYZE |

---

## Execution Order & Dependencies

```
Task 2: Companion Stats Files + Statistics Collection
    │
    ├──────────────────┐
    ▼                  ▼
Task 3: Row           Task 4A: tipb Proto
Predicate Pushdown        │
    │                     ▼
    │              Task 4B: Coprocessor Handler
    │                     │
    │                     ▼
    │              Task 4C: TiDB Changes
    │                     │
    └─────────┬───────────┘
              ▼
Task 5: Testing & Benchmarking (ongoing throughout)
```

Tasks 3 and 4A/4B can proceed in parallel after Task 2.

Note: Task 1 (Schema Availability) has been **eliminated** — self-describing key/value encodings provide sufficient information for statistics collection without full schema propagation.

## Risks & Mitigations

| Risk | Mitigation |
|---|---|
| Stats collection adds >20% compaction overhead | Make stats collection configurable (disable per-column or per-table); per-block min-max is cheap (~0.6% space); Bernoulli sampling at 1% adds negligible CPU |
| Memory overhead of loading block stats for all SSTs | Lazy load: only load block stats from companion stats file when a scan has pushdown predicates; LRU cache for stats metadata |
| Companion stats file upload fails | Set `has_stats = false` — graceful degradation. SST works exactly as today. Retry on next compaction. |
| Orphaned stats files (SST deleted, stats file remains) | Cleanup in `TableDelete` handler marks companion stats file for GC. Belt-and-suspenders: periodic scan for stats files without matching SSTs. |
| Extra DFS round-trip for stats file | Stats files are small (~100KB). Single GET request. Cached after first load. Amortized across many block skip decisions. |
| Remote compactor version mismatch | `compactor_version` check already exists. Old compactors produce SSTs without stats files — graceful degradation. |
| TiDB/TiKV version skew during rolling upgrade | TiDB tries sampled ANALYZE first, falls back to full scan on error. TiKV returns error for unknown request types. Fully backward compatible. |
| V2 table record values lack min/max | Index keys and v1 values still benefit from pushdown. V2 min/max deferred until lightweight type mapping is available. Bernoulli samples work regardless of encoding version. |

## Known Limitations

### V2 Row Encoding and Per-Block Min/Max

V2 row encoding stores values without type flags. Per-block min/max for v2 table record columns requires knowing the column type externally. Options:
1. **Defer**: Only compute min/max for v1 values and index keys initially. V2 benefits from Bernoulli samples (ANALYZE) but not pushdown until type mapping is available.
2. **Lightweight type mapping**: TiDB sends `Vec<(column_id, datum_type)>` via ChangeSet DDL flow. Much simpler than full SchemaFile.
3. **Background normalization**: When generating stats, convert v2 values to v1 datum encoding for storage in the stats file.

### Phantom Rows in Counters

Level-local GC means phantom rows (deleted in a lower level) inflate per-SST row counts. This affects counters but NOT:
- Bernoulli samples + point reads (tombstones resolved at read time)
- Per-block min/max (wider range is conservative — never incorrect)

### Cold Table Sample Staleness

Bernoulli samples are from compaction time. For tables with ongoing deletes but no compaction, the sample set includes keys for deleted rows. At ANALYZE time, point reads for these keys return nothing → correctly excluded. The only impact is wasted point reads (bounded by delete rate since last compaction).
