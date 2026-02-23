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
| `cloud-storage-engine` | Statistics collection, SST format extension, row predicate pushdown, ANALYZE optimization |
| `tipb` (github.com/pingcap/tipb) | New protobuf messages for pre-computed stats request/response |
| `tidb` (github.com/pingcap/tidb) | Modified ANALYZE to request pre-computed stats, fallback to full scan |

---

## Task 1: Schema Availability for All Tables

**Goal**: Make `SchemaFile` available during compaction for non-columnar tables, so row values can be decoded for statistics collection.

**Repo**: `cloud-storage-engine`

### Files to Modify

| File | Change |
|---|---|
| `components/kvengine/src/table/schema_file.rs` | No structural changes needed — format already supports all tables |
| `components/kvengine/src/shard.rs` | Load schema files unconditionally (currently gated by `columnar_table_ids` check around line 485) |
| `components/kvengine/src/compaction.rs` | Pass `SchemaFile` to `compact_for_cf()` even when columnar is disabled |
| `components/kvengine/src/engine.rs` | Ensure schema file creation/update for non-columnar shards |
| `components/rfstore/` | Propagate schema through ChangeSet for non-columnar tables |

### Key Decision
Schema updates are triggered by DDL (CREATE TABLE, ALTER TABLE). The existing `SchemaFile` propagation through Raft ChangeSets works — the gating check that limits it to columnar-enabled tables just needs relaxing.

### Backward Compatibility
- Old shards without schema files continue working — statistics collection is simply skipped
- Schema presence is checked at compaction time; missing schema = no stats = no pushdown (graceful degradation)

### Dependencies
None — this is the foundation for all other tasks.

### Testing
- Unit test: create shard without columnar enabled, verify schema file is loaded
- Integration test: write data to non-columnar table, trigger compaction, verify schema is available

---

## Task 2: Per-Block and Per-SST Statistics During Compaction

**Goal**: Collect column-level statistics during SST construction (flush + compaction) and persist them in the SST file.

**Repo**: `cloud-storage-engine`

### 2A: Extend SST File Format

**New SST layout** (table_format_version = 2):
```
[Data Blocks] [Old Data Blocks] [Index] [Old Index] [Aux Index (Bloom)]
[Block Statistics Section]   ← NEW
[SST Statistics Section]     ← NEW
[Properties] [Footer(36B)]  ← Extended from 28B
```

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/table/sstable/builder.rs` | Add `BlockStatsCollector` and `SstStatsCollector` to `Builder`; extend `Footer` to v2 (36 bytes) with `block_stats_offset` and `sst_stats_offset`; collect stats in `add()` and serialize in `finish()` |
| `components/kvengine/src/table/sstable/sstable.rs` | Parse new sections; add `block_stats()` and `sst_stats()` accessors; handle v1 footer (no stats) gracefully |

**Footer v2** (36 bytes, up from 28):
```rust
pub struct Footer {
    pub old_data_offset: u32,
    pub index_offset: u32,
    pub old_index_offset: u32,
    pub aux_index_offset: u32,
    pub properties_offset: u32,
    pub block_stats_offset: u32,    // NEW — 0 if no block stats
    pub sst_stats_offset: u32,      // NEW — 0 if no SST stats
    pub compression_type: u8,
    pub checksum_type: u8,
    pub table_format_version: u16,  // Bump to 2
    pub magic: u32,
}
```

**Backward compatibility**: `table_format_version == 1` → skip stats sections. `block_stats_offset == 0` → no block stats available.

### 2B: Per-Block Statistics (for predicate pushdown)

Collected per 64KB block during `BlockBuilder::add_entry()`:

**Per block, per column** (for numeric/temporal columns in schema):
- `min_value: i64/u64/f64` (8 bytes)
- `max_value: i64/u64/f64` (8 bytes)
- `has_null: bool` (1 bit)
- `has_value: bool` (1 bit)

**Format**: Reuse `MinMaxIndex` structure from `kvengine/src/table/columnar/columnar.rs:211-419` — it already has `ColumnBuffer` with min/max pairs, `has_null_marks`, `has_value_marks`, and `parse()`/`write_to()` serialization. Store one `MinMaxIndex` per column in the block statistics section.

**Overhead**: ~18 bytes/column/block. For 20 columns, 256 blocks: ~92 KB per SST (~0.6% of 16MB SST).

**Which columns get min-max**:
- Fixed-size types: integers, floats, dates, timestamps, durations, year, bit — same as columnar `MinMaxIndex` supports
- NOT strings, JSON, decimals, enums (collation complexity, same as columnar)
- Both table record columns and index key columns

**New files:**

| File | Purpose |
|---|---|
| `components/kvengine/src/table/sstable/block_stats.rs` | `BlockStatsCollector` struct — wraps per-column `MinMaxIndex` builders; methods: `observe_row(table_id, key, decoded_columns)`, `finish_block()`, `serialize()`, `deserialize()` |

**Key reuse**: Import `MinMaxIndex`, `ColumnBuffer`, `FilterOperator`, `FilterOpResult` from `kvengine/src/table/columnar/`. The rough_check() logic is identical.

### 2C: Per-SST Statistics (for ANALYZE optimization)

Collected across the entire SST during compaction:

**Per SST, per column/index:**
- `Histogram` — reuse from `src/coprocessor/statistics/histogram.rs`
- `FMSketch` (NDV) — reuse from `src/coprocessor/statistics/fmsketch.rs`
- `CMSketch` + TopN — reuse from `src/coprocessor/statistics/cmsketch.rs`
- `null_count: u64`
- `total_size: u64`
- `row_count: u64` (exact count of surviving rows in this SST)

**Per SST, per table_id:**
- Aggregate row count
- Key range (already exists: smallest/biggest)

**Per SST, per index_id:**
- Row count
- Key range

**New files:**

| File | Purpose |
|---|---|
| `components/kvengine/src/table/sstable/sst_stats.rs` | `SstStatsCollector` struct — wraps per-column/per-index counters (row count, null count, total size) and sample collector; methods: `observe_row()`, `observe_index_key()`, `finish()`, `serialize()`, `deserialize()` |

### 2C-ii: Bernoulli Key Samples (Core Strategy for Optimized ANALYZE)

**This is the primary mechanism for optimized ANALYZE** — it solves the MVCC consistency, schema evolution, phantom row, and histogram merge quality issues that plague per-SST aggregate stats.

**How it works:**
- During compaction (and flush), for each surviving row, compute a deterministic random value: `random_value = farmhash::fingerprint64(key)`
- If `random_value % sample_denominator < sample_numerator`, store the key as a sample
- Store per sampled key: `(key: Vec<u8>, random_value: u64)`

**Why deterministic random values matter:**
- **Consistent sub-sampling**: to get fewer samples, filter by `random_value < lower_threshold` without re-reading SSTs
- **Cross-SST dedup**: same key in multiple SSTs (L0 overlap) produces same random_value → easy dedup
- **Reproducibility**: same key always produces same sample decision
- **Higher-level filtering**: TiDB can request a sub-sample (e.g., 0.1% from a 1% sample) by further filtering on random_value

**Storage overhead** (at 1% sample rate, ~30 byte avg key + 8 byte random value):
- 10,000 rows per SST → ~100 samples → ~3.8 KB per SST
- 1,800 SSTs per shard → ~6.8 MB per shard — negligible

**ANALYZE flow using stored samples:**
```
ANALYZE TABLE t (using pre-computed samples):
  1. Collect sampled keys from all SSTs in each region
  2. Deduplicate (same key in multiple SSTs → keep one, by random_value)
  3. Point-read each sampled key at ANALYZE start_ts (MVCC consistent!)
     - Key not found / deleted → skip (correctly handles cross-level tombstones)
     - Key found → decode full row with CURRENT schema
  4. Build Histogram, CMSketch+TopN, FMSketch, column groups from samples
     - Same algorithms as current ANALYZE
     - Same encoding transforms (VARINT, collation sort keys)
  5. Scale counts by 1/sample_rate for cardinality estimates
```

**Why this solves all previously identified issues:**

| Issue | How samples + point reads solve it |
|---|---|
| MVCC snapshot consistency | Point reads at single `start_ts` — fully consistent |
| Schema evolution (new columns) | Point reads decode with current schema — new columns handled correctly |
| Phantom rows (cross-level tombstones) | Point reads traverse all levels — tombstones correctly applied |
| Cold table staleness | Values read fresh; only sample set is from compaction time |
| Histogram merge quality | Single-pass histogram over all samples — optimal bucket boundaries |
| Column groups | Computed at ANALYZE time from full row samples — always available |
| Encoding transforms | Applied at ANALYZE time, not compaction time — always correct |

**For a 100GB table with 1% sample rate**: reads ~1GB via point reads instead of scanning 100GB. Point reads are random I/O, but with S3 parallelism, block cache, and prefetch this is vastly faster than full sequential scan.

**Per-SST aggregate stats (Histogram/CMSketch/FMSketch) become optional:**
With stored samples as the primary ANALYZE strategy, per-SST aggregate stats serve as an additional optimization for quick approximate estimates (e.g., auto-analyze triggers), but are no longer required for ANALYZE correctness. This simplifies Task 2 significantly — the required per-SST data is:
1. Per-block min-max (for predicate pushdown) — Task 2B
2. Bernoulli key samples (for optimized ANALYZE) — Task 2C-ii
3. Row counts, null counts, total sizes (for basic estimates) — Task 2C

Per-SST Histogram/CMSketch/FMSketch can be deferred to a later phase or made optional.

### 2D: Hook into Compaction Pipeline

**CRITICAL: MVCC-Aware Collection**

Statistics must be collected **after** GC deduplication to match ANALYZE snapshot semantics. The hook point is at the `sst_builder.add()` call in `compact_for_cf()` — only rows that survive GC reach this point:

```
compact_for_cf() iteration:
  for each KV pair:
    [1] MVCC GC logic (existing) — skip_same_key, tombstone drop
    [2] If row survives GC and is NOT a tombstone:
        → feed to BlockStatsCollector (per-block min-max)
        → feed to SstStatsCollector (histogram, NDV, CMSketch, TopN)
    [3] sst_builder.add(key, val)   ← stats collected HERE, after GC
```

This ensures:
- Each key counted exactly once (latest version ≤ safe_ts)
- Deleted rows not counted (tombstones already dropped or skipped)
- Statistics match what a snapshot read at `safe_ts` would see

**Why this matters**: Without MVCC-aware collection, raw L0 SSTs would inflate row counts, NDV, and histogram buckets by counting every version of every key. Per-block min-max is safe either way (wider ranges are conservative — never incorrect, just less efficient).

**L0 SSTs from flush (no GC)**: Collect all stats (including aggregate) using latest-version-only filtering:
- Track `last_key` in the stats collector; MergeIterator presents versions in descending order (highest first)
- Only count the first (latest) version per key; skip older versions
- This gives snapshot-like semantics without actual GC

**GC Dedup Scope — Level-Local Only**:

`compact_for_cf()` only sees data from the levels being compacted:
- L0→L1: MergeIterator covers L0 + overlapping L1. Does NOT see L2/L3.
- L1→L2: Covers selected L1 + L2. Does NOT see L3/L4.

This means **phantom rows** can exist in compaction output — a row in L1 that has been deleted by a tombstone in L2 (which the L0→L1 compaction never sees). These phantom rows:
- Are invisible to reads (read path checks all levels, tombstone wins)
- Are temporary (resolved when L1→L2 compaction runs)
- Cause minor inflation in per-SST stats

Accuracy by level:
| SST Source | Row Count Accuracy | Phantom Rows? |
|---|---|---|
| L0 (flush, latest-version-only) | Good — no old versions, but cross-level tombstones invisible | Possible |
| L1 (L0→L1 compaction) | Good — GC deduped within L0+L1, but L2+ tombstones invisible | Possible |
| L2+ (Ln→Ln+1 compaction) | Better — more tombstones resolved | Fewer |
| Major compaction output | Perfect — all levels merged | None |

**Stats merge strategy for ANALYZE** must account for this:
- Cross-level dedup: a key in both L0 and L1 SSTs is the same logical row — merge must not double-count
- Tombstone-aware: SSTs with tombstones (tracked via existing `tombs` property) should subtract from overlapping lower-level row counts
- Pragmatic default: weight L2+ stats as primary (most accurate), supplement with L0/L1 for recently written data

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/compaction.rs` | In `compact_for_cf()` at the `sst_builder.add()` call (~line 5078+): feed surviving rows to stats collectors. For table records: decode row with `ColumnarRowTableReader` pattern, feed columns to `BlockStatsCollector` and `SstStatsCollector`. For index records: parse key with `decode_index_key()`, feed to stats collectors. Pass schema to compaction functions. |
| `components/kvengine/src/flush.rs` | Collect all stats (per-block min-max AND aggregate) with latest-version-only filtering (track `last_key`, count first version per key only). |

**Index vs Table handling:**
- Detect from key prefix: `check_record_key()` vs `check_index_key()` (both in `tidb_query_datatype/src/codec/table.rs`)
- Table records: decode value bytes with schema → feed per-column stats
- Index records: decode key columns (already in key, no value decode needed) → feed per-index stats
- Both: feed per-block min-max collector

**Sampling control:**
- Per-block min-max: must observe EVERY row (no sampling — need exact min/max)
- Per-SST histogram/CMSketch: can sample at configurable rate (default 100% for compaction output, since we're iterating anyway and the overhead is in encoding transforms, not I/O)
- Bernoulli key samples: configurable rate (e.g., 1%)

**Remaining gap**: Rows with `version > safe_ts` (very recent commits) are counted in stats but wouldn't be visible to an ANALYZE at an older `start_ts`. In practice `safe_ts` lags by only the GC lifetime (default 10 minutes), so this divergence is minimal.

### 2E: Remote Compaction Support

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/compaction.rs` | Remote compactor builds SSTs with stats (same code path). ChangeSet returned already contains TableCreate with meta_offset. Stats are IN the SST file on DFS — no extra ChangeSet fields needed. |
| `components/kvenginepb/src/changeset.proto` | Optionally extend `TableCreate` with `bool has_block_stats = 8; bool has_sst_stats = 9;` flags so the applier knows stats are available without reading the SST |

**Key insight**: Statistics live INSIDE the SST file (new sections). Since remote compaction writes SSTs to DFS and returns metadata in ChangeSet, stats automatically flow through. The only proto change is optional flag fields.

### Testing for Task 2

**Unit tests:**
- `block_stats.rs`: Build BlockStatsCollector, feed known rows, verify min/max per block per column
- `sst_stats.rs`: Build SstStatsCollector, feed known rows, verify Histogram/NDV/TopN correctness
- `builder.rs`: Build SST with stats, read back, verify stats sections parse correctly
- Backward compat: Read v1 SST (no stats) with v2 code — verify graceful handling

**Integration tests:**
- Write data → trigger compaction → read output SST → verify block stats and SST stats are present and correct
- Compare SST stats with ANALYZE output for same data — verify equivalence
- Remote compaction: verify stats are present in remotely-compacted SSTs

**Benchmarks (Criterion):**
- `kvengine/benches/compaction_stats.rs`: Measure compaction throughput with vs without stats collection
- Target: <20% overhead for stats collection during compaction

### Dependencies
- Task 1 (schema availability)

---

## Task 3: Row Storage Predicate Pushdown

**Goal**: Use per-block min-max statistics from Task 2 to skip blocks during row storage scans.

**Repo**: `cloud-storage-engine`

### 3A: Block Skipping in SST Iterator

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/table/sstable/sstable.rs` | Add method `rough_check_block(block_idx, filter: &FilterOperator) -> FilterOpResult` that checks block min-max against the filter. Reuse `FilterOperator::rough_check_pack()` logic from `columnar/filter.rs`. |
| `components/kvengine/src/table/sstable/iterator.rs` | Add optional `FilterOperator` to iterator. In `next()` / `seek()`, before loading a block, call `rough_check_block()`. If result is `FilterOpResult::None`, skip to next block. |

**Reuse from columnar:**
- `FilterOperator` and `FilterType` from `kvengine/src/table/columnar/filter.rs`
- `MinMaxIndex::check_*` methods for comparing values against stats
- Move shared filter types to a common module (e.g., `kvengine/src/table/filter.rs`) or make columnar filter module public

### 3B: Wire Predicates Through Row Read Path

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/read.rs` | Extend `SnapAccessCore` scan methods to accept optional `FilterOperator`. Pass to SST iterators for each level. |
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
  → SST iterator checks per-block min-max before loading   ← NEW
  → Blocks with no possible matches are skipped            ← NEW
```

### 3C: MemTable and L0 Handling

- **MemTables**: No block stats available — scan fully (no degradation vs today)
- **L0 SSTs**: Stats available if built with v2 format — skip blocks when possible
- **L1+ SSTs**: Stats available — skip blocks when possible
- Graceful fallback: if SST has no stats (v1 format or stats_offset=0), scan all blocks (current behavior)

### Testing for Task 3

**Unit tests:**
- Build SST with known data and block stats → create FilterOperator for `col > X` → verify correct blocks are skipped
- Test all FilterTypes: Equal, NotEqual, Less, LessEqual, Greater, GreaterEqual, In, NotIn, IsNull
- Test compound filters: AND, OR, NOT
- Test graceful fallback: v1 SST (no stats) → no blocks skipped, no errors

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
- Task 2 (block statistics in SSTs)

---

## Task 4: Optimized ANALYZE Using Stored Samples

**Goal**: ANALYZE uses stored Bernoulli key samples from SST metadata to do point reads instead of full table scans. This provides MVCC-consistent, schema-correct statistics at a fraction of the I/O cost.

### Primary Strategy: Sample-Based ANALYZE

```
ANALYZE TABLE t (optimized):
  1. TiKV: Collect sampled keys from all SSTs in the region
  2. TiKV: Deduplicate (same key in multiple SSTs → keep one, by random_value)
  3. TiKV: Point-read each sampled key at ANALYZE start_ts
     - Key not found / deleted → skip (MVCC consistent, cross-level tombstones handled)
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
    int64 total_row_count = 2;          // Estimated total rows (from per-SST row counts)
    double actual_sample_rate = 3;      // Actual rate achieved
    repeated KeyRange uncovered_ranges = 4;  // Ranges with no samples (v1 SSTs)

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
| `src/coprocessor/statistics/sampled_analyze.rs` | `SampledAnalyzeHandler` — collects samples from SSTs, deduplicates, point-reads at start_ts, optionally builds stats |

**Handler algorithm:**
1. Get snapshot at `start_ts` (same as current ANALYZE)
2. For each SST in the shard's levels, read the samples section from SST metadata
3. Deduplicate across SSTs: same key (by random_value) → keep one
4. If `target_sample_rate < stored_sample_rate`: sub-sample by filtering `random_value < target_threshold`
5. For each sampled key, point-read at `start_ts`:
   - `snap.get(WRITE_CF, key, start_ts)` — standard MVCC read
   - Skip if deleted or not found
   - For table records: decode full row with current schema
   - For index records: decode index key columns
6. **Option B**: Feed decoded rows to existing ANALYZE collectors (Histogram, CMSketch, FMSketch, TopN)
7. **Option A**: Return raw samples to TiDB
8. Report `uncovered_ranges` for SSTs without samples (v1 format)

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

Per-SST Histogram/CMSketch/FMSketch (the complex cross-level merge approach described earlier) becomes **optional**. It can serve as:
- Quick approximate estimates for auto-analyze trigger decisions (detect when data distribution changes)
- Fallback for regions where sample-based approach is unavailable
- But is NOT required for ANALYZE correctness — samples + point reads handle that

### Testing for Task 4

**Unit tests (cloud-storage-engine):**
- `precomputed.rs`: Merge 2+ SST stats → verify merged Histogram/CMSketch/FMSketch match expected
- Merge with missing SSTs → verify uncovered_ranges correctly reported

**Integration tests:**
- Write data → compaction (stats generated) → request REQ_TYPE_ANALYZE_PRECOMPUTED → verify response matches traditional ANALYZE results within acceptable error bounds
- Partial coverage: mix v1 and v2 SSTs → verify uncovered_ranges reported

**Accuracy tests:**
- Compare pre-computed stats vs traditional ANALYZE for identical data
- Measure: histogram bucket boundary deviation, NDV estimation error, TopN accuracy
- Acceptable thresholds: <5% NDV error, >95% TopN overlap

### Dependencies
- Task 2 (per-SST statistics)
- tipb proto changes must be released before TiDB changes

---

## Task 5: Testing & Benchmarking Framework

### 5A: Test Infrastructure

**New test helpers (cloud-storage-engine):**

| File | Purpose |
|---|---|
| `components/kvengine/src/tests/test_block_stats.rs` | Unit tests for BlockStatsCollector with various data types |
| `components/kvengine/src/tests/test_sst_stats.rs` | Unit tests for SstStatsCollector, merge operations |
| `components/kvengine/src/tests/test_row_pushdown.rs` | Unit tests for row predicate pushdown with FilterOperator |
| `tests/integrations/coprocessor/test_row_predicate_pushdown.rs` | End-to-end predicate pushdown tests |
| `tests/integrations/coprocessor/test_precomputed_stats.rs` | End-to-end pre-computed ANALYZE tests |

**Extend existing test helpers:**

| File | Change |
|---|---|
| `components/test_coprocessor/` | Add helpers for building TableScan with `pushed_down_filter_conditions`; add helper for building tipb::Expr trees for common predicates (e.g., `col > 5`, `col IN (1,2,3)`) |

### 5B: Benchmarks

| Benchmark | What it measures |
|---|---|
| `kvengine/benches/compaction_stats.rs` | Compaction throughput: baseline vs with block stats vs with full SST stats |
| `kvengine/benches/row_predicate_pushdown.rs` | Scan latency with pushdown at various selectivities (1%, 10%, 50%, 90%) |
| `kvengine/benches/stats_merge.rs` | Time to merge N SST stats into table-level stats |
| `kvengine/benches/analyze_precomputed.rs` | ANALYZE latency: traditional full scan vs pre-computed stats |

**Metrics to track:**
- Compaction throughput (MB/s) with/without stats
- Scan latency reduction from pushdown (by selectivity)
- Block skip rate (blocks skipped / blocks checked)
- ANALYZE speedup (wall time: pre-computed vs full scan)
- Memory overhead of stats in SST metadata

### 5C: Observability

**New metrics to add:**

| Metric | Type | Description |
|---|---|---|
| `tikv_row_pushdown_blocks_checked` | Counter | Total blocks evaluated for predicate pushdown |
| `tikv_row_pushdown_blocks_skipped` | Counter | Blocks skipped due to min-max filtering |
| `tikv_sst_stats_collection_duration` | Histogram | Time spent collecting stats during compaction |
| `tikv_analyze_precomputed_requests` | Counter | Pre-computed ANALYZE requests received |
| `tikv_analyze_precomputed_fallbacks` | Counter | Requests that required partial/full fallback |

---

## Execution Order & Dependencies

```
Task 1: Schema Availability
    │
    ▼
Task 2: Statistics Collection During Compaction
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

## Risks & Mitigations

| Risk | Mitigation |
|---|---|
| Stats collection adds >20% compaction overhead | Make stats collection configurable (disable per-column or per-table); sampling for CMSketch/Histogram; per-block min-max is cheap (~0.6% space) |
| Memory overhead of loading block stats for all SSTs | Lazy load: only load block stats when a scan has pushdown predicates; LRU cache for stats metadata |
| Footer size increase breaks old readers | Version check: `table_format_version >= 2` required to parse new footer. Old code reads 28 bytes from end → still gets valid v1 footer fields. Use different magic number for v2. |
| Remote compactor version mismatch | `compactor_version` check already exists. Bump version. Old compactors produce v1 SSTs (no stats) — graceful degradation. |
| TiDB/TiKV version skew during rolling upgrade | TiDB tries pre-computed first, falls back to full scan on error. TiKV returns error for unknown request types. Fully backward compatible. |

## Known Limitations of Per-SST Stats vs Full-Scan ANALYZE

These are inherent differences that the implementation must handle, primarily via fallback to traditional ANALYZE for affected ranges.

### 1. Schema Evolution (Major)

When `ALTER TABLE ADD COLUMN` runs, older SSTs don't contain the new column. Stats from those SSTs would show the new column as 100% NULL with NDV=0.

**Mitigation**: Track `schema_version` per SST stats. When ANALYZE merges stats and detects SSTs with an older schema version than current, report those ranges as `uncovered` so TiDB falls back to traditional scan for them. Over time, compaction rewrites those SSTs with the new schema, and the issue self-heals.

### 2. Mixed Table + Index Data in Same SST (Critical if not handled)

Both table records (`_r`) and index records (`_i`) live in the same CF (WRITE_CF) and can share an SST. While normal secondary indexes have one entry per row (matching table cardinality), the statistics must still be separated because:
- Table column stats feed `TypeColumn` ANALYZE, index stats feed `TypeIndex` ANALYZE — they answer different optimizer questions
- Index keys contain only the indexed columns; mixing them into full-table column histograms would be incorrect
- Multi-valued indexes and expression indexes do have different cardinality than the base table

**Mitigation**: Already addressed in Task 2D — stats collector must detect key type via `check_record_key()` / `check_index_key()` and maintain **separate statistics per table_id and per index_id**. This is a correctness requirement.

### 3. Cold Table Staleness (Major for delete-heavy tables)

Compaction is triggered by data volume (score > 1.0), not by time. A cold table with no writes never triggers compaction, so:
- Stats could be arbitrarily old
- Deleted rows (via tombstones in higher levels) may still be counted

**Mitigation**:
- Track stats freshness (compaction timestamp) per SST
- For read-only tables this is actually fine — data hasn't changed, so old stats are correct
- For tables with ongoing deletes but no inserts: flag as stale, prefer traditional ANALYZE
- Consider background stats-only refresh (re-read SSTs and recompute without full compaction)

### 4. Inconsistent MVCC Snapshots Across SSTs (Moderate)

SSTs compacted at different times have different `safe_ts` values, creating an inconsistent merged view. A row deleted at commit_ts=150 may be counted in SST A (safe_ts=100) but not SST B (safe_ts=200).

**Mitigation**: In practice, divergence is bounded by GC lifetime (~10 minutes). For hot tables, SSTs are recompacted frequently. For cold tables, safe_ts is uniform. This is unlikely to materially affect optimizer decisions.

### 5. Histogram Merge Quality (Moderate)

Merging per-SST histograms is lossy compared to single-pass histogram building. Bucket boundaries optimized per-SST may not be optimal for the combined distribution.

**Mitigation**: Use larger bucket counts per SST (e.g., 4x target) so the merge has more granularity. The merge re-buckets to the target count, losing less information.

### 6. Column Group Evolution (Low)

Column group definitions (for multi-column NDV) must be known at compaction time. New column groups added after compaction won't have stats in older SSTs.

**Mitigation**: Report missing column groups as uncovered; fall back to traditional ANALYZE for those. Column groups are relatively stable (tied to index definitions).

### Impact on Optimizer

| Limitation | Optimizer Impact | When It Matters |
|---|---|---|
| Schema evolution | Wrong NULL ratio and NDV for new columns | ALTER TABLE ADD COLUMN + immediate ANALYZE |
| Mixed table+index | Wrong cardinality estimates | Only if not handled (must separate by key type) |
| Cold table staleness | Phantom rows inflate counts | Heavy-delete workloads on cold tables |
| Inconsistent safe_ts | Small row count divergence | Rarely — bounded by GC lifetime |
| Histogram merge | Suboptimal bucket boundaries | Tables with very skewed distributions across SSTs |

**Bottom line**: Per-SST stats for ANALYZE are an **approximation** that is excellent for most workloads but degrades in specific scenarios (schema changes, heavy deletes without compaction). The `uncovered_ranges` fallback mechanism in Task 4 is essential — it allows TiDB to detect when pre-computed stats are unreliable and fall back to traditional scanning for those ranges.
