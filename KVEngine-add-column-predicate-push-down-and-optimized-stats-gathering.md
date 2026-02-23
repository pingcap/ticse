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
- `row_count: u64`
- Bernoulli key samples (configurable rate, e.g., 1%)

**Encoding transforms** (must match ANALYZE for compatibility):
- INT/UINT/DURATION → VARINT encoding before CMSketch insertion (same as `analyze.rs:1089-1097`)
- Strings → collation-specific sort keys (same as `analyze.rs:1099-1118`)

**Per SST, per table_id:**
- Aggregate row count
- Key range (already exists: smallest/biggest)

**Per SST, per index_id:**
- Histogram of index keys (index keys are already sorted in SST — ideal for histogram building)
- FMSketch for index NDV
- CMSketch + TopN for index columns

**New files:**

| File | Purpose |
|---|---|
| `components/kvengine/src/table/sstable/sst_stats.rs` | `SstStatsCollector` struct — wraps Histogram/CMSketch/FMSketch per column and per index; methods: `observe_row()`, `observe_index_key()`, `finish()`, `serialize()`, `deserialize()`, `merge(other)` |
| `components/kvengine/src/table/sstable/stats_encoding.rs` | Value encoding transforms matching ANALYZE (VARINT, collation sort keys); serialization format for stats section |

### 2D: Hook into Compaction Pipeline

**Files to modify:**

| File | Change |
|---|---|
| `components/kvengine/src/compaction.rs` | In `compact_for_cf()` (~line 5078): after iterating each KV pair, call stats collectors. For table records: decode row with `ColumnarRowTableReader` pattern, feed columns to `BlockStatsCollector` and `SstStatsCollector`. For index records: parse key with `decode_index_key()`, feed to stats collectors. Pass schema to compaction functions. |
| `components/kvengine/src/flush.rs` | Same hooks during memtable flush (flush also builds SSTs) |

**Index vs Table handling:**
- Detect from key prefix: `check_record_key()` vs `check_index_key()` (both in `tidb_query_datatype/src/codec/table.rs`)
- Table records: decode value bytes with schema → feed per-column stats
- Index records: decode key columns (already in key, no value decode needed) → feed per-index stats
- Both: feed per-block min-max collector

**Sampling control:**
- Per-block min-max: must observe EVERY row (no sampling — need exact min/max)
- Per-SST histogram/CMSketch: can sample at configurable rate (default 100% for compaction output, since we're iterating anyway and the overhead is in encoding transforms, not I/O)
- Bernoulli key samples: configurable rate (e.g., 1%)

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

## Task 4: Optimized ANALYZE Using Pre-Computed Statistics

**Goal**: ANALYZE reads pre-computed per-SST stats instead of scanning every row.

### 4A: New tipb Messages

**Repo**: `tipb` (github.com/pingcap/tipb)

**New proto messages:**
```protobuf
// New request type for fetching pre-computed statistics
message AnalyzePrecomputedReq {
    int64 table_id = 1;
    repeated int64 index_ids = 2;        // Which indexes to include
    repeated int64 column_ids = 3;        // Which columns to include
    repeated ColumnGroupDef column_groups = 4;  // Multi-column groups
    int32 bucket_size = 5;
    int32 top_n_size = 6;
    int32 stats_version = 7;             // V1 or V2
}

message AnalyzePrecomputedResp {
    // Same format as existing ANALYZE responses for compatibility
    AnalyzeColumnsResp columns_resp = 1;
    repeated AnalyzeIndexResp index_resps = 2;
    bool is_complete = 3;  // false if some SSTs lack stats (needs fallback)
    repeated KeyRange uncovered_ranges = 4;  // Ranges needing traditional scan
}
```

### 4B: New Coprocessor Handler

**Repo**: `cloud-storage-engine`

**Files to modify:**

| File | Change |
|---|---|
| `src/coprocessor/mod.rs` | Add `REQ_TYPE_ANALYZE_PRECOMPUTED: i64 = 106` |
| `src/coprocessor/endpoint.rs` | Add match arm for REQ_TYPE_ANALYZE_PRECOMPUTED → new handler |

**New file:**

| File | Purpose |
|---|---|
| `src/coprocessor/statistics/precomputed.rs` | `PrecomputedStatsHandler` — reads per-SST stats from all SSTs in requested key ranges, merges into table-level stats, returns in ANALYZE-compatible format |

**Merge algorithm:**
1. For each SST in the scan range, read `sst_stats` section
2. Merge Histograms: concatenate sorted buckets, re-bucket to target bucket count
3. Merge FMSketches: union hash sets, adjust mask
4. Merge CMSketches: element-wise sum of counter matrices
5. Merge TopN: combine all TopN lists, re-rank, keep top K
6. Sum: null_counts, row_counts, total_sizes
7. Combine Bernoulli samples: union samples, re-sample if needed

**Handling SSTs without stats:**
- Track which key ranges are covered by stats-enabled SSTs
- Return `uncovered_ranges` for ranges with v1 SSTs
- TiDB falls back to traditional ANALYZE scan for uncovered ranges

### 4C: TiDB Changes

**Repo**: `tidb` (github.com/pingcap/tidb)

**Changes needed:**
1. **New request builder**: Build `AnalyzePrecomputedReq` for ANALYZE TABLE
2. **Try pre-computed first**: Send REQ_TYPE_ANALYZE_PRECOMPUTED → if `is_complete`, use results directly
3. **Partial fallback**: If `uncovered_ranges` is non-empty, do traditional ANALYZE scan only for those ranges, merge with pre-computed results
4. **Full fallback**: If TiKV doesn't support the new request type (old version), fall back to traditional full scan
5. **Configuration**: Add system variable `tidb_analyze_use_precomputed_stats` (default ON)

**Key files** (approximate — would need TiDB repo exploration):
- `statistics/handle/handle_hist.go` — ANALYZE execution
- `statistics/handle/analyze.go` — ANALYZE request building
- `store/tikv/coprocessor.go` — request sending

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
| Stat accuracy diverges from ANALYZE over time | Stats are rebuilt on every compaction — they track the current data. Staleness only possible for uncompacted regions. |
| Footer size increase breaks old readers | Version check: `table_format_version >= 2` required to parse new footer. Old code reads 28 bytes from end → still gets valid v1 footer fields. Use different magic number for v2. |
| Remote compactor version mismatch | `compactor_version` check already exists. Bump version. Old compactors produce v1 SSTs (no stats) — graceful degradation. |
| TiDB/TiKV version skew during rolling upgrade | TiDB tries pre-computed first, falls back to full scan on error. TiKV returns error for unknown request types. Fully backward compatible. |
