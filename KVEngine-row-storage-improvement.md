# KVEngine Row Storage Improvement: Statistics & Predicate Pushdown

## Questions Under Investigation

1. Would it be possible to improve both statistics gathering and support some predicate pushdown for row storage?
2. In row storage, does it keep any metadata or statistics apart from key-related data?
3. During compaction, could we gather statistics and store in SST metadata? Could columnar file format be reused even without columnar enabled?
4. What statistics are needed? (TopN, Histograms, NDV per column, key samples)
5. Would bloom filters per column be helpful?
6. Should data be per whole SST file, or per smaller row groups (like columnar's 8K row packs)?
7. Should this cover table row data only, or also index row data?

---

## Finding 1: Current Row Storage Metadata — No Column Awareness

Row SSTables today store **only key-level and file-level metadata**. There is zero column awareness.

### Current SST Properties (`kvengine/src/table/sstable/builder.rs:18-28`)

| Property | Description |
|---|---|
| `smallest` / `biggest` | Min/max key in SST |
| `max_ts` | Maximum MVCC timestamp |
| `max_lock_ts` | Maximum lock timestamp |
| `entries` | Total entry count |
| `old_entries` | Old version entry count |
| `tombs` | Tombstone count |
| `kv_size` | Total key-value size before compression |
| `in_use_total_blob_size` | Blob storage size |
| `encryption_ver` | Encryption version |
| `snap_version` | Snapshot version (L0 versioning) |

### BinaryFuse8 Bloom Filter — Keys Only

- **One filter per SST file** covering all keys
- Uses `farmhash64` of the full key (not column values)
- ~9 bits per key (~0.39% false positive rate)
- Only answers: "Is this **key** in this SSTable?" — knows nothing about column values

### What's Missing

- No column min/max values
- No column NDV estimates
- No column histograms or TopN
- No column NULL counts
- No per-column bloom filters
- No per-block statistics

---

## Finding 2: Predicate Pushdown IS Feasible for Row Storage

### Current Read Path — All Filtering at Executor Layer

1. `RangesScanner` scans all rows in key range from LSM tree
2. `TableScanExecutor` decodes every row (`tidb_query_executors/src/table_scan_executor.rs`)
3. `SelectionExecutor` evaluates WHERE predicates in memory after full decode (`tidb_query_executors/src/selection_executor.rs`)

### Block-Level I/O is Already Selective

The engine already reads **specific 64 KB blocks**, not whole SSTs (`sstable.rs:534-550`, `sstable.rs:893-946`):
- `Index.seek_block()` finds the starting block
- `seek_overlap_blocks()` returns `(first_block_idx, exclusive_last_block_idx)`
- Each block loaded independently via `load_block()` and cached in `BlockCache`

**This means block-level statistics could directly enable I/O skipping** — the infrastructure for selective block reads already exists.

### What's Needed for Pushdown

1. Per-block (or per-row-group) min-max statistics for filterable columns
2. Statistics stored in companion stats files (`.stats`) alongside SSTs
3. Modified iterator that checks predicates against block stats before loading
4. For v1 table values and index keys: nothing else (self-describing encodings with type flags)
5. For v2 table values: lightweight type mapping `(column_id → datum_type)` — NOT full schema

---

## Finding 3: Compaction-Time Statistics Collection IS Feasible

### The Infrastructure Already Exists

**ColumnarRowTableReader** (`kvengine/src/table/columnar/reader.rs:1494-1872`) already:
- Wraps SSTable iterators
- Takes a schema
- Decodes row values (both v1 and v2 row format) during iteration
- Handles int handles and common handles
- Dereferences blob values
- Is **production-ready and battle-tested** in columnar compaction

**ANALYZE statistics collectors** (`src/coprocessor/statistics/`) already implement:
- `Histogram` — bucket-based distribution with optional per-bucket NDV
- `CmSketch` — Count-Min Sketch for frequency estimation + TopN extraction
- `FmSketch` — Flajolet-Martin for NDV estimation
- Bernoulli and reservoir sampling

### Compaction Has Full Access to Data

During `compact_for_cf()` (`compaction.rs:5078-5246`), the engine iterates every KV pair with access to:
- Full key (can extract `table_id`, detect record vs index, decode handle)
- Full value (can decode row columns with schema)
- MVCC version (can filter to only "current" versions)

### Schema Availability — NOT Required (Updated)

**Original finding**: SchemaFile needed extension to all tables.

**Updated finding**: Full SchemaFile is **unnecessary**. The key/value encodings are self-describing enough:
- **Table record values (v1)**: each column encoded as `[VAR_INT_FLAG, col_id] [type_flag, value]` — column IDs and types embedded
- **Table record values (v2)**: column IDs in `non_null_ids`/`null_ids` arrays, but values lack type flags — needs lightweight `(column_id → datum_type)` mapping for min/max (much simpler than full schema)
- **Index keys**: each datum has self-describing type flag in memory-comparable encoding; `split_datum()` finds boundaries without schema
- **Bernoulli key samples**: just store raw keys — zero decoding at compaction time

See [KVEngine-understanding.md](KVEngine-understanding.md) "Q: Is schema needed for statistics collection?" for full analysis.

### Could Columnar File Format Be Reused?

**Yes, partially.** Two options:

**Option A: Companion stats file (chosen approach)**
- New `.stats` file type (`FileType::Stats = 8`) alongside each SST — follows existing pattern of `.col`, `.vec`, `.schema`, `.blob` etc.
- Stores: per-block min-max (reusing `MinMaxIndex` from columnar), Bernoulli key samples, basic counters (row count, null count, total size per column)
- Per-SST Histogram/CMSketch/FMSketch are optional/deferred — Bernoulli samples + point reads at ANALYZE time produce better statistics
- Tracked via `bool has_stats` on `TableCreate` in `changeset.proto`; stats file shares the SST's file ID (no separate ID needed); GC'd alongside SST deletion
- SST builder/reader code stays completely untouched — zero format risk

**Option B: Full columnar files without columnar reads**
- Build columnar files during compaction even when columnar isn't "enabled"
- Use them only for statistics and predicate pushdown, not for columnar scan path
- More overhead but provides a migration path to full columnar later

Option A was chosen — it achieves the goal without the storage and conversion cost of full columnar files. See [KVEngine-understanding.md](KVEngine-understanding.md) "Q: Should statistics be stored inside the SST file or in a separate companion file?" for full analysis of why companion files are preferred over SST format changes.

---

## Finding 4: Statistics Types Needed

### For the Query Optimizer (Supplement/Replace ANALYZE)

| Statistic | Purpose | Collectible During Compaction? | Notes |
|---|---|---|---|
| **Histogram** | Range selectivity estimation | Yes, with sampling | Needs sorted input; compaction iterates in order |
| **TopN** | Frequent value detection | Yes, with CMSketch | Extracted from CMSketch after collection |
| **NDV** | Cardinality estimation | Yes, via FMSketch/HyperLogLog | Low memory, high accuracy |
| **NULL count** | NULL selectivity | Yes, trivially | Just count NULL values per column |
| **Row count** | Table size estimation | Yes, exact | Already partially tracked |
| **CMSketch** | Point query frequency | Partially — needs decoded values | Encoded bytes != query-time values due to collation |

### For Predicate Pushdown (Per-Block/Row-Group)

| Statistic | Purpose | Overhead |
|---|---|---|
| **Min/Max per column** | Skip blocks where predicate is impossible | ~18 bytes per column per block |
| **NULL bitmap** | Skip blocks with all NULLs for IS NOT NULL | 1 bit per block per column |
| **Row count per block** | Cardinality estimation | 4 bytes per block |

### For Sampling (Bernoulli Key Sampling) — Core Strategy for Optimized ANALYZE

- Store sampled keys as `(key, random_value, commit_ts)` tuples in the **Samples Section of the companion stats file**, where `random_value = farmhash::fingerprint64(key)`
- Deterministic random values enable: cross-SST dedup, consistent sub-sampling, reproducibility
- `commit_ts` stored per sample to enable point-reading the **exact sampled version** — prevents bias from later updates to the same key
- At ANALYZE time: collect samples from all stats files → deduplicate → point-read each key at its `commit_ts` → build stats from exact sampled values
- This solves all per-SST aggregate stats issues (MVCC consistency, schema evolution, phantom rows, histogram merge quality)
- Sample rate: ~1% gives good accuracy; ~3.8 KB per stats file for 10K-row SST — negligible overhead
- See [KVEngine-understanding.md](KVEngine-understanding.md) "Q: Can stored Bernoulli key samples enable proper sampling-based ANALYZE?" for full analysis

---

## Finding 5: Per-Column Bloom Filters — Analysis

### When They Help

Per-column bloom filters answer: "Does column X contain value Y in this SST/block?"

**Useful for:**
- Equality predicates (`WHERE status = 'active'`)
- IN predicates (`WHERE country IN ('US', 'UK')`)
- Point lookups on non-indexed columns

**Not useful for:**
- Range predicates (`WHERE age > 30`) — bloom filters can't help
- NULL checks
- LIKE patterns

### Cost Analysis

**Current key-level bloom filter:**
- ~9 bits per key per SST = ~10 KB for 8,000 keys
- 1,800 SSTs per shard = ~18 MB per shard

**Per-column bloom filter (20 columns):**
- ~9 bits per distinct value per column per SST
- 20 columns x 10 KB = ~200 KB per SST
- 1,800 SSTs = ~360 MB per shard (20x increase)

### Recommendation

**Selective per-column blooms only:**
- Only for columns appearing in WHERE clauses frequently (detected by workload analysis or user hint)
- Only for L0/L1 levels (kept in memory), LRU cache for L2/L3
- Practical overhead: ~50-100 MB per shard instead of 360 MB
- Best for equality predicates on low-cardinality columns

**Min-max is more cost-effective for most cases** — 18 bytes per column per block vs thousands of bytes for bloom filters.

---

## Finding 6: Granularity — Per-SST vs Per-Row-Group

### Option A: Per-SST (Whole File)

**Pros:**
- Minimal metadata overhead
- Simple implementation — stored in companion stats file counters section
- No changes to block format or read path

**Cons:**
- Coarse granularity — can only skip entire SSTs (16 MB)
- Min-max ranges span entire file, likely too wide to be useful for pushdown
- Useful mainly for optimizer stats, not for I/O reduction

### Option B: Per-Block (64 KB, ~250-1000 rows)

**Pros:**
- Aligns with existing block structure and selective block loading
- Good pushdown granularity — can skip individual 64 KB blocks
- Moderate metadata overhead (~92 KB per SST for 20 columns)

**Cons:**
- Requires extending block index metadata
- 256 blocks per SST = 256 min-max entries per column
- Memory: ~165 MB per shard (9x increase)
- S3 segment size is 1 MB = 16 blocks; need to skip 16+ blocks to save an S3 call

### Option C: Per-Row-Group (8K rows, like columnar packs)

**Pros:**
- Same granularity as columnar — consistent behavior
- Could reuse `MinMaxIndex` structure from columnar code
- Good balance between granularity and overhead

**Cons:**
- Row SSTs don't have natural 8K-row boundaries — would need to artificially create them
- May not align with block boundaries, adding complexity
- Row counts per SST vary (5K-20K rows), so might get 1-3 groups per SST

### Option D: Hybrid — Per-SST stats + per-block min-max

**Pros:**
- Per-SST stats for optimizer (Histogram, TopN, NDV, samples)
- Per-block min-max for pushdown (lightweight, directly enables I/O skipping)
- Each layer serves its purpose optimally

**Cons:**
- Two metadata formats to maintain
- Most complex implementation

### Recommendation: **Option D (Hybrid)** — Updated

- **Per-SST counters**: Row count, null count, total size per column — for basic estimates and auto-analyze triggers
- **Per-SST Bernoulli key samples**: Core strategy for optimized ANALYZE — point reads at ANALYZE time produce MVCC-consistent stats
- **Per-block min-max**: For numeric/temporal columns — enables predicate pushdown and block skipping
- Per-SST Histogram/TopN/NDV/CMSketch are **optional/deferred** — Bernoulli samples + point reads produce higher-quality stats
- All stored in companion `.stats` files alongside SSTs (not in SST format)
- This mirrors how columnar storage already works (pack-level min-max + file-level metadata)

### S3 I/O Consideration

S3 reads use 1 MB segments (`IA_SEGMENT_SIZE_DEF`). To save an actual S3 API call, must skip an entire 1 MB segment (= 16 consecutive 64 KB blocks). Block-level min-max helps when:
- Data is sorted/clustered by the filter column (common for time-series data)
- Many consecutive blocks can be skipped
- Data is in local cache or standard storage (not IA) — then block-level skipping saves CPU and memory even without saving S3 calls

---

## Finding 7: Table Row Data vs Index Row Data

### Both Should Be Supported, for Different Reasons

### Table Row Data — Benefits

| Benefit | How |
|---|---|
| Predicate pushdown | Block-level min-max enables WHERE clause filtering at storage layer |
| Reduce ANALYZE frequency | Compaction stats provide incremental approximations |
| Column pruning hints | Statistics reveal which columns are queried, enabling future optimization |
| Full row statistics | NDV, histogram, TopN for ALL columns, not just indexed ones |

### Index Row Data — Benefits (Higher Priority)

| Benefit | How |
|---|---|
| **Optimizer compatibility** | TiDB's optimizer already uses index histograms — direct replacement for ANALYZE |
| **Cheaper to collect** | Index keys contain column values directly — no row decoding needed |
| **Key-only scanning** | Current ANALYZE already uses `is_key_only: true` for indexes |
| **Range estimation** | Index min-max enables skipping index scans for out-of-range queries |
| **Join ordering** | Better cardinality estimates improve join plan selection |

### Why Index Statistics Are Higher Priority

1. **ANALYZE already works this way**: Current `handle_index()` in `analyze.rs:170-255` scans index keys only and builds Histogram + CMSketch + FMSketch + TopN. Compaction sees the same data.

2. **No row decoding needed**: Index keys embed column values directly. During compaction, extracting stats from index keys requires only key parsing (`decode_index_key`), not value decoding. This is much cheaper than table row decoding.

3. **Already used by optimizer**: TiDB's cost-based optimizer uses index statistics for:
   - Access path selection (table scan vs index scan vs index lookup)
   - Join ordering and method selection
   - Index condition pushdown decisions

4. **Index key structure** (from `tidb_query_datatype/src/codec/table.rs`):
   ```
   t{table_id}_i{index_id}{col1_encoded}{col2_encoded}...{optional_handle}
   ```
   All indexed column values are in the key — the value is just a handle pointer.

### Implementation Priority

**Both index and table data handled in same pass** — compaction iterates all KV pairs, detecting record vs index via key prefix (`check_record_key()` / `check_index_key()`):

- **Index keys**: Self-describing datums with type flags. Collect per-block min/max and Bernoulli samples. No value decoding needed.
- **Table records (v1)**: Self-describing with column IDs and type flags. Collect per-block min/max per column, counters, and Bernoulli samples.
- **Table records (v2)**: Column IDs available for counters and Bernoulli samples. Per-block min/max deferred until lightweight type mapping available.
- **Both**: Bernoulli key samples stored as raw keys — zero decoding cost.

---

## Summary: Recommended Implementation Plan

### Prerequisites

1. **Extend ChangeSet protobuf** (`kvenginepb/changeset.proto`) — add `stats_file_id` to `TableCreate`
2. **Add companion stats file support** — new `FileType::Stats = 8`, DFS path generation, GC lifecycle
3. ~~Make SchemaFile available for all tables~~ — **eliminated** (self-describing encodings suffice)

### Phase 1: Companion Stats File Infrastructure + Bernoulli Samples

- **What**: Create `.stats` file type; during compaction/flush, collect Bernoulli key samples and basic counters (row count, null count, total size per column_id/index_id)
- **Where**: Hook into `compact_for_cf()` in `compaction.rs`; new `stats_file.rs`
- **Cost**: Very low — sampling at 1% adds negligible CPU; counters are cheap increments
- **Benefit**: Enables optimized ANALYZE via stored samples + point reads (core strategy)

### Phase 2: Per-Block Min-Max in Companion Stats Files

- **What**: During SST construction (flush + compaction), collect per-block min/max for numeric/temporal columns
- **Where**: `BlockStatsCollector` runs alongside SST builder in compaction pipeline; writes to companion stats file. SST `Builder` code stays untouched.
- **Cost**: Medium — requires value parsing (~15-20% compaction overhead). V1 table values and index keys are self-describing. V2 table values deferred until lightweight type mapping is available.
- **Benefit**: Predicate pushdown at block level; skip blocks during range scans

### Phase 3: Per-Column Bloom Filters (Selective, Optional)

- **What**: Build bloom filters for high-value columns (equality predicates)
- **Where**: Configurable per-column, stored in companion stats file
- **Cost**: Higher memory (50-100 MB per shard for selected columns)
- **Benefit**: Equality predicate pushdown for non-indexed columns

### Phase 4: Per-SST Aggregate Stats (Optional, Deferred)

- **What**: Histogram, NDV, TopN, CMSketch for columns/indexes during compaction
- **Where**: Additional sections in companion stats file
- **Cost**: Higher — requires full row decoding, encoding transforms, cross-SST merging
- **Benefit**: Quick approximate estimates for auto-analyze triggers; NOT required for ANALYZE correctness (Bernoulli samples handle that)

### Goal: Improve ANALYZE Data Gathering (Not Replace ANALYZE)

The goal is NOT to replace ANALYZE but to **improve** the data gathering that ANALYZE currently does via expensive full table scans. Compaction-time stats collection can pre-compute most of what ANALYZE needs.

### What ANALYZE Collects Today (Complete Inventory)

**Per Index** (`handle_index`, `analyze.rs:170-255`):
- Histogram (buckets with count, upper/lower bounds, repeats, per-bucket NDV in v2)
- CMSketch (depth x width counter matrix) + TopN extraction (v2)
- FMSketch (NDV estimation)
- All from keys only (`is_key_only: true`)

**Per Table Column** (`handle_column`, `handle_full_sampling`, `analyze.rs:130-141, 400-565`):
- Sampled row values (reservoir or Bernoulli sampling)
- FMSketch per column (NDV)
- CMSketch per column (frequency, with encoding transforms)
- NULL count per column
- Total byte size per column
- Column groups — multi-column combined FMSketch for correlation (TypeFullSampling)

**Encoding transforms applied** (`analyze.rs:1089-1118`):
- INT/UINT/DURATION → VARINT encoding for CMSketch
- Strings → collation-specific sort keys

### Gap Analysis: What Compaction Can vs Cannot Provide

**Fully provided by compaction:**

| Statistic | Notes |
|---|---|
| Index Histogram | Compaction iterates keys in sorted order — ideal |
| Index FMSketch (NDV) | Hash each index key |
| Index CMSketch + TopN | Works during compaction iteration |
| Per-column NULL count | Trivial during row decoding |
| Exact row count | No sampling needed |
| Per-column byte size | Trivial during row decoding |
| Per-block/SST min-max | Collected during SST building |
| Bernoulli key samples | Random inclusion during iteration |
| Table column Histogram | `ColumnarRowTableReader` already decodes rows |
| Table column FMSketch | With correct encoding transforms |

**Gaps — resolved by Bernoulli samples + point reads strategy:**

| Gap | Original Severity | How Resolved |
|---|---|---|
| **CMSketch encoding mismatch** | Closeable | Encoding transforms applied at ANALYZE time from point-read values — not at compaction time |
| **Column groups (multi-column NDV)** | Closeable | Computed at ANALYZE time from full row samples — always available |
| **Cross-SST merging** | Infrastructure needed | Eliminated — single-pass stats building over all samples, no merging needed |
| **MVCC snapshot consistency** | Not a real gap | Point reads at ANALYZE `start_ts` are fully consistent |
| **Schema evolution** | Was a concern | Point reads decode with current schema — always correct |
| **Phantom rows** | Was a concern | Point reads traverse all levels — tombstones correctly applied |

**Not a gap at all (initially thought to be):**
- **Schema availability** — self-describing encodings provide column IDs and type flags; full SchemaFile unnecessary
- **Full row access** — compaction sees complete key+value pairs
- **MVCC consistency** — post-GC compaction output is effectively a consistent view; Bernoulli samples + point reads at ANALYZE time provide full MVCC consistency

### Key Files to Modify

| File | Change |
|---|---|
| `kvengine/src/table/stats_file.rs` | **NEW** — `StatsFile` struct: read/write companion stats files with block stats, samples, counters sections |
| `kvengine/src/table/stats_file/block_stats.rs` | **NEW** — `BlockStatsCollector`: per-block min/max using `MinMaxIndex` from columnar |
| `kvengine/src/dfs/mod.rs` | Add `Stats = 8` to `FileType` enum; DFS path generation for `.stats` files |
| `kvengine/src/compaction.rs` | Hook stats collection into `compact_for_cf()`; upload companion stats file; set `stats_file_id` |
| `kvengine/src/flush.rs` | Same hooks during flush with latest-version-only filtering |
| `kvengine/src/shard.rs` | Load companion stats files when opening SSTs; cache stats metadata |
| `kvengine/src/apply.rs` | On `TableDelete`, also mark companion stats file for GC |
| `kvengine/src/read.rs` | Check block-level stats from companion file before loading blocks |
| `kvengine/src/table/sstable/iterator.rs` | Add optional `FilterOperator` + block stats; skip blocks on `FilterOpResult::None` |
| `kvenginepb/src/changeset.proto` | Add `bool has_stats = 8` to `TableCreate` |
| `src/coprocessor/statistics/sampled_analyze.rs` | **NEW** — `SampledAnalyzeHandler`: collect samples, point-read, build stats |

Note: `builder.rs`, `sstable.rs`, and `schema_file.rs` are **NOT modified** — SST format stays untouched, full schema is unnecessary.

See [KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md](KVEngine-add-column-predicate-push-down-and-optimized-stats-gathering.md) for the full implementation plan.
