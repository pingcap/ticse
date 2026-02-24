# cloud-storage-engine: SST Metadata Statistics — Remaining Tasks

## What's Done

### Companion stats files (kvengine)
- Stats file format v3 with 5 sections: block stats, samples, counters, FM sketches, column stats
- `StatsFileBuilder` integrated into flush (`flush.rs`) and compaction (`compaction.rs`)
- Stats files uploaded to DFS alongside SSTs with `FileType::Stats`
- Stats files loaded on shard init (`prepare.rs`) and compaction apply (`apply.rs`)
- `StatsFile` attached to `SsTable` via `set_stats_file()`
- Backward-compatible v1/v2 reader

### Per-block column min/max (block stats)
- `BlockStatsCollector` tracks per-column min/max per SST block during build
- Supports all v2 row-encoded columns

### Row storage predicate pushdown
- `RowBlockFilter` evaluates `FilterOperator` trees against block-level min/max
- Supports: Equal, NotEqual, Less, LessEqual, Greater, GreaterEqual, In, NotIn
- Supports: And, Or, Not logical combinators
- Type support: signed/unsigned integers, dates, timestamps, durations
- Integrated into `TableIterator` via `advance_past_filtered_blocks()` / `retreat_past_filtered_blocks()`
- Wired into scan path: `read.rs:new_table_iterator_with_filter()` → Ln SSTs with stats
- `ConcatIterator::new_with_filter()` propagates filter across multi-SST scans

### Bernoulli sampling
- `SampleCollector` with deterministic 1% sampling (`farmhash % 100 == 0`)
- Stores key, random_value, commit_ts per sample

### Counters
- `CounterCollector` tracks per-table row counts and per-index entry counts

### Per-column FM sketches
- `FmSketch` with insert/ndv/merge/serialize/deserialize
- `FmSketchCollector` collects per-column sketches from v2 row entries
- Same algorithm and hash function (`murmurhash3_x64_128`) as coprocessor FmSketch
- `FmSketch::into_tipb_proto()` converts kvengine FmSketch to `tipb::FmSketch`

### Fast ANALYZE via TypeSstMetadata (B1–B3)
- `AnalyzeType::TypeSstMetadata = 6` added to tipb proto
- `MergedStats` struct and `SnapAccess::merge_sst_stats()` in `read.rs` — merges
  FM sketches and row counters from all Ln SSTs in WRITE_CF
- `handle_sst_metadata()` coprocessor handler in `analyze.rs` — returns
  `AnalyzeColumnsResp` with `RowSampleCollector` containing per-column FM sketches
  and total row count (no row scanning)
- `TypeSstMetadata` dispatch in `endpoint.rs` (reuses `ReqTag::analyze_full_sampling`)
- Datum encoding mismatch accepted: kvengine hashes raw v2 datum bytes, coprocessor
  hashes `datum::encode_value()` bytes — NDV estimates are still correct since all
  SSTs use consistent encoding

### Per-column null counts and total sizes (B5)
- `ColumnStatsCollector` tracks per-column null_count and total_size from v2 rows
- Persisted as 5th section in stats files, merged across SSTs in `merge_sst_stats()`
- `handle_sst_metadata()` returns real values; single-column groups copy from their column
- Backward-compatible reader for v1/v2/v3 stats files

### Current TypeSstMetadata limitations
- **Ln-only**: L0 tables are not included (stats files not loaded for L0 in `prepare.rs`)
- **No samples**: Response has empty `samples` — TiDB cannot build histograms or CmSketches
- **No collation-aware hashing**: FM sketches hash raw v2 bytes, not collation sort keys
  like `TypeFullSampling` does for string columns

---

## Remaining Tasks

### D. Architectural: Decouple stats collection from compaction

#### D1. Post-process stats from finished SST buffer

**Files**: `compaction.rs`, `flush.rs`, new `table/stats_compute.rs` or similar

Currently stats are collected entry-by-entry during the compaction merge-sort loop
via `StatsFileBuilder::observe_entry()`. This interleaves stats collection with the
compaction hot path and requires a separate code path for retroactive stats on
pre-upgrade SSTs.

**Proposed approach**: Compute stats as a post-processing step on the finished SST:

1. Compaction builds the SST normally (no stats collection during merge-sort).
2. After `builder.finish()`, the SST is in memory as a `Vec<u8>`.
3. Open the buffer as an `SsTable`, iterate with `TableIterator` to collect all
   stats (block min/max, FM sketches, counters, samples).
4. The iterator naturally visits entries block-by-block, so block boundaries come
   for free — call `finish_block()` when the iterator crosses to a new block.
5. Build the stats file and upload alongside the SST.

**Key insight**: The compaction merge-sort does NO v2 row decoding — it treats values
as opaque bytes. All v2 row decoding (`extract_columns()`) currently happens only
for stats collection. Moving stats to a post-processing step means zero additional
CPU cost for compaction, and the stats pass does exactly the same work as today, just
from the finished SST buffer instead of inline.

**Benefits**:
- **Simpler compaction code** — no stats collection interleaved with merge-sort
- **Same code path for new and pre-upgrade SSTs** — the function
  `compute_stats(sst_data: &[u8]) -> StatsFile` works for both:
  - New SSTs: called on the in-memory buffer right after compaction
  - Pre-upgrade SSTs: download from DFS, call the same function, upload stats file
- **No extra I/O** — the SST buffer is already in memory after `builder.finish()`
- **Clean separation** — compaction focuses on merge-sort, stats computation is
  an independent step

**Same approach for flush**: `flush.rs` also builds L0 tables in memory before
uploading. The same post-processing function can compute stats from the finished
L0 buffer.

#### D2. Retroactive stats for pre-upgrade SSTs

**Files**: new background worker or cse-ctl command

Using the same `compute_stats()` function from D1:

1. Identify SSTs without companion stats files (missing `FileType::Stats` in DFS).
2. Download the SST from DFS.
3. Compute stats via the same post-processing path.
4. Upload the stats file.

This enables stats coverage across the entire cluster after upgrade, without waiting
for all SSTs to be re-compacted. Can be implemented as:
- A background worker in the engine (automatic, gradual rollout)
- A `cse-ctl` command (manual, operator-driven)
- Both (background worker with cse-ctl for on-demand)

---

### A. Predicate Pushdown Improvements

#### A1. Extend predicate pushdown to L0 tables

**Files**: `flush.rs`, `read.rs`, `table/sstable/iterator.rs`

Currently block filtering only applies to Ln levels (`read.rs:856-863` skips MemTables
and L0). L0 tables built by flush already have stats files (`has_stats = true`), but
the read path doesn't create filtered iterators for them.

- Load stats files for L0 tables (currently only loaded for Ln in `apply.rs`)
- Create `RowBlockFilter` for L0 iteration in `new_table_iterator_with_filter()`
- L0 tables may overlap key ranges, so each needs its own filter instance

#### A2. Extend type support for predicate pushdown

**Files**: `table/stats_file.rs` (RowBlockFilter + helpers)

Currently only integer and temporal types are supported. Extending to:

- **Bytes/String types**: Use raw byte comparison for VarChar, Blob, etc.
  Min/max bytes are already collected — the comparison logic just needs to be added.
- **Decimal types**: Decode v2 decimal bytes and compare.
- **Float/Double**: Decode v2 IEEE 754 bytes and compare (watch NaN handling).

This would significantly increase the fraction of queries that benefit from block skipping.

#### A3. Column null tracking in block stats

**Files**: `table/stats_file.rs` (BlockStatsCollector)

Currently block stats track min/max but not whether nulls are present. Adding a
`has_null: bool` per column per block would enable:

- `IS NULL` / `IS NOT NULL` predicate pushdown
- Skipping blocks that have no nulls for `IS NULL` queries
- Skipping blocks that are all-null for value comparisons

#### A4. Multi-column predicate pushdown

**Files**: `table/stats_file.rs`, `table/columnar/filter.rs`

The current filter evaluator handles multi-column predicates via And/Or trees, but
each leaf only references one column. Compound predicates like
`WHERE a = 1 AND b = 2` already work (both leaves evaluated independently), but
cross-column range predicates could be improved with composite min/max tracking.

---

### B. Fast ANALYZE from SST Metadata — Enhancements

#### B4. Return samples for histogram building

**Files**: `src/coprocessor/statistics/analyze.rs`, `components/kvengine/src/read.rs`,
`components/kvengine/src/table/stats_file.rs`

The stats files contain Bernoulli samples (raw keys with commit_ts). The current
`TypeSstMetadata` response has empty samples, so TiDB cannot build histograms.

**Approach**: Extend `SampleCollector` to also store raw v2 row values alongside
sample keys during stats computation (cheap — just copy the opaque bytes, no
encoding conversion). At ANALYZE time in `handle_sst_metadata()`, decode the v2
row values and re-encode each column to TiDB datum format (`INT_FLAG` + 8-byte,
`BYTES_FLAG` + encoded bytes, etc.).

This defers the v2→datum conversion to ANALYZE time (infrequent, cold path) and
keeps flush/compaction cheap. For binary-collated string columns (the common case),
the conversion is straightforward. Non-binary collation strings also convert at
ANALYZE time — TiDB needs original values for samples, not sort keys.

Requires a stats file format change (v3) to accommodate the larger sample entries.

#### B5. Track null counts and total sizes in stats files

**Files**: `components/kvengine/src/table/stats_file.rs`

Currently `FmSketchCollector::observe_entry()` only inserts column values into FM
sketches. Extend it to also track:
- Per-column null count (check for absent columns in v2 row encoding)
- Per-column total byte size (sum of value lengths)

These can be stored alongside the FM sketches section or in the counters section.
The `TypeSstMetadata` handler would then return accurate `null_counts` and
`total_size` instead of zeroes.

#### B6. L0 stats inclusion in merge_sst_stats()

**Files**: `components/kvengine/src/read.rs`, `prepare.rs`

Currently `merge_sst_stats()` only iterates Ln levels. L0 tables also have stats
files (created during flush) but they aren't loaded via `set_stats_file()` in the
prepare/apply path. Adding L0 support would improve accuracy for recently-flushed
data.

#### B7. Collation-aware FM sketch hashing

**Files**: `components/kvengine/src/table/stats_file.rs`

The coprocessor `TypeFullSampling` hashes collation sort keys for string columns,
while kvengine hashes raw v2 datum bytes. This means FM sketch hashes differ between
the two paths. While NDV estimates are correct within the kvengine path (all SSTs
use consistent encoding), making them collation-aware would allow future merging
with scan-built sketches.

This would require `FmSketchCollector` to know column types and collations at
flush/compaction time, which means passing schema info through the builder.

---

### C. Operational / Tooling

#### C1. cse-ctl: stats file inspection command

**Files**: `cmd/cse-ctl/src/` (new subcommand)

Add a `cse-ctl inspect-stats <file-id>` command that:

1. Downloads and parses a companion stats file.
2. Prints: format version, block count, per-block column min/max, sample count,
   counter summaries, per-column NDV estimates from FM sketches.

Useful for debugging statistics quality and verifying stats file integrity.

#### C2. Metrics for predicate pushdown effectiveness

**Files**: `components/kvengine/src/table/sstable/iterator.rs`, metrics module

Add Prometheus counters:
- `kvengine_blocks_scanned_total` — total blocks visited during iteration
- `kvengine_blocks_skipped_total` — blocks skipped by RowBlockFilter
- `kvengine_block_filter_skip_ratio` — gauge showing skip percentage

This lets operators monitor how effective predicate pushdown is in practice.

#### C3. Metrics for stats file coverage

**Files**: `components/kvengine/src/apply.rs` or `prepare.rs`

Track:
- `kvengine_sst_with_stats_total` — SSTs that have companion stats files
- `kvengine_sst_without_stats_total` — SSTs missing stats (pre-upgrade or upload failure)

Helps monitor rollout of stats files across the cluster.
