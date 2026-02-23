# cloud-storage-engine: SST Metadata Statistics — Remaining Tasks

## What's Done

### Companion stats files (kvengine)
- Stats file format v2 with 4 sections: block stats, samples, counters, FM sketches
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

---

## Remaining Tasks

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

### B. Fast ANALYZE from SST Metadata

#### B1. Add kvengine API to merge stats across SSTs for a key range

**Files**: new `components/kvengine/src/table/merged_stats.rs` or extend `read.rs`

Add a method on `Shard` (or `Engine`) that, given a key range:

1. Finds all overlapping L0 + Ln SSTs that have companion stats files.
2. For each SST:
   - Merges per-column `FmSketch` using `FmSketch::merge()` → per-column NDV
   - Sums `CounterCollector` table/index row counts
   - Concatenates `SampleCollector` entries (or sub-sample if too many)
3. Returns a `MergedStats` struct containing all aggregated data.

```rust
pub struct MergedStats {
    pub fm_sketches: HashMap<i64, FmSketch>,   // col_id → merged sketch
    pub table_counters: HashMap<i64, u64>,      // table_id → total row count
    pub index_counters: HashMap<(i64, i64), u64>,
    pub samples: Vec<SampleEntry>,
    pub sst_count: u32,                         // how many SSTs contributed
}
```

This is the bridge between per-SST stats and the coprocessor ANALYZE handler.

#### B2. New coprocessor ANALYZE handler for cached stats

**Files**: `src/coprocessor/statistics/analyze.rs`

Add a handler for a new `AnalyzeType` (e.g. `TypeCachedStats` — requires tipb change)
or a flag-triggered branch in the existing `local_handle_request()`:

1. Instead of scanning rows via `RangesScanner` / `BatchTableScanExecutor`, call
   the kvengine merged stats API from B1.
2. Convert `MergedStats` to the standard ANALYZE response format:
   - `FmSketch` → `tipb::FmSketch` (same algorithm, can use `into_proto()`)
   - Counters → histogram total count
   - Samples → `tipb::SampleCollector` entries
3. Return as `AnalyzeColumnsResp`.

**Key concern — datum encoding mismatch**: The kvengine `FmSketch` hashes raw v2 datum
bytes, while the coprocessor `FmSketch` hashes `datum::encode_value()` bytes. These
produce different hash values for the same logical value. Options:
- **(a)** Accept the mismatch: kvengine sketches are self-consistent (all SSTs use
  same encoding), so merged NDV is accurate. TiDB receives correct NDV estimates.
  The sketches just can't be incrementally merged with scan-built sketches.
- **(b)** Re-encode in kvengine: Have `FmSketchCollector::observe_entry()` convert v2
  datum bytes to `datum::encode_value()` format before hashing. Adds CPU during
  flush/compaction but makes sketches compatible with the scan path.

Recommendation: Start with (a). TiDB only uses NDV as a number, not the raw sketch
hashes, so encoding mismatch doesn't matter for the fast ANALYZE use case.

#### B3. Convert kvengine FmSketch to tipb proto

**Files**: `components/kvengine/src/table/stats_file.rs`

Add conversion method:
```rust
impl FmSketch {
    pub fn into_tipb_proto(self) -> tipb::FmSketch {
        let mut proto = tipb::FmSketch::default();
        proto.set_mask(self.mask);
        proto.set_hashset(self.hash_set.into_iter().collect());
        proto
    }
}
```

This requires adding `tipb` as a dependency to kvengine (or doing the conversion in
the coprocessor layer).

#### B4. Build histogram from samples

**Files**: `src/coprocessor/statistics/analyze.rs` or new helper

The stats files contain Bernoulli samples. To produce a full `AnalyzeColumnsResp`,
these samples need to be converted into histograms:

1. Collect samples from all SSTs in the range.
2. Sort by column value.
3. Build equal-depth histogram buckets.
4. Return as `tipb::Histogram`.

The existing `Histogram::new()` in `src/coprocessor/statistics/histogram.rs` can be
reused, feeding it the merged samples instead of scanned rows.

#### B5. Build CmSketch (Count-Min Sketch) from samples

**Files**: `src/coprocessor/statistics/analyze.rs`

CmSketch is used for point-query frequency estimation (top-N values). Two options:

- **From samples**: Build CmSketch from the 1% Bernoulli samples, scaling counts by
  the sample denominator. Less accurate but avoids scanning.
- **Pre-compute in stats file**: Add a CmSketch section to stats files (future format
  version bump). More accurate but increases stats file size.

Recommendation: Start with building from samples. Add pre-computed CmSketch later if
accuracy is insufficient.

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
