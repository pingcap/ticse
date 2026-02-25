# cloud-storage-engine: SST Metadata Statistics — Remaining Tasks

## What's Done

### Companion stats files (kvengine)
- Stats file format with 5 sections: block stats, samples, counters, FM sketches, column stats
- `StatsFileBuilder` integrated into flush (`flush.rs`) and compaction (`compaction.rs`)
- Stats files uploaded to DFS alongside SSTs with `FileType::Stats`
- Stats files loaded on shard init (`prepare.rs`) and compaction apply (`apply.rs`)
- `StatsFile` attached to `SsTable` via `set_stats_file()`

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
- `SampleCollector` with adaptive sampling rate targeting ~110K samples per shard
  (denominator = `estimated_shard_entries / 110,000`, or 1 for small shards)
- Stores key, random_value, and commit_ts per sample (key-only; no value_bytes)
- At ANALYZE time, each sample key is resolved via `snap.get()` point-read to
  fetch the current v2 row value, ensuring samples reflect the latest data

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
- `ColumnStatsCollector` tracks per-column non_null_count, null_count, and total_size
- Keyed by `(table_id, col_id)` to handle multi-table shards correctly
- V1 serialization format with backward-compatible V0 deserialization
- `handle_sst_metadata()` computes `null_count = table_row_count - non_null_count`
  (handles TiDB's implicit NULL encoding where NULL-default columns are omitted entirely)
- Target table identified as largest table in `table_counters`; row count uses target only
- Single-column groups copy from their column

### Samples for histogram building (B4 + B12)
- `SampleEntry` stores key, random_value, and commit_ts (key-only since B12)
- Samples merged across SSTs via `MergedStats.samples`
- At ANALYZE time, each sample key is point-read via `snap.get(WRITE_CF, key, MAX)`
  to resolve the current v2 row value
- `sample_to_row_sample()` converts v2 values to TiDB datum format via
  `V1CompatibleEncoder::write_v2_as_datum()`, handles pk_handle extraction
- Deleted, non-record, and non-v2 entries are skipped gracefully
- `handle_sst_metadata()` returns real `tipb::RowSample` entries for TiDB's
  `BuildHistAndTopN()` (histograms + TopN values)

### Current TypeSstMetadata limitations (from 2026-02-25 cluster test)
- **Spurious null_count on NOT NULL columns**: Handle FM sketch includes system table
  handles (B9), inflating table_row_count → phantom nulls. Fix: key FM sketches by
  (table_id, col_id).
- **TopN empty**: Histograms built correctly but TopN missing (B14). Likely related to
  sample weight=1 or too many samples from on-demand backfill (B13).
- **Delete/Update not reflected**: FM sketch can't un-count deleted handles (B15).
  Column stats from older SSTs carry stale counts until compaction.
- **On-demand backfill samples everything**: `estimated_shard_entries=0` → denominator=1
  → 2.4M samples → 3s of point reads (B13).
- **No collation-aware hashing**: FM sketches hash raw v2 bytes, not collation sort keys
  like `TypeFullSampling` does for string columns (B7).

---

## Remaining Tasks

### D. Architectural: Decouple stats collection from compaction

#### ~~D1. Post-process stats from finished SST buffer~~ ✓ Done

Implemented in `table/stats_compute.rs`. `compute_stats_for_sst()` and
`compute_stats_for_l0()` open finished SST/L0 buffers as in-memory tables,
iterate all entries, and collect stats as a post-processing step. Called from
`flush.rs` for both Ln SSTs and L0 tables.

#### ~~D2. Retroactive stats for pre-upgrade SSTs~~ ✓ Done

Implemented as on-demand computation in `merge_sst_stats()` (`read.rs`). When
TiDB triggers `TypeSstMetadata` ANALYZE, any SST lacking a companion stats file
has its stats computed on-the-fly from the in-memory `SsTable` via
`compute_stats_for_table()` — no DFS download needed since SSTs are already
loaded locally. Computed stats files are uploaded to DFS in a fire-and-forget
background task so future shard loads pick them up automatically. The DFS
reference is injected into `SnapAccessCore` via `Engine::get_snap_access()`.

---

### A. Predicate Pushdown Improvements

#### ~~A1. Extend predicate pushdown to L0 tables~~ ✓ Done

Implemented in commit b9de90cbb. `new_table_iterator_with_filter()` in `read.rs`
now uses `new_iterator_with_filter()` for L0 tables, which applies block-level
filtering when stats are available and falls back to a plain iterator otherwise.

#### A2. Extend type support for predicate pushdown

**Files**: `table/stats_file.rs` (`RowBlockFilter`, `cmp_v2_with_literal`, `is_row_filter_support_type`)

Currently supported types in `cmp_v2_with_literal()`:
- **Signed integers**: `Tiny`, `Short`, `Long`, `LongLong`, `Int24`
- **Unsigned integers**: same types with `UNSIGNED` flag
- **Temporal (signed)**: `Year`, `Duration`
- **Temporal (unsigned)**: `Timestamp`, `DateTime`, `Date`, `NewDate`

Unsupported types (returns `Unknown`, no block skipping):
- **Float/Double**: Decode v2 IEEE 754 bytes and compare (watch NaN handling).
  Common in numeric queries — high value.
- **Bytes/String**: `VarChar`, `VarString`, `String`, `Blob`, `TinyBlob`,
  `MediumBlob`, `LongBlob`. Use raw byte comparison — min/max bytes are already
  collected, the comparison logic just needs to be added. Very common in WHERE
  clauses — high value.
- **Decimal**: `NewDecimal`. Decode v2 decimal bytes and compare. Common in
  financial data.
- **Other**: `Enum`, `Set`, `Bit`, `JSON` — lower priority.

This would significantly increase the fraction of queries that benefit from block skipping.

#### A2b. String/binary collation support for predicate pushdown and ANALYZE

**Status**: Not started
**Files**: `table/stats_file.rs` (`cmp_v2_with_literal`, `is_row_filter_support_type`,
`FmSketchCollector`, `ColumnStatsCollector`)

Add support for `Char`, `VarChar`, `VarString`, `String`, `Blob`, `TinyBlob`,
`MediumBlob`, `LongBlob` with **binary collation only** (`binary`, `utf8mb4_bin`,
`latin1_bin`, etc.). Binary collations compare by raw bytes, so no collation-aware
sort key transformation is needed.

For predicate pushdown: raw byte comparison of v2 column bytes against literal already
gives correct ordering for binary collations. Add the type codes to
`is_row_filter_support_type()` (gated on collation being binary) and handle the
variable-length comparison in `cmp_v2_with_literal()`.

For ANALYZE: FM sketches already hash raw v2 bytes, which is correct for binary
collations. No change needed for NDV. Column stats (non_null_count, total_size) already
work for any type.

This enables testing with realistic string columns (e.g. VARCHAR names, CHAR codes)
without implementing full collation-aware hashing (B7).

#### A3. Column null tracking in block stats

**Files**: `table/stats_file.rs` (BlockStatsCollector)

Currently block stats track min/max but not whether nulls are present. Adding a
`has_null: bool` per column per block would enable:

- `IS NULL` / `IS NOT NULL` predicate pushdown
- Skipping blocks that have no nulls for `IS NULL` queries
- Skipping blocks that are all-null for value comparisons

---

### B. Fast ANALYZE from SST Metadata — Enhancements

#### ~~B8. PK (handle) stats — NDV and total_size for primary key column~~ ✓ Done

Implemented via `HANDLE_COL_ID_SENTINEL = 0` in `stats_file.rs`.
`FmSketchCollector::observe_entry()` hashes the 8-byte integer handle from
`key[PREFIX_LEN..PREFIX_LEN+8]` under sentinel col_id 0.
`ColumnStatsCollector::observe_entry()` tracks non_null_count and total_size
(8 bytes per handle) under `(table_id, 0)`.
`handle_sst_metadata()` in `analyze.rs` looks up sentinel col_id when
`col_info.get_pk_handle()` is true, for both FM sketches and column stats.

#### B9. FM sketch multi-table mixing — causes spurious null_count

**Status**: High priority — root cause of spurious nulls on NOT NULL columns
**Files**: `table/stats_file.rs` (FmSketchCollector), `analyze.rs` (handle_sst_metadata)

FM sketches are keyed by col_id only. System tables with the same col_ids contribute
extra distinct values. This directly causes **spurious null_count on NOT NULL columns**:
the handle FM sketch NDV includes system table handles (~22K in testing), inflating
`table_row_count` above the column-scoped `non_null_count`, producing phantom nulls
via the `null_count = table_row_count - non_null_count` derivation.

In the 2026-02-25 test: columns a, c, d (all NOT NULL) showed null_count=34,001.
Column b (nullable) showed 190,550 vs ground truth 160,000.

**Fix**: Key FM sketches by `(table_id, col_id)` like column stats already do.
`FmSketchCollector::observe_entry()` already parses the table_id from the key for
column value hashing — just needs to use `(table_id, col_id)` as the HashMap key.
The handle sentinel sketch should also be keyed by `(table_id, HANDLE_COL_ID_SENTINEL)`.
`handle_sst_metadata()` then looks up `(target_table_id, col_id)` instead of just `col_id`.

#### ~~B6. L0 stats inclusion in merge_sst_stats()~~ ✓ Done

Implemented in commit 2220f2270. Stats files are now loaded for L0 tables in
`prepare.rs`, attached via `L0Table::set_stats_file()` /
`ChangeSet::set_l0_stats_file()`, and `merge_sst_stats()` iterates both L0 and Ln.

#### B10. Include memtable data in merge_sst_stats()

**Status**: Not started
**Files**: `read.rs` (`merge_sst_stats`), possibly `table/stats_file.rs`

`merge_sst_stats()` only covers flushed L0 and Ln SSTs. Data still in the
active memtable is invisible, which causes row_count (and all derived stats)
to be undercounted. In testing with 1.6M rows across 2 regions, exactly half
the data was in memtable, producing row_count=800,000 instead of 1,600,000.

For production workloads where tables are large and most data has been flushed,
the gap is small. But for freshly-loaded or write-heavy tables the error can
be significant. Options:
- Scan the WRITE_CF memtable during `merge_sst_stats()` and feed entries
  through the same collectors (counters, FM sketches, column stats, samples).
- Trigger a flush before ANALYZE (e.g. via raft command or admin request).
- Accept the approximation and document the limitation.

#### B11. L0/L1 overlap causes row count inflation in merge_sst_stats()

**Status**: Done (dedup via handle FM sketch NDV)
**Files**: `src/coprocessor/statistics/analyze.rs` (`handle_sst_metadata`)

`merge_sst_stats()` sums per-SST row counters across all levels, double-counting
overlapping keys across memtable/L0/Ln. Fix: use the handle (PK) FM sketch's NDV
as `table_row_count` — FM sketches naturally deduplicate since the same key hashes
to the same value regardless of level. A `dedup_ratio` (handle_ndv / summed_count,
capped at 1.0) scales `non_null_count` and `total_size` proportionally. When fully
compacted (no overlap), the ratio is ~1.0 and the correction is a no-op.

#### B12. Adaptive sampling with point-read resolution

**Status**: Done
**Files**: `table/stats_file.rs`, `table/stats_compute.rs`, `flush.rs`,
`compaction.rs`, `read.rs`, `src/coprocessor/statistics/analyze.rs`

Four-part implementation:
1. **Key-only samples** (step 1): Removed `value_bytes` from `SampleEntry` — samples
   now store only key, random_value, and commit_ts, reducing stats file size.
2. **Adaptive sample denominator** (step 2): Replaced hardcoded 1% rate with
   `sample_denominator_for_shard(estimated_shard_entries)` targeting ~110K samples
   per shard (matching TiDB's `DefRowsForSampleRate`). Shard estimated entry count
   is threaded through `FlushTask` and `CompactionRequest`.
3. **Point-read resolution** (step 4): At ANALYZE time, each sample key is resolved
   via `snap.get(WRITE_CF, key, u64::MAX)` to fetch the current v2 row value.
   This ensures samples always reflect the latest committed data, even if the
   original SST entry has been updated or deleted since collection.

#### B13. On-demand backfill uses denominator=1 (samples everything)

**Status**: High priority — causes 2.4M point reads and 3s ANALYZE time
**Files**: `read.rs` (`merge_sst_stats`)

On-demand stats backfill for SSTs without companion stats files passes
`estimated_shard_entries: 0` to `compute_stats_for_*()`, which results in
`sample_denominator_for_shard(0) = 1` — sampling every single entry. For
a shard with 1M entries, this produces 1M samples, each requiring a point
read at ANALYZE time.

**Fix**: Use the shard's `estimated_entries` for on-demand computation too.
`merge_sst_stats()` has access to `self.data` (the shard data) which should
have the estimated entry count available. Alternatively, sum the entry count
from the SSTs being iterated.

#### B14. TopN values empty in SST metadata ANALYZE

**Status**: Needs investigation
**Files**: `analyze.rs` (`handle_sst_metadata`, `sample_to_row_sample`)

Histograms are built correctly (225-257 buckets) but TopN is empty, while
traditional ANALYZE produces 17-100 TopN entries per column. Possible causes:

1. **Sample weight**: `sample_to_row_sample()` sets `weight=1` on every
   RowSample. TiDB's `BuildHistAndTopN` may expect weighted samples where
   `weight = total_rows / sample_count` to extrapolate frequencies.
2. **Datum encoding mismatch**: If `write_v2_as_datum()` produces slightly
   different encodings than TiDB's native path, all values look unique.
3. **Too many samples**: With 2.4M samples (B13), the sample/row ratio is
   >1.0, which may confuse TiDB's TopN frequency threshold logic.

First step: fix B13 (reduce sample count to ~110K), then re-test TopN.

#### B15. Delete tombstones inflate row_count and column stats

**Status**: Design phase — see analysis below
**Files**: `table/stats_file.rs` (collectors), `analyze.rs`

Currently, all collectors (counters, FM sketches, column stats, samples)
process delete tombstones as normal entries. A delete tombstone has
`val.is_deleted() = true` and empty value bytes. This means:

- CounterCollector increments row_count for tombstones
- FmSketchCollector hashes tombstone handles into the handle NDV
- SampleCollector may sample tombstone keys
- ColumnStatsCollector increments non_null_count for the PK handle
  (but skips column values since value_bytes is empty)

After DELETE, the handle FM sketch still counts deleted handles, inflating
row_count. In the 2026-02-25 test: after deleting 160K rows (ground truth
1,440,000), SST metadata reported 1,601,536.

**Approach: Deleted-handles FM sketch**

Track a separate FM sketch for deleted handles. At ANALYZE time, estimate
the effective row count as `handle_ndv - deleted_handle_ndv`.

Implementation:
1. In `StatsFileBuilder::observe_entry()`, accept the `is_deleted` flag
   (from `val.is_deleted()` — already available in `stats_compute.rs`)
2. Add a `deleted_handles` FmSketch that hashes handles of delete tombstones
3. Skip tombstones in CounterCollector, SampleCollector, and ColumnStatsCollector
4. In `MergedStats`, merge the deleted-handles sketches
5. In `handle_sst_metadata()`: `effective_row_count = handle_ndv - deleted_ndv`

**Limitations**:
- FM sketch subtraction is noisy (both sketches have estimation error)
- Works well when deletes are a small fraction (error is proportional)
- For bulk deletes (>50% of table), the subtraction can be significantly off
- After compaction garbage-collects tombstones, the deleted sketch is no
  longer needed (compacted SSTs won't have the tombstone entries)

**Alternative: Skip tombstones entirely during stats collection**

Simpler approach: check `is_deleted` in `stats_compute.rs` iteration and
skip tombstones. This means tombstones don't contribute to any stats.
However, without a separate deleted-handles sketch, there's no way to
subtract already-counted handles from older SSTs at lower levels.

The two approaches can be combined: skip tombstones in new stats collection
AND maintain a deleted-handles sketch for cross-level dedup correction.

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
