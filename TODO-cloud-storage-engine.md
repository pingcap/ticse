# cloud-storage-engine: SST Metadata Statistics — Remaining Tasks

## What's Done

### Companion stats files (kvengine)
- Stats file format with 6 sections: block stats, samples, counters, FM sketches, column stats, deleted FM sketches
- `StatsFileBuilder` integrated into flush (`flush.rs`) and compaction (`compaction.rs`)
- Stats files uploaded to DFS alongside SSTs with `FileType::Stats`
- Stats files loaded on shard init (`prepare.rs`) and compaction apply (`apply.rs`)
- `StatsFile` attached to `SsTable` via `set_stats_file()`

### Per-block column min/max (block stats)
- `BlockStatsCollector` tracks per-column min/max per SST block during build
- Supports all v2 row-encoded columns
- Per-column `has_null` flag for IS NULL / IS NOT NULL pushdown (A3)
- Per-column bloom filters (`BinaryFuse8`) for equality predicate pushdown (A4)

### Row storage predicate pushdown
- `RowBlockFilter` evaluates `FilterOperator` trees against block-level min/max
- Supports: Equal, NotEqual, Less, LessEqual, Greater, GreaterEqual, In, NotIn
- Supports: And, Or, Not logical combinators
- Type support: signed/unsigned integers, dates, timestamps, durations, float/double, binary-collation strings/blobs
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
- `FmSketchCollector` collects per-column sketches from v2 row entries, keyed by
  `(table_id, col_id)` to isolate system tables from user tables (B9)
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

### Bug fixes from cluster testing

- **B9. FM sketch multi-table isolation** ✓ Done — FM sketches keyed by
  `(table_id, col_id)` instead of just `col_id`, eliminating spurious null_count
  on NOT NULL columns caused by system table handle contamination.

- **B13. On-demand backfill sampling rate** ✓ Done — `merge_sst_stats()` now
  computes `estimated_shard_entries` from WRITE_CF SST entry counts and passes it
  to on-demand `compute_stats_for_table()`, giving a proper sampling rate instead
  of denominator=1.

- **B14. Empty TopN in SST metadata ANALYZE** ✓ Done — Root cause was the
  combination of B13 (too many samples) and empty TopN serialization. Fixed by
  reducing sample count to ~110K via B13 fix.

- **B15. Delete tombstones inflate row_count** ✓ Done — Two-part fix:
  (1) `StatsFileBuilder::observe_entry()` skips tombstones for all collectors
  (counters, samples, block stats, FM sketches, column stats) and only feeds
  a separate `deleted_fm_sketches` collector.
  (2) At ANALYZE time, `effective_ndv = handle_ndv - deleted_handle_ndv` corrects
  for cross-level overcounting where tombstones in L0 shadow live entries in L3.
  Stats file format gains a 6th section (deleted FM sketches), section index
  grows from 40 to 48 bytes.

- **B16. Fresh TiDB DELETE records not detected as deletes** ✓ Done —
  TiDB SQL DELETEs are written to WRITE_CF as PUTs with empty value (`meta=0`),
  without kvengine's `BIT_DELETE` flag (which is only set later during
  compaction). `observe_entry()` now checks `is_deleted || value_bytes.is_empty()`
  to catch both forms. Safe because in WRITE_CF, empty value exclusively means
  DELETE (real PUTs always have at least the v2 row header byte `0x80`).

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

#### ~~A2. Extend type support for predicate pushdown~~ ✓ Done

Added Float/Double support (f32/f64 LE decoding, `partial_cmp` with NaN safety)
and binary-collation string/blob support (raw byte comparison gated on collation
check). Remaining unsupported: Decimal (needs schema info at collection time for
correct ordering), Enum, Set, Bit, JSON (low priority).

#### ~~A2b. String/binary collation support for predicate pushdown~~ ✓ Done

Binary-collation string types (`VarChar`, `VarString`, `String`, `Blob`,
`TinyBlob`, `MediumBlob`, `LongBlob`) supported for predicate pushdown via
`is_binary_collation()` gate checking 7 binary-compatible collations (`Binary`,
`Utf8Mb4Bin`, `Utf8Mb4BinNoPadding`, `Latin1Bin`, `GbkBin`, `Utf8Mb40900Bin`,
`Gb18030Bin`). Non-binary collations return `Unknown` (safe fallback). ANALYZE
path already worked for binary collations (FM sketches hash raw v2 bytes).

#### ~~A3. Column null tracking in block stats~~ ✓ Done

`BlockStatsCollector` tracks `has_null: bool` per column per block by comparing
per-column non-null counts against the block row count. `RowBlockFilter::eval_is_null()`
uses this to skip blocks with no nulls for `IS NULL` queries, and blocks that are
all-null (column absent from block stats) for value comparisons. Serialized as a
flags byte (bit 0 = has_null) in the block stats format.

#### ~~A4. Per-block per-column bloom filters for equality pushdown~~ ✓ Done

`BlockStatsCollector` builds per-column `BinaryFuse8` bloom filters (~8 bits/element)
for each block. At collection time, each v2-encoded column value produces up to 3
farmhash hashes (signed, unsigned, raw-bytes interpretations) to handle type-agnostic
matching. Bloom is skipped when min==max (single distinct value). At query time,
`bloom_query_hash()` computes the matching hash for the literal's type (signed/unsigned
int, float→f32, double, binary-collation string). Equal and In filter types check
the bloom after min/max passes — if the bloom says all candidate values are absent,
the block is skipped. With AND of 3 equality columns each independently skipping
~70% of blocks, compound skip rate reaches ~97%.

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

#### ~~B9. FM sketch multi-table mixing~~ ✓ Done

FM sketches keyed by `(table_id, col_id)` instead of just `col_id`. Eliminates
spurious null_count on NOT NULL columns caused by system table handle contamination.

#### ~~B6. L0 stats inclusion in merge_sst_stats()~~ ✓ Done

Implemented in commit 2220f2270. Stats files are now loaded for L0 tables in
`prepare.rs`, attached via `L0Table::set_stats_file()` /
`ChangeSet::set_l0_stats_file()`, and `merge_sst_stats()` iterates both L0 and Ln.

#### ~~B10. Include memtable data in merge_sst_stats()~~ ✓ Done

`merge_sst_stats()` computes stats for each WRITE_CF memtable on the fly via
`compute_stats_for_memtable()` using the shard-level entry estimate for
consistent sampling rate. Stats are merged into `MergedStats` alongside SST stats.

#### ~~B11. L0/L1 overlap causes row count inflation~~ ✓ Done

Handle (PK) FM sketch NDV used as `table_row_count` — naturally deduplicates
across overlapping levels. A `dedup_ratio` (handle_ndv / summed_count, capped
at 1.0) scales `non_null_count` and `total_size` proportionally.

#### ~~B12. Adaptive sampling with point-read resolution~~ ✓ Done

Key-only samples with adaptive denominator targeting ~110K samples per shard.
At ANALYZE time, each sample key is point-read to resolve current v2 row value.

#### ~~B13. On-demand backfill sampling rate~~ ✓ Done

`merge_sst_stats()` computes `estimated_shard_entries` from WRITE_CF SST entry
counts and passes it to on-demand `compute_stats_for_table()`.

#### ~~B14. Empty TopN in SST metadata ANALYZE~~ ✓ Done

Fixed by reducing sample count to ~110K (B13 fix) and fixing empty TopN
serialization.

#### ~~B15. Delete tombstones inflate row_count~~ ✓ Done

Tombstones skipped in all collectors; separate deleted-handles FM sketch enables
cross-level correction via `effective_ndv = handle_ndv - deleted_handle_ndv`.

#### ~~B16. Fresh TiDB DELETE records not detected as deletes~~ ✓ Done

`observe_entry()` extended to treat empty-value WRITE_CF entries as deletes
(`is_deleted || value_bytes.is_empty()`), catching fresh TiDB DELETE commit
records before compaction promotes them to `BIT_DELETE` tombstones.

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

#### C4. Bloom filter observability

**Files**: `components/kvengine/src/table/stats_file.rs`, `components/kvengine/src/table/sstable/iterator.rs`, metrics module

Metrics and tooling for bloom filter effectiveness:
- SST-level bloom skip rate (SSTs skipped / SSTs checked)
- Block-level bloom skip rate (blocks skipped by bloom after passing min/max)
- Bloom false positive rate (blocks kept by bloom that had no matching rows)
- Memory consumption of bloom data per SST (sst_bloom_bytes, block_bloom_bytes)
- CPU cost of bloom checks (bloom_check_duration_ns histogram)
