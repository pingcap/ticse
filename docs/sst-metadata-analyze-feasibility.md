# Feasibility of SST-File-Based ANALYZE

## General Assessment

The approach is fundamentally sound and promising, with a clear architectural
advantage: statistics are computed as a byproduct of flush and compaction
(essentially free I/O), then merged at ANALYZE time by reading lightweight
companion files instead of scanning every row. For a 1.6M-row table, traditional
ANALYZE does a full table scan; SST metadata ANALYZE reads a handful of small
stats files and merges them in memory.

The tradeoff is **speed vs accuracy**: you get statistics in milliseconds instead
of seconds/minutes, but every number is an approximation rather than an exact
count.

## Efficiency of Statistics Collection

**Collection cost: near zero.** `compute_stats_for_sst()` / `compute_stats_for_l0()`
run as a post-processing pass after flush/compaction, iterating the already-in-memory
SST buffer. The companion stats file is uploaded to DFS alongside the SST. No extra
I/O beyond what flush/compaction already does.

**ANALYZE cost: dramatically reduced.** `merge_sst_stats()` iterates the shard's
L0 + Ln SSTs and reads their attached stats files (already loaded in memory from
shard init). The only expensive part is memtable stats (B10), which does an
on-the-fly iteration of the active memtable — but memtables are small (< 96MB
flush threshold).

For a large table spanning many regions, traditional ANALYZE is O(rows). SST
metadata ANALYZE is O(SST files), which is orders of magnitude less. This makes
it practical to run ANALYZE much more frequently.

## Keeping Statistics Up-to-Date

This is where SST metadata ANALYZE has a **structural advantage** over traditional
ANALYZE:

**Freshness without cost.** Because ANALYZE is cheap, it can run frequently
(minutes vs hours) without impacting the cluster. TiDB's auto-analyze already
triggers ANALYZE when modification count exceeds a threshold — with SST metadata
the cost of honoring that trigger drops dramatically.

**Stats evolve with compaction.** As compaction merges L0 into Ln, the stats
naturally consolidate. A freshly-loaded table has many overlapping L0 SSTs
(worst case for accuracy); after compaction settles, it has clean Ln SSTs (best
case). Statistics accuracy improves over time without any action.

**Limitation — memtable lag (B10).** Data in the active memtable is included via
on-the-fly computation, but there's a window where very recent writes haven't
been flushed. For large tables this is a tiny fraction; for small or write-heavy
tables it can be material.

## Accuracy for the Cost-Based Optimizer

The CBO uses five key inputs. Here's how SST metadata ANALYZE performs on each:

### row_count

- **Traditional**: exact
- **SST metadata**: ±2-3% (handle FM sketch NDV, B11 dedup correction)
- **CBO impact**: Low — cost estimates scale linearly, 3% error is negligible

### NDV per column

- **Traditional**: exact (from full-scan FM sketch)
- **SST metadata**: ±10% (FM sketch from raw v2 bytes)
- **CBO impact**: Moderate — selectivity = 1/NDV, so 10% NDV error → ~10%
  selectivity error. Usually acceptable.

### How TiDB Uses the Samples (TopN, Histograms, CM Sketch)

TiDB's `BuildHistAndTopN()` (`pkg/statistics/builder.go`) receives the
`RowSampleCollector` proto from TiKV and builds **all column-level statistics**
from it. The samples are the raw material; the FM sketches and counters provide
the scaling context.

**What TiDB builds from the samples:**

1. **TopN** — The most frequent values. Sorted samples are scanned, consecutive
   equal values are grouped and counted, and a bounded min-heap selects the
   top-N groups by frequency. Each TopN entry's count is scaled by
   `sampleFactor = count / sampleNum` (e.g., 100x for 1% sampling).

2. **Histograms** — Equi-depth histogram buckets. After TopN values are removed
   from the sample set, the remaining sorted samples are distributed into
   buckets. Bucket boundaries, counts, and repeats are all scaled by
   `sampleFactor`.

3. **CM sketch** — **Not built in the SST metadata path.** The
   `RowSampleCollector` proto has no `CMSketch` field (unlike the older
   `SampleCollector` which does). In the traditional V2 path, TiKV builds the
   CM sketch from the full scan and sends it back. In the SST metadata path,
   TiDB receives `nil` for CM sketch and falls back to TopN + histogram for
   point query estimation.

**What comes from FM sketches (not samples):**

4. **NDV** — `collector.FMSketch.NDV()` is read directly from the FM sketch
   proto, not computed from the samples. NDV is stored as histogram metadata
   and used for selectivity estimation (1/NDV for equality predicates).

#### Current limitations of pre-computed 1% sampling

The current implementation stores full row values (`value_bytes`) alongside
each sample key at flush/compaction time, using a fixed 1% Bernoulli rate
(`farmhash(key) % 100 == 0`). This has several issues:

**Fixed rate mismatch with traditional ANALYZE.** Traditional ANALYZE uses an
adaptive rate: `min(1.0, 110,000 / table_row_count)`. For a 1.6M-row table
that's ~6.9% — 7x more samples than the fixed 1%. For 100M+ row tables, 1%
actually oversamples relative to traditional. The rate can't be adaptive at
collection time because `compute_stats_for_sst()` runs during flush/compaction,
when the total table size across all regions is unknown.

**Deterministic sampling.** `farmhash(key) % 100` always selects the same rows.
Re-running ANALYZE on unchanged data gives identical histograms — no variance,
but also no chance to capture different rare values.

**Stale values.** Samples collected at flush time carry the row's value at that
point. After updates, older SST samples contain pre-update values that pollute
histograms. After deletes, samples reference rows that no longer exist.

**CM sketch absence.** The `RowSampleCollector` proto has no `CMSketch` field.
The CBO uses CM sketch for point query selectivity estimation (e.g.,
`WHERE status = 'active'`). Without it, TiDB falls back to TopN lookup (exact
if the value is in TopN) or histogram-based estimation (less precise for
non-bucket-boundary values). For point-lookup heavy OLTP this is a significant
gap.

#### Planned improvement: key-only samples with point-read resolution (B12)

Store only `key + commit_ts` in the stats file (not `value_bytes`). At ANALYZE
time, resolve selected sample keys via point reads to get fresh values. See
"B12: Adaptive sampling with point-read resolution" in the implementation plan
below for full details.

This approach:
- Matches traditional ANALYZE's adaptive sample count (~110K samples)
- Gets fresh values (updates reflected, deletes detected and skipped)
- Adds ~0.5-2s of point-read latency (still 10-100x faster than full scan)
- Shrinks stats file size (no value_bytes stored)
- Produces different samples each ANALYZE via random subsampling from the pool

### null_count

- **Traditional**: exact
- **SST metadata**: derived (row_count − non_null_count, both approximate)
- **CBO impact**: Low — NULL selectivity rarely drives plan choice

### total_size

- **Traditional**: exact
- **SST metadata**: approximate (scaled by dedup_ratio)
- **CBO impact**: Low — used for I/O cost, tolerant of error

### Index statistics

- **Traditional**: full index scan
- **SST metadata**: **not yet supported**
- **CBO impact**: Major gap — the CBO uses index NDV and histograms to choose
  between table scan vs index scan, and between competing indexes. Without index
  stats, TiDB uses stale stats or falls back to heuristics.

## Under Heavy DML (Insert/Update/Delete)

This is the hardest scenario.

### Inserts (best case)

New rows go to memtable → L0 → Ln. The FM sketch correctly counts new distinct
handles. Memtable inclusion (B10) ensures freshly-inserted data is visible. The
dedup_ratio (B11) corrects for L0/Ln overlap. After compaction, stats converge
to accurate values. The main risk is that heavy inserts create many L0 SSTs
before compaction catches up, increasing the approximation error in the
dedup_ratio correction.

### Updates (nuanced)

TiDB uses MVCC — an update creates a new version at a higher timestamp. In the
WRITE_CF:
- The handle (PK) stays the same, so FM sketch NDV correctly doesn't
  double-count the row
- But old column values persist in older SSTs until compaction GCs them
- Column stats (non_null_count, total_size) are summed across SSTs, so they
  double-count the updated row's contribution until compaction
- The dedup_ratio correction helps here — it scales down proportionally
- Samples from older SSTs may contain stale column values, which pollutes
  histogram quality

### Deletes (most problematic)

When a row is deleted:
- A tombstone (DELETE marker) is written to WRITE_CF
- The original row still exists in older SSTs
- The FM sketch still counts the handle — **the deleted row inflates row_count
  until compaction GCs it**
- The dedup_ratio won't help because the handle genuinely appears (it's not a
  duplicate, it's a row that should be subtracted)
- Column stats for the deleted row's columns remain in the totals
- This is only resolved when compaction merges the tombstone with the original
  entry and drops both

### Combined heavy DML

Under a write-heavy workload combining all three operations, **compaction lag**
becomes the dominant source of error. A system under write pressure has:
- Large memtables (approaching 96MB flush threshold)
- Many L0 SSTs awaiting compaction
- Old MVCC versions and tombstones not yet GC'd

The resulting stats will overcount rows (deleted rows still counted), overcount
total_size (old versions summed), and have stale samples (from pre-update
values). The FM sketch dedup helps for the insert/update overlap case but cannot
detect deletes.

## Deployment Recommendations

| Scenario | Recommendation |
|---|---|
| Large, read-heavy tables | **Strong fit** — accuracy is good, cost savings enormous |
| Frequent auto-analyze | **Strong fit** — enables running ANALYZE 10-100x more often |
| Write-heavy OLTP | **Acceptable with caveats** — run after compaction settles, or use as a fast "between real ANALYZE" refresh |
| Delete-heavy workloads | **Use with caution** — row_count inflation until compaction, consider triggering compaction first |
| Small tables (< 100K rows) | **Marginal benefit** — traditional ANALYZE is already fast, and memtable fraction is higher |
| Index-heavy query patterns | **Not yet ready** — missing index statistics is a blocker for CBO index selection decisions |

The most viable deployment strategy is probably **hybrid**: use SST metadata
ANALYZE for frequent lightweight refreshes (keeping stats reasonably fresh at
near-zero cost), with periodic traditional ANALYZE for full accuracy — especially
after major DML batches or when the CBO is making poor plan choices. The delete
problem could also be addressed by triggering a manual compaction before ANALYZE
on tables known to have heavy deletes.

## Status of Fixes and Enhancements

| Item | Status | Notes |
|---|---|---|
| B1-B3: Core TypeSstMetadata flow | Done | merge_sst_stats → handle_sst_metadata → AnalyzeColumnsResp |
| B4: Samples for histogram building | Done | 1% Bernoulli, v2→datum conversion |
| B5: Column null_count and total_size | Done | Keyed by (table_id, col_id), null derived |
| B6: L0 stats in merge_sst_stats | Done | L0 tables included alongside Ln |
| B8: PK (handle) stats | Done | HANDLE_COL_ID_SENTINEL = 0 |
| B10: Memtable data inclusion | Done | On-the-fly computation in merge_sst_stats |
| B11: L0/Ln overlap dedup | Done | Handle FM sketch NDV as row_count, dedup_ratio scaling |
| B12: Adaptive sampling with point-read resolution | Planned | Key-only samples, point reads at ANALYZE time |
| D1: Post-process stats from SST buffer | Done | stats_compute.rs |
| D2: On-demand backfill for pre-upgrade SSTs | Done | Computed on-the-fly, uploaded in background |
| B7: Collation-aware FM sketch hashing | Not started | Needed for string column NDV correctness |
| B9: FM sketch multi-table mixing | Low priority | Error is small in practice |
| A2b: String/binary type support | Not started | Needed for predicate pushdown on strings |
| Index statistics | Not started | Major gap for CBO index selection |

---

## B12: Adaptive Sampling with Point-Read Resolution — Implementation Plan

### Problem

Samples are currently collected at flush/compaction time with a fixed 1%
Bernoulli rate, storing full row values (`value_bytes`). This creates three
issues: (1) the fixed rate doesn't match TiDB's adaptive sample count, (2)
stored values become stale after updates/deletes, and (3) the deterministic
hash always picks the same rows.

### Design

**Key insight:** split sampling into two phases:

1. **Collection phase** (flush/compaction): store only `key + commit_ts` as
   lightweight sample references. Use an adaptive rate based on the shard's
   estimated row count to collect roughly 110K keys per shard.

2. **Resolution phase** (ANALYZE time): subsample from the merged pool to
   match TiDB's requested sample rate, then point-read each selected key to
   get the current value. Skip keys where the row has been deleted.

### Performance estimate

`SnapAccess::get()` is marked `#[maybe_async::both]` and searches memtable →
L0 → Ln, all in-memory. Typical point-get latency: ~5-20μs. For 110K lookups:
~0.5-2 seconds total. Traditional ANALYZE of a 1.6M-row table takes many
seconds to minutes, so this is still 10-100x faster.

### Changes by file

#### 1. stats_file.rs — Key-only sample storage

**SampleEntry**: drop `value_bytes` field.

```
pub struct SampleEntry {
    pub key: Vec<u8>,
    pub random_value: u64,
    pub commit_ts: u64,
    // value_bytes removed — resolved at ANALYZE time via point read
}
```

**SampleCollector::serialize/deserialize**: remove value_bytes
serialization. This is a format change — add a version byte to the sample
section header so old stats files (with value_bytes) can still be deserialized.

**SampleCollector::observe_entry**: remove `value_bytes` parameter.

#### 2. stats_compute.rs — Adaptive sample denominator

**compute_stats_for_sst / compute_stats_for_l0 / compute_stats_for_memtable**:
accept `estimated_shard_entries: u64` parameter.

Compute adaptive denominator:
```
const TARGET_SAMPLES: u64 = 110_000;
let denominator = if estimated_shard_entries > TARGET_SAMPLES {
    estimated_shard_entries / TARGET_SAMPLES
} else {
    1 // sample everything for small shards
};
```

#### 3. flush.rs — Pass shard row estimate

**FlushTask**: add `estimated_shard_entries: u64` field, populated from
`shard.get_estimated_entries()` in `FlushTask::new()`.

Pass through to `compute_stats_for_sst()` / `compute_stats_for_l0()` calls.

#### 4. compaction.rs — Pass shard row estimate

**CompactionRequest**: add `estimated_shard_entries: u64` field, set from
`shard.get_estimated_entries()` when creating the request.

Pass through to `compute_stats_for_sst()` call. Must handle serialization
for the remote compactor proto.

#### 5. StatsFileBuilder — Propagate updated observe_entry signature

Update `StatsFileBuilder::observe_entry()` to not pass `value_bytes` to
`SampleCollector::observe_entry()`. The other collectors (block_stats,
fm_sketches, column_stats) still need `value_bytes` — only the sample
collector changes.

#### 6. analyze.rs — Point-read resolution at ANALYZE time

**handle_sst_metadata**: this is the core change. Currently sync `fn`, called
from async `local_handle_request()`.

After merging stats and selecting target table:

a. **Compute target sample count** from TiDB's request:
   ```
   let sample_rate = col_req.get_sample_rate();
   let target_samples = if sample_rate > 0.0 {
       (table_row_count as f64 * sample_rate) as usize
   } else {
       110_000usize
   };
   ```

b. **Subsample from merged pool** — filter to record keys for the target
   table, then randomly select `min(target_samples, pool.len())` entries
   using a time-seeded RNG. This gives different samples each ANALYZE.

c. **Point-read each selected key** via `snap.get(WRITE_CF, &key, version)`:
   - If value is valid and non-empty: extract v2 row bytes, convert to
     datum format via existing `sample_entry_to_row_sample()` logic.
   - If value is a tombstone / empty / not found: the row was deleted —
     skip it.
   - Optionally compare commit_ts: if it matches the stored commit_ts,
     the row is unchanged since collection (optimization to skip the
     datum conversion for known-unchanged rows, see investigation below).

d. **Return resolved samples** as `tipb::RowSample` entries.

### commit_ts comparison — investigation needed

Two strategies for using the stored commit_ts:

**Strategy A: Always point-read, ignore commit_ts.**
- Simplest implementation — point-read all selected keys, use whatever value
  comes back.
- Pros: always fresh values, no stale data ever. Uniform code path.
- Cons: pays the point-read cost even for unchanged rows. commit_ts field in
  stats files becomes unused (could be removed in a future format version).

**Strategy B: Compare commit_ts, skip changed rows.**
- Point-read the key. If the current commit_ts matches the stored one, the
  row is unchanged — the sample is "valid". If it differs, the row was
  updated or deleted — skip it.
- Pros: only "stable" rows contribute to histograms, which arguably gives a
  more representative snapshot of the data that's been settled.
- Cons: under heavy updates, most samples get skipped, reducing the effective
  sample count drastically. Biases toward old/cold data. Requires reading
  commit_ts from the WRITE_CF value encoding, adding parsing complexity.

**Strategy C: Compare commit_ts, use fresh value for changed rows.**
- Point-read the key. Use the current value regardless of whether commit_ts
  matches. The commit_ts comparison is just a diagnostic/metric ("X% of
  samples were stale").
- Pros: always get full sample count, fresh values. commit_ts gives visibility
  into data churn.
- Cons: slightly more complex than Strategy A for the same result. The metric
  is useful but not essential.

**Recommendation: start with Strategy A** (always point-read, ignore commit_ts).
It's the simplest and always gives fresh, complete samples. The commit_ts can
remain in the stats file for future use or diagnostics without affecting the
critical path. Strategy B's bias toward cold data is undesirable — the CBO
needs statistics that reflect the *current* state of the table, including
recently updated rows.

### Backward compatibility

- Old stats files (with value_bytes) must still deserialize correctly.
  Add a version byte to the sample section header. The deserializer checks
  the version: v0 reads value_bytes, v1 skips it.
- Old SSTs without the new format get on-demand backfill (D2 already handles
  this — recompute stats for SSTs without companion files).

### Testing

1. Unit test: SampleCollector serialize/deserialize round-trip without
   value_bytes.
2. Unit test: adaptive denominator computation for various shard sizes.
3. Integration test: full ANALYZE flow with point-read resolution — verify
   that updated/deleted rows produce correct samples.
4. Cluster test: re-run `verify-analyze.sql` and compare histogram quality
   against traditional ANALYZE.
