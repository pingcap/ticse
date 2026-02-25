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

### Histograms

- **Traditional**: built from high sample rate (Bernoulli, typically ≥10%)
- **SST metadata**: built from fixed 1% Bernoulli sample (~16K rows per 1.6M)
- **CBO impact**: Most significant gap — see notes below

Histogram quality is the key concern. For a 1.6M-row table the 1% sample yields
~16K samples — enough for a reasonable histogram, but:
- Rare values and tail distributions may be missed
- Highly skewed columns (e.g., status flags with 99% one value) need many
  samples to capture the minority
- The sample is deterministic (hash-based), so the same rows are always
  selected — no variance across ANALYZE runs, but also no chance to "catch"
  different rare values

For most OLTP/OLAP workloads with reasonably distributed data, 16K samples
produces histograms that are good enough for the CBO to pick the right plan.
The risk is on pathological distributions where 1% misses important structure.

### null_count

- **Traditional**: exact
- **SST metadata**: derived (row_count − non_null_count, both approximate)
- **CBO impact**: Low — NULL selectivity rarely drives plan choice

### CM sketch (Count-Min sketch)

- **Traditional**: built from all rows
- **SST metadata**: not provided directly — TiDB builds it from the 1% sample
- **CBO impact**: Moderate — point query estimation less accurate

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
| D1: Post-process stats from SST buffer | Done | stats_compute.rs |
| D2: On-demand backfill for pre-upgrade SSTs | Done | Computed on-the-fly, uploaded in background |
| B7: Collation-aware FM sketch hashing | Not started | Needed for string column NDV correctness |
| B9: FM sketch multi-table mixing | Low priority | Error is small in practice |
| A2b: String/binary type support | Not started | Needed for predicate pushdown on strings |
| Index statistics | Not started | Major gap for CBO index selection |
