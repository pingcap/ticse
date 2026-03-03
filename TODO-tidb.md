# TiDB (github.com/pingcap/tidb): SST Metadata Statistics — SQL Layer Integration

## Context

TiDB is the SQL layer (Go, github.com/pingcap/tidb). It sends `ANALYZE` requests
to TiKV via coprocessor RPC and manages table statistics in `statistics/` and
`executor/` packages.

With companion stats files now embedded in cloud-storage-engine's SSTs, TiDB can
request pre-computed statistics instead of triggering full table scans.

No TiDB changes are strictly required for the cloud-storage-engine work to function —
the existing ANALYZE path and predicate pushdown continue to work as before. TiDB
changes are needed to *use* the new fast paths.

## Tasks

### A. Fast ANALYZE

#### A1. Send TypeCachedStats requests

**Packages**: `executor/`, `statistics/handle/`

When TiDB issues `ANALYZE TABLE`:

1. Build `AnalyzeReq` with `tp = TypeCachedStats` and `AnalyzeCachedStatsReq`
   specifying the column IDs.
2. Send to TiKV. TiKV returns merged FmSketches + counters + samples from
   companion stats files without scanning any row data.
3. Process the response with the existing statistics deserialization code —
   `FmSketch` proto format is unchanged, so `statistics.FMSketch` works as-is.
4. If TiKV returns an error (no stats files, incomplete coverage), fall back
   to the normal full-scan ANALYZE path transparently.

#### A2. Integrate with auto-analyze

**Packages**: `statistics/handle/`

Auto-analyze runs periodically when table statistics are stale. The fast path
makes auto-analyze nearly free (reads small metadata files, no row scanning):

- Auto-analyze could run more frequently with the fast path.
- The staleness threshold could be lowered since fast ANALYZE is cheap.
- Use `complete_coverage` and `sst_count` from the response to decide whether
  the cached result is trustworthy or a full scan is needed.

#### A3. Expose via SQL syntax or system variable

```sql
-- System variable (controls default behavior)
SET tidb_analyze_use_cached_stats = ON;
ANALYZE TABLE t;

-- Or explicit syntax
ANALYZE TABLE t FAST;

-- Force full scan when needed
ANALYZE TABLE t FULL;
```

This gives users explicit control. `FAST` is useful for large tables where a
full scan is prohibitively expensive. `FULL` forces a scan when cached stats
are suspected to be stale.

#### A4. Statistics quality assessment

**Packages**: `statistics/handle/`

When using cached stats, TiDB should track and expose:

- Whether the result came from cached or full-scan path (in `SHOW ANALYZE STATUS`)
- Coverage: how many SSTs contributed, whether all had stats files
- Staleness: timestamp of the oldest contributing SST

This helps DBAs understand when cached stats might be inaccurate.

### B. Predicate Pushdown Awareness

#### B1. Richer type metadata in scan requests

**Packages**: `executor/`, `distsql/`

TiKV's row block filter currently supports integer and temporal types for
predicate pushdown. TiDB already sends filter expressions via `Expr` trees.

To extend pushdown to more types, TiDB could:

- Ensure column type information is always included in `TableScan` requests
  (it already is via `ColumnInfo`).
- Avoid complex expression rewrites that obscure simple column predicates
  (e.g. `CAST(col AS SIGNED) > 5` is harder to push down than `col > 5`).

This is mostly about being aware of what TiKV can optimize and avoiding
transformations that prevent pushdown.

#### B2. Monitor pushdown effectiveness

**Packages**: `metrics/`, `executor/`

Expose TiKV's block skip metrics (if surfaced via response or status API)
in TiDB's `EXPLAIN ANALYZE` output:

```
TableReader: blocks_scanned=100, blocks_skipped=75 (75% skip rate)
```

This helps users understand query performance improvements from pushdown.

## Notes

- TiDB is a separate Go repository (github.com/pingcap/tidb).
- The `tipb` proto changes (TODO-tipb.md) must land first.
- The existing `statistics.FMSketch` type in TiDB's Go code deserializes from
  `tipb.FmSketch` proto — no format changes needed.
- The existing histogram and CmSketch deserialization also works unchanged.
- Fast ANALYZE complements (does not replace) full-scan ANALYZE. Full scan
  remains the gold standard for accuracy; cached stats are an optimization.
