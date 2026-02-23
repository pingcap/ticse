# tipb (github.com/pingcap/tipb): SST Metadata Statistics — Protocol Changes

## Context

tipb defines the protobuf interface between TiDB (SQL layer) and TiKV (storage layer).
It is an external dependency: `git = "https://github.com/pingcap/tipb.git"`.
Changes require a PR to pingcap/tipb, then updating the git rev in cloud-storage-engine.

Current `AnalyzeType` variants:
- `TypeIndex`, `TypeColumn`, `TypeMixed`, `TypeFullSampling`, `TypeCommonHandle`, `TypeSampleIndex`

Current response types:
- `AnalyzeColumnsResp`: histogram + SampleCollector list (each with FmSketch, CmSketch)
- `AnalyzeIndexResp`: histogram + CmSketch + SampleCollector (with FmSketch)
- `AnalyzeMixedResp`: combines both

## Tasks

### 1. Add AnalyzeType for fast/cached statistics

**File**: `proto/analyze.proto`

```protobuf
enum AnalyzeType {
    TypeIndex         = 0;
    TypeColumn        = 1;
    TypeMixed         = 2;
    TypeFullSampling  = 3;
    TypeCommonHandle  = 4;
    TypeSampleIndex   = 5;
    TypeCachedStats   = 6;  // NEW: use pre-computed SST metadata
}
```

This tells TiKV to return pre-computed statistics from companion stats files
instead of scanning rows. TiKV can fall back to an error if stats files are
unavailable, and TiDB can retry with a full-scan type.

### 2. Add request message for cached stats

**File**: `proto/analyze.proto`

```protobuf
message AnalyzeCachedStatsReq {
    // Columns to return statistics for (IDs from schema).
    repeated int64 column_ids = 1;
    // Maximum number of samples to return (sub-sample if too many).
    optional int32 max_samples = 2;
    // Maximum FM sketch size (default 1024 if not set).
    optional int32 max_fm_sketch_size = 3;
}
```

Wire into `AnalyzeReq`:
```protobuf
message AnalyzeReq {
    ...
    optional AnalyzeCachedStatsReq cached_stats_req = 10;
}
```

### 3. Add response metadata for cached stats quality

**File**: `proto/analyze.proto`

```protobuf
message AnalyzeCachedStatsResp {
    // Per-column statistics.
    repeated SampleCollector collectors = 1;
    // Number of SSTs that contributed to the merged result.
    optional int32 sst_count = 2;
    // Total row count across all SSTs.
    optional int64 total_row_count = 3;
    // Whether all SSTs in the range had stats files.
    optional bool complete_coverage = 4;
}
```

This lets TiDB assess stats quality — if `complete_coverage` is false or
`sst_count` is low, it may choose to run a full ANALYZE instead.

### 4. (Optional) Add filter pushdown hints in TableScan

**File**: `proto/executor.proto` or `proto/select.proto`

Currently TiDB sends filter expressions that TiKV evaluates row-by-row (or via
columnar filter). If TiDB provided richer type metadata with the filter
predicates, TiKV could push down more filter types to the block-stats level.

This is lower priority — the current `FilterOperator` built from TiDB's `Expr`
tree already works for integer/temporal types.

## Notes

- The existing `tipb::FmSketch` proto message (mask + repeated uint64 hashset)
  is already sufficient for returning merged sketches — no schema change needed
  for the sketch format itself.
- `tipb::SampleCollector` already carries FmSketch, CmSketch, null_count, count,
  total_size — these fields map directly to the stats file sections.
- Changes to tipb should be backward-compatible: new fields are optional, new enum
  values are ignored by old clients.
