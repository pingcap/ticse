---
title: "Proposal: Columnar late materialization (kvengine)"
status: draft
owners:
  - kvengine/columnar
last_updated: 2026-01-09
---

# Proposal: Columnar late materialization (kvengine)

## Background

Current columnar scan pipeline (see `components/kvengine/src/table/columnar/reader.rs`) is:

- **Leaf readers**
  - `ColumnarTableReader`: reads from columnar files; for fixed-size columns it can use MinMax index via `FilterOperator::rough_check()` to skip packs.
  - `ColumnarRowTableReader`: reads from row-format iterators (memtables / unconverted SSTs).
- **Combining**
  - `ColumnarMergeReader`: merges multiple readers by `(handle asc, version desc)`.
- **MVCC filtering**
  - `ColumnarMvccReader`: filters out rows with `version > read_ts`, de-duplicates by handle, and removes deletes.

Today the leaf readers *materialize all requested columns* for each read batch, and only then does `ColumnarMvccReader` drop most rows. When the table has many columns and there is a selective `WHERE` (or other selection conditions), this causes unnecessary I/O, decompression, and decoding for columns that will never be returned.

This doc proposes a **late materialization** design for the kvengine columnar implementation. It is inspired by `.codex/design/tiflash-late-materialize.md`, but tailored to:

- pack-oriented storage + per-column readers (`ColumnarColumnReader`),
- merge-by-handle/version semantics (`ColumnarMergeReader`),
- MVCC filtering in `ColumnarMvccReader`,
- mixed sources (columnar files + row-format fallback).

## Problem statement

For a query that:

- projects many columns (`SELECT *` / wide projection),
- has selective filter conditions (`WHERE ...`) and/or MVCC removes many versions,

the current pipeline reads and parses many columns for rows that will be filtered out, which can dominate latency/cost.

## Goals

- Reduce unnecessary column reads (I/O + decompression + CPU) for selective scans on wide tables.
- Keep changes minimal and localized to the columnar reader stack.
- Add a **feature flag** (configurable, default **OFF**) with full backward compatibility.
- Preserve existing correctness and ordering guarantees (handle bounds, MVCC semantics, common/int handles).

## Non-goals (v1)

- Rewriting the whole reader stack around a new vectorized executor.
- Supporting arbitrary random row access for row-format sources (`ColumnarRowTableReader`).
- Perfect cost-based decisions; v1 uses simple heuristics and safe fallbacks.
- Join late materialization (only “selection” style late materialization is considered).

## Key observation: kvengine differs from TiFlash

TiFlash’s proposal is “MVCC bitmap + filter bitmap + read remaining packs”.

In kvengine:

- Merge ordering and MVCC de-dup happen **across multiple sources** in `ColumnarMergeReader` + `ColumnarMvccReader`.
- Leaf readers are **sequential** but can jump using `ColumnarColumnReader::set_row_idx(row_idx)` (row-index based positioning).
- Packs are read per-column; “read only needed packs” is possible, but we need a way to know which rows/packs are needed *before* reading the late columns.

Therefore, the core requirement is:

> After reading only the “early” columns, we must be able to describe the surviving rows in a form that can be used to fetch “late” columns from the correct leaf reader without re-scanning everything.

## Proposed design (v1): two-phase read with row-index selection

### High-level idea

Split the read into two phases:

1) **Early phase**: read only
   - `handle` + `version` (for merge + MVCC),
   - plus **filter columns** needed to evaluate selection conditions (optional).

   Then run:
   - MVCC filtering (existing logic),
   - selection evaluation (optional; depends on having filter columns).

   Output is a **row selection** describing which rows survive, *plus* enough metadata to map each surviving row to its **source reader** and **row index** inside that source.

2) **Late phase**: using the selection, fill the remaining projected columns while **minimizing random positioning** (`set_row_idx` can be expensive). Late materialization chooses between:
   - **Range-based positioning**: coalesce selected rows into large `row_idx` ranges per source, call `set_row_idx` only at range boundaries, then read sequentially within each range.
   - **Bitmap filter + sequential read**: if selectivity is not low enough (dense bitmap), read late columns sequentially for the whole early batch and apply the bitmap to filter in-memory (no `set_row_idx`, but potentially more I/O/CPU).

This enables “wide projection but few surviving rows” to avoid touching most columns for most rows, while avoiding regressions when the selection is dense.

### New concepts

#### `ColumnProjection`

Describes which table columns must be read in early phase vs late phase:

- `early`: `{handle, version} ∪ filter_columns`
- `late`: `projection_columns \ early`

Notes:
- `handle` and `version` are always early.
- For v1, we only enable late materialization if `late` is non-empty and “wide enough” (heuristic).

#### `RowSelection` (source-aware, range-first)

We need a selection format that is:

- compact (works well when surviving rows are sparse),
- cheap to apply to blocks,
- can be translated into per-source “materialize these row ranges” requests.

Proposed representation (range-first to reduce `set_row_idx` calls):

```text
RowSelection:
  by_source: Vec<SourceRanges>

SourceRanges:
  source_id: u16
  ranges: Vec<(start_row_idx: u32, end_row_idx: u32)>  // half-open [start, end)
```

Ranges are in ascending `row_idx` order per source and coalesced (adjacent ranges merged).

In addition, for decision-making we keep an (internal) per-batch bitmap form (or `ColumnarFilter`-style ranges on the merged block) so we can choose “range-positioned materialize” vs “sequential read + bitmap filter” cheaply.

#### `MergeRowRef`

When `ColumnarMergeReader` outputs a merged batch, it also outputs (internally) row references:

```text
MergeRowRef:
  source_id: u16
  row_idx: u32            // absolute row index within that leaf reader's logical row stream
```

These are produced alongside the early-phase block.

### Reader chain changes

We keep the existing public `ColumnarFilterReader` behavior. The late-materialize path is enabled only when the feature flag is on and the scan is eligible.

#### 1) New extension trait for “late materialize capable” sources

Introduce an internal trait (name illustrative):

```rust
#[async_trait]
trait ColumnarLateMaterializeSource: ColumnarReader {
    async fn read_early(
        &mut self,
        out: &mut Block,
        out_row_refs: &mut Vec<MergeRowRef>,
        limit: usize,
        projection: &ColumnProjection,
    ) -> Result<usize>;

    async fn materialize_late(
        &mut self,
        out: &mut Block,
        selection: &RowSelection,
        projection: &ColumnProjection,
    ) -> Result<()>;
}
```

Important:
- This avoids changing the existing `ColumnarReader` trait (minimize blast radius).
- `ColumnarMvccReader` can be constructed with either:
  - old `Box<dyn ColumnarReader>` (current path), or
  - new `Box<dyn ColumnarLateMaterializeSource>` (feature path).

#### 2) `ColumnarTableReader`: add `read_with_filter`-style APIs

`ColumnarTableReader` is the main place where we can avoid touching late columns.

Add methods (names illustrative; aligns with the original “read_with_filter” idea):

- `read_early(...)`:
  - reads `version` first (existing skip-pack alignment logic),
  - reads `handle`,
  - reads only `early` columns,
  - produces `row_idx` metadata for each appended row (as row-index ranges, then expanded/coalesced at merge layer if needed).
  - does **not** read late columns.

- `materialize_late(...)` (hybrid strategy):
  - Input: a `RowSelection` (ranges per source) and/or a dense per-batch bitmap/ranges on the early block.
  - For each late column, choose one of two paths (per-batch, based on selectivity + range fragmentation):

    A) **Range-positioned materialization (sparse selection)**:
    - iterate coalesced `row_idx` ranges in increasing order,
    - call `col_reader.set_row_idx(start_row_idx)` only at the start of each range,
    - read `range_len` sequential rows into an intermediate buffer,
    - append only the selected rows (if MVCC+WHERE selection inside the range is not “all kept”).

    B) **Sequential materialization + bitmap filter (dense selection)**:
    - read the entire early batch span sequentially for this column,
    - apply the kept-rows bitmap/ranges to filter the column buffer in-memory (same selection as handles/versions),
    - avoids `set_row_idx` entirely for this column.

  - Heuristic knobs:
    - `kept_ratio = kept_rows / read_rows` threshold (e.g. `< 0.2` use A, else B),
    - `range_count` threshold (too many small ranges => prefer B),
    - optional “bytes-per-pack”/column width hints later.

Why `row_idx` (not `seek(handle)`)?
- Because `seek(handle)` may land on a version `> read_ts`; MVCC-selected row might be a later row within the same handle group.
- `row_idx` precisely identifies the selected physical row in the sorted stream.

State management:
- Early reads advance only `{handle_reader, version_reader, early_column_readers}`.
- Late materialization uses the other `ColumnarColumnReader`s. When using range-positioned materialization, it only calls `set_row_idx` per range (not per row), and ranges are monotonic so the underlying `set_row_idx` can be optimized (see note below).

Note: `ColumnarColumnReader::set_row_idx` already has a fast-path when the target row is within the current pack (`pack_row_start..pack_row_end`). For the late phase we ensure row_idx ranges are sorted/monotonic to increase the chance of staying within the same pack. If profiling shows `set_row_idx` still dominates, we can add a forward-only variant (e.g. `set_row_idx_forward`) that avoids binary searching pack offsets when row_idx is increasing.

Pack skipping:
- Existing MinMax-based `packs_filter` remains effective for early columns (when applicable).
- Late columns can also use `packs_filter` where fixed-size; however, late materialization might touch far fewer packs if selection is sparse.

#### 3) `ColumnarConcatReader`: forward late materialization to the active `ColumnarTableReader`

`ColumnarConcatReader` already swaps underlying `ColumnarTableReader` as it moves across files.
It can implement the late materialization trait by:

- `read_early`: reading from the current table reader; row refs include a `source_id` scoped to the concat’s internal file index.
- `materialize_late`: dispatching to the correct file reader (may require caching/reconstructing per-file readers; v1 can restrict to “materialize only within the currently active file batch” to keep changes minimal).

To keep v1 small, we can initially **exclude** `ColumnarConcatReader` from eligibility and only support per-file `ColumnarTableReader` sources. (See “Phased rollout”.)

#### 4) `ColumnarMergeReader`: produce row refs and route materialization

`ColumnarMergeReader` is responsible for:

- merging early-phase blocks from each leaf source,
- tracking which leaf source each output row came from.

Changes:
- `ColumnarReaderBuffer` stores, alongside its `Block`, the current absolute `row_idx` base for that buffer and updates it as rows are consumed.
- When `block.append(&first.block, ...)` occurs, we simultaneously append row-ref ranges:
  - `(source_id, row_idx_start..row_idx_end)` for that appended slice.

Then `ColumnarMergeReader.read_early` returns:
- early-phase `Block` (handles/versions/filter cols),
- `Vec<MergeRowRef>` (or compressed ranges) aligned with output rows.

For `materialize_late`, merge groups the selection by `source_id` and calls `materialize_late` on the corresponding leaf reader.

Row-format sources:
- `ColumnarRowTableReader` cannot random-access by row_idx; therefore:
  - if any row-format source participates, v1 either:
    - disables late materialization for the whole scan, or
    - only late-materializes rows whose `source_id` is from columnar sources and keeps row-format sources on the old path (more complex).
  - v1 recommends the simpler “disable if mixed sources are present”.

#### 5) `ColumnarMvccReader`: orchestrate selection + materialization

When feature is enabled and the source supports late materialization:

1. Call `src.read_early(...)` to fill an early-phase `Block` and row refs.
2. Apply existing MVCC filtering logic to produce a “kept row mask/ranges”.
3. (Optional) Evaluate selection conditions using early-phase filter columns to further refine kept rows.
4. Translate kept rows + row refs into a `RowSelection` grouped by source, with row-index ranges coalesced.
5. Allocate/prepare the output `Block` (full projection), copy early columns for kept rows, and call `src.materialize_late(...)` to fill late columns for those rows.

Fallback behavior:
- If selection evaluation is unsupported for a given query (unsupported expressions / collation / types), keep MVCC-only selection (still saves late columns for versions filtered by MVCC).
- If any step cannot be satisfied, fall back to existing `src.read(...)` full materialization path.

### Selection evaluation (WHERE filtering)

The question’s motivating scenario includes a selective `WHERE`.

v1 keeps the implementation simple by limiting which filters can drive late materialization:

- Only filters that can be evaluated directly from `ColumnBuffer` without complex collation / JSON / string semantics.
- A reasonable initial subset matches `filter.rs` supported types for MinMax: integer-like and date/time-like types, plus `IS NULL`, `IN`, range compares.

We can reuse the parsing in `TableScanCtx::to_filter_operator()` for:
- identifying referenced columns (build `filter_columns`),
- deciding whether a filter is “supported for late materialization”.

Actual per-row evaluation can be implemented as a small evaluator (separate from MinMax rough check):

- Evaluate in a vectorized way over `ColumnBuffer` values.
- Produce kept ranges (similar to `ColumnarFilter.ranges`) for easy coalescing and efficient later materialization.

If we later want full TiDB expression compatibility, we can add an alternative evaluator backed by `tidb_query_expr` (behind the same feature flag).

### Heuristics (avoid regressions)

Late materialization has overhead:
- extra bookkeeping (row refs + selections),
- potentially non-sequential reads for late columns,
- extra `set_row_idx` calls (expensive if too frequent).

To avoid slowing down common scans, enable per-scan only if:

- `enable_columnar_late_materialize` flag is ON, and
- projected column count is “wide” (e.g. `> 32`), and
- there is at least one filter condition that is supported for selection evaluation, and
- (optional) after the first early batch, observed selectivity is below a threshold (e.g. `kept_rows / read_rows < 0.3`); otherwise revert to old path for subsequent reads.

And within the late phase, choose per-column strategy:
- sparse + few ranges => range-positioned (`set_row_idx` per range),
- dense or too fragmented => sequential read + bitmap filter.

All thresholds should be configurable/tunable via config.

## Correctness considerations

- **Ordering**: output order must remain `(handle asc, version desc)` before MVCC, and after MVCC it remains handle-ascending as today.
- **MVCC semantics**: must match existing `ColumnarMvccReader`:
  - ignore `version > read_ts`,
  - keep first version per handle (after merge),
  - drop deletes (`versions.is_null(i)` indicates delete).
- **Handle bounds**: existing `set_handle_range` / `set_int_handle_range` logic remains; early-phase read must still stop at end bounds.
- **Common handle**: selection/mapping must work for both fixed-size int handle and common handle.
- **Missing columns / default values**: `ColumnarTableReader` already creates “default value” column readers when a column does not exist in a file. Late materialization must preserve the same behavior (materializing default values only for selected rows).
- **Encryption / caching**: late columns may read fewer packs; encryption/decryption is per pack in `PackLoader`, unaffected.

## Phased rollout plan

To keep changes small and risk-contained:

1. **Phase A (MVCC-only late materialization)**:
   - Early phase reads only `{handle, version}`.
   - Run MVCC filter and materialize all other columns only for surviving rows.
   - This already helps when many versions are filtered out by `read_ts` (common in MVCC).

2. **Phase B (add WHERE-driven selection)**:
   - Add supported filter evaluation on early filter columns.
   - Materialize only rows surviving both MVCC + filter.

3. **Phase C (broaden eligibility)**:
   - Support `ColumnarConcatReader` and mixed sources if needed.
   - Add more expression support / vectorized evaluator improvements.

Each phase remains guarded behind the same feature flag.

## Observability

Add metrics (only when feature enabled) to validate impact:

- `columnar_late_materialize_enabled_scans_total`
- `columnar_late_materialize_fallback_scans_total{reason=...}`
- `columnar_late_materialize_selectivity_histogram`
- `columnar_late_materialize_late_columns_read_rows_total`
- `columnar_late_materialize_saved_columns_estimate` (optional)

These should live near existing columnar metrics (see `components/kvengine/src/metrics.rs` usage patterns).

## Testing strategy

- Unit tests (in `components/kvengine/src/table/columnar/reader.rs` tests module):
  - Compare output blocks between old path and late-materialize path for randomized MVCC data (already have proptest-style utilities).
  - Include both int handle and common handle.
  - Include missing-column/default-value cases.
- Integration tests (in `tests/` if there are scan harnesses):
  - Ensure feature flag OFF is byte-for-byte identical behavior.
  - Run selected scan scenarios with feature ON and assert correctness.

## Open questions / follow-ups

- Best place to host the feature flag:
  - engine-wide config vs per-request `TableScanCtx` option.
- How to represent row refs efficiently:
  - per-row vector vs compressed ranges; v1 can start with ranges to reduce overhead.
- How far to go in expression support for selection evaluation:
  - minimal comparable subset first, then expand.
