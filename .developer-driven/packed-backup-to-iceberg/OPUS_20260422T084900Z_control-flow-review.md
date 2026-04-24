# OPUS: control-flow simplification review for shard-batched packed_to_iceberg scaling

Scope reviewed: current worktree diff in `components/packed_to_iceberg/src/{export.rs,snapshot_reader.rs,tests.rs}` plus `tests/cloud_engine/native_backup/snapshot_reader.rs`.

## 1
### Ruleset
`equalization_reasoning`

### Issue
`build_iceberg_table_batches_by_shard_from` computes the same shard partition twice before doing any effectful scan work.

### Location
`components/packed_to_iceberg/src/export.rs#L94-L113`

### Evidence
The function does:

- `Vec::with_capacity(ctx.scanner.shard_count(&start, &end).max(1))`
- then `for (range_start, range_end) in ctx.scanner.shard_scan_ranges(&start, &end)`

But `shard_count` is already `self.shard_scan_ranges(start, end).len()` in `components/packed_to_iceberg/src/snapshot_reader.rs#L154-L156`.
So the current CFG has two pure classification passes over the same immutable metadata, then one effectful scan loop.

Equivalent normal form:

```rust
let ranges = ctx.scanner.shard_scan_ranges(&start, &end);
let mut batches = Vec::with_capacity(ranges.len().max(1));
for (range_start, range_end) in ranges { ... }
```

This keeps scan order, empty-table fallback, and evaluation count of the async row scans unchanged.

### Why It Matters
The duplicated classifier makes the function look like it has two sources of truth for shard partitioning, and it pays the range-splitting/allocation cost twice on the hot path that is supposed to reduce memory pressure.

### Likely Intent
Preallocate enough room for shard batches while keeping the empty-table case explicit.

### Suggested Change
Compute `shard_scan_ranges` once, derive capacity from `ranges.len().max(1)`, and iterate that same vector. This is the smaller equivalent body and makes it obvious that all later control flow depends on one partition decision.

### Confidence
`high`

## 2
### Ruleset
`equalization_reasoning`

### Issue
`shard_scan_ranges` carries a redundant `outer_end == start` branch that is already absorbed by the later clipped-range test.

### Location
`components/packed_to_iceberg/src/snapshot_reader.rs#L164-L195`

### Evidence
After

```rust
let idx = self
    .metas
    .binary_search_by(|meta| meta.range.outer_end.chunk().cmp(start))
    .unwrap_or_else(|e| e);
```

all metas in `self.metas[idx..]` satisfy `outer_end >= start`. That means the only pre-start non-overlap case still reaching the loop is `outer_end == start`.

Today the loop has three decisions:

1. `outer_end == start => continue`
2. `outer_start >= end => break`
3. otherwise compute clipped interval and push only when `range_start < range_end`

But case (1) already falls out of case (3): when `outer_end == start`, the clipped interval is `start..start`, so `range_start < range_end` is false and nothing is pushed.

Equivalent smaller loop shape:

```rust
for meta in &self.metas[idx..] {
    if meta.range.outer_start.chunk() >= end {
        break;
    }
    let range_start = std::cmp::max(meta.range.outer_start.chunk(), start);
    let range_end = std::cmp::min(meta.range.outer_end.chunk(), end);
    if range_start < range_end {
        ranges.push((range_start.to_vec(), range_end.to_vec()));
    }
}
```

### Why It Matters
Removing the absorbed branch makes the loop read as one overlap classifier instead of a decision tree with a special boundary case. That lowers the proof burden for future edits around shard partitioning.

### Likely Intent
Clip each shard to the caller's half-open range and emit only non-empty overlaps.

### Suggested Change
Drop the `outer_end == start` special case and rely on the clipped-range emptiness check to discard boundary-touching shards.

### Confidence
`high`

## 3
### Ruleset
`equalization_reasoning`

### Issue
No change recommended: keep `get_snap` as three explicit branches.

### Location
`components/packed_to_iceberg/src/snapshot_reader.rs#L198-L232`

### Evidence
The basic blocks here do not collapse to one continuation:

1. live engine path, with a possible `load_unloaded_tables` repair and snapshot refresh
2. cached snapshot reuse path
3. cold DFS load path plus cache fill

Only block (1) mutates shard state before returning. That effect boundary is semantically important and is exactly what the new integration test is guarding.

### Why It Matters
A shorter helper-extracted or combinator-heavy rewrite would hide the only branch that repairs deferred tables before scan, which is the part a reader most needs to verify.

### Likely Intent
Prefer the most authoritative and cheapest source first, but make the deferred-table repair path explicit.

### Suggested Change
No change recommended. If this area needs anything, prefer a short comment naming the three source priorities over collapsing the branch structure.

### Confidence
`high`
