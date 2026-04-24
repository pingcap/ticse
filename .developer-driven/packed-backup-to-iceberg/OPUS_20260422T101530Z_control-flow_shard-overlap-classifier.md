# OPUS: control-flow review for current shard-scaling work

Scope reviewed: current branch/worktree changes in `components/packed_to_iceberg/src/{export.rs,snapshot_reader.rs,tests.rs}` and `tests/cloud_engine/native_backup/snapshot_reader.rs`, with focus on behavior-preserving control-flow simplification.

## 1
### Ruleset
`equalization_reasoning`

### Issue
The new shard-batching path duplicates the same shard-overlap classifier in two separate functions instead of factoring the pure classification step out from the effectful per-shard action.

### Location
`components/packed_to_iceberg/src/snapshot_reader.rs#L111-L195`

### Evidence
The relevant CFG now appears twice:

- `for_each_visible_kv_in_range` (`#L111-L152`)
- `shard_scan_ranges` (`#L164-L195`)

Both functions first perform the same pure shard-selection walk:

1. `idx = binary_search_by(outer_end.cmp(start))`
2. loop `for meta in &self.metas[idx..]`
3. boundary-touch case: `outer_end == start` skips this shard
4. stop case: `outer_start >= end` exits the walk
5. overlap case: process this shard and continue

Only the continuation attached to step 5 differs:

- `for_each_visible_kv_in_range` loads the shard snapshot, seeks, and streams visible KVs.
- `shard_scan_ranges` clips the overlap to `[max(start, outer_start), min(end, outer_end))` and collects the range.

So the current branch has two copies of the same half-open overlap decision tree, each with the same path partition but different effectful tails.

A smaller normal form is to keep one private overlap walker, for example:

```rust
self.for_each_overlapping_shard(start, end, |meta, range_start, range_end| { ... })
```

or a private iterator yielding `(meta, range_start, range_end)`.

That rewrite is behavior-preserving because the extracted part is the pure classifier only:

- same binary-search starting point
- same boundary-touch skip
- same stop condition
- same shard order
- no new `get_snap` calls
- no reordered KV iteration

### Why It Matters
The new scaling work depends on exact shard-boundary semantics. Right now any later fix to half-open range handling has to be made in two CFGs that should represent the same classification rule. That raises the chance that shard counting, shard splitting, and actual scanning drift apart.

### Likely Intent
The author likely wanted to reuse the overlap logic for shard-aligned batching without disturbing the existing scan path, so the simplest move was to copy the classifier and attach a different tail.

### Suggested Change
Introduce one private helper that walks only the overlapping shard metas for `start..end`, optionally yielding the clipped subrange. Then rebuild:

- `for_each_visible_kv_in_range` as “classify overlapping shard, then scan it”
- `shard_scan_ranges` as “classify overlapping shard, then collect its clipped range”

This keeps classification and action separate, reduces duplicated branch structure, and makes future boundary fixes single-source.

### Confidence
`high`

## Verdict
Apart from the duplicated overlap CFG above, the remaining new branch structure in this diff looks appropriately explicit for this lens. I do not see another strong behavior-preserving control-flow rewrite worth recommending in this pass.
