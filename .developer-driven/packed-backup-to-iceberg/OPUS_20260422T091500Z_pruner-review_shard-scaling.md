# OPUS — pruner review for packed_to_iceberg shard-scaling

## Finding 1

### Ruleset
`pruner`

### Issue
`ResolvedExportTable::build_iceberg_table_batches_by_shard_from` adds a new public batching API that only serves the new publish path and tests, while locking in `Vec<IcebergTableBatch>` as part of the external surface.

### Location
`components/packed_to_iceberg/src/export.rs#L85-L133`

### Evidence
The new method is public on `ResolvedExportTable`, which is already re-exported from `components/packed_to_iceberg/src/lib.rs#L14-L17`. In source, its only non-test caller is `publish_initial_table_to_s3_dfs_from` immediately below it; the other direct use is test code in `components/packed_to_iceberg/src/tests.rs#L490-L546` and `#L2582-L2620`.

It also does not actually give the promised one-shard-at-a-time memory shape yet: `publish_initial_table_to_s3_dfs_from` first builds `Vec<IcebergTableBatch>` for all shards, then passes the whole slice onward.

### Why It Matters
This is API surface without a real second consumer. It makes later cleanup harder because any future streaming/internal rewrite now has to preserve an externally visible `Vec`-returning method that exists mainly for today’s implementation strategy.

### Likely Intent
The author wanted a reusable seam for shard-aligned export work and a way to test the shard split directly before real parallelism exists.

### Suggested Change
Keep the shard loop internal to the publish path for now. If a helper is still useful, make it private or `pub(crate)` and shape it around the real need of the caller (`publish`), not around returning all batches as a public collection. Do **not** replace it with a new public iterator/trait abstraction; that would widen the surface even more.

### Confidence
`high`

---

## Finding 2

### Ruleset
`pruner`

### Issue
`SnapshotKvScanner::shard_scan_ranges` exposes raw shard-boundary plumbing as a new public API even though only the new export helper uses it.

### Location
`components/packed_to_iceberg/src/snapshot_reader.rs#L154-L195`

### Evidence
`SnapshotKvScanner` is publicly re-exported through `native_br::snapshot_reader` (`components/native_br/src/lib.rs#L28-L29`). The new `shard_scan_ranges` method returns `Vec<(Vec<u8>, Vec<u8>)>`, mirroring scanner internals instead of a stable domain concept. In source, the production use is `components/packed_to_iceberg/src/export.rs#L94-L103`; the only other use is the new unit test in `components/packed_to_iceberg/src/snapshot_reader.rs#L298-L326`.

The change also makes `shard_count` allocate all ranges first (`shard_scan_ranges(...).len()`), which is a side effect of exposing the split as a collection rather than keeping the walk internal.

### Why It Matters
This adds low-level API surface to two crates (`packed_to_iceberg` and `native_br`) for a single internal consumer. Future refactors of shard traversal now have a compatibility burden around a method that mostly exists to avoid duplicating a local loop.

### Likely Intent
The author wanted to reuse shard-boundary traversal logic without copying the binary-search-and-walk code into export.

### Suggested Change
Make the shard-range walk internal (`fn`/`pub(crate)`), or fold it into a private callback-style helper on `SnapshotKvScanner`. Keep `shard_count` as its own non-allocating implementation if it is still needed. Avoid introducing a public iterator type here; that would be more machinery for the same one-consumer use case.

### Confidence
`high`

---

## Finding 3

### Ruleset
`pruner`

### Issue
The new real-backup shard-batching playground test and its fixture-selection helpers are mostly proving that a chosen local TPCC backup happens to contain a multi-shard table, not that shard batching preserves any required behavior.

### Location
`components/packed_to_iceberg/src/tests.rs#L466-L546`
`components/packed_to_iceberg/src/tests.rs#L2582-L2620`

### Evidence
`tpcc_scaleout_priority` and `real_non_empty_shard_batched_iceberg_export` exist only to search for a table that makes the ignored test pass. The test then asserts only:
- chosen table is a TPCC business table,
- scanner reports more than one shard,
- exported batches are more than one,
- total rows are non-zero.

That is a fixture-selection smoke test. It does not prove row preservation, schema preservation, or publish correctness. There is already stronger nearby coverage for the actual behavior:
- `shard_scan_ranges_split_input_by_shard_boundaries` checks the split logic directly.
- `playground_duckdb_reads_multi_batch_published_metadata_location_from_real_packed_backup` checks that a multi-batch publish remains readable and row counts match.

### Why It Matters
This adds ignored test code and custom ranking logic that mainly guards against simplifying back to single-batch export, while being very sensitive to local backup shape. It is maintenance cost without a strong contract.

### Likely Intent
The author wanted one real-backup proof that shard batching happens before wiring up fuller end-to-end assertions.

### Suggested Change
Delete this test plus `tpcc_scaleout_priority` and `real_non_empty_shard_batched_iceberg_export`. If one real-backup assertion is still needed, fold it into the stronger DuckDB/multi-batch publish test by asserting the chosen path came from more than one shard there, where the test already validates externally observable behavior.

### Confidence
`high`
