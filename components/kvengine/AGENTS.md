# kvengine

- Use the [maintainer guide](MAINTAINER_GUIDE.md#contents) to find the relevant invariants. Check the ChangeSet path when a change affects shard metadata. Background work must produce the same metadata on every replica through Raft replay.
- When changing shared storage paths, check which row, columnar, vector, and full-text readers depend on them. Compaction can run locally or remotely.

## Tests

- Filter unit tests by module or test name, for example `cargo test -p kvengine --lib -- table::vector_index --nocapture`.
- For integration coverage, use the root cloud-engine test command with `testexport`. Redirect verbose output to a temporary file so failures and the command exit status remain visible.
- For MVCC tests, check the versions the fixture actually writes. The [FTS version search](src/table/fts/iter.rs) excludes the lower bound and includes the upper bound.
- For FTS tests, use [`lp_key(table_id, index_id)`](src/table/fts/compact/mod.rs) for logical partitions. Query the index with `IndexReader` and verify both expected matches and isolation from other indexes.
