# Table mutation invariants

This crate updates TiDB row and index KVs through an abstract transaction,
without SQL execution. Callers supply the table/column list and a deterministic
string transform; the isolation contract is in the [crate docs](src/lib.rs).
[cloud_worker](../cloud_worker/src/native_br.rs) owns the MySQL account table
list and runs it after online snapshot restore, before reporting success.
Design rationale and scope are in [the design doc](../../doc/design/tidb_table_mutation.md).

## Transaction

- Schema reads, scans, uniqueness checks and writes share one session and
  snapshot. Preparation is read-only; the whole plan commits once.
- A row's target columns are transformed before its affected indexes are
  encoded; indexes shared by several target columns are generated once.
- Reject an occupied new unique key, even if its owner is also being moved, and
  duplicate new keys within the plan. Source row/index consistency is assumed.
- No automatic retries. `CommitUnknown` or cancellation during commit must not
  roll back or replay the transform. Remote transactions only warn on drop so
  read cancellation cannot panic; returned failures still roll back explicitly.

## Encoding

- Only nonpartitioned tables with hidden integer handles are supported. Handle
  and record key stay unchanged. IDs and index column order come from metadata.
- Rows keep their format; TiDB bootstrap writes its accounts in row v1.
  Rewriting preserves unrelated cells, NULLs and absent columns. Row v1 keeps
  its datum pairs in encoded order. Row v2 rebuilds offsets and small/large
  layout, and supports no checksum and raw-key/raw-handle checksums without an
  extra checksum.
- `_bin` sort keys remove trailing U+0020. `utf8mb4_general_ci` uses the shared
  collator but rejects U+FFFD: TiDB truncates its sort key there while the
  shared collator continues.
- Nonclustered index value version 0 stores **all** index columns when restored
  data is required, then the raw integer handle for a unique index. Do not use
  clustered index version 1's subset/trailing-space-count format here.
- Unmodified TIMESTAMP(6) index columns use their existing UTC packed value.

## Compatibility tests

The [Go fixture generator](tests/generate_fixtures.go) uses TiDB's own row/index
codec; run it from the deployed TiDB source checkout and record the revision
when updating [fixtures](tests/fixtures.json). Rust self-roundtrips are
insufficient. The [integration test](../../tests/random/test_tidb_table_mutation.rs)
logs in with renamed accounts and runs ADMIN CHECK TABLE on every target.
