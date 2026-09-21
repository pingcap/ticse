# Table mutation invariants

This crate updates TiDB row and index KVs through an abstract transaction,
without SQL execution or branch orchestration. Callers supply the table/column
list and a deterministic string transform. The mysql account table list belongs
to [cloud_worker](../cloud_worker/src/native_br.rs), which runs it after online
snapshot restore and before reporting success; TiDB pushdown remains future work.

## Isolation and commit

- The current independent API requires unchanged schema from before its first
  schema read until the transaction outcome is determined, as in isolated,
  unpublished branch initialization without bootstrap/upgrade DDL. Resolve unknown
  commits before releasing protection. Normally stable table layouts are not a
  guarantee; autonomous TiKV DML can race with TiDB DDL.
- Future TiDB pushdown instead runs within the TiDB transaction registered with
  MDL and relies on TiDB's DDL coordination, without a separate schema-freeze
  requirement. It must not open an independent transaction and assume that a TiDB
  RPC conveys this protection. This adapter implements no MDL registration, DDL
  fence or schema-version commit check; snapshot reads and 1PC/2PC cannot replace them.
- Independent callers must also exclude other writes and confirm new-collation
  encoding. Branch orchestration and TiDB lifecycle remain outside this crate.
- All schema reads, scans, uniqueness checks and writes use one session and
  snapshot. Preparation is read-only. No table or scan page commits separately.
- A row's target columns are transformed before its affected indexes are
  encoded. Indexes shared by multiple target columns are generated once.
- Reject an occupied new unique key, even if its owner is also being moved.
  The plan also rejects duplicate new keys. Source row/index consistency is
  assumed; this is not an index repair tool.
- The remote adapter adds the API v2 numeric keyspace prefix exactly once and
  uses the client's ordinary 2PC path. Storage traits expose logical keys and
  atomic execution, leaving future adapters free to use 1PC.
- No automatic retries: callers may retry only a known uncommitted operation.
  CommitUnknown or cancellation during commit must not replay a transform.
  Remote transactions warn on active-session drop so read cancellation cannot
  panic; ordinary returned failures still explicitly roll back.
- TiDB privilege cache refresh and process lifecycle belong to the caller.

## Encoding

- Only nonpartitioned tables with hidden integer handles are supported. Handle
  and record key stay unchanged. IDs and index column order come from metadata.
- Row v2 rewriting preserves unrelated cells, NULLs and absent columns. The
  writer rebuilds offsets and small/large layout. It supports no checksum and
  raw-key/raw-handle checksums without an extra checksum; other versions fail.
- `_bin` sort keys remove trailing U+0020. `utf8mb4_general_ci` uses the shared
  collator but rejects U+FFFD: TiDB truncates its sort key there while the shared
  collator continues. Value equality and unique-key equality differ.
- Nonclustered index value version 0 stores **all** index columns when restored
  data is required, then the raw integer handle for a unique index. Do not use
  clustered index version 1's subset/trailing-space-count format here.
- Unmodified TIMESTAMP(6) index columns use their existing UTC packed value;
  do not round-trip through a session timezone or evaluate a default expression.

## Compatibility tests

[Go fixture generator](tests/generate_fixtures.go) uses TiDB's own row/index codec;
run it from the deployed TiDB source checkout and record the revision when
updating [fixtures](tests/fixtures.json). Rust self-roundtrips are insufficient.
The integration test restarts TiDB, authenticates with the renamed ordinary
account, writes and reads SQL data, and runs ADMIN CHECK TABLE on every target.
It accepts PD_BIN / TIDB_BIN, defaulting to sibling pd-cse / tidb-cse binaries.
