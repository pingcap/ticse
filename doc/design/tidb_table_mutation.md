# tidb_table_mutation design

Independent table updates through the Rust transaction client; see the [API](../../components/tidb_table_mutation/src/lib.rs) and [maintainer guide](../../components/tidb_table_mutation/MAINTAINER_GUIDE.md).

## Purpose and business scope

Branching changes the keyspace name, but copied accounts retain names such as
`3wcDi95gVSY1iQv.root`. Replace the old `<keyspace_name>.` prefix without starting
TiDB solely to execute SQL. Account references span nine system tables:

| Table | Target columns | Composite NONCLUSTERED primary key |
| --- | --- | --- |
| `mysql.user` | `User` | `Host, User` |
| `mysql.global_priv` | `User` | `Host, User` |
| `mysql.global_grants` | `User` | `USER, HOST, PRIV` |
| `mysql.db` | `User` | `Host, DB, User` |
| `mysql.tables_priv` | `User` | `Host, DB, User, Table_name` |
| `mysql.columns_priv` | `User` | `Host, DB, User, Table_name, Column_name` |
| `mysql.role_edges` | `FROM_USER`, `TO_USER` | `FROM_HOST, FROM_USER, TO_HOST, TO_USER` |
| `mysql.default_roles` | `User` | `HOST, USER, DEFAULT_ROLE_HOST, DEFAULT_ROLE_USER` |
| `mysql.password_history` | `User` | `Host, User, Password_timestamp` |

The caller supplies targets and the transform; names, IDs, and account rules are not hardcoded.
Scan every table independently, including references to accounts absent from `mysql.user`.
Preserve unrelated fields and `default_roles.DEFAULT_ROLE_USER`; this is not full SQL `RENAME USER`.
Default-role migration needs a scope extension. Privilege-cache refresh belongs to the caller.

## Permitted use and DDL coordination

**Independent mutations require an unchanged schema; TiDB pushdown uses TiDB's MDL-registered transaction.**

| Execution model | Coordination requirement |
| --- | --- |
| Independent mutation, such as unpublished branch initialization | The caller guarantees unchanged table identity, columns, and indexes from before schema loading until commit/rollback is determined. Exclude user DDL and background bootstrap/upgrade DDL. |
| Future TiDB pushdown | Execute within the originating TiDB transaction registered with MDL. TiDB coordinates transactions and DDL; no additional schema-freeze guarantee is required. |

An independent Rust-client transaction does not inherit MDL protection merely because
its request originated from TiDB. This adapter performs no MDL registration, DDL fencing,
or schema-version commit check. Snapshot reads, Public metadata, a supplied schema
version, and KV-level 1PC/2PC cannot substitute for DDL coordination.
Autonomous TiKV DML can otherwise race with index creation, column changes, or table
truncate/drop/recreation, producing missing indexes, invalid encodings, or obsolete-ID writes.

Do not invoke the independent API on online tables that remain exposed to DDL.
Normally stable system-table layouts are not a guarantee. Independent callers must also
exclude other DML/mutation tasks, preserve isolation across retries, and resolve unknown
commits before releasing schema protection. TiDB pushdown remains future work.

## Supported encodings and validation

| Area | Initial support |
| --- | --- |
| Updated columns | Non-NULL `CHAR`/`VARCHAR` with `utf8mb4_bin` or `utf8_bin` |
| Other affected-index columns | The same strings, unchanged `utf8mb4_general_ci` strings, and non-NULL `TIMESTAMP(6)` |
| Tables | Nonpartitioned ordinary tables with hidden integer handles; neither integer nor common clustered handles |
| Indexes | Public ordinary full-column indexes, including unique/non-unique secondary indexes; maintain invisible indexes too |
| Rows | Row v2 only; no checksum or supported raw-key/raw-handle checksums without an extra checksum |
| Unchanged cells | Preserve encoded values, NULLs, and absence, including ENUM, JSON, numeric, and temporal cells |

TiDB `8.0.11-TiDB-v8.5.3-serverless` confirmed these keys with no secondary indexes: targets are `CHAR(32)`, except `global_priv.User CHAR(80)`.
Role keys use `utf8_bin`; object names use `CHAR(64) utf8mb4_general_ci`; other string keys use `utf8mb4_bin`. Password-history timestamps are `TIMESTAMP(6)`.
Read actual IDs, lengths, and index order from metadata, not these observations.

Load metadata and data through one snapshot. Resolve ASCII names case-insensitively; full non-ASCII `CiStr` support is deferred.
Reject missing/unparseable or duplicate targets; existing empty tables are valid.
Validate Public state, IDs/offsets, index references, types, collations, lengths, and required cells.
Reject partitions, clustered handles, prefix/special indexes, generated columns, and identifiable columnar/TiFlash layouts.

Callers must confirm new-collation mode and initially consistent rows/indexes in the nine tables.
Foreign keys, CHECK, TTL, automatic `ON UPDATE`, SQL-mode side effects, and general schema audits
are outside this stage. Extend semantics before admitting other tables.

## API and storage abstraction

```rust
pub struct UpdateTarget {
    pub schema_name: String,
    pub table_name: String,
    pub column_names: Vec<String>,
}

pub async fn update_columns<S, F>(
    store: &mut S,
    keyspace_id: u32,
    targets: &[UpdateTarget],
    transform: F,
    options: &UpdateOptions,
) -> Result<UpdateOutcome>
where
    S: UpdateStorage,
    F: Fn(&str) -> Result<String> + Send + Sync;
```

One call covers one keyspace, a nonempty target list, and one shared deterministic, side-effect-free transform.
Group each table's columns together; pass each normalized original string once per attempt.
There are no NULL inputs/outputs, cross-column expressions, implicit casts, WHERE/JOIN, or silent truncation.
Original-value results are no-ops. Confirmed-uncommitted retries may invoke the transform again.

```text
UpdateStorage.begin(keyspace_id) -> UpdateSession
UpdateSession.get(key) -> visible value or absent
UpdateSession.scan(start, end, limit) -> ordered page in [start, end)
UpdateSession.execute(nonempty Vec<Mutation>) -> commit_ts
UpdateSession.rollback()  // Only for uncommitted or known rollback-safe work.
```

A session owns one keyspace/snapshot and executes its logical Put/Delete plan atomically; never move or replay plans between sessions/backends/restarts.
The adapter uses ordinary optimistic 2PC. The client manages timestamps, primary selection, prewrite/commit/rollback, routing, and protocol retries.
Future adapters may use 1PC with fallback or local storage with an explicit durability contract.

`RemoteStorage::connect` takes PD endpoints and client configuration. It uses
`new_with_config_api_v2_no_prefix` with `config.keyspace` unset, adding the numeric API v2
transaction prefix exactly once. Verify and strip it from scan results. Core keys have
neither keyspace prefixes nor MVCC suffixes; schema and data come from the requested keyspace.
Use transactional put/delete, never RawClient or an empty-value Put as a Delete.

## Row and index rewriting

Validate character lengths, UTF-8, and utf8's character range. Trim trailing U+0020 for `CHAR`, retaining it in `VARCHAR` values.
Binary-collation indexes use PAD SPACE: `VARCHAR "alice"` and `"alice "` have different row values but equal sort keys.
Unchanged general-ci object names still require collation sort keys.

Reject U+FFFD in affected general-ci index columns: the deployed TiDB truncates its sort
key there while the shared Rust collator continues. Return `Unsupported` before any writes.
This restriction does not apply to binary collations. Preserve timestamp cells and encode
their UTC packed value as an index datum, without timezone conversion or lost microseconds.

Rewrite cells by column ID, preserving unrelated bytes, NULLs, and missing columns.
Missing target/index-dependent cells are errors; origin-default materialization is deferred.
Rebuild row v2 offsets and small/large layout, and recompute supported checksums using the
correct logical record key or encoded handle. Reject row v1, unknown formats, unsupported
checksum versions, and extra checksums, even on rows whose prefix does not match.

For `PRIMARY KEY (Host, User) NONCLUSTERED`, the record retains its hidden handle:

```text
record: t<table_id>_r<handle>                  Keep key; Put final row value.
old PK: t<table_id>_i<index_id><Host,old.User>  Delete.
new PK: t<table_id>_i<index_id><Host,new.User>  Put, pointing to the same handle.
```

Use datum/table codecs, not text concatenation. Do not allocate handles or change auto-ID metadata.
Take the union of affected indexes and generate each old/new entry once from original/final
rows. Transform both `role_edges` columns before encoding its row and composite key.
Unaffected indexes remain unchanged. Preserve each password-history record and timestamp.

Unique values are not always eight-byte handles: general-ci strings and binary-collation
VARCHAR may need restored data. Nonclustered index-value version 0 stores all indexed
columns in its restored row segment, followed by the handle for a unique entry.
Non-unique keys include the handle. Validate ownership values instead of treating malformed
values as absent. Reject occupied new unique keys and duplicates within the plan, even
when the existing owner is also being moved; key swaps and cyclic renames are unsupported.
Equal old/new keys produce either no mutation or one Put, never both Delete and Put.

## Planning, limits, and transaction outcomes

1. Load and validate all target schemas in one session.
2. Scan record ranges in ordered pages at the same snapshot; the client handles MVCC visibility.
3. Transform original column values, validate output, and generate final rows/affected indexes.
4. Check new unique-key ownership and planned duplicates using complete encoded keys.
5. Enforce the cumulative budget and retain one final mutation per logical key.
6. Buffer the complete plan and commit once; no per-table, per-page, or per-Region commits.

Preparation is read-only. A failure in the last table leaves earlier tables uncommitted.
The component assumes source consistency and does not repair old indexes or run runtime
`ADMIN CHECK TABLE` audits. An entirely unchanged operation ends the read-only session
without a write commit. The caller owns privilege-cache refresh and subsequent business steps.

`UpdateOptions` defaults to 16 MiB of accounted reads/plan bytes and 128 rows per scan, including client caches and allocation overhead.
Pagination does not bound total memory; budget overflow fails without splitting. The caller owns the deadline.
`UpdateOutcome` reports per-table scan/change/index counts, mutation bytes, and a commit timestamp (absent for no-ops).
Codec/validation errors omit authentication data; callers record timing and retries.

| Outcome | Handling |
| --- | --- |
| Validation, transform, uniqueness, or size failure | Do not commit; close/roll back and return the error. |
| RPC failure/conflict known to be uncommitted | Attempt rollback; preserve both errors if rollback fails. Caller retries require confirmed noncommit and a fresh transaction/plan. |
| Unknown commit or cancellation during commit | Report/treat as `CommitUnknown`; never automatically roll back or replay the transform. Resolve the outcome before releasing independent-call protection. |
| Confirmed commit | Return statistics and timestamp; later restart/validation failure cannot undo it. |

Active remote transactions use `CheckLevel::Warn`, so cancellation during reads does not
panic on drop. Ordinary errors still explicitly roll back. There is no automatic operation
retry or cross-process recovery framework. Prefix replacement is not generally idempotent:
a new prefix could still match the old one. Normal transaction/Raft persistence needs no forced flush.

## Online snapshot integration and prefix transform

Worker restore requests opt in with `restore_mode=online_snapshot&rewrite_mysql_users=true`.
Pure KV callers keep the default `false`; other restore modes reject the option.
After restore/retention, one RPC transaction rewrites the nine tables before task success.
The target must remain unpublished, without TiDB bootstrap/DDL or other writes.
The worker uses its PD/TLS settings and remaining attempt deadline. Errors, including
unknown commits/timeouts, fail the task. Resolve unknown outcomes under isolation before
retrying the full snapshot; never replay just the transform. Persist the option and reject
mismatched retries; preserve the original `restore_ts`.

Match the full prefix including `.` once at the start, case-sensitively, preserving all suffix dots.
`3wcDi95gVSY1iQv.svc.reader` becomes `newKS.svc.reader`; missing separators, similar prefixes, and middle occurrences do not match.
Process every Host; any length overflow or complete-key collision rejects the whole transaction.
The account prefix is unrelated to the KV keyspace prefix; do not rename PD metadata.

## Validation and extension points

The [Go fixture generator](../../components/tidb_table_mutation/tests/generate_fixtures.go)
uses TiDB/CSE revision `f917a6027109f1c84c88cd8292224f543d40f24c` to produce independent
[row/index fixtures](../../components/tidb_table_mutation/tests/fixtures.json).
Reuse schema types, row/datum/table codecs, and supported collators; keep SQL/process
management in the [integration test](../../tests/random/test_tidb_table_mutation.rs).

Verified: ten unit tests cover codecs, preserved cells, multi-table/column plans, conflicts, row-v1 rejection,
budgets, transform failures/overflow, U+FFFD, and unknown/cancelled commits without rollback/replay.
Cluster tests cover standalone updates and online snapshot restore with the target TiDB absent.
They check failure atomicity, full restore retry, source isolation, password hashes/microseconds,
new-name login, SQL read/write, invalid logins/privileges, and all nine `ADMIN CHECK TABLE`s.

Use `PD_BIN`/`TIDB_BIN` or the sibling `../pd-cse/bin/pd-server` and `../tidb-cse/bin/tidb-server`.
The harness uses isolated directories/ports and no random workloads. Bootstrap/internal SQL
may write row v1, so fixture setup forces row v2 before mutation; this is not component conversion support.

```sh
cargo test --package tests --test random --features testexport,failpoints \
  test_tidb_table_mutation -- --nocapture
```

Remaining validation: forced cross-Region cases, RPC faults in `tests/cloud_engine_failpoints/`, storage-node restart,
fuller role relationships, and TLS/password-reuse behavior. TiDB restart alone does not prove storage durability.
Local adapters need a durability contract.
TiDB pushdown needs a serializable transform and its MDL-registered transaction. General concurrent DML remains separate work.
