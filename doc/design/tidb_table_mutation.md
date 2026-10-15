# tidb_table_mutation design

Independent table updates through the Rust transaction client; see the [API](../../components/tidb_table_mutation/src/lib.rs) and [maintainer guide](../../components/tidb_table_mutation/MAINTAINER_GUIDE.md).

## Purpose and scope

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
| `mysql.default_roles` | `USER`, `DEFAULT_ROLE_USER` | `HOST, USER, DEFAULT_ROLE_HOST, DEFAULT_ROLE_USER` |
| `mysql.password_history` | `User` | `Host, User, Password_timestamp` |

The caller supplies targets and the transform; names, IDs, and account rules are not hardcoded.
Every table is scanned independently, including references to accounts absent from `mysql.user`.
View definers and grantors keep the old prefix; this is not full SQL `RENAME USER`.
Privilege-cache refresh belongs to the caller.

## DDL coordination

The independent Rust-client transaction performs no MDL registration, DDL fence, or
schema-version commit check, and does not inherit MDL protection because a request
originated from TiDB. Snapshot reads, Public metadata, and 1PC/2PC cannot substitute
for DDL coordination: racing DDL could leave missing indexes, invalid encodings, or
writes to obsolete table IDs. Therefore callers, such as unpublished branch
initialization, must keep table identity, columns, and indexes unchanged, including
bootstrap/upgrade DDL, and exclude other writes from before schema loading until the
commit outcome is determined. A future TiDB pushdown must run within the originating
TiDB transaction registered with MDL instead.

## Supported encodings

| Area | Initial support |
| --- | --- |
| Updated columns | Non-NULL `CHAR`/`VARCHAR` with `utf8mb4_bin` or `utf8_bin` |
| Other affected-index columns | The same strings, unchanged `utf8mb4_general_ci` strings, and non-NULL `TIMESTAMP(6)` |
| Tables | Nonpartitioned ordinary tables with hidden integer handles |
| Indexes | Public ordinary full-column indexes, unique or not, including invisible ones |
| Rows | Row v1, which TiDB bootstrap writes for its accounts, and row v2 without checksum or with raw-key/raw-handle checksums and no extra checksum |
| Unchanged cells | Encoded values, NULLs, and absence are preserved |

TiDB `8.0.11-TiDB-v8.5.3-serverless` uses `CHAR(32)` targets (`global_priv.User` is
`CHAR(80)`), `utf8_bin` role keys, `CHAR(64) utf8mb4_general_ci` object names, other
string keys in `utf8mb4_bin`, and `TIMESTAMP(6)` password-history timestamps. The code
reads actual IDs, lengths, and index order from metadata rather than these observations.

Metadata and data are read through one snapshot. ASCII names match case-insensitively;
full non-ASCII `CiStr` support is deferred. Missing or duplicate targets are rejected;
empty tables are valid. Validation covers Public state, IDs/offsets, index references,
types, collations, lengths, and required cells, and rejects partitions, clustered
handles, prefix/special indexes, generated columns, and columnar layouts. Callers
confirm new-collation mode and initially consistent rows/indexes. Foreign keys, CHECK,
TTL, `ON UPDATE`, and SQL-mode side effects are out of scope; extend semantics before
admitting other tables.

## API and storage

```rust
pub async fn update_columns<S, F>(
    store: &mut S,
    keyspace_id: u32,
    targets: &[UpdateTarget],   // schema, table, and columns to transform
    transform: F,               // deterministic, side-effect free
    options: &UpdateOptions,
) -> Result<UpdateOutcome>
where
    S: UpdateStorage,
    F: Fn(&str) -> Result<String> + Send + Sync;
```

One call covers one keyspace and applies one transform to every target column's
original value. There are no NULL inputs/outputs, cross-column expressions, implicit
casts, WHERE/JOIN, or silent truncation; returning the original value is a no-op.

`UpdateStorage::begin` opens an `UpdateSession` bound to one keyspace and snapshot,
with `get`, `scan`, `execute` of the whole plan, and `rollback`. Plans never move
between sessions. `RemoteStorage` uses ordinary optimistic 2PC through
`new_with_config_api_v2_no_prefix`, adding the numeric API v2 keyspace prefix exactly
once and stripping it from scan results; core keys have no keyspace prefix or MVCC
suffix. Future adapters may use 1PC or local storage with an explicit durability contract.

## Row and index rewriting

Values are validated for character length, UTF-8, and utf8's character range. `CHAR`
trims trailing U+0020; `VARCHAR` keeps it. Binary-collation indexes use PAD SPACE, so
`VARCHAR "alice"` and `"alice "` differ as rows but share a sort key. General-ci columns
containing U+FFFD are rejected because TiDB truncates their sort key there while the
shared Rust collator continues. Timestamp index datums reuse the stored UTC packed value.

Cells are rewritten by column ID; a missing target or index-dependent cell is an error.
For `PRIMARY KEY (Host, User) NONCLUSTERED`, the record keeps its hidden handle:

```text
record: t<table_id>_r<handle>                  Keep key; Put final row value.
old PK: t<table_id>_i<index_id><Host,old.User>  Delete.
new PK: t<table_id>_i<index_id><Host,new.User>  Put, pointing to the same handle.
```

Keys use datum/table codecs; handles and auto-ID metadata are unchanged. Old and new
entries of the affected indexes come from the original and final rows, after all target
columns of the row are transformed. Unique values may need restored data: index value
version 0 stores all indexed columns, then the handle for a unique entry. Occupied new
unique keys and in-plan duplicates are rejected, even when the owner also moves, so key
swaps and cyclic renames are unsupported. Equal old/new keys yield at most one Put.

## Planning and outcomes

Schemas are loaded, record ranges are scanned in pages, and the plan is built and
checked at one snapshot, then committed once; nothing commits per table, page, or
Region. `UpdateOptions` bounds accounted reads and plan bytes (16 MiB default) and rows
per scan (128); overflow fails instead of splitting. An unchanged operation ends without
a commit. `UpdateOutcome` reports per-table counts and the commit timestamp.

| Outcome | Handling |
| --- | --- |
| Validation, transform, uniqueness, or size failure | Roll back and return the error. |
| RPC failure known to be uncommitted | Roll back, keeping both errors if rollback fails. A retry needs a fresh transaction and plan. |
| Unknown commit or cancellation during commit | `CommitUnknown`: never roll back or replay the transform; resolve the outcome before releasing isolation. |
| Confirmed commit | Return statistics; later failures cannot undo it. |

There is no automatic retry or cross-process recovery. Prefix replacement is not
generally idempotent, since the new prefix could still match the old one.

## Online snapshot integration

Worker restore requests opt in with `restore_mode=online_snapshot&rewrite_mysql_users=true`;
other restore modes reject the option and the default is `false`. After restore and
retention, one transaction rewrites the nine tables before task success, using the
worker's PD/TLS settings and the remaining attempt deadline. The target stays
unpublished without TiDB, DDL, or other writes. Any error, including an unknown commit
or timeout, fails the task; the next attempt restores the full snapshot again. The
option is persisted and mismatched retries are rejected.

The full prefix including `.` matches once, case-sensitively, at the start:
`3wcDi95gVSY1iQv.svc.reader` becomes `newKS.svc.reader`, while missing separators,
similar prefixes, and middle occurrences do not match. Any length overflow or key
collision rejects the whole transaction. PD keyspace metadata is not renamed.

## Validation and remaining work

The [Go fixture generator](../../components/tidb_table_mutation/tests/generate_fixtures.go)
produces [row/index fixtures](../../components/tidb_table_mutation/tests/fixtures.json)
with TiDB's codec at tidb-cse `edf6e21a4d1e8f4eb5f139c9807f3cf1a9af8bd1`. The
[integration test](../../tests/random/test_tidb_table_mutation.rs) covers standalone
updates and online snapshot restore, then logs in with renamed accounts and runs
`ADMIN CHECK TABLE` on all nine tables. It uses `PD_BIN`/`TIDB_BIN` or the sibling
`../pd-cse` and `../tidb-cse` binaries, and writes its accounts in row v1 as TiDB
bootstrap does:

```sh
cargo test --package tests --test random --features testexport,failpoints \
  test_tidb_table_mutation -- --nocapture
```

Remaining: forced cross-Region cases, RPC faults in `tests/cloud_engine_failpoints/`,
storage-node restart, fuller role relationships, TLS/password-reuse behavior, TiDB
pushdown with a serializable transform, and general concurrent DML.
