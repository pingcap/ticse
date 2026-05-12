# `packed_to_iceberg` Maintainer Guide

## Async runtime boundary

All async APIs in this crate assume the caller is already executing inside a Tokio runtime. Do not add `tokio::runtime::Handle::try_current()` branches or call `Dfs::get_runtime().block_on(...)` from inside async functions as a fallback for non-Tokio callers.

Synchronous tests, helpers, and playgrounds must enter Tokio at their boundary before calling async crate APIs. Keep executor selection outside async methods so production code has one clear runtime model and cannot accidentally block or nest runtimes.

## Packed snapshot reader boundary

`src/snapshot_reader.rs` is intentionally packed-export specific. It materializes `SnapAccess` from packed backup shard `ChangeSet`s through the packed-content DFS, clips requested ranges to covered shard snapshots, and still supports visible write-CF KV reads for schema/playground callers at a fixed read timestamp. Do not add live-kvengine restore behavior, local-file preparation, or unloaded-table loading to this reader; those belong to kvengine/native restore paths, not packed-to-Iceberg export.

## Type mapping maintenance

`src/type_codec.rs` owns both TiDB-to-Iceberg type mapping (`type_codec::tidb_to_iceberg`) and Iceberg-to-Parquet physical encoding (`type_codec::iceberg_to_parquet`). Any change to either mapping must update both this section and the package-level documentation in `src/lib.rs` in the same change.

| TiDB type(s) | Iceberg type | Parquet physical encoding | Rule |
| --- | --- | --- | --- |
| `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT`, `YEAR` | `long` | `int64` | Preserve integer values in the widest signed Iceberg integer used by this crate. |
| `FLOAT` | `float` | `float` | Preserve TiDB single-precision semantics. |
| `DOUBLE` | `double` | `double` | Preserve TiDB double-precision semantics. |
| `DATE`, `NEWDATE` | `date` | `int32` | Store days since the Unix epoch. |
| `DATETIME`, `TIMESTAMP` | `timestamp` | `int64` | Store microseconds since the Unix epoch without timezone adjustment. |
| Non-binary `CHAR`/`VARCHAR`/`TEXT` families (`VARCHAR`, `VAR_STRING`, `STRING`, non-binary `TINYBLOB`/`BLOB`/`MEDIUMBLOB`/`LONGBLOB`) | `string` | `byte_array` | Store UTF-8 text; invalid bytes are lossily decoded at the Parquet seam. |
| Binary `CHAR`/`VARCHAR`/`TEXT`/`BLOB` families, `GEOMETRY` | `binary` | `byte_array` | Store opaque bytes exactly. |
| `DECIMAL` | `string` | `byte_array` | Preserve exact decimal text until the Parquet seam grows decimal support. |
| `TIME`/`DURATION` | `string` | `byte_array` | Preserve TiDB duration text because Iceberg `time` cannot represent negative or >= 24h durations. |
| `JSON` | `string` | `byte_array` | Store JSON text. |
| `ENUM`, `SET` | `string` | `byte_array` | Store user-visible labels. |
| `BIT` | `string` | `byte_array` | Store the decoded bit value textually. |
| `VECTOR FLOAT32` | `string` | `byte_array` | Store TiDB vector display text until Iceberg vector/list support is added. |
| `NULL`, `UNSPECIFIED` | `string` | `byte_array` | Iceberg has no null/unknown primitive; nullable columns still carry null values through definition levels. |
