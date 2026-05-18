# `packed_to_iceberg` Maintainer Guide

## Async runtime boundary

All async APIs in this crate assume the caller is already executing inside a Tokio runtime. Do not add `tokio::runtime::Handle::try_current()` branches or call `Dfs::get_runtime().block_on(...)` from inside async functions as a fallback for non-Tokio callers.

Synchronous tests, helpers, and playgrounds must enter Tokio at their boundary before calling async crate APIs. Keep executor selection outside async methods so production code has one clear runtime model and cannot accidentally block or nest runtimes.

## Packed snapshot reader boundary

`src/snapshot_reader.rs` is intentionally packed-export specific. It materializes `SnapAccess` from packed backup shard `ChangeSet`s through the packed-content DFS, clips requested ranges to covered shard snapshots, and still supports visible write-CF KV reads for schema/playground callers at a fixed read timestamp. Do not add live-kvengine restore behavior, local-file preparation, or unloaded-table loading to this reader; those belong to kvengine/native restore paths, not packed-to-Iceberg export.

## Coprocessor executor boundary

Packed export scans table data through the TiKV coprocessor batch executor framework. Build a normal table-scan executor chain and use executor adapters such as `BatchEnsureDecodedExecutor` when the export path needs decoded columns. Do not implement private scanners, row decoders, or raw KV interpretation inside this crate; expose or reuse coprocessor executor interfaces instead.

When constructing `BatchTableScanExecutor` from a packed snapshot, pass both the table id in `tipb::TableScan` and the original `SnapAccess` into the executor. Without those inputs the coprocessor framework cannot select its columnar scanner and will fall back to row scanning.

Data export snapshot ranges load full packed snapshot metadata when the shard advertises schema or columnar table ids, because the coprocessor columnar scanner needs those files for native columnar reads. Older packed backups may not contain that metadata; for those, keep WRITE_CF-only loading and rely on the coprocessor row-backed columnar reader rather than adding private decode logic here. The packed export path owns that fallback scanner construction and should use TiDB table-codec helpers for record-key-bound to handle-range conversion. Schema/KV metadata scans may keep using WRITE_CF-only snapshots.

## Type mapping maintenance

`src/schema.rs` normalizes TiDB `TableInfo`/`ColumnInfo` once into the immutable `PackedExportTableSchema`, including selected columns, TiPB scan columns, Iceberg schema, Arrow schema, and Arrow value codecs. Decoded scan batches must stay data-only (`DecodedColumnBatch`) and must not carry table metadata. `src/iceberg_files/data.rs` owns table-scan decoding, Arrow builders, and appending decoded column vectors into `PackedArrowBatch` record batches. `src/type_codec.rs` owns TiDB-type-to-Iceberg-primitive mapping (`type_codec::tidb_to_iceberg`) and the Arrow codec/conversion helpers (`type_codec::arrow`) used by those builders. Parquet files are written through arrow-rs `ArrowWriter`, so Iceberg-to-Arrow schema conversion plus arrow-rs owns the final Parquet physical encoding. Any change to these mappings must update both this section and the package-level documentation in `src/lib.rs` in the same change.

| TiDB type(s) | Iceberg type | Parquet physical encoding | Rule |
| --- | --- | --- | --- |
| `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT`, `YEAR` | `long` | `int64` | Preserve integer values in the widest signed Iceberg integer used by this crate. |
| `FLOAT` | `float` | `float` | Preserve TiDB single-precision semantics. |
| `DOUBLE` | `double` | `double` | Preserve TiDB double-precision semantics. |
| `DATE`, `NEWDATE` | `date` | `int32` | Store days since the Unix epoch. |
| `DATETIME`, `TIMESTAMP` | `timestamp` | `int64` | Store the decoded TiDB wall-clock value as microseconds since the Unix epoch, without UTC adjustment. |
| Non-binary `CHAR`/`VARCHAR`/`TEXT` families (`VARCHAR`, `VAR_STRING`, `STRING`, non-binary `TINYBLOB`/`BLOB`/`MEDIUMBLOB`/`LONGBLOB`) | `string` | `byte_array` | Store UTF-8 text; invalid bytes are lossily decoded at the Parquet seam. |
| Binary `CHAR`/`VARCHAR`/`TEXT`/`BLOB` families | `binary` | `byte_array` | Store opaque bytes exactly. |
| `DECIMAL(p, s)` with `p <= 38` | `decimal(p, s)` | `int32`, `int64`, or `fixed_len_byte_array` | Preserve exact decimal values with Iceberg precision and scale. |
| `TIME`/`DURATION` | `long` | `int64` | Store signed TiDB duration nanoseconds, preserving negative and >= 24h durations. |
| `BIT(1)` | `boolean` | `bool` | Store `0` and `1` bit values as booleans. |
| `BIT(n)` for `n > 1` | `long` | `int64` | Store the decoded bit value numerically when it fits signed 64-bit output. |
| `ENUM` | `string` | `byte_array` | Store user-visible labels. |

`NULL`, `UNSPECIFIED`, `JSON`, `SET`, `GEOMETRY`, `VECTOR FLOAT32`,
and `DECIMAL` with precision above 38 are rejected before publishing because
this crate does not yet have a lossless Iceberg representation for them.
