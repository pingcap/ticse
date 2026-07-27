# `packed_to_iceberg` Maintainer Guide

## Async runtime boundary

All async APIs in this crate assume the caller is already executing inside a Tokio runtime. Do not add `tokio::runtime::Handle::try_current()` branches or call `Dfs::get_runtime().block_on(...)` from inside async functions as a fallback for non-Tokio callers. When both async and sync variants are available, call only the async variant from this crate.

## TiDB data handling boundary

Unless explicitly requested and this guide is updated in the same change, TiDB table data may only be handled through types and executors directly provided by `tidb_query_*` crates. Directly interpreting TiDB Raw KV data inside this crate is not allowed.

## Coprocessor to Arrow boundary

`data::to_arrow::ToArrow<E>` is the internal terminal adapter for a `BatchExecutor`. It does not implement `BatchExecutor`. It pulls decoded column batches, applies `logical_rows`, and emits Arrow record batches while carrying executor statistics and Arrow memory reservations to the scan pipeline. Keep this path pull-based; do not reintroduce decoder visitors or scan callbacks.

The executor's output `FieldType` schema is authoritative for interpreting decoded vectors. `ToArrow` snapshots that schema when it is constructed and verifies that its column count, Iceberg primitive types, and nullability are compatible with the target `Schemas`.

## Type mapping maintenance

After schema conversion, full visible TiDB/TiPB scan columns, projected export columns, Iceberg schema, Arrow schema, and Arrow value codecs must live in the read-only, internally consistent `Schemas`. Do not trim the TableScan schema for export column filtering; keep the full visible table shape for coprocessor scanning and apply export filtering through a coprocessor Projection executor. Do not add extra schema consistency checks unless explicitly requested and this guide is updated in the same change.

The authoritative TiDB-to-Iceberg type mapping table lives in `src/type_codec.rs`. Mapping changes must update the module-level documentation in `src/type_codec.rs` in the same change. Iceberg-to-Arrow schema mapping is provided by arrow-rs, while conversion to concrete Arrow value types is maintained by this crate's `type_codec::arrow` module.

## Playgrounds

NEVER consider compatibility for calls in `playgrounds.rs`!
