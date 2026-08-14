# `packed_to_iceberg` Maintainer Guide

## Async runtime boundary

All async APIs in this crate assume the caller is already executing inside a Tokio runtime. Do not add `tokio::runtime::Handle::try_current()` branches or call `Dfs::get_runtime().block_on(...)` from inside async functions as a fallback for non-Tokio callers. When both async and sync variants are available, call only the async variant from this crate.

## TiDB data handling boundary

Unless explicitly requested and this guide is updated in the same change, TiDB table data may only be handled through types and executors directly provided by `tidb_query_*` crates. Directly interpreting TiDB Raw KV data inside this crate is not allowed.

## Coprocessor to Arrow boundary

`data::to_arrow::ToArrow<E>` is the internal terminal adapter for a `BatchExecutor`. It does not implement `BatchExecutor`. It pulls decoded column batches, applies `logical_rows`, and emits Arrow record batches with executor statistics to the scan pipeline. Keep this path pull-based; do not reintroduce decoder visitors or scan callbacks.

## Pipeline flow control

`PackedExportContextConfig::concurrency` is the only pipeline concurrency control. One slot covers one shard's complete scan/decode, Arrow, Parquet encode, and object-write lifetime. The pipeline uses one task queue and one `JoinSet`; do not split scanning and writing into independently scheduled stages or buffer Arrow batches between them. Each task keeps its shard snapshot and executor open while it repeatedly pulls one bounded Arrow batch and awaits the official Iceberg writer before scanning the next batch.

`data` owns a private pull-based writer protocol. `Writer::open_shard` receives only source identity needed to create a shard writer, `ShardWriter` receives canonical Arrow batches, and its opaque `ShardOutput` reports only progress statistics through `statistics()`. The pipeline retains each opaque shard output and returns `Writer::Output` without inspecting publication details. Concrete writer protocol implementations and table publication events belong to `PackedExportContext`, which is the composition root and understands this export's public result; the generic pipeline must not reference the Iceberg sink or know descriptors, manifests, metadata files, or the shape of the final result.

The executor's output `FieldType` schema is authoritative for interpreting decoded vectors. `ToArrow` validates it once against `Schemas` using TiDB type metadata; it does not retain a second schema copy or compare Iceberg types.

## Type mapping maintenance

Full visible TiDB/TiPB scan columns, projected export columns, the canonical Arrow schema, and Arrow value codecs live in the read-only `Schemas`. Do not trim the TableScan schema for export column filtering; keep the full visible table shape for coprocessor scanning and apply export filtering through a coprocessor Projection executor.

The authoritative TiDB-to-Arrow mapping table lives in `src/type_codec.rs`. Mapping changes must update its module-level documentation. Each complete shard task carries its Arrow `RecordBatch` directly from scanning into Iceberg lowering; do not add a parallel column-plan or logical-type representation.

## Iceberg sink boundary

The internal `iceberg_sink` module owns sink-local field IDs, necessary Arrow lowering, Parquet encoding, iceberg-rust data writers and commits, the DFS-backed Iceberg `FileIO`, and object-location validation. Keep it separate from `data`: callers provide a canonical Arrow schema and batches plus the existing `Dfs` handle, while `ExportedShard` keeps `iceberg::spec::DataFile` descriptors private for consumption only by `IcebergTableWriter::publish`.

`IcebergShardWriter` lazily creates the data writer for the first non-empty batch. `IcebergTableWriter::publish` consumes all opaque shard outputs, commits one initial append only when data files exist, and defines the final public result. An empty export has table metadata but no synthetic Parquet file or append snapshot. The DFS adapter must not construct a second object-store client; its process-local storage types intentionally reject serde serialization, and unfinished multipart writes must abort.

## Playgrounds

NEVER consider compatibility for calls in `playgrounds.rs`!
