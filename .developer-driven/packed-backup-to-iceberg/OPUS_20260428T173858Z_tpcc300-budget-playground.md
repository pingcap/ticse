# OPUS: TPCC300 budget playground and shard-streaming publish

## Intent

The new target asks for a playground path that can try the real `tpcc300` packed backup and ask a plain question:

> Can the export library write every TPCC business table to Parquet within 15 minutes, while the process is held to 4 CPU cores and 16 GiB of memory?

This loop makes that question executable. It also changes the production publish path so a table is no longer fully gathered into all shard batches before the first Parquet file is written.

The caller-facing spell remains the old library seam:

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, "tmp/warehouse-root")
    .await?;
```

No caller receives a new object-store handle, no caller passes a scanner, and `PackedExportContext` remains the sole public type that performs real I/O.

## Shard-streaming publish

Formerly `PackedExportContext::publish_initial_table` did this shape of work:

```rust
let batches = ctx.build_iceberg_table_batches_by_shard(table).await?;
ctx.publish_initial_table_batches(&batches, table_object_key).await?;
```

That was correct for small examples, yet ill-suited to a real TPCC table: every shard batch for the table lived in memory at once.

Now the publish path first creates an empty, schema-only fresh-id batch. It then walks the table row range shard by shard:

```rust
let schema_batch = table
    .build_iceberg_table_batch(table.empty_export_columns()?)?
    .with_fresh_field_ids()?;

for shard_range in ctx.shard_scan_ranges(&table_range) {
    let columns = ctx.scan_table_columns_in_range(table, &shard_range).await?;
    if columns_is_not_empty {
        let batch = table
            .build_iceberg_table_batch(columns)?
            .with_fresh_field_ids()?;
        write_one_parquet_data_file(batch).await?;
    }
}
```

Only Iceberg data-file descriptors are retained for the later manifest and metadata writes. Thus the memory law is now “one shard batch plus one Parquet payload”, not “all shard batches in the table”. This is the new **Shard-Streaming Publish** term in `TERMS.md`.

The in-memory batch API remains available through `publish_initial_table_batches`; this loop changes the packed-snapshot publish path, not the pure in-memory seam.

## Runtime boundary found by the playground

The first real playground attempt taught a boundary rule. S3 writes need the DFS Tokio runtime, but `SnapshotKvScanner` may synchronously materialize a shard by calling that same runtime. Calling scanner materialization while already inside the runtime caused the usual Tokio failure: a runtime cannot be started from inside itself.

The scan side now crosses that boundary deliberately:

```rust
if tokio::runtime::Handle::try_current().is_ok() {
    std::thread::Builder::new()
        .name("packed-export-scan".to_owned())
        .spawn_wrapper(move || scan_table_columns_sync(scanner, table, range))?;
}
```

A scan worker is only used when the current thread is already inside a Tokio runtime. Outside a runtime, the scan remains direct. This keeps the public async shape intact while preventing scanner materialization from nesting a runtime on the same thread.

## Playground teaching run

The playground is an ignored real-data test:

```text
Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report
```

It loads the real packed meta object:

```text
s3://juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta
```

It discovers the nine TPCC business tables, publishes them under a unique MinIO object-key root, and prints one line per table with rows, shard count, Parquet file count, Parquet bytes, elapsed seconds, and metadata location.

The budgeted validation command constrained the process before the Rust test binary began:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report \
  -- --ignored --nocapture --test-threads=1
```

The corrected playground no longer crashes after proving the target impossible. It stops when observed average table time makes the remaining tables unable to fit in the 900 second budget, then prints the budget proof.

A representative corrected output is:

```text
Playground table=test.district shards=1 parquet_files=1 rows=3000 parquet_bytes=251965 elapsed_seconds=0.187 metadata=s3://juncen-native-br/tmp/...
Playground table=test.item shards=1 parquet_files=1 rows=100000 parquet_bytes=7540830 elapsed_seconds=2.908 metadata=s3://juncen-native-br/tmp/...
Playground table=test.customer shards=4 parquet_files=4 rows=9000000 parquet_bytes=4450263811 elapsed_seconds=863.579 metadata=s3://juncen-native-br/tmp/...
Playground budget proof: exported_tables=3 remaining_tables=6 elapsed_seconds=867.133 budget_seconds=900 slowest_table=test.customer
Playground tpcc300 all-table parquet export: exported_tables=3 target_tables=9 rows=9103000 parquet_files=6 parquet_bytes=4458056606 elapsed_seconds=867.133 budget_seconds=900 budget_met=false slowest_table=test.customer slowest_seconds=863.579 warehouse_root=tmp/packed-to-iceberg-playground/all-tpcc/2/b1d37d2e-8602-461f-80c4-94f95867c1d1
```

This is not yet the desired performance result. It is, however, a real-data measuring path: under 4 cores and a 16 GiB virtual-memory cap, the playground can export the early tables and prove that `customer` alone consumes nearly the whole budget.

## What remains visible from the playground

The bottleneck is no longer hidden behind synthetic data. The report shows:

- `test.customer` emits four shard-aligned Parquet files;
- those files carry 9,000,000 rows and about 4.45 GB of Parquet payload;
- that one table takes about 864 seconds in the current sequential path;
- six TPCC tables remain unexported when the 15 minute budget is already mathematically lost.

The likely next pressure points are therefore row-chunking within large shards, parallel shard/table execution within the 4-core budget, and avoiding giant single-shard Parquet payloads. This loop does not implement those; it makes them measurable.

## Hardened behavior

No regular hardened test was added. The new test is explicitly a real MinIO `Playground` test and remains ignored by default.

This is deliberate:

- it is not a stable unit invariant;
- it writes large real Parquet objects;
- its main value is to teach and measure the live TPCC300 export path.

Existing non-ignored publish tests continue to cover the library seams for small in-memory and in-process snapshot cases.

## Boundary review

`PackedExportContext` is still the only public type doing scan and object-store writes. The new helpers are private to the crate modules. `IcebergColumnBatch`, metadata builders, and Parquet encoders still perform memory conversion only.

The caller ergonomics stay narrow: a caller still resolves a table, chooses one warehouse/object-key root, and calls `publish_initial_table_under`. The playground itself uses that same method rather than a privileged test-only write path.

The scan worker is intentionally hidden. It exists to respect the runtime boundary between synchronous snapshot materialization and async DFS writes; it does not leak a thread handle or runtime choice into the public API.

## Validation

Formatting completed. Workspace clippy completed with only existing unrelated chrono deprecation warnings in other crates.

The real TPCC300 playground was executed under `taskset -c 0-3` and `ulimit -v 16777216`. It passed as a budget report, with `budget_met=false` and `test.customer` identified as the slowest exported table.
