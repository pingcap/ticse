# OPUS: remove experimental split publish paths

## Loop target

Keep one simple publish shape for `components/packed_to_iceberg`: shard-aligned scan tasks, row-chunked Parquet files, bounded scan/write queues, and the playground `max_file_rows` memory cap.

The deleted shapes were experimental only:

- row-key split planning and supplied-plan publish APIs;
- playground byte-range planning and publish env knobs;
- split-specific reports, tests, and glossary terms.

## Interface after the deletion

A caller publishes a resolved table through the context as before:

```rust
ctx.publish_initial_table_under(&table, warehouse_root).await?;
```

The context no longer has a second public planning surface. There is no split plan to derive, cache, validate, or supply back into publish. `last_publish_report()` now reports only row-chunk data-file timings; memory remains bounded by row chunks and the write queue.

The real playground keeps these knobs:

```text
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS=200000
```

## Validation story

Let us publish all TPCC300 business tables with no split knobs. The retained path still finishes well inside the 15 minute / 16 GiB / 10 core budget:

```text
exported_tables=9 target_tables=9 rows=149819627 parquet_files=760 parquet_bytes=17048269840 elapsed_seconds=106.396 budget_seconds=900 budget_met=true slowest_table=test.order_line slowest_seconds=40.772 rss_kib=1634656 hwm_kib=8499788 vmsize_kib=13920816 vmpeak_kib=13920816
```

The targeted publish tests keep the two essential local behaviors:

```text
playground_publish_initial_iceberg_table_to_s3_dfs ... ok
playground_publish_max_file_rows_caps_snapshot_chunks ... ok
```

`make format` and `make clippy` also pass for the Rust change; clippy still prints pre-existing workspace deprecation warnings outside `packed_to_iceberg`, but no new warning is emitted by this crate.

## Test decision

No new tests were added. The removed tests only covered deleted row-key split and byte-range behavior, so keeping them would make the repository preserve an interface the caller no longer wants.
