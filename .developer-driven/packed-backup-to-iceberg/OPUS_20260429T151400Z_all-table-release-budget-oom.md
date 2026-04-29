# OPUS: release all-table TPCC300 budget validation hits 16 GiB limit

## Intent

Run one real all-business-table TPCC300 packed-backup export in release mode, through MinIO/S3 only, under the intended caps:

- CPU: `taskset -c 0-9`
- virtual memory: `ulimit -v 16777216`
- wall guard: `timeout 16m`
- packed meta: `s3://juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`
- playground table set: `Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report`
- publish shape: byte split 8 ranges per shard, scan workers 5, write workers 5

## Command

```bash
timeout 16m bash -lc 'ulimit -v 16777216; PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5 CARGO_BUILD_JOBS=10 taskset -c 0-9 cargo test --release -p packed_to_iceberg --features testexport Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report -- --ignored --nocapture --test-threads=1'
```

Raw log: `/tmp/packed_to_iceberg_all_tpcc300_release_20260429T150531Z.log`.

## Result

The command failed before the 16 minute timeout:

```text
Finished `release` profile [optimized] target(s) in 5m 07s
memory allocation of 414 bytes failed
error: test failed ... (signal: 6, SIGABRT: process abort signal)
WALL_CLOCK_SECONDS=473
COMMAND_EXIT=101
```

This is not a 15-minute throughput miss; it is a memory-budget failure. The process aborted under the 16 GiB virtual-memory cap while publishing `test.customer`, before the all-table budget summary could be printed.

## Table facts observed before abort

| table | status | shards | rows | parquet files | parquet bytes | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.district` | completed | 1 | 3,000 | 8 | 281,951 | 0.027 | 0.006 | 0.009 | 0.064 |
| `test.item` | completed | 1 | 100,000 | 1 | 7,540,830 | 2.135 | 2.017 | 0.086 | 0.022 |
| `test.customer` | aborted in progress | 4 | at least 3,021,616 live-chunk rows | at least 10 live chunks | 1,499,934,191 live-chunk bytes | last live chunk at 8.415s table elapsed | 20.474 live-chunk sum | 15.699 live-chunk sum | 8.144 live-chunk sum |

Each table that started printed the expected playground-only worker cap, for example:

```text
Playground publish_concurrency table=test.customer scan_workers=5 write_workers=5 max_workers_per_stage=10
```

## Budget verdict

Fail. Current code did not complete the real TPCC300 all-business-table Parquet/Iceberg export under 10 CPU cores and 16 GiB virtual memory in release mode. Since the abort happened on `test.customer`, before `stock` and `order_line`, no all-table row/file/timing summary is available for this run.

## Next bottleneck

The immediate bottleneck is peak memory during release-mode `test.customer` publish with the 5 scan + 5 write worker shape. Throughput tuning for `stock` or `order_line` is blocked until the publish pipeline stays below 16 GiB for wide `customer` chunks.

## Changes

No code was changed. This OPUS file is the only repository change from the validation round.
