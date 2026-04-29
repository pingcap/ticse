# OPUS: release all-table TPCC300 validation under 32 GiB virtual-memory cap

## Intent

Determine whether the previous release all-table TPCC300 run failed only because of the 16 GiB virtual-memory cap, and whether the same current code completes within the 15-minute target under 32 GiB.

Inputs and limits:

- Real packed backup through S3/MinIO only: `s3://juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`
- Playground: `Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report`
- Publish shape: byte ranges per shard `8`, scan concurrency `5`, write concurrency `5`
- CPU cap: `taskset -c 0-9`
- Virtual-memory cap: `ulimit -v 33554432`
- Shell timeout: `timeout 16m`
- Release profile

## Command

```bash
timeout 16m bash -lc 'ulimit -v 33554432; export PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5 CARGO_BUILD_JOBS=10; time -p taskset -c 0-9 cargo test --release -p packed_to_iceberg --features testexport Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report -- --ignored --nocapture --test-threads=1'
```

Raw log: `/tmp/packed_to_iceberg_all_tpcc300_release_32g_20260429T151843Z.log`.

Command-harness note: `/usr/bin/time` is not installed in this environment, and an env-prefixed `time -p ...` form was parsed as an external command. Those two attempts failed before starting Cargo. The command above is the real validation run.

## Result

Pass.

```text
Finished `release` profile [optimized] target(s) in 0.76s
Playground tpcc300 all-table parquet export: exported_tables=9 target_tables=9 rows=149819627 parquet_files=347 parquet_bytes=16820071987 elapsed_seconds=87.919 budget_seconds=900 budget_met=true slowest_table=test.stock slowest_seconds=32.679 warehouse_root=tmp/packed-to-iceberg-playground/all-tpcc/2/b9c3e234-7e96-40e3-be06-6efc4388690a
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 51 filtered out; finished in 88.31s
real 89.21
user 375.68
sys 139.61
WALL_CLOCK_SECONDS=89
COMMAND_EXIT=0
```

No `memory allocation`, `OOM`, or `Killed` symptoms appeared in the raw log.

## Table summary

| table | shards | rows | parquet files | parquet bytes | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.district` | 1 | 3,000 | 8 | 281,951 | 0.023 | 0.019 | 0.016 | 0.025 |
| `test.item` | 1 | 100,000 | 1 | 7,540,830 | 1.555 | 1.440 | 0.085 | 0.021 |
| `test.customer` | 4 | 9,000,000 | 29 | 4,467,201,176 | 14.114 | 44.986 | 38.477 | 19.637 |
| `test.history` | 1 | 9,000,000 | 19 | 195,480,081 | 3.817 | 11.717 | 5.184 | 0.536 |
| `test.orders` | 1 | 9,000,000 | 19 | 25,540,610 | 3.436 | 10.108 | 2.076 | 0.116 |
| `test.new_order` | 1 | 2,700,000 | 9 | 434,415 | 0.600 | 1.842 | 0.189 | 0.026 |
| `test.warehouse` | 1 | 300 | 1 | 29,763 | 0.016 | 0.002 | 0.002 | 0.003 |
| `test.stock` | 7 | 30,000,000 | 74 | 9,182,249,527 | 32.679 | 103.390 | 100.590 | 35.540 |
| `test.order_line` | 3 | 90,016,327 | 187 | 2,941,313,634 | 29.537 | 128.037 | 68.141 | 17.508 |

## Bottlenecks

Elapsed-time bottlenecks were:

1. `test.stock`: 32.679 s, with the largest Parquet output volume (9.18 GB) and high scan/decode plus encode sums.
2. `test.order_line`: 29.537 s, with the largest row count (90.0 M) and highest scan/decode sum.
3. `test.customer`: 14.114 s, the table that hit the 16 GiB allocation failure previously.

All tables reported `scan_workers=5 write_workers=5` and the expected `ranges_per_shard=8` shape.

## Comparison to previous 16 GiB run

The previous release all-table validation under `ulimit -v 16777216` failed before timeout with:

```text
memory allocation of 414 bytes failed
signal: 6, SIGABRT
WALL_CLOCK_SECONDS=473
COMMAND_EXIT=101
```

It aborted during `test.customer`, before `stock` and `order_line`, and therefore produced no all-table summary.

With the same current code and publish shape, raising only the virtual-memory cap to 32 GiB allowed the full real MinIO/S3 all-table run to complete successfully in 89 seconds wall time, well under the 900 second target.

## Budget verdict

Pass under 10 CPU cores and 32 GiB virtual memory. This validation supports that the prior all-table release run failed because of the 16 GiB virtual-memory cap, not because the current release path exceeds the 15-minute budget when allowed 32 GiB.

## Changes

No code was changed. This OPUS file is the only repository change from the validation round.
