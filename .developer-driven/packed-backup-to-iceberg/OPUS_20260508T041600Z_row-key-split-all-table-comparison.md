# OPUS: row-key split all-table comparison

## Experiment

Goal: compare row-key split publish against the current no-prepass byte-split publish for the real TPCC300 packed-backup export, keeping the worker and memory shape fixed: release build, 10 CPU cores, 16 GiB virtual memory, scan/write `5/5`, and `max_file_rows=200000`.

The run used the real packed backup through the S3/MinIO path only:

```text
s3://juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta
```

## Command

```bash
timeout 16m bash -lc 'ulimit -v 16777216; unset PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD PACKED_TO_ICEBERG_PLAYGROUND_REUSE_SPLIT_PLAN_TARGET_ROWS; export PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SPLIT_TARGET_ROWS=200000 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS=200000 CARGO_BUILD_JOBS=10; SECONDS=0; taskset -c 0-9 cargo test --release -p packed_to_iceberg --features testexport Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report -- --ignored --nocapture --test-threads=1; status=$?; echo WALL_CLOCK_SECONDS=$SECONDS; echo COMMAND_EXIT=$status; exit $status'
```

Raw log:

```text
/tmp/packed_to_iceberg_all_tpcc300_release_16g_row_key_split_200k_20260508T040523Z.log
```

## Result

The row-key split all-table run passed inside the playground budget and did exercise `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SPLIT_TARGET_ROWS=200000` without the byte-split env var.

```text
Playground tpcc300 all-table parquet export: exported_tables=9 target_tables=9 rows=149819627 parquet_files=760 parquet_bytes=17048269840 elapsed_seconds=210.630 budget_seconds=900 budget_met=true slowest_table=test.order_line slowest_seconds=113.669 rss_kib=1652332 hwm_kib=9332892 vmsize_kib=14262392 vmpeak_kib=14262392 warehouse_root=tmp/packed-to-iceberg-playground/all-tpcc/2/53aff996-c890-4519-90db-9b3a93d42da2
WALL_CLOCK_SECONDS=515
COMMAND_EXIT=0
```

## Apples-to-apples comparison

Baseline from the previous all-table byte-split run:

```text
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS=200000
```

| mode | all-table elapsed | budget | files | VmPeak KiB | HWM KiB | slowest table |
| --- | ---: | --- | ---: | ---: | ---: | --- |
| byte split, 8 ranges/shard | 88.352s | pass | 812 | 14,386,420 | 9,037,976 | `test.stock` 34.901s |
| row-key split, 200k rows/range | 210.630s | pass | 760 | 14,262,392 | 9,332,892 | `test.order_line` 113.669s |

Row-key split was `122.278s` slower overall, about `2.38x` the byte-split elapsed time. Its total split-planning time across tables was `28.102s`; even subtracting that planning cost leaves about `180.323s`, still `91.971s` slower than the byte-split all-table elapsed.

Heavy-table details:

| table | byte elapsed | row-key elapsed | row-key planning | row-key elapsed minus planning | byte split ranges | row-key ranges | byte files | row-key files |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.stock` | 34.901s | 63.462s | 8.594s | 54.868s | 56 | 154 | 173 | 154 |
| `test.order_line` | 28.588s | 113.669s | 10.039s | 103.630s | 24 | 451 | 461 | 451 |
| `test.customer` | 13.740s | 20.890s | 3.792s | 17.098s | 32 | 48 | 57 | 48 |

## Recommendation

Do not replace the current byte-split publish with row-key split for this TPCC300 all-table shape. Row-key split passed and used slightly less virtual memory, but it was much slower under the same 10-core/16-GiB/5x5/200k-row cap. The current no-prepass byte split remains the better publish mode for this workload.
