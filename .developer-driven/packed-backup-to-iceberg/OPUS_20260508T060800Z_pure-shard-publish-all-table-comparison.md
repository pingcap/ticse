# OPUS: pure shard-level publish all-table TPCC300 comparison

## Experiment

Purpose: measure pure shard-level publish concurrency for the real TPCC300 all-business-table export, with no byte split and no row-key split.

Command run:

```bash
timeout 16m bash -lc 'ulimit -v 16777216; unset PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SPLIT_TARGET_ROWS PACKED_TO_ICEBERG_PLAYGROUND_REUSE_SPLIT_PLAN_TARGET_ROWS; export PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=5 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=5 PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS=200000 CARGO_BUILD_JOBS=10; SECONDS=0; taskset -c 0-9 cargo test --release -p packed_to_iceberg --features testexport Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report -- --ignored --nocapture --test-threads=1; status=$?; echo WALL_CLOCK_SECONDS=$SECONDS; echo COMMAND_EXIT=$status; exit $status'
```

Local log: `/tmp/pure_shard_level_publish_20260508T060608Z.log`.

## Result

Status: PASS.

Harness summary:

```text
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 52 filtered out; finished in 104.00s
WALL_CLOCK_SECONDS=105
COMMAND_EXIT=0
```

All-table summary:

```text
exported_tables=9 target_tables=9 rows=149819627 parquet_files=760 parquet_bytes=17048269840 elapsed_seconds=103.609 budget_seconds=900 budget_met=true slowest_table=test.order_line slowest_seconds=38.850 rss_kib=1856740 hwm_kib=8246364 vmsize_kib=14153460 vmpeak_kib=14153460
```

## Per-table summary

| table | shards | rows | files | elapsed s | parquet bytes | rss KiB | hwm KiB | vmpeak KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| test.district | 1 | 3,000 | 1 | 0.025 | 251,965 | 1,335,700 | 1,335,700 | 1,683,540 |
| test.item | 1 | 100,000 | 1 | 0.586 | 7,540,830 | 1,306,108 | 2,404,940 | 3,228,756 |
| test.customer | 4 | 9,000,000 | 48 | 12.196 | 4,478,938,052 | 2,880,624 | 8,246,364 | 12,718,804 |
| test.history | 1 | 9,000,000 | 45 | 8.711 | 198,067,557 | 1,169,644 | 8,246,364 | 12,718,804 |
| test.orders | 1 | 9,000,000 | 45 | 8.353 | 26,208,370 | 726,224 | 8,246,364 | 12,739,284 |
| test.new_order | 1 | 2,700,000 | 14 | 1.302 | 451,022 | 532,816 | 8,246,364 | 12,739,284 |
| test.warehouse | 1 | 300 | 1 | 0.013 | 29,763 | 1,629,904 | 8,246,364 | 12,739,284 |
| test.stock | 7 | 30,000,000 | 154 | 31.406 | 9,276,245,091 | 2,201,832 | 8,246,364 | 13,971,156 |
| test.order_line | 3 | 90,016,327 | 451 | 38.850 | 3,060,537,190 | 1,856,740 | 8,246,364 | 14,153,460 |

## Comparison

| shape | elapsed s | files | VmPeak KiB | relative to pure shard-only |
|---|---:|---:|---:|---|
| byte split 8 ranges/shard baseline | 88.352 | 812 | 14,386,420 | 15.257s faster; pure shard-only is 17.3% slower |
| pure shard-level, no byte/row-key split | 103.609 | 760 | 14,153,460 | measured run |
| row-key split 200k | 210.630 | 760 | 14,262,392 | 107.021s slower; pure shard-only is 50.8% faster |

Memory deltas:

- Pure shard-only VmPeak is 232,960 KiB lower than byte split 8/shard.
- Pure shard-only VmPeak is 108,932 KiB lower than row-key split 200k.

## Recommendation

Pure shard-level publish passes comfortably under the 16 GiB virtual memory cap and is much faster than row-key split 200k, but it does not beat the byte split 8 ranges/shard baseline. Keep byte split 8/shard as the current best throughput shape for this all-table 10 CPU / 16 GiB / 5x5 / max-file-rows=200000 profile; use pure shard-only as a simpler fallback when avoiding intra-shard splitting is preferred over peak elapsed time.
