# OPUS: order_line split publish at 10M target rows

## Intent

前篇已知 Row-Key Split Publish 可 opt-in，且 shard-interleaved task order 令三 shard 起步俱动；然 5M target rows 仍以 72.982s 先付 planning pass，total 迟于 default。今轮不改 production spell，只以真实 TPCC300 `order_line` 量 10M target rows。

Business value 在于：caller 若欲用 split publish，须知 target rows 加大是否能少开 planned ranges、少些 reopen / scheduling overhead，而不失四 core 下之 body parallelism。此问必须由真实 packed backup 回答，synthetic 小表不足为据。

## Playground teaching story

令同一 selected-table playground 只换一项：`PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SPLIT_TARGET_ROWS=10000000`。四 core 与十六 GiB virtual memory cap 如前：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SPLIT_TARGET_ROWS=10000000 \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

起首 live chunks 仍可见三 shard 俱出；10M 只改 planned range 粗细，不改 shard-interleaved scheduling：

```text
Playground live_chunk table=test.order_line elapsed_seconds=96.194 part=0 shard=1 rows=500000 parquet_bytes=16339503 scan_decode_seconds=16.203 parquet_encode_seconds=6.936 dfs_write_seconds=0.041
Playground live_chunk table=test.order_line elapsed_seconds=96.765 part=1 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=16.757 parquet_encode_seconds=6.952 dfs_write_seconds=0.040
Playground live_chunk table=test.order_line elapsed_seconds=96.897 part=2 shard=2 rows=500000 parquet_bytes=16338571 scan_decode_seconds=16.892 parquet_encode_seconds=6.951 dfs_write_seconds=0.040
```

总事实如下：

```text
Playground table=test.order_line shards=3 parquet_files=181 rows=90016327 parquet_bytes=2938423545 max_file_rows=500000 max_file_bytes=16350068 elapsed_seconds=1181.868 timing_chunks=181 scan_decode_seconds_sum=3096.825 parquet_encode_seconds_sum=1002.809 dfs_write_seconds_sum=7.237 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/d6f02cec-eea4-4b2c-876f-0ddec5c41117/test/order_line/metadata/00000-6e98af15-d3b4-4c5c-9fce-d70b19f37cb7.metadata.json
Playground split_publish table=test.order_line split_ranges=11 split_rows=90016327 split_target_rows=10000000 split_plan_elapsed_seconds=73.013

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 46 filtered out; finished in 1182.31s
```

由是 body time 为 `1181.868 - 73.013 = 1108.855s`。同前量并列：

| mode | target rows | split ranges | plan s | total s | total minus plan s | rows | files | scan/decode sum s | encode sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| shard-aligned default | n/a | n/a | 0.000 | 1119.053 | 1119.053 | 90,016,327 | 181 | 3124.987 | 1115.533 |
| split publish, shard-interleaved tasks | 5,000,000 | 20 | 72.982 | 1159.863 | 1086.881 | 90,016,327 | 181 | 3031.683 | 1026.556 |
| split publish, shard-interleaved tasks | 10,000,000 | 11 | 73.013 | 1181.868 | 1108.855 | 90,016,327 | 181 | 3096.825 | 1002.809 |

10M 使 planned ranges 自 20 降至 11，然 planning 并未省：planner 仍须扫真实 visible row keys 以计数，故约 73s 如旧。Body 较 5M 慢 `21.974s`，虽仍较 default body 快 `10.198s`，然加 planning 后，total 较 default 慢 `62.815s`，较 5M split 慢 `22.005s`。

故此 loop 之结论甚直：单纯调大 split target rows 不足以偿还 planning pass；10M 不宜取代 5M，更不可令 split publish 成 default。

## What changed

- No Rust production code changed.
- No public API changed.
- No `TERMS.md` entry was added; the existing Row-Key Split Plan / Row-Key Split Publish vocabulary already names this measurement.
- Added this OPUS measurement so later loops need not rerun 10M merely to learn its direction.

## Hardened behavior

No regular test was added. This loop measures a performance surface against a real MinIO packed backup. A unit test with invented row keys would mostly assert fixture arithmetic and would be a tautological fixture test; it would not prove the 73s planning cost or the 10M body slowdown seen here.

## Validation

The selected-table playground itself is the validation path. It exercised the real `PackedExportContext` publish flow, wrote Parquet data files plus Iceberg metadata to S3/MinIO, and read the produced metadata/manifest artifacts back before reporting success:

```text
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 46 filtered out; finished in 1182.31s
```

Since only this OPUS file changed, `make format` and `make clippy` were not required.

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped.
- No `Dfs`, scanner, context I/O handle, or object-store writer type became a production API parameter.
- Split plan and publish report remain in-memory observations derived by the context.
- Caller ergonomics are unchanged: default publish stays one call; split publish remains explicit opt-in via target rows.
- The real result says the experimental split path should stay experimental until planning cost, not target row tuning alone, is addressed.
