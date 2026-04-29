# OPUS: order_line 8x2 worker split measurement

## Intent

This loop takes the smallest worker-split tuning step for the remaining TPCC300 budget gate: keep byte-split publish at eight ranges per shard, keep the real selected-table playground under ten CPU cores and 16 GiB virtual memory, and move `test.order_line` from the balanced 5 scan / 5 write shape to a scan-heavy 8 scan / 2 write shape.

The choice follows the prior all-table report. In that run, `test.order_line` spent `2868.136s` summed in scan/decode and `876.712s` summed in Parquet encode, while DFS write was only `7.900s`. The expensive stage was therefore about `3.27x` the encode stage. Under a ten-worker playground budget, `8 + 2` is the smallest concrete skew that tests whether more scan coverage helps without making any setting default.

No production behavior changes are needed for this question. The value of the loop is the capped real measurement of one caller-visible playground configuration.

## Playground teaching story

Let us ask the real `test.order_line` selected-table playground to publish with eight byte ranges per shard and an 8 scan / 2 write worker split:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=8 \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=2 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

The playground confirms that the selected table used exactly the requested non-default knobs:

```text
Playground publish_concurrency table=test.order_line scan_workers=8 write_workers=2 max_workers_per_stage=10
Playground byte_split_publish_plan table=test.order_line ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000070
Playground publish_concurrency_result table=test.order_line scan_workers=8 write_workers=2
```

The compact result is:

```text
Playground table=test.order_line shards=3 parquet_files=187 rows=90016327 parquet_bytes=2941313634 max_file_rows=500000 max_file_bytes=16350754 elapsed_seconds=468.911 timing_chunks=187 scan_decode_seconds_sum=2887.762 parquet_encode_seconds_sum=866.020 dfs_write_seconds_sum=7.357 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/9a5afd8c-dab3-4744-9c5e-29909dd14fa3/test/order_line/metadata/00000-6cbd62e9-59cc-46bf-acf9-b6d8f31afbb3.metadata.json
Playground byte_split_publish table=test.order_line split_ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000070 publish_plus_setup_seconds=468.911

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 469.41s
```

Compared with the previous all-table 5x5 `order_line` slice (`641.884s`), this 8x2 selected-table run saves about `172.973s` for the same row count, file count, byte-split count, and resource cap. It still does not make sequential all-table export meet the 900 second target: the previous eight non-`order_line` tables took about `653.969s`, so substituting `468.911s` for `order_line` would project about `1122.880s`, still about `222.880s` over budget without table-level overlap.

The stage sums also teach what the split changed. Total scan/decode work stayed essentially the same (`2887.762s` vs. `2868.136s`), and total encode work stayed essentially the same (`866.020s` vs. `876.712s`); the wall-clock improvement came from putting more of the fixed scan/decode work under concurrent scan workers.

## Validation

The command above ran with:

- CPU cap: `taskset -c 0-9`
- virtual memory cap: `ulimit -v 16777216`
- selected table: `PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line`
- byte-split publish: `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8`
- publish workers: `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=8` and `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=2`

The ignored playground returned process status `0` and `test result: ok`. It exported `90,016,327` rows into `187` Parquet files in `468.911s`.

No Rust files changed in this loop, so `make format` and `make clippy` were skipped.

## Hardening decision

No behavior was hardened into regular tests. This loop is a resource-capped performance measurement of an opt-in playground worker split. A normal unit test would either freeze machine-dependent timing or only assert that environment variables were echoed back. The ignored real playground remains the correct verification seam because it exercises `PackedExportContext`, snapshot scanning, byte-split scheduling, Parquet encoding, DFS publication, and Iceberg metadata/manifest writeback.

## Boundary review

- Byte-split publish remains playground-only and opt-in.
- The 8 scan / 2 write worker split remains playground-only and opt-in.
- No byte-split or concurrency setting was made default.
- No public API was added or changed.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- All functions remain as they were; this loop introduced no new function body.
- `TERMS.md` already defines TPCC Order Line Table, Byte-Split Publish, and Playground Publish Concurrency, so no glossary update was needed.

## Obvious next delegated loop

Yes. The result proves scan-heavy tuning helps but is still not enough for a sequential all-table 900 second budget. The next smallest useful loop is another single selected-table `order_line` worker-split measurement near the new balance point, such as 7 scan / 3 write, or a separate small loop that measures whether table-level overlap can use otherwise idle write capacity while `order_line` scans.
