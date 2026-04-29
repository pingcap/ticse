# OPUS: order_line 7x3 worker split measurement

## Intent

This loop takes exactly one selected-table worker-split measurement for the remaining TPCC300 budget gate: keep byte-split publish at eight ranges per shard, keep the real selected-table playground under ten CPU cores and 16 GiB virtual memory, and move `test.order_line` from the prior scan-heavy 8 scan / 2 write shape to 7 scan / 3 write.

The reason to try this point is narrow. The 8x2 run made a large wall-clock gain over the all-table 5x5 `order_line` slice, but it also left only two workers for Parquet encode plus DFS write. This 7x3 run asks whether giving one worker back to the write side improves the same real export without making any byte-split or concurrency setting default.

No production behavior changes are needed for this question. The value of the loop is the capped real measurement of one caller-visible playground configuration.

## Playground teaching story

Let us ask the real `test.order_line` selected-table playground to publish with eight byte ranges per shard and a 7 scan / 3 write worker split:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=7 \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=3 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

The playground confirms that the selected table used exactly the requested non-default knobs:

```text
Playground publish_concurrency table=test.order_line scan_workers=7 write_workers=3 max_workers_per_stage=10
Playground byte_split_publish_plan table=test.order_line ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000070
Playground publish_concurrency_result table=test.order_line scan_workers=7 write_workers=3
```

The compact result is:

```text
Playground table=test.order_line shards=3 parquet_files=187 rows=90016327 parquet_bytes=2941313634 max_file_rows=500000 max_file_bytes=16350754 elapsed_seconds=512.055 timing_chunks=187 scan_decode_seconds_sum=2876.019 parquet_encode_seconds_sum=866.851 dfs_write_seconds_sum=7.648 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/30cce3ca-b56c-487d-8a1d-76789432e5f4/test/order_line/metadata/00000-10727dc5-a01c-4e66-b1bd-01b07943bb86.metadata.json
Playground byte_split_publish table=test.order_line split_ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000070 publish_plus_setup_seconds=512.055

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 512.53s
```

Compared with the prior 8x2 selected-table run (`468.911s`), this 7x3 run is `43.144s` slower. Compared with the previous all-table 5x5 `order_line` slice (`641.884s`), it still saves `129.829s`, but it does not beat the scan-heavy split.

The stage sums explain the result. Total scan/decode work stayed nearly fixed (`2876.019s` here, `2887.762s` in 8x2), and total encode work also stayed nearly fixed (`866.851s` here, `866.020s` in 8x2). The extra write worker therefore did not expose a write-side bottleneck; the lost scan worker reduced overlap on the dominant stage.

Sequential all-table export is still above the 900 second target under this substitution. The previous eight non-`order_line` tables took about `653.969s`; adding this `512.055s` selected-table result projects `1166.024s`, about `266.024s` over budget.

## Validation

The command above used:

- CPU cap: `taskset -c 0-9`
- virtual memory cap: `ulimit -v 16777216`
- selected table: `PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line`
- byte-split publish: `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8`
- publish workers: `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY=7` and `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY=3`

The ignored playground returned process status `0` and `test result: ok`. It exported `90,016,327` rows into `187` Parquet files in `512.055s`.

No Rust files changed in this loop, so `make format` and `make clippy` were skipped.

## Hardening decision

No behavior was hardened into regular tests. This loop is a resource-capped performance measurement of an opt-in playground worker split. A normal unit test would either freeze machine-dependent timing or only assert that environment variables were reflected back. The ignored real playground remains the correct verification seam because it exercises `PackedExportContext`, snapshot scanning, byte-split scheduling, Parquet encoding, DFS publication, and Iceberg metadata/manifest writeback.

## Boundary review

- Byte-split publish remains playground-only and opt-in.
- The 7 scan / 3 write worker split remains playground-only and opt-in.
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

Yes. The 7x3 result makes another nearby worker-split point less attractive: giving a worker back to write/encode was slower than 8x2, while 9x1 would likely make the fixed encode work serial enough to dominate. The next smallest useful loop is therefore a table-level overlap measurement, so the exporter can test whether other TPCC tables can make progress while `order_line` spends most of its wall time in scan/decode.
