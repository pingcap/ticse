# OPUS: orders common-handle byte split

## Intent

This loop asks the smallest caller-visible question left by the previous all-table run: can playground byte-split publish give `test.orders` more than one scan task without paying the row-key split prepass?

The value is direct. `test.orders` has 9,000,000 rows, but the prior byte-split publish plan gave it one range, so one scan task carried almost all wall time. If the planner can safely split the table row-key space from metadata alone, the existing bounded scan queue can use the ten-core budget instead of serializing this table.

## Playground teaching story

Let us first look at the real TPCC300 `orders` key shape through the existing byte-split probe:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=orders \
PACKED_TO_ICEBERG_PLAYGROUND_BYTE_RANGES_PER_SHARD=8 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_probe_real_tpcc300_selected_table_byte_splits \
  -- --ignored --nocapture --test-threads=1
```

Before the correction, the probe still saw a single full-table range:

```text
Playground byte_split_probe table=test.orders ranges=1 target_ranges_per_shard=8 rows=9000000 min_range_rows=9000000 max_range_rows=9000000 empty_ranges=0 max_to_avg=1.000 elapsed_seconds=19.288
Playground byte_split_range table=test.orders shard=0 split=0 rows=9000000 start_key=780000027480000000000000155f72 end_key=780000027480000000000000155f73
```

Those bounds are exactly the table row prefix and its lexicographic successor. The row-key planner therefore had no exposed first datum boundary to read. The schema, however, says `orders` is a common-handle table and its first primary-key column is a signed integer. In TiDB common-handle row keys, that means the row prefix is followed by `INT_FLAG` and an ordered i64 payload for the first primary-key datum.

The correction teaches the no-prepass byte-split planner one more safe shape:

```text
full table row prefix
  + common handle
  + first primary-key datum is signed integer
=> split inside INT_FLAG + ordered i64, using the first datum's low-byte positive window
```

This does not inspect visible rows and it does not change default publish. It only creates extra half-open key ranges for the playground byte-split path. Ranges still chain from the shard start to shard end, so rows cannot be skipped or duplicated.

After the correction, the same probe shows eight real ranges:

```text
Playground byte_split_probe table=test.orders ranges=8 target_ranges_per_shard=8 rows=9000000 min_range_rows=930000 max_range_rows=2310000 empty_ranges=0 max_to_avg=2.053 elapsed_seconds=9.168
Playground byte_split_range table=test.orders shard=0 split=0 rows=930000 start_key=780000027480000000000000155f72 end_key=780000027480000000000000155f72038000000000000020
Playground byte_split_range table=test.orders shard=0 split=1 rows=960000 start_key=780000027480000000000000155f72038000000000000020 end_key=780000027480000000000000155f72038000000000000040
Playground byte_split_range table=test.orders shard=0 split=2 rows=960000 start_key=780000027480000000000000155f72038000000000000040 end_key=780000027480000000000000155f72038000000000000060
Playground byte_split_range table=test.orders shard=0 split=3 rows=960000 start_key=780000027480000000000000155f72038000000000000060 end_key=780000027480000000000000155f72038000000000000080
Playground byte_split_range table=test.orders shard=0 split=4 rows=960000 start_key=780000027480000000000000155f72038000000000000080 end_key=780000027480000000000000155f720380000000000000a0
Playground byte_split_range table=test.orders shard=0 split=5 rows=960000 start_key=780000027480000000000000155f720380000000000000a0 end_key=780000027480000000000000155f720380000000000000c0
Playground byte_split_range table=test.orders shard=0 split=6 rows=960000 start_key=780000027480000000000000155f720380000000000000c0 end_key=780000027480000000000000155f720380000000000000e0
Playground byte_split_range table=test.orders shard=0 split=7 rows=2310000 start_key=780000027480000000000000155f720380000000000000e0 end_key=780000027480000000000000155f73
```

The last range is larger because the no-prepass window uses the first datum's low byte rather than counting warehouses. It is still much smaller than the old single 9,000,000-row scan task.

## Selected-table validation

The required selected-table publish command ran under ten cores and 16 GiB virtual memory:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=orders \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

Compact result:

```text
Playground byte_split_publish_plan table=test.orders ranges=8 ranges_per_shard=8 setup_elapsed_seconds=0.000049
Playground table=test.orders shards=1 parquet_files=19 rows=9000000 parquet_bytes=25540610 max_file_rows=500000 max_file_bytes=1417919 elapsed_seconds=108.578 timing_chunks=19 scan_decode_seconds_sum=228.796 parquet_encode_seconds_sum=38.464 dfs_write_seconds_sum=0.135 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/orders/2/4899242f-a890-4446-935e-21212b1c6ef2/test/orders/metadata/00000-137ab9d6-7508-42d6-98a8-3d2db0b60c89.metadata.json
Playground byte_split_publish table=test.orders split_ranges=8 ranges_per_shard=8 setup_elapsed_seconds=0.000049 publish_plus_setup_seconds=108.578

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 109.01s
```

Compared with the previous all-table observation for `orders` (`226.654s`, one split range), the selected-table wall time is now `108.578s` with eight split ranges. The scan/decode sum remains about the same amount of work, but the bounded scan queue can overlap it across split tasks.

## Hardening decision

One behavior was hardened into the existing ignored real TPCC byte-split probe: when `PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=orders` and `PACKED_TO_ICEBERG_PLAYGROUND_BYTE_RANGES_PER_SHARD=8`, the probe now asserts:

- exactly one shard;
- eight byte-split ranges;
- 9,000,000 visible rows total;
- no empty range;
- max-to-average range row ratio at most `2.1`.

This is not a synthetic unit test. It uses the real packed backup and the existing byte-split probe seam, so it validates the same row-key shape that blocked the playground budget. It is also not default production behavior, because byte-split publish remains opt-in and playground-only.

## Format and clippy

`make format` completed successfully.

`CARGO_BUILD_JOBS=10 make clippy` completed successfully. The command still prints the repository's existing chrono deprecation warnings outside this change, but it did not fail and did not report new `packed_to_iceberg` clippy diagnostics.

An extra stricter local experiment, `cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps -- -D warnings`, is not currently a valid gate for this workspace because pre-existing test code in `components/packed_to_iceberg/src/tests.rs:2399` trips `clippy::needless_range_loop` under `-D warnings`.

## Boundary review

- Byte-split publish remains playground-only and opt-in.
- Default publish remains unchanged.
- No public API was added or changed.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- The new row-key classification is crate-private and uses TiDB table metadata already available in memory.
- No dependency was added.
- The changed functions remain below the 100-line limit.

## Obvious next delegated loop

Yes. The next useful loop is to re-run the all-table TPCC300 budget playground with byte-split publish set to eight ranges per shard, because `orders` is no longer serialized behind one scan task and the next blocker should now be measured rather than guessed.
