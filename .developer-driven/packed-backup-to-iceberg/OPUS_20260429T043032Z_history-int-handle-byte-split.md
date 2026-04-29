# OPUS: history int-handle byte split

## Intent

The previous ten-core all-table budget check found a new blocker: `test.history` exported in `208.283s` even though the machine had ten cores available. The reason was visible in the playground report: `history` has one shard and the existing byte-split publish plan produced only one scan range.

This loop keeps byte-split publish playground-only and non-default, but teaches that planner one more TiDB row-key shape: an int-handle table whose row key is

```text
table record prefix + ordered i64 handle
```

That is the shape used by TPCC `history`. Once the no-prepass planner can insert ordered positive int-handle boundaries after the table record prefix, the existing bounded scan queue receives several tasks instead of one.

## Shape of the change

The byte-split helper now receives a small in-memory row-key kind derived from `TableInfo`:

```rust
PackedExportRowKeyKind::from_table_info(&table.table_info)
```

- `CommonHandle` keeps the former `INT_FLAG + ordered i64` refinement.
- `IntHandle` reads or synthesizes split points directly after the table row-key prefix.
- If a one-shard int-handle table exposes only `[table_prefix, next_table_prefix)`, the planner uses a fixed positive handle window at one-million-handle cadence for the requested range count.

For `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8`, this creates split points near handles `1M, 2M, ... 7M`. The ranges still chain from the original shard start to the original shard end; no visible row keys are scanned to choose the split points.

## Playground teaching story

Let us first ask the real packed backup to count the byte ranges for `history`:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=history \
PACKED_TO_ICEBERG_PLAYGROUND_BYTE_RANGES_PER_SHARD=8 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_probe_real_tpcc300_selected_table_byte_splits \
  -- --ignored --nocapture --test-threads=1
```

The probe shows eight non-empty ranges over the single shard:

```text
Playground byte_split_probe table=test.history ranges=8 target_ranges_per_shard=8 rows=9000000 min_range_rows=994850 max_range_rows=2031145 empty_ranges=0 max_to_avg=1.805 elapsed_seconds=9.040
```

The printed keys make the row-key shape concrete. The table prefix ends in `...5f72`; the first split is `...5f72 80000000000f4240`, which is the ordered i64 payload for a positive handle boundary near one million:

```text
split=0 rows=994850 start_key=780000027480000000000000115f72 end_key=780000027480000000000000115f7280000000000f4240
split=7 rows=2031145 start_key=780000027480000000000000115f7280000000006acfc0 end_key=780000027480000000000000115f73
```

Now let the selected-table publish playground feed those ranges into the existing publish path:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=history \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

Compact result:

```text
Playground byte_split_publish_plan table=test.history ranges=8 ranges_per_shard=8 setup_elapsed_seconds=0.000043
Playground table=test.history shards=1 parquet_files=19 rows=9000000 parquet_bytes=195480081 max_file_rows=500000 max_file_bytes=10907482 elapsed_seconds=94.630 timing_chunks=19 scan_decode_seconds_sum=204.462 parquet_encode_seconds_sum=71.330 dfs_write_seconds_sum=0.504 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/history/2/84ad2ded-cc82-4665-8170-b102f6f45614/test/history/metadata/00000-9f8bc977-3008-47b3-94ee-3d6025ffb870.metadata.json
Playground byte_split_publish table=test.history split_ranges=8 ranges_per_shard=8 setup_elapsed_seconds=0.000043 publish_plus_setup_seconds=94.630

test result: ok. 1 passed; finished in 95.07s
```

Compared with the previous all-table run, `history` moved from one byte-split range and `208.283s` to eight byte-split ranges and `94.630s`. The scan/decode sum stayed about `204s`, which means the same work is now overlapping across scan workers instead of sitting behind one shard task.

## What changed

- Added crate-private `PackedExportRowKeyKind` to distinguish int-handle and common-handle row-key byte-split refinements from `TableInfo`.
- Extended the no-prepass byte-split planner to insert positive ordered int-handle split points for single-shard int-handle ranges like TPCC `history`.
- Kept the former common-handle integer split path for `order_line`-style keys.
- Updated the test-only byte-split publish path and byte-split probe to pass the row-key kind.
- Added real-data assertions for `history` with eight byte ranges: one shard, eight ranges, `9,000,000` rows, no empty range, and `max_to_avg <= 2.0`.
- Added `Int-Handle Positive Window Byte Split` to `TERMS.md`.

## Hardened behavior

The behavior is hardened in the existing ignored real MinIO byte-split probe, not in a synthetic unit test. That is the right level for this loop because the useful fact is the distribution of real `history` row IDs in the packed backup.

This hardening is not an addition-only synthetic case: removing the int-handle refinement would return `history` to one range and fail the real probe. It is not a happy-path single-point test because it checks range count, real row total, no empty range, and imbalance. It is not tautological because all row counts come from scanning the real packed snapshot.

## Validation

Correctness smoke:

```bash
cargo test -p packed_to_iceberg --features testexport \
  playground_plan_table_row_key_splits_from_snapshot -- --nocapture
```

Result: `1 passed`.

Real capped probe and real capped selected-table publish are shown above. Both used `taskset -c 0-9` and `ulimit -v 16777216`.

Formatting, lint, and size guard:

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
packed_to_iceberg function length guard: ok
```

`make clippy` completed and still printed existing workspace warnings outside `packed_to_iceberg`. The strict crate clippy command completed without warnings from `packed_to_iceberg`.

## Boundary review

- Byte-split publish remains playground-only and opt-in.
- Default publish remains unchanged.
- No public production API was added or changed.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- The new row-key kind is crate-private and derived from already-loaded `TableInfo`.
- No dependency was added.

## Obvious next delegated loop

Yes. Re-run the real all-business-table ten-core budget playground with `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8`. The smallest next question is whether the `history` improvement changes the all-table budget gate, and which remaining TPCC table becomes the slowest blocker.
