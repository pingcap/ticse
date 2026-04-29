# OPUS: order_line byte-split publish with 8 ranges per shard

## Intent

This loop is measurement-only. The prior loop proved that playground-only `Byte-Split Publish` can publish real TPCC300 `order_line` with `4` no-prepass ranges per shard in `1107.009s`. The next smallest useful question is whether finer no-prepass ranges reduce the remaining tail enough to matter under the same 4-core / 16 GiB cap.

The chosen experiment therefore keeps the publish mode opt-in and changes only the playground input:

```text
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8
```

No Rust code was changed. The caller-visible value of this loop is a real timing point for deciding whether byte split tuning should continue, rather than guessing from key arithmetic.

## Playground teaching story

Let us publish only `test.order_line` from the real TPCC300 packed backup, using twice as many byte ranges as the previous run:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

The plan still has near-zero setup cost, and all three shards start promptly:

```text
Playground byte_split_publish_plan table=test.order_line ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000074
Playground live_chunk table=test.order_line elapsed_seconds=23.961 part=0 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=16.728 parquet_encode_seconds=7.188 dfs_write_seconds=0.042
Playground live_chunk table=test.order_line elapsed_seconds=24.376 part=1 shard=1 rows=500000 parquet_bytes=16339503 scan_decode_seconds=17.056 parquet_encode_seconds=7.276 dfs_write_seconds=0.041
Playground live_chunk table=test.order_line elapsed_seconds=24.496 part=2 shard=2 rows=500000 parquet_bytes=16338571 scan_decode_seconds=17.136 parquet_encode_seconds=7.316 dfs_write_seconds=0.042
```

Compact result:

```text
Playground table=test.order_line shards=3 parquet_files=187 rows=90016327 parquet_bytes=2941313634 max_file_rows=500000 max_file_bytes=16350754 elapsed_seconds=1109.501 timing_chunks=187 scan_decode_seconds_sum=3100.802 parquet_encode_seconds_sum=1020.837 dfs_write_seconds_sum=7.394 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/8fd331e4-5e65-4d3c-bd6b-f7e1f02dfb24/test/order_line/metadata/00000-c381bfb8-47d1-4962-b392-70a34b12fa36.metadata.json
Playground byte_split_publish table=test.order_line split_ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000074 publish_plus_setup_seconds=1109.501

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 1109.96s
```

A small tail view explains the outcome:

```text
shard 0: chunks=68 rows=32391148 first_chunk_s=23.961 last_chunk_s=1109.451
shard 1: chunks=64 rows=30996196 first_chunk_s=24.376 last_chunk_s=1074.586
shard 2: chunks=55 rows=26628983 first_chunk_s=24.496 last_chunk_s=929.209
```

The finer split does not leave shard 2 busy near the end. The last `180s` are mostly shards 0 and 1, and the final `35s` are shard 0 alone. Thus `8` ranges per shard did not cure the table tail.

## Measurement table

| mode | setup / plan s | total s | ranges | files | rows | scan/decode sum s | encode sum s | note |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| shard-aligned default | 0.000 | 1119.053 | n/a | 181 | 90,016,327 | 3124.987 | 1115.533 | prior baseline |
| byte-split publish, 4 ranges/shard | 0.000054 | 1107.009 | 12 | 186 | 90,016,327 | 3112.818 | 1077.658 | prior best no-prepass run |
| byte-split publish, 8 ranges/shard | 0.000074 | 1109.501 | 24 | 187 | 90,016,327 | 3100.802 | 1020.837 | this loop |

The `8`-range run lowers summed scan/decode and encode time, but wall-clock time is `2.492s` slower than `4` ranges/shard. Under this workload, simply making the byte ranges finer is not yet the lever that gets `order_line` under the 15-minute whole-playground budget.

## Hardening decision

No regular test was added. This loop records a performance measurement, not a new behavior. A synthetic unit case for `8` ranges would mostly prove invented byte bounds and would be a tautological fixture test. The existing ignored real playground remains the correct validation seam for this data point because it exercises real `PackedExportContext` publish, real MinIO reads/writes, and Iceberg metadata readback.

Do not make byte-split publish default from this result. `8` ranges per shard is not better than the existing `4`-range measurement, and both remain above 15 minutes for this single table.

## Validation

The validation was the capped selected-table command shown above. It used:

- `taskset -c 0-3` for the 4-core cap.
- `ulimit -v 16777216` for the 16 GiB virtual-memory cap.
- real TPCC300 `order_line` from `juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`.
- real playground publish through `PackedExportContext`.

It wrote `187` Parquet data files plus Iceberg metadata/manifest objects, loaded the published table facts back, and counted all `90,016,327` rows.

Format and clippy were skipped because no Rust files changed.

## Boundary review

- Default publish remains shard-aligned.
- Byte-split publish remains playground-only and opt-in by env var.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not cloned and was not wrapped in `Arc`.
- No DFS, scanner, context I/O handle, or object writer type became a production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts only.
- No new dependencies were added.

## Obvious next delegated loop

Yes. Since `8` ranges per shard did not beat `4`, the next smallest useful loop is not another blind range-count increase. The more valuable byte-split step is to inspect or measure tail scheduling from the existing timing report, or to run an all-table byte-split budget measurement with the current best `4` ranges/shard if a global budget view is preferred.
