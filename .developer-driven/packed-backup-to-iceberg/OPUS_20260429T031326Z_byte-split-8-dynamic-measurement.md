# OPUS: byte-split 8-range retest after the dynamic scan queue

## Intent

The previous `8` ranges/shard `order_line` byte-split measurement was taken before scan workers could pull from a shared task queue. It could not answer the current tuning question: after the dynamic queue removed static worker pinning, does a finer byte split still help the real TPCC300 `order_line` publish?

This loop changes no code. It retests the same real selected-table publish with `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8`, under the same four-core and 16 GiB virtual-memory cap, and compares it with the new dynamic-queue `4` ranges/shard baseline.

## Playground teaching story

Let us ask the existing playground to publish only `test.order_line` from the real TPCC300 packed backup, but to split each shard into eight lexicographic byte ranges before feeding the dynamic scan task queue:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD=8 \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

The publish plan stayed a no-prepass byte split. It created `24` scan ranges across the three shards:

```text
Playground byte_split_publish_plan table=test.order_line ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000079
```

The first three completed chunks show the dynamic queue starting all shards immediately:

```text
Playground live_chunk table=test.order_line elapsed_seconds=24.924 part=0 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=18.151 parquet_encode_seconds=6.730 dfs_write_seconds=0.041
Playground live_chunk table=test.order_line elapsed_seconds=25.435 part=1 shard=1 rows=500000 parquet_bytes=16339503 scan_decode_seconds=18.257 parquet_encode_seconds=7.130 dfs_write_seconds=0.045
Playground live_chunk table=test.order_line elapsed_seconds=25.436 part=2 shard=2 rows=500000 parquet_bytes=16338571 scan_decode_seconds=18.601 parquet_encode_seconds=6.787 dfs_write_seconds=0.045
```

Compact result:

```text
Playground table=test.order_line shards=3 parquet_files=187 rows=90016327 parquet_bytes=2941313634 max_file_rows=500000 max_file_bytes=16350754 elapsed_seconds=1057.697 timing_chunks=187 scan_decode_seconds_sum=3028.147 parquet_encode_seconds_sum=994.111 dfs_write_seconds_sum=7.770 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/673745b6-4f13-43a0-81e5-46ec16b8688d/test/order_line/metadata/00000-0ead7f2e-e1ad-441e-8a23-9fabd40de1b5.metadata.json
Playground byte_split_publish table=test.order_line split_ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000079 publish_plus_setup_seconds=1057.697

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 47 filtered out; finished in 1058.61s
```

Tail view from the live progress stream:

```text
shard 0: chunks=68 rows=32391148 first_chunk_s=24.924 last_chunk_s=1057.647
shard 1: chunks=64 rows=30996196 first_chunk_s=25.435 last_chunk_s=1051.303
shard 2: chunks=55 rows=26628983 first_chunk_s=25.436 last_chunk_s=911.621
```

Compared with the dynamic-queue `4` ranges/shard result (`1076.184s`), `8` ranges/shard finished `18.487s` faster. It also supersedes the pre-dynamic-queue `8` ranges/shard measurement (`1109.501s`), but that older number should no longer guide range-count tuning.

The remaining shape is clear: shard 2 finishes much earlier, then shards 0 and 1 continue together, and only the last `6.344s` is single-shard tail after shard 1 finishes. Finer no-prepass byte splitting helps a little under the dynamic queue, but the main limit is still row-count imbalance among shard-owned key space, not static task assignment.

## Hardening decision

No behavior was hardened into regular tests. This loop added no production behavior; it only measured an existing playground-only opt-in setting against the real packed backup. A synthetic unit test for `8` ranges/shard would be an addition-only fixture test: it would mostly confirm that the fixture asked for eight ranges, not that the real `order_line` tail improved.

The ignored real playground remains the correct verification seam for this tuning loop because it exercises `PackedExportContext`, the snapshot scanner, MinIO reads and writes, Parquet encoding, Iceberg metadata/manifest writeback and readback, and the full `90,016,327`-row table.

## Validation

The capped command above completed successfully under `taskset -c 0-3` and `ulimit -v 16777216`. It wrote `187` Parquet data files plus Iceberg metadata/manifest objects and read the published table facts back.

No Rust files changed, so `make format`, `make clippy`, and targeted clippy were skipped.

## Boundary review

- Byte-split publish remains playground-only and opt-in.
- The default publish path was not changed.
- No public API was added or changed.
- `PackedExportContext` remains the only public type that performs real I/O.
- No dependency was added.
- `TERMS.md` already defined `Byte-Split Publish` and `Dynamic Scan Task Queue`, so no glossary update was needed.

## Obvious next delegated loop

Yes. The next smallest useful loop is to decide whether this new `8` ranges/shard `order_line` result should become the measurement setting for an all-selected-TPCC-table budget run, still without making byte-split publish the default.
