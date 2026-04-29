# OPUS: order_line plus orders table-level overlap playground

## Intent

This loop adds the smallest caller-visible table-level overlap proof for the TPCC300 budget question: an ignored real playground can publish more than one TPCC table at the same time, while each table owns a separately constructed `PackedExportContext` and an explicit worker budget.

The default overlap is deliberately narrow:

```text
order_line: scan=6 write=2 byte_ranges_per_shard=8
orders:     scan=1 write=1 byte_ranges_per_shard=8
```

The total worker slots are `10`, so the playground stays inside the ten-core worker budget instead of making the best solo `order_line` shape (`8 scan / 2 write`) compete with extra table workers. The business question is whether another table can make useful progress while `order_line` spends most wall time in scan/decode, without changing production defaults.

The new caller knob is test-only:

```text
PACKED_TO_ICEBERG_PLAYGROUND_OVERLAP_TABLES=table:scan_workers:write_workers:ranges_per_shard[, ...]
```

If unset, the playground uses the `order_line + orders` pair above.

## Playground teaching story

Let us run the default overlap pair against the real MinIO TPCC300 packed backup under the same resource cap used by the prior selected-table measurements:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_overlapped_business_tables_to_parquet_with_budget_report \
  -- --ignored --nocapture --test-threads=1
```

The playground first confirms the two independent table budgets:

```text
Playground publish_concurrency table=test.order_line scan_workers=6 write_workers=2 max_workers_per_stage=10
Playground publish_concurrency table=test.orders scan_workers=1 write_workers=1 max_workers_per_stage=10
Playground byte_split_publish_plan table=test.order_line ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000071
Playground byte_split_publish_plan table=test.orders ranges=8 ranges_per_shard=8 setup_elapsed_seconds=0.000032
```

The compact overlap result is:

```text
Playground table=test.order_line shards=3 parquet_files=187 rows=90016327 parquet_bytes=2941313634 max_file_rows=500000 max_file_bytes=16350754 elapsed_seconds=548.558 timing_chunks=187 scan_decode_seconds_sum=2934.099 parquet_encode_seconds_sum=876.959 dfs_write_seconds_sum=8.027 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/overlap-tpcc/2/e38d1a85-2537-489b-9a48-0a07a2fca96b/test/order_line/metadata/00000-e8113346-b50d-4ee7-b5d6-ab259060a9b6.metadata.json
Playground byte_split_publish table=test.order_line split_ranges=24 ranges_per_shard=8 setup_elapsed_seconds=0.000071 publish_plus_setup_seconds=548.558
Playground publish_concurrency_result table=test.order_line scan_workers=6 write_workers=2

Playground table=test.orders shards=1 parquet_files=19 rows=9000000 parquet_bytes=25540610 max_file_rows=500000 max_file_bytes=1417919 elapsed_seconds=235.648 timing_chunks=19 scan_decode_seconds_sum=232.253 parquet_encode_seconds_sum=38.791 dfs_write_seconds_sum=0.132 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/overlap-tpcc/2/e38d1a85-2537-489b-9a48-0a07a2fca96b/test/orders/metadata/00000-54768628-4d68-4964-8bfc-4b45a47ceb15.metadata.json
Playground byte_split_publish table=test.orders split_ranges=8 ranges_per_shard=8 setup_elapsed_seconds=0.000032 publish_plus_setup_seconds=235.648
Playground publish_concurrency_result table=test.orders scan_workers=1 write_workers=1

Playground tpcc300 overlap export: tables=2 total_worker_slots=10 elapsed_seconds=549.384 sequential_table_seconds=784.206 overlap_saved_seconds=234.822 slowest_table=test.order_line slowest_seconds=548.558 warehouse_root=tmp/packed-to-iceberg-playground/overlap-tpcc/2/e38d1a85-2537-489b-9a48-0a07a2fca96b
Playground overlap_table table=test.order_line scan_workers=6 write_workers=2 ranges_per_shard=8 elapsed_seconds=548.558 rows=90016327 parquet_files=187
Playground overlap_table table=test.orders scan_workers=1 write_workers=1 ranges_per_shard=8 elapsed_seconds=235.648 rows=9000000 parquet_files=19

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 48 filtered out; finished in 549.41s
```

This answers the scheduling question in two parts.

First, true table-level overlap works through the present library seam. The two tables wrote separate Iceberg table roots at the same warehouse prefix, and each worker thread built its own `PackedExportContext` from the same packed metadata and DFS handle. No context was cloned or shared.

Second, under a strict ten-worker-slot sum, one smaller table can indeed finish while `order_line` is still exporting. The pair's own sequential table seconds are `784.206s`, while overlapped wall time is `549.384s`, so `orders` made real progress inside the `order_line` window. The cost is that donating two slots away from the prior solo `order_line` best slows `order_line` from `468.911s` at `8x2` to `548.558s` at `6x2`. Against the best known separate pair (`order_line 8x2` plus the earlier all-table `orders` slice, `468.911s + 84.634s = 553.545s`), this first strict-budget overlap is only `4.161s` better. It proves the mechanism, but it is not enough by itself to close the all-table budget gap.

## Validation

The capped real playground command above used:

- CPU cap: `taskset -c 0-9`
- virtual memory cap: `ulimit -v 16777216`
- default overlap spec: `order_line:6:2:8,orders:1:1:8`
- total worker slots: `10`
- packed meta: `juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`

The ignored playground returned process status `0` and exported `99,016,327` total rows into `206` Parquet files in `549.384s` wall time.

Rust validation also ran:

```bash
make format
make clippy
CARGO_BUILD_JOBS=10 cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps
```

`make format` completed successfully. `make clippy` completed with status `0`; its output still contains repository-wide pre-existing `chrono` deprecation warnings outside this loop's `packed_to_iceberg` diff. The targeted `packed_to_iceberg` test clippy command completed with status `0` and no warnings from this crate.

## Hardening decision

No behavior was hardened into regular tests. This loop adds an ignored real playground rather than a normal unit test because the interesting behavior is resource-capped wall-clock overlap against MinIO and a real packed backup. A unit test would either freeze machine-dependent timing or merely prove that synthetic table names are echoed back.

The new ignored playground is kept as the verification seam because it exercises independent `PackedExportContext` construction, snapshot scanning, byte-split scheduling, Parquet encoding, DFS publication, and Iceberg metadata/manifest writeback for two concurrent tables.

## Boundary review

- Table-level overlap remains an ignored playground only.
- No byte-split, table-overlap, or concurrency setting was made default.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- Each overlapping table constructs its own `PackedExportContext` normally from the loaded packed metadata.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- New and edited functions under `components/packed_to_iceberg` stay below 100 lines.
- `TERMS.md` now defines the Table-Level Overlap Playground.

## Obvious next delegated loop

Yes. The mechanism works, but the first strict-budget pair only barely beats the best known separate `order_line + orders` projection because `order_line` loses two worker slots. The next smallest useful loop is a larger strict-budget overlap pack, for example donating slots from `order_line` to more than one single-shard table, to see whether the additional hidden table time repays the slower `order_line` wall time.
