# OPUS: scan/decode CPU profile playground

## Intent

This loop stops enumerating publish worker shapes and adds a caller-visible diagnosis path instead: an ignored real playground profiles a bounded sample from one selected TPCC table and prints CPU-side buckets inside the scan/decode and Parquet encode work.

The default table is `order_line` because it dominates the TPCC300 export. The default sample size is one publish chunk, `500000` rows, so the result is small enough to run under the ten-core / 16 GiB cap while still exercising the real MinIO packed backup, TiDB row-key/value decoding, column materialization, and in-memory Parquet encoding.

The knobs are diagnostic, not scheduling knobs:

```text
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line
PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_ROW_LIMIT=500000
```

The playground does not write Iceberg objects. It uses `PackedExportContext` to read the real packed snapshot, then encodes the sampled column batch to Parquet bytes in memory. That keeps the report focused on the CPU-side bottleneck that earlier coarse publish reports already identified.

## Playground teaching story

Let us profile the default `test.order_line` sample under the same resource cap used by the publish playgrounds:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

The compact report is:

```text
Playground profile_scan_decode table=test.order_line shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=17.082969 scanner_outside_callback_seconds=2.817353 callback_seconds_sum=14.265616 rows_per_second=29268.9
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.163144 record_key_check_seconds=0.137930 row_value_cut_seconds=5.208266 common_handle_decode_seconds=3.562932 int_handle_decode_seconds=0.018820 column_materialize_seconds=3.822497 column_value_decode_seconds=1.522106 column_materialize_overhead_seconds=2.300392 column_append_seconds=0.700853
Playground profile_parquet_encode table=test.order_line rows=500000 columns=10 input_values=5000000 parquet_bytes=16273146 total_seconds=4.649965 schema_seconds=0.000406 writer_open_seconds=0.000023 row_group_open_seconds=0.000003 column_open_seconds=0.000307 datum_conversion_seconds=0.772885 column_write_seconds=3.817695 column_close_seconds=0.057717 row_group_finish_columns_seconds=0.000003 row_group_close_seconds=0.000041 file_finish_seconds=0.000850
Playground profile_rates table=test.order_line input_mib=54.448 parquet_mib=15.519 scan_input_mib_per_second=3.187 parquet_output_mib_per_second=3.338 callback_microseconds_per_row=28.531 parquet_microseconds_per_row=9.300
```

Read the first line as the outer shape. The sample has `500000` real rows, about `54.448 MiB` of row-key plus row-value bytes, and took `17.083s` to scan and decode on the instrumented path. Only `2.817s` was outside the KV callback. The callback itself consumed `14.266s`, so the slow work is mostly row interpretation, not object-store writeback.

Read the second line as the scan/decode root cause map. The largest buckets are:

- `row_value_cut_seconds=5.208`: cutting TiDB row values with `cut_row(value.to_vec(), ..., tipb_columns.clone().into())`.
- `common_handle_decode_seconds=3.563`: decoding the composite TPCC `order_line` handle from the row key.
- `column_materialize_overhead_seconds=2.300`: per-column branching, lookup, handle datum copying, null filling, and vector assembly outside the raw `decode_col_value` calls.
- `column_value_decode_seconds=1.522`: decoding non-handle column values.
- `column_append_seconds=0.701`: appending the materialized row into column vectors.

Read the third line as the Parquet side. Encoding the same `500000` rows took `4.650s`. Most of that is `column_write_seconds=3.818`, which is Parquet's typed `write_batch` path, while `datum_conversion_seconds=0.773` is smaller but still visible.

This explains the low end-to-end bandwidth better than another worker split trial. On this real sample, scan/decode is about `3.7x` the Parquet encode time (`17.083s / 4.650s`). The encoded Parquet payload is only `15.519 MiB`, so optimizing DFS writes cannot recover the missing throughput. The first production hot spots to inspect are row-value cutting, common-handle decode, and per-row materialization overhead.

## Validation

The capped real playground command above used:

- CPU cap: `taskset -c 0-9`
- virtual memory cap: `ulimit -v 16777216`
- selected table: default `order_line`
- sample row limit: default `500000`
- packed meta: `juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`

It returned process status `0` and printed the profile shown above.

Rust validation also completed:

```bash
make format
make clippy
CARGO_BUILD_JOBS=10 cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps
```

`make clippy` still reports repository-wide pre-existing `chrono` deprecation warnings outside this loop's `packed_to_iceberg` change. The targeted `packed_to_iceberg` clippy command completed with status `0`; it did not report new warnings from the profiling code.

## Hardening decision

No behavior was hardened into regular unit tests. This loop adds an ignored real playground because the value is a machine- and data-dependent CPU profile of the real TPCC300 packed backup. A normal unit test would either freeze timing numbers or become a synthetic fixture test that proves only that timers can be incremented.

The ignored playground is kept as the verification seam. It exercises real MinIO packed metadata, `PackedExportContext`, snapshot scanning, TiDB row-key/value decode, column vector append, Iceberg field-id normalization, and Parquet encoding without changing publish defaults.

## Boundary review

- No byte-split publish, table overlap, or concurrency setting was made default.
- The new knobs are diagnostic sample knobs only.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- The timing structs and profile encode/scan helpers are test-only crate internals.
- No dependency was added.
- New and edited functions under `components/packed_to_iceberg` stay below 100 lines.

## Obvious next delegated loop

Yes. The profile points to a concrete, non-worker-knob next loop: reduce or further isolate the scan/decode hot spots, starting with row-value cutting and common-handle materialization on `order_line`.
