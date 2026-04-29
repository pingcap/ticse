# OPUS: direct column append

## Intent

This loop removes the hot per-row `Vec<Datum>` handoff from the scan/decode path that fills `ExportColumns`.

Before this change, `ExportRowDecoder` decoded one visible KV pair into a fresh row vector, and `ExportColumns` then walked that row vector to push values into each column vector. The private decoder now materializes each output column and pushes the `Datum` directly into the matching `ExportColumns` column.

The important safety rule is unchanged: a row decode error must not leave partial row values in the batch. Direct append therefore counts how many column vectors received a value for the current row. If a later column decode fails, those just-pushed values are popped before the error returns.

The public library seam is unchanged. `PackedExportContext` remains the only public type that performs real I/O, and `ExportRowSchema::decode_record_key_value` still exists for callers/tests that need the row-vector form.

## Playground teaching story

Let us scan the same capped real TPCC300 `order_line` sample in the optimized test profile:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test --release -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

The corrected run reported:

```text
Playground profile_scan_decode table=test.order_line shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=1.219587 scanner_outside_callback_seconds=0.404677 callback_seconds_sum=0.814910 rows_per_second=409974.9
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.013609 record_key_check_seconds=0.011017 row_value_cut_seconds=0.061648 row_value_cut_setup_seconds=0.009498 row_value_cut_call_seconds=0.018636 common_handle_decode_seconds=0.074512 int_handle_decode_seconds=0.011050 column_materialize_seconds=0.532453 column_value_decode_seconds=0.202914 column_materialize_overhead_seconds=0.329539 column_append_seconds=0.010264
Playground profile_materialize_detail table=test.order_line row_cols_dict_get_seconds=0.089333 column_value_decode_seconds=0.202914 materialize_non_lookup_overhead_seconds=0.240205
Playground profile_append_detail table=test.order_line append_total_seconds=0.010264 append_shape_check_seconds=0.010264 append_value_push_seconds=0.000000 append_other_overhead_seconds=0.000000
Playground profile_parquet_encode table=test.order_line rows=500000 columns=10 input_values=5000000 parquet_bytes=16273146 total_seconds=0.290338 schema_seconds=0.000113 writer_open_seconds=0.000007 row_group_open_seconds=0.000000 column_open_seconds=0.000044 datum_conversion_seconds=0.105541 column_write_seconds=0.180739 column_close_seconds=0.003781 row_group_finish_columns_seconds=0.000001 row_group_close_seconds=0.000009 file_finish_seconds=0.000093
Playground profile_rates table=test.order_line input_mib=54.448 parquet_mib=15.519 scan_input_mib_per_second=44.645 parquet_output_mib_per_second=53.452 callback_microseconds_per_row=1.630 parquet_microseconds_per_row=0.581
```

Compared with the previous row-format-v2 source profile:

```text
scanner total:             1.312709s -> 1.219587s
callback sum:              0.907313s -> 0.814910s
rows per second:           380891.9  -> 409974.9
row-value cut:             0.061522s -> 0.061648s
column materialization:    0.493457s -> 0.532453s
column value decode:       0.203756s -> 0.202914s
row-value lookup bucket:   0.087763s -> 0.089333s
column append total:       0.142848s -> 0.010264s
append value push bucket:  0.099000s -> 0.000000s
```

The first direct-append playground instrumentation tried to time every column push separately. That made the playground itself slower because the 500k-row sample has five million column values. The corrected profile keeps the direct append path but does not add a timer around each individual column-vector push. As a result, `append_value_push_seconds` now means the old per-row-vector handoff bucket; it falls to zero because that handoff no longer exists. The remaining direct column-vector push cost is included in `column_materialize_seconds` alongside value materialization.

The net callback time falls by about `0.092s`, and the sample rate rises from about `381k` rows/s to about `410k` rows/s.

## Validation

The real capped playground command above returned status `0` under:

- CPU cap: `taskset -c 0-9`
- virtual memory cap: `ulimit -v 16777216`
- selected table: default `order_line`
- sample row limit: default `500000`
- packed meta: `juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`
- Rust profile: `cargo test --release`

Targeted behavior checks returned status `0`:

```bash
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport direct_row_append_rolls_back_partial_values_on_decode_error -- --nocapture
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport decode_row_reconstructs -- --nocapture
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport playground_scan_export_table_columns_from_snapshot -- --nocapture
```

Rust checks returned status `0`:

```bash
make format
make clippy
CARGO_BUILD_JOBS=10 cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps
```

`make clippy` and the targeted crate clippy still print repository pre-existing `chrono` deprecation warnings outside this loop's `packed_to_iceberg` changes. No clippy warning points at the direct append path.

## Hardening decision

One regular test was added: `direct_row_append_rolls_back_partial_values_on_decode_error`.

It first appends a valid row, then feeds a second row whose first values decode successfully but whose later `Enum` column fails in TiDB value conversion. The test verifies that the successful first row remains and that no value from the failed second row is left in any `ExportColumns` vector.

This is not an addition-only timer test, not a happy-path single-point test, and not a tautological fixture: it protects the main correctness risk introduced by direct append.

## Boundary review

- No byte-split publish, table overlap, or concurrency setting was made default.
- The change is private row decoding and column filling; no production I/O API parameter was exposed.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- Edited `components/packed_to_iceberg` functions remain under 100 lines.

## Obvious next delegated loop

Yes. After the row-vector handoff is gone, the largest visible CPU bucket is `column_materialize_seconds`, especially the non-lookup overhead around row-format-v2 value conversion plus direct column-vector push. The next small loop should isolate that materialization overhead before attempting a broader decode rewrite.
