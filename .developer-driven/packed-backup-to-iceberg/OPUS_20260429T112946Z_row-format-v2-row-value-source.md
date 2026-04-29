# OPUS: row-format-v2 row value source

## Intent

This loop makes one CPU cut in the row materialization path: row-format-v2 values no longer have to be converted into an owned `RowColsDict` before export columns can read them.

The private decoder now chooses between two row-value sources:

- row-format-v1 still uses `cut_row_from_slice` and `RowColsDict`, because the v1 layout is naturally expressed as column-id plus datum pairs and `RowColsDict` owns the backing bytes safely;
- row-format-v2 parses the borrowed value as `RowSlice`, then the existing `Column Source Plan` asks for only the row-value columns that are actually exported.

For each row-format-v2 column, the decoder reuses one scratch buffer to convert that single v2 value into the same v1-compatible datum bytes that `decode_col_value` already understands. Handle columns remain decoded from the key, so common-handle and integer-handle values are not searched in the row value.

The public library seam is unchanged. `PackedExportContext` remains the only public type that performs real I/O, and row-format-v1 behavior keeps the existing safe path.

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
Playground profile_scan_decode table=test.order_line shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=1.312709 scanner_outside_callback_seconds=0.405395 callback_seconds_sum=0.907313 rows_per_second=380891.9
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.013571 record_key_check_seconds=0.011151 row_value_cut_seconds=0.061522 row_value_cut_setup_seconds=0.009461 row_value_cut_call_seconds=0.018408 common_handle_decode_seconds=0.075917 int_handle_decode_seconds=0.009660 column_materialize_seconds=0.493457 column_value_decode_seconds=0.203756 column_materialize_overhead_seconds=0.289702 column_append_seconds=0.142848
Playground profile_materialize_detail table=test.order_line row_cols_dict_get_seconds=0.087763 column_value_decode_seconds=0.203756 materialize_non_lookup_overhead_seconds=0.201938
Playground profile_append_detail table=test.order_line append_total_seconds=0.142848 append_shape_check_seconds=0.010345 append_value_push_seconds=0.099000 append_other_overhead_seconds=0.033502
Playground profile_parquet_encode table=test.order_line rows=500000 columns=10 input_values=5000000 parquet_bytes=16273146 total_seconds=0.287266 schema_seconds=0.000104 writer_open_seconds=0.000008 row_group_open_seconds=0.000001 column_open_seconds=0.000041 datum_conversion_seconds=0.104639 column_write_seconds=0.178799 column_close_seconds=0.003578 row_group_finish_columns_seconds=0.000001 row_group_close_seconds=0.000007 file_finish_seconds=0.000078
Playground profile_rates table=test.order_line input_mib=54.448 parquet_mib=15.519 scan_input_mib_per_second=41.478 parquet_output_mib_per_second=54.024 callback_microseconds_per_row=1.815 parquet_microseconds_per_row=0.575
```

Compared with the previous detailed release profile:

```text
scanner total:             1.441457s -> 1.312709s
callback sum:              0.999790s -> 0.907313s
rows per second:           346871.2  -> 380891.9
row-value cut:             0.193168s -> 0.061522s
column materialization:    0.445111s -> 0.493457s
column value decode:       0.168644s -> 0.203756s
row-value lookup bucket:   0.074132s -> 0.087763s
append value push bucket:  0.101522s -> 0.099000s
```

The important shape is the movement of cost, not just one bucket going down. The v2 source path removes the full-row v2-to-`RowColsDict` conversion from `row_value_cut_seconds`, so that bucket falls by about `0.132s` on the 500k-row sample. Some of that work is now charged to column materialization, because each required row-value column is converted just before `decode_col_value`. The net callback time still falls by about `0.092s`, and the sample rate rises from about `347k` rows/s to about `381k` rows/s.

The legacy `row_cols_dict_get_seconds` label now means row-value lookup in the selected source: `RowColsDict::get` for v1, `RowSlice` lookup for v2. That is why the term was clarified in `TERMS.md` instead of adding another profile bucket.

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
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport decode_row_reconstructs -- --nocapture
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport playground_scan_export_table_columns_from_snapshot -- --nocapture
```

Rust checks returned status `0`:

```bash
make format
make clippy
CARGO_BUILD_JOBS=10 cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps
```

`make clippy` and the targeted crate clippy still print repository pre-existing `chrono` deprecation warnings outside this loop's `packed_to_iceberg` changes. No clippy warning points at the new row-format-v2 source path.

## Hardening decision

One regular test was added: `decode_row_reconstructs_row_format_v2_values`.

It uses TiDB's row-format-v2 test encoder to build the input row, then verifies that export decoding reconstructs:

- an integer handle column from the row key;
- non-null row-format-v2 values;
- an explicit row-format-v2 null;
- a missing row-value column as `Datum::Null`.

This is not an addition-only timer test and not a tautological echo fixture: it protects the new v2 branch against falling back to v1 assumptions or treating explicit and missing null-like row values incorrectly.

## Boundary review

- No byte-split publish, table overlap, or concurrency setting was made default.
- The change is private row decoding; no production I/O API parameter was exposed.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- Edited `components/packed_to_iceberg` functions remain under 100 lines.

## Obvious next delegated loop

Yes. After this cut, `append_value_push_seconds` is still about `0.099s` for the same 500k-row / 10-column sample. The next smallest CPU cut is to remove the per-row `Vec<Datum>` handoff by letting the private decoder append a successfully decoded row into `ExportColumns` directly, with rollback on decode error so caller-visible behavior stays unchanged.
