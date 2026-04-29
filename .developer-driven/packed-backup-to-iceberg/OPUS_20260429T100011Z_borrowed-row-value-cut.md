# OPUS: borrowed row-value cut

## Intent

This loop attacks the largest scan/decode bucket without changing publish scheduling knobs. The previous profile showed that `order_line` spent `5.208s` of a `500000` row sample in row-value cutting, using this per-row shape:

```rust
cut_row(value.to_vec(), ..., tipb_columns.clone().into())
```

The row value already arrives as a borrowed byte slice from the scanner callback. TiDB row format v2 does not need an owned copy of those source bytes while converting the row into the v1-compatible `RowColsDict`; only row format v1 needs owned backing bytes because `RowColsDict` stores column offsets into its owned `value` buffer.

The small hardening is therefore:

```rust
let row = cut_row_from_slice(value, &self.column_id_set, self.tipb_columns.clone())?;
```

`ExportRowSchema` now stores the TiDB `tipb::ColumnInfo` array as one `Arc<[ColumnInfo]>`, so each row only clones the `Arc`. The new `cut_row_from_slice` API in `tidb_query_datatype` keeps row format v1 behavior by copying once, but row format v2 converts directly from the borrowed slice.

The playground report now also splits row-value cut into:

- `row_value_cut_setup_seconds`: the cheap per-row metadata handle clone.
- `row_value_cut_call_seconds`: the real `cut_row_from_slice` work.

This tells the caller whether the remaining time is setup or actual row-value conversion.

## Playground teaching story

Let us run the same capped real TPCC300 `order_line` profile:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

The corrected report is:

```text
Playground profile_scan_decode table=test.order_line shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=14.620496 scanner_outside_callback_seconds=2.595203 callback_seconds_sum=12.025293 rows_per_second=34198.6
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.137100 record_key_check_seconds=0.136967 row_value_cut_seconds=3.278243 row_value_cut_setup_seconds=0.021509 row_value_cut_call_seconds=3.200624 common_handle_decode_seconds=3.355612 int_handle_decode_seconds=0.025070 column_materialize_seconds=3.799783 column_value_decode_seconds=1.414950 column_materialize_overhead_seconds=2.384833 column_append_seconds=0.680252
Playground profile_parquet_encode table=test.order_line rows=500000 columns=10 input_values=5000000 parquet_bytes=16273146 total_seconds=4.699715 schema_seconds=0.000417 writer_open_seconds=0.000020 row_group_open_seconds=0.000004 column_open_seconds=0.000302 datum_conversion_seconds=0.806767 column_write_seconds=3.833278 column_close_seconds=0.057989 row_group_finish_columns_seconds=0.000003 row_group_close_seconds=0.000044 file_finish_seconds=0.000857
Playground profile_rates table=test.order_line input_mib=54.448 parquet_mib=15.519 scan_input_mib_per_second=3.724 parquet_output_mib_per_second=3.302 callback_microseconds_per_row=24.051 parquet_microseconds_per_row=9.399
```

Compared with the previous OPUS on the same default sample:

```text
scan/decode total: 17.083s -> 14.620s  (-2.462s, -14.4%)
callback sum:       14.266s -> 12.025s  (-2.240s, -15.7%)
row-value cut:       5.208s ->  3.278s  (-1.930s, -37.1%)
rows per second:   29268.9 -> 34198.6  (+16.8%)
```

The new sub-buckets show the next truth. `row_value_cut_setup_seconds=0.021509` is now tiny for `500000` rows, while `row_value_cut_call_seconds=3.200624` carries almost all of the remaining row-value cut time. The old hot spot was partly avoidable per-row ownership/setup. After this loop, the remaining row-value cut cost is mostly actual row format conversion and `RowColsDict` construction.

Common-handle decode is now nearly tied with row-value cut (`3.356s` vs `3.278s`), so row-key materialization is no longer hidden behind the removed row-value copy/setup overhead.

## Validation

The capped real playground command above returned process status `0` under:

- CPU cap: `taskset -c 0-9`
- virtual memory cap: `ulimit -v 16777216`
- selected table: default `order_line`
- sample row limit: default `500000`
- packed meta: `juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`

Targeted behavior checks also returned status `0`:

```bash
CARGO_BUILD_JOBS=10 cargo test -p tidb_query_datatype codec::table::tests::test_row_codec -- --nocapture
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport playground_scan_export_table_columns_from_snapshot -- --nocapture
```

Rust workspace checks were run:

```bash
make format
make clippy
CARGO_BUILD_JOBS=10 cargo clippy -p tidb_query_datatype --no-deps
CARGO_BUILD_JOBS=10 cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps
```

`make format` and `make clippy` returned status `0`. The clippy commands still print repository pre-existing warnings, including `chrono` deprecations and older `tidb_query_datatype` lints outside this loop's edited code. No new warning points at the borrowed row-value cut code or the `packed_to_iceberg` profile path.

## Hardening decision

No new regular unit test was added. The behavior hardened here is CPU efficiency on real TiDB row format v2 data. A synthetic unit test comparing `cut_row(value.to_vec())` and `cut_row_from_slice(value)` would mostly be a tautological fixture test: it would prove that two local encoders return the same bytes, not that the real packed backup hot spot moved.

Instead, this loop keeps the ignored real playground as the verification seam, and uses existing targeted tests to keep row decoding and snapshot column export behavior intact.

## Boundary review

- No byte-split publish, table overlap, or concurrency setting was made default.
- The profiling playground remains diagnostic only.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- Edited `components/packed_to_iceberg` functions remain under 100 lines.

## Obvious next delegated loop

Yes. With row-value setup mostly removed, the next smallest root-cause loop is to reduce or isolate common-handle materialization on `order_line`, especially the per-row `HashMap` allocation and repeated `EvalContext::default()` inside common-handle decoding.
