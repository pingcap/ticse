# OPUS: row materialization detail buckets

## Intent

This loop keeps the export behavior unchanged and makes the optimized real playground answer two narrower CPU questions that the previous profile could not answer:

1. How much of row-value column materialization is `RowColsDict::get` lookup, separate from `decode_col_value`?
2. How much of the decoded-row append path is moving `Datum` values into `ExportColumns` column vectors?

The public library seam is unchanged. The new buckets live only in the ignored playground profile path, so normal publish and scan/decode code keeps the same production behavior.

The profile now prints two extra caller-visible diagnostic lines:

```text
Playground profile_materialize_detail table=test.order_line row_cols_dict_get_seconds=0.074132 column_value_decode_seconds=0.168644 materialize_non_lookup_overhead_seconds=0.202335
Playground profile_append_detail table=test.order_line append_total_seconds=0.145342 append_shape_check_seconds=0.010302 append_value_push_seconds=0.101522 append_other_overhead_seconds=0.033518
```

`row_cols_dict_get_seconds` is the hash/map lookup inside `RowColsDict::get`. `append_value_push_seconds` is the loop that moves each decoded `Datum` from the per-row vector into the column vectors owned by `ExportColumns`.

## Playground teaching story

Let us profile the same capped real TPCC300 `order_line` sample under the optimized Rust test profile and the ten-core / 16 GiB budget:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test --release -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

The detail run reported:

```text
Playground profile_scan_decode table=test.order_line shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=1.441457 scanner_outside_callback_seconds=0.441668 callback_seconds_sum=0.999790 rows_per_second=346871.2
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.013856 record_key_check_seconds=0.011336 row_value_cut_seconds=0.193168 row_value_cut_setup_seconds=0.012285 row_value_cut_call_seconds=0.147121 common_handle_decode_seconds=0.075968 int_handle_decode_seconds=0.009688 column_materialize_seconds=0.445111 column_value_decode_seconds=0.168644 column_materialize_overhead_seconds=0.276467 column_append_seconds=0.145342
Playground profile_materialize_detail table=test.order_line row_cols_dict_get_seconds=0.074132 column_value_decode_seconds=0.168644 materialize_non_lookup_overhead_seconds=0.202335
Playground profile_append_detail table=test.order_line append_total_seconds=0.145342 append_shape_check_seconds=0.010302 append_value_push_seconds=0.101522 append_other_overhead_seconds=0.033518
Playground profile_parquet_encode table=test.order_line rows=500000 columns=10 input_values=5000000 parquet_bytes=16273146 total_seconds=0.297431 schema_seconds=0.000108 writer_open_seconds=0.000008 row_group_open_seconds=0.000000 column_open_seconds=0.000041 datum_conversion_seconds=0.108240 column_write_seconds=0.185293 column_close_seconds=0.003643 row_group_finish_columns_seconds=0.000001 row_group_close_seconds=0.000009 file_finish_seconds=0.000079
Playground profile_rates table=test.order_line input_mib=54.448 parquet_mib=15.519 scan_input_mib_per_second=37.773 parquet_output_mib_per_second=52.178 callback_microseconds_per_row=2.000 parquet_microseconds_per_row=0.595
```

Compared with the previous optimized coarse profile:

```text
previous callback sum:              0.815567s
current detailed callback sum:      0.999790s
previous column materialization:    0.311776s
current detailed materialization:   0.445111s
previous column append:             0.098957s
current detailed append:            0.145342s
```

This is not a production regression signal. The new detail run adds hot-path `Instant` probes around row-value lookups and append internals, and those probes intentionally charge time to the same profile path they illuminate. The useful new release-profile facts are the split buckets:

```text
RowColsDict::get lookup:       0.074132s
TiDB datum decode:             0.168644s
append shape check:            0.010302s
append Datum vector push loop: 0.101522s
append wrapper/other:          0.033518s
```

So the remaining materialization cost is no longer a single opaque number. `decode_col_value` is still the largest named row-value sub-bucket, but row-column lookup is also visible, and the append push loop is about one tenth of a second for the 500k-row / 10-column sample.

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

`make clippy` and targeted crate clippy still print repository pre-existing `chrono` deprecation warnings outside this loop's `packed_to_iceberg` changes. No clippy warning points at the new profile buckets.

## Hardening decision

No regular test was added. This loop changes diagnostic reporting only; row reconstruction and export behavior remain covered by the existing `decode_row_reconstructs_*` tests and the snapshot scan playground test.

A unit test that asserts private timer fields increase would mostly test the profiler's implementation shape, not export correctness. The hardened behavior for this loop is the real ignored playground output under the optimized profile.

## Boundary review

- No byte-split publish, table overlap, or concurrency setting was made default.
- The new buckets are test/profile diagnostics only.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No dependency was added.
- Edited `components/packed_to_iceberg` functions remain under 100 lines.

## Obvious next delegated loop

Yes. The detail run points to two small CPU cuts worth trying under release profile:

1. reduce `RowColsDict::get` / row-value map lookup by decoding row-format-v2 values through a precomputed row-value source path, while keeping row-format-v1 on the existing safe path;
2. reduce the per-row `Vec<Datum>` handoff by letting the private decoder push materialized datums into `ExportColumns` directly, so the append push loop and row-vector movement are not a second pass.

The first option is closer to the latest root-cause prompt; the second option is also visible now because `append_value_push_seconds` is a named bucket.
