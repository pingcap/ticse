# OPUS: precomputed column-source plan

## Intent

This loop attacks the remaining column materialization overhead without changing publish scheduling, byte splits, overlap, or worker counts.

The previous profile loop showed this materialization shape in a debug test binary:

```text
column_materialize_seconds=3.173590
column_value_decode_seconds=1.306633
column_materialize_overhead_seconds=1.866957
```

The new validation hint matters. The same real `order_line` playground under an optimized test binary puts the absolute CPU buckets on a different scale:

```text
scanner_total_seconds=1.410963
callback_seconds_sum=0.842427
column_materialize_seconds=0.327385
column_value_decode_seconds=0.168425
column_materialize_overhead_seconds=0.158960
```

So the debug binary was not a trustworthy source of absolute CPU seconds. The root-cause shape is still useful, though: after common-handle decode was reduced, column materialization overhead remained a visible release-profile bucket.

The small hardening is a crate-internal `Column Source Plan` inside `ExportRowSchema`:

```rust
enum ExportColumnSource {
    IntHandle { output_index: usize },
    CommonHandle { handle_index: usize },
    RowValue {
        output_index: usize,
        tipb_index: usize,
        column_id: i64,
    },
}
```

`ExportRowSchema::new` builds this once from TiDB table metadata. The row loop now follows the plan instead of rediscovering each output column's source for every row:

```rust
for source in &self.column_sources {
    decoded.push(self.materialize_column_source(&row, scratch, int_handle, source)?);
}
```

For a TPCC `order_line` common-handle row, this avoids the old per-column sequence of:

1. checking whether the column is an integer handle;
2. searching the ordered common-handle buffer by column id;
3. falling through to row-value lookup and TiDB value decode.

The common-handle columns are now direct `handle_index` reads, and normal row-value columns already carry their TiPB index.

## Playground teaching story

Let us run the capped real TPCC300 `order_line` scan/decode plus in-memory Parquet profile under the ten-core and 16 GiB budget, using the optimized test profile:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test --release -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

The corrected release-profile report after the column-source plan is:

```text
Playground profile_scan_decode table=test.order_line shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=1.283004 scanner_outside_callback_seconds=0.467437 callback_seconds_sum=0.815567 rows_per_second=389710.3
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.013687 record_key_check_seconds=0.010990 row_value_cut_seconds=0.190620 row_value_cut_setup_seconds=0.012517 row_value_cut_call_seconds=0.144440 common_handle_decode_seconds=0.075582 int_handle_decode_seconds=0.009638 column_materialize_seconds=0.311776 column_value_decode_seconds=0.172130 column_materialize_overhead_seconds=0.139646 column_append_seconds=0.098957
Playground profile_parquet_encode table=test.order_line rows=500000 columns=10 input_values=5000000 parquet_bytes=16273146 total_seconds=0.294089 schema_seconds=0.000108 writer_open_seconds=0.000004 row_group_open_seconds=0.000000 column_open_seconds=0.000047 datum_conversion_seconds=0.106625 column_write_seconds=0.183353 column_close_seconds=0.003850 row_group_finish_columns_seconds=0.000001 row_group_close_seconds=0.000017 file_finish_seconds=0.000075
Playground profile_rates table=test.order_line input_mib=54.448 parquet_mib=15.519 scan_input_mib_per_second=42.438 parquet_output_mib_per_second=52.771 callback_microseconds_per_row=1.631 parquet_microseconds_per_row=0.588
```

Compared with the optimized pre-change baseline from the same real capped playground:

```text
scan/decode total:              1.410963s -> 1.283004s
callback sum:                   0.842427s -> 0.815567s
column materialization:         0.327385s -> 0.311776s
column value decode:            0.168425s -> 0.172130s
column materialization overhead:0.158960s -> 0.139646s
rows per second:              354367.8   -> 389710.3
```

The target bucket moved in the intended direction: materialization overhead fell by about `12%` in the optimized profile. Total scanner wall time is not a pure CPU metric because the playground also fetches packed objects from MinIO, so the safer read is the callback/materialization bucket comparison.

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

Rust workspace checks returned status `0`:

```bash
make format
make clippy
CARGO_BUILD_JOBS=10 cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps
```

`make clippy` and the targeted crate clippy command still print repository pre-existing `chrono` deprecation warnings outside the edited `packed_to_iceberg` code. No warning points at this loop's row decoder changes.

## Hardening decision

No new regular test was added. The caller-visible decode behavior is unchanged: integer handles, common handles, and value columns are reconstructed into the same visible export-column order.

The existing `decode_row_reconstructs_*` tests already cover the important behavior that handle columns come back from row keys, and the snapshot playground test covers the scanner-to-`ExportColumns` path. A new test asserting that a private enum branch is selected would be an implementation-shape test rather than a business behavior test.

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

Yes. The optimized profile now shows the remaining scan/decode CPU buckets more honestly: row-value cut around `0.191s`, column value decode around `0.172s`, and materialization overhead around `0.140s` for 500k rows. The next small loop should add or use release-profile instrumentation inside the remaining row-value/materialization path, especially `RowColsDict::get` lookup and `Datum` movement into `ExportColumns`, before choosing another CPU cut.
