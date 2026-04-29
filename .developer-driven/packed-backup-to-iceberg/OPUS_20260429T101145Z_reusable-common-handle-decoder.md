# OPUS: reusable common-handle decoder

## Intent

This loop cuts the next scan/decode hot spot without changing publish scheduling, byte splits, or worker counts.

The real `order_line` profile showed common-handle decode almost tied with row-value cut:

```text
row_value_cut_seconds=3.278243
common_handle_decode_seconds=3.355612
```

The old common-handle path did three costly things for every row:

```rust
let mut decoded = HashMap::new();
for column_id in &self.common_handle_column_ids {
    let tipb_column = self.tipb_columns.iter().find(...)?;
    let datum = decode_col_value(&mut raw, &mut EvalContext::default(), tipb_column)?;
    decoded.insert(*column_id, datum);
}
```

A TPCC `order_line` row has an ordered composite primary key in the row key. The row key already stores those handle datums in primary-index order, so the export path does not need a fresh hash table to recover them. It also does not need a new `EvalContext` for each handle column.

The small hardening is a crate-internal `ExportRowDecoder` made from an `ExportRowSchema` for one scan or chunk:

```rust
let mut row_decoder = row_schema.into_decoder();
columns.push_visible_key_value_with_decoder(&mut row_decoder, key, value)?;
```

`ExportRowDecoder` owns mutable row-decode scratch:

- one reusable `EvalContext`, reset between rows by clearing warnings without reallocating;
- one reusable ordered common-handle datum buffer;
- precomputed common-handle column metadata, including each handle column's `tipb` index.

The common-handle path now decodes into that ordered buffer:

```rust
let mut handle = &key[PREFIX_LEN..];
for handle_column in &self.common_handle_columns {
    let tipb_column = &self.tipb_columns[handle_column.tipb_index];
    let (raw, remaining) = datum::split_datum(handle, false)?;
    let datum = decode_col_value(&mut raw, &mut scratch.eval_ctx, tipb_column)?;
    scratch.common_handle.push(datum);
    handle = remaining;
}
```

`check_record_key` still runs once before this call. Because that validation already proved the row-key prefix, common-handle extraction can use `&key[PREFIX_LEN..]` directly instead of calling `decode_common_handle`, which would validate the same prefix again.

## Playground teaching story

Let us run the capped real TPCC300 `order_line` profile under the ten-core and 16 GiB playground budget:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

The corrected report is:

```text
Playground profile_scan_decode table=test.order_line shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=10.617763 scanner_outside_callback_seconds=2.440632 callback_seconds_sum=8.177131 rows_per_second=47090.9
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.091574 record_key_check_seconds=0.123499 row_value_cut_seconds=3.082451 row_value_cut_setup_seconds=0.017615 row_value_cut_call_seconds=3.005531 common_handle_decode_seconds=0.694093 int_handle_decode_seconds=0.014795 column_materialize_seconds=3.173590 column_value_decode_seconds=1.306633 column_materialize_overhead_seconds=1.866957 column_append_seconds=0.604246
Playground profile_parquet_encode table=test.order_line rows=500000 columns=10 input_values=5000000 parquet_bytes=16273146 total_seconds=4.635657 schema_seconds=0.000425 writer_open_seconds=0.000019 row_group_open_seconds=0.000004 column_open_seconds=0.000307 datum_conversion_seconds=0.746195 column_write_seconds=3.829346 column_close_seconds=0.058452 row_group_finish_columns_seconds=0.000003 row_group_close_seconds=0.000036 file_finish_seconds=0.000832
Playground profile_rates table=test.order_line input_mib=54.448 parquet_mib=15.519 scan_input_mib_per_second=5.128 parquet_output_mib_per_second=3.348 callback_microseconds_per_row=16.354 parquet_microseconds_per_row=9.271
```

Compared with the borrowed row-value cut loop on the same default sample:

```text
scan/decode total:        14.620s -> 10.618s  (-4.003s, -27.4%)
callback sum:             12.025s ->  8.177s  (-3.848s, -32.0%)
common-handle decode:      3.356s ->  0.694s  (-2.662s, -79.3%)
column materialization:    3.800s ->  3.174s  (-0.626s, -16.5%)
rows per second:        34198.6  -> 47090.9  (+37.7%)
```

This is the intended shape: the largest moved bucket is the common-handle one. The smaller materialization win comes from sharing the same reusable `EvalContext` with normal row-value decoding instead of constructing a fresh context inside each row materialization.

After this cut, row-value conversion and column materialization are again the dominant scan/decode CPU buckets. Common-handle materialization is no longer the first root-cause candidate for `order_line`.

## Validation

The capped real playground command above returned status `0` under:

- CPU cap: `taskset -c 0-9`
- virtual memory cap: `ulimit -v 16777216`
- selected table: default `order_line`
- sample row limit: default `500000`
- packed meta: `juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`

Targeted behavior checks also returned status `0`:

```bash
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport decode_row_reconstructs -- --nocapture
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport playground_scan_export_table_columns_from_snapshot -- --nocapture
```

Rust workspace checks were run:

```bash
make format
make clippy
CARGO_BUILD_JOBS=10 cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps
```

`make format`, `make clippy`, and the targeted crate clippy command returned status `0`. The clippy output still contains repository pre-existing `chrono` deprecation warnings outside the edited `packed_to_iceberg` code; no warning points at this loop's row decoder changes.

## Hardening decision

No new regular test was added. The caller-visible behavior is unchanged row decoding with lower allocation and lower CPU cost. The existing common-handle unit test already checks that composite primary-key columns are reconstructed from the row key, and the snapshot playground test checks the scanner-to-column path through `ExportColumns`.

A new synthetic test for “the buffer is reused” would be an implementation-shape test rather than a business behavior test. The real capped playground is the useful hardening seam for this loop because it observes the allocation/CPU path on real TPCC common-handle rows.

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

Yes. With common-handle decode reduced below one second for the 500k-row sample, the next smallest root-cause loop is to attack column materialization overhead: precompute each output column's source so the row loop does not repeatedly test PK/common/value cases and search the ordered common-handle buffer for every column.
