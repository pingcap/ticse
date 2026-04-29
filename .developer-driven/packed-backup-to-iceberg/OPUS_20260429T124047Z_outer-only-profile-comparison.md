# OPUS: outer-only profile comparison

## Intent

This loop adds one diagnostic switch to the real TPCC profile playground:

```bash
PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_MODE=outer_only
```

The default remains `detailed`. The new `outer_only` mode scans the same selected table and still times the outer scan/decode buckets: scanner wall time, callback sum, keyspace strip, record-key check, row-value cut, handle decode, and whole column materialization. It deliberately skips the inner row-value lookup/decode/direct-push/handle-materialize sampled detail.

The business value is calibration. The previous profile showed about `0.236s` in `materialize_control_flow_estimate_seconds` for a 500k-row `order_line` sample. Before reshaping the decoder, we need to know whether that bucket is real decoder work or mostly the cost of the profile path itself.

## Playground teaching story

Let us first keep the default detailed mode:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test --release -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

The 500k-row `test.order_line` sample reported:

```text
Playground profile_scan_decode table=test.order_line mode=detailed shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=1.479228 scanner_outside_callback_seconds=0.627703 callback_seconds_sum=0.851526 rows_per_second=338014.1
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.013739 record_key_check_seconds=0.010996 row_value_cut_seconds=0.061710 row_value_cut_setup_seconds=0.009488 row_value_cut_call_seconds=0.018505 common_handle_decode_seconds=0.076146 int_handle_decode_seconds=0.010953 column_materialize_seconds=0.566176 column_value_decode_seconds=0.206124 column_materialize_overhead_seconds=0.360051 column_append_seconds=0.010436
Playground profile_materialize_residual_detail table=test.order_line common_handle_materialize_estimate_seconds=0.011570 common_handle_materialize_sampled_values=488 common_handle_materialize_values=2000000 int_handle_materialize_estimate_seconds=0.000000 int_handle_materialize_sampled_values=0 int_handle_materialize_values=0 materialize_control_flow_estimate_seconds=0.236070
```

Now run the same sample with inner materialization detail disabled:

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_MODE=outer_only \
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test --release -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

The output keeps the outer timing shape and marks the inner buckets disabled:

```text
Playground profile_scan_decode table=test.order_line mode=outer_only shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=1.134534 scanner_outside_callback_seconds=0.586808 callback_seconds_sum=0.547726 rows_per_second=440709.6
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.013833 record_key_check_seconds=0.011087 row_value_cut_seconds=0.061523 row_value_cut_setup_seconds=0.009487 row_value_cut_call_seconds=0.018388 common_handle_decode_seconds=0.076019 int_handle_decode_seconds=0.011020 column_materialize_seconds=0.262436 column_value_decode_seconds=0.000000 column_materialize_overhead_seconds=0.262436 column_append_seconds=0.010278
Playground profile_materialize_outer table=test.order_line mode=outer_only inner_materialize_detail=disabled
```

The compact comparison is:

```text
scanner total:              detailed 1.479228s -> outer_only 1.134534s  delta 0.344694s
callback sum:               detailed 0.851526s -> outer_only 0.547726s  delta 0.303800s
column materialize:         detailed 0.566176s -> outer_only 0.262436s  delta 0.303740s
detailed control residual:  0.236070s
rows per second:            detailed 338014.1  -> outer_only 440709.6
```

The key/cut/handle outer buckets are stable between modes. The large movement is inside the materialization callback: disabling inner detail reduces callback and column-materialize time by about `0.304s`. That delta is larger than the detailed profile's `0.236s` materialization control-flow residual.

Therefore the residual is not safe to treat as a real decoder-structure target. The detailed profile path itself can explain it. The `outer_only` result says the real optimized materialization path for this sample is closer to `0.262s` total for lookup, decode, handle datum materialization, and direct push combined. No decoder rewrite was made in this loop.

## Validation

The real capped playground returned status `0` in both modes under:

- CPU cap: `taskset -c 0-9`
- virtual memory cap: `ulimit -v 16777216`
- selected table: default `order_line`
- sample row limit: default `500000`
- packed meta: `juncen-native-br/backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta`
- Rust profile: `cargo test --release`

Targeted behavior checks returned status `0`:

```bash
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport decode_row_reconstructs -- --nocapture
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport direct_row_append_rolls_back_partial_values_on_decode_error -- --nocapture
```

Rust checks returned status `0`:

```bash
make format
make clippy
CARGO_BUILD_JOBS=10 cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps
```

The clippy commands still print repository pre-existing `chrono` deprecation warnings outside this loop's changed `packed_to_iceberg` files. No warning points at the new profile mode.

## Hardening decision

No regular test was added.

This loop changes ignored real-playground observability only. A unit test that asserts synthetic timing fields would be a tautological fixture test, and the mode's value is the release run on the real packed backup. Existing row decode and direct-append rollback tests remain the correctness guard for the decode path being timed.

## Boundary review

- No byte-split publish, table overlap, or concurrency setting was made default.
- No new dependency was added.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- The new knob is test-only playground instrumentation.
- Edited `components/packed_to_iceberg` functions remain under 100 lines.

## Obvious next delegated loop

Yes. The next loop can use the lower-instrumentation evidence to choose a real CPU target, for example by profiling the normal materialization path itself rather than subtracting inner timing buckets, before changing decoder structure.
