# OPUS: sampled materialization detail

## Intent

This loop makes the real TPCC profile explain the remaining materialization cost without turning the profiler into the workload.

The previous profile showed `materialize_non_lookup_overhead_seconds` around a quarter second for the 500k-row `order_line` sample, but direct per-value timers had already proven too expensive. The profile path now samples tiny per-value operations only once every 4096 decoded rows and scales those samples by the observed value count.

The public export behavior is unchanged. The new facts are printed only by the ignored playground profile:

- row-format-v2 conversion into the reusable v1-compatible scratch buffer,
- TiDB `Datum` decode from that scratch buffer,
- sampled direct `ExportColumns` vector push,
- residual materialization time after the sampled direct-push estimate.

## Playground teaching story

Let us profile the same capped real TPCC300 `order_line` sample in the optimized test profile:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test --release -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

An exact timer around every conversion, decode, and push made the sample slower enough to change the thing being measured:

```text
scanner_total_seconds=1.505027 callback_seconds_sum=1.088650 column_value_decode_seconds=0.456808
```

Those numbers were far from the prior optimized profile (`1.219587s`, `0.814910s`, and `0.202914s`). The corrected playground therefore samples the small inner buckets and keeps the outer profile close to the prior optimized run.

The corrected run reported:

```text
Playground profile_scan_decode table=test.order_line shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=1.234495 scanner_outside_callback_seconds=0.404889 callback_seconds_sum=0.829606 rows_per_second=405023.8
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.013735 record_key_check_seconds=0.010986 row_value_cut_seconds=0.061479 row_value_cut_setup_seconds=0.009470 row_value_cut_call_seconds=0.018521 common_handle_decode_seconds=0.075604 int_handle_decode_seconds=0.012388 column_materialize_seconds=0.543577 column_value_decode_seconds=0.203021 column_materialize_overhead_seconds=0.340556 column_append_seconds=0.010377
Playground profile_materialize_detail table=test.order_line row_cols_dict_get_seconds=0.089956 column_value_decode_seconds=0.203021 row_value_v2_conversion_estimate_seconds=0.082336 row_value_v2_conversion_sampled_values=697 row_value_v2_conversion_values=2856555 row_value_datum_decode_estimate_seconds=0.121824 row_value_datum_decode_sampled_values=697 row_value_datum_decode_values=2856555 value_decode_unattributed_seconds=0.000000 materialize_non_lookup_overhead_seconds=0.250600
Playground profile_materialize_push_detail table=test.order_line direct_push_sampled_estimate_seconds=0.019082 direct_push_sampled_values=1220 direct_push_values=5000000 materialize_unattributed_after_direct_push_estimate_seconds=0.231518
Playground profile_parquet_encode table=test.order_line rows=500000 columns=10 input_values=5000000 parquet_bytes=16273146 total_seconds=0.296025 schema_seconds=0.000095 writer_open_seconds=0.000006 row_group_open_seconds=0.000001 column_open_seconds=0.000040 datum_conversion_seconds=0.106020 column_write_seconds=0.186013 column_close_seconds=0.003736 row_group_finish_columns_seconds=0.000001 row_group_close_seconds=0.000010 file_finish_seconds=0.000093
```

Compared with the previous direct-append profile:

```text
scanner total:                     1.219587s -> 1.234495s
callback sum:                      0.814910s -> 0.829606s
rows per second:                   409974.9  -> 405023.8
row-value lookup bucket:           0.089333s -> 0.089956s
column value decode:               0.202914s -> 0.203021s
materialize non-lookup overhead:   0.240205s -> 0.250600s
Parquet encode:                    0.290338s -> 0.296025s
```

The profile remains close enough to the prior optimized run to be useful. The new split says that, for this sample, the row-value decode bucket is roughly `0.082s` row-format-v2 conversion plus `0.122s` TiDB `Datum` decode. Direct column-vector push is not the large remaining cost; its sampled estimate is about `0.019s`, leaving about `0.232s` in non-lookup materialization residual.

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
CARGO_BUILD_JOBS=10 cargo test -p packed_to_iceberg --features testexport direct_row_append_rolls_back_partial_values_on_decode_error -- --nocapture
```

Rust checks returned status `0`:

```bash
make format
make clippy
CARGO_BUILD_JOBS=10 cargo clippy -p packed_to_iceberg --features testexport --tests --no-deps
```

The clippy commands still print repository pre-existing `chrono` deprecation warnings outside this loop's `packed_to_iceberg` changes. No warning points at the sampled materialization detail code.

## Hardening decision

No regular test was added.

This loop only adds ignored real-playground observability. A unit test that asserts synthetic timing fields would be a tautological fixture test and would not protect export correctness. The existing decode and direct-append rollback tests still cover the row materialization behavior that the playground observes.

## Boundary review

- No byte-split publish, table overlap, or concurrency setting was made default.
- No new dependency was added.
- The change is test-only profile instrumentation plus a private helper split for the existing v2 scratch fill.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- Edited `components/packed_to_iceberg` functions remain under 100 lines.

## Obvious next delegated loop

Yes. The sampled direct-push estimate is small, while `materialize_unattributed_after_direct_push_estimate_seconds` remains about `0.232s`. The next small loop should split that residual into common-handle/materialized-handle cloning versus profile/control-flow overhead before attempting a broader row-format-v2 decode rewrite.
