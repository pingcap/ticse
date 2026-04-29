# OPUS: materialize residual split

## Intent

This loop turns the large residual materialization bucket into more specific evidence without changing export behavior.

The previous optimized `order_line` sample left about `0.232s` in `materialize_unattributed_after_direct_push_estimate_seconds`. That bucket sits after row-value lookup, row-format-v2 conversion, TiDB `Datum` decode, and direct column-vector push have already been estimated. The natural suspects were:

- cloning common-handle datums from the decoded handle scratch into the export columns,
- pushing row-value datums versus handle datums into the column vectors,
- profile/control-flow overhead around the per-column source loop.

The playground now samples those suspects on the same fixed stride as the earlier materialization detail. Production decode and publish behavior remain unchanged.

## Playground teaching story

Let us ask the release playground to profile the same real TPCC300 `order_line` sample:

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=10 taskset -c 0-9 \
  cargo test --release -p packed_to_iceberg --features testexport \
  Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample \
  -- --ignored --nocapture --test-threads=1
```

The profile now keeps the older direct-push total and adds its split:

```text
Playground profile_scan_decode table=test.order_line shards=3 sample_rows=500000 row_limit=500000 key_bytes=25500000 value_bytes=31593129 scanner_total_seconds=1.293753 scanner_outside_callback_seconds=0.431348 callback_seconds_sum=0.862404 rows_per_second=386472.7
Playground profile_decode_breakdown table=test.order_line keyspace_strip_seconds=0.013818 record_key_check_seconds=0.011723 row_value_cut_seconds=0.061887 row_value_cut_setup_seconds=0.009545 row_value_cut_call_seconds=0.018715 common_handle_decode_seconds=0.074561 int_handle_decode_seconds=0.011247 column_materialize_seconds=0.575758 column_value_decode_seconds=0.211989 column_materialize_overhead_seconds=0.363769 column_append_seconds=0.010243
Playground profile_materialize_detail table=test.order_line row_cols_dict_get_seconds=0.096540 column_value_decode_seconds=0.211989 row_value_v2_conversion_estimate_seconds=0.084828 row_value_v2_conversion_sampled_values=697 row_value_v2_conversion_values=2856555 row_value_datum_decode_estimate_seconds=0.132373 row_value_datum_decode_sampled_values=697 row_value_datum_decode_values=2856555 value_decode_unattributed_seconds=0.000000 materialize_non_lookup_overhead_seconds=0.267229
Playground profile_materialize_push_detail table=test.order_line direct_push_sampled_estimate_seconds=0.015893 direct_push_sampled_values=1220 direct_push_values=5000000 row_value_direct_push_estimate_seconds=0.008168 row_value_direct_push_sampled_values=732 row_value_direct_push_values=3000000 handle_direct_push_estimate_seconds=0.007725 handle_direct_push_sampled_values=488 handle_direct_push_values=2000000 materialize_unattributed_after_direct_push_estimate_seconds=0.251335
Playground profile_materialize_residual_detail table=test.order_line common_handle_materialize_estimate_seconds=0.009459 common_handle_materialize_sampled_values=488 common_handle_materialize_values=2000000 int_handle_materialize_estimate_seconds=0.000000 int_handle_materialize_sampled_values=0 int_handle_materialize_values=0 materialize_control_flow_estimate_seconds=0.241876
Playground profile_parquet_encode table=test.order_line rows=500000 columns=10 input_values=5000000 parquet_bytes=16273146 total_seconds=0.302064 schema_seconds=0.000097 writer_open_seconds=0.000007 row_group_open_seconds=0.000001 column_open_seconds=0.000062 datum_conversion_seconds=0.108921 column_write_seconds=0.188976 column_close_seconds=0.003894 row_group_finish_columns_seconds=0.000001 row_group_close_seconds=0.000009 file_finish_seconds=0.000086
```

Against the previous sampled-materialization run:

```text
scanner total:                         1.234495s -> 1.293753s
callback sum:                          0.829606s -> 0.862404s
rows per second:                       405023.8  -> 386472.7
row-value lookup bucket:               0.089956s -> 0.096540s
column value decode:                   0.203021s -> 0.211989s
row-format-v2 conversion estimate:     0.082336s -> 0.084828s
TiDB Datum decode estimate:            0.121824s -> 0.132373s
direct push sampled estimate:          0.019082s -> 0.015893s
materialize residual after direct push: 0.231518s -> 0.251335s
Parquet encode:                        0.296025s -> 0.302064s
```

The added sampled buckets show that the common-handle clone/copy path is not the main residual for `order_line`: cloning two million handle datums estimates to about `0.009s`. Direct vector push is also small: about `0.008s` for row-value datums and `0.008s` for handle datums. The remaining estimated materialization control-flow/profile bucket is about `0.242s`.

That means an immediate common-handle move-once optimization would not address the current dominant CPU bucket. The next CPU cut should first remove or calibrate profiling/control-flow overhead, or inspect the row-source loop shape, before a broad row-format-v2 decoder rewrite.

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

The clippy commands still print repository pre-existing `chrono` deprecation warnings outside this loop's `packed_to_iceberg` changes. No warning points at the residual split instrumentation.

## Hardening decision

No regular test was added.

This loop only changes ignored real-playground observability. A unit test that asserts synthetic timing counters would be a tautological fixture test and would not protect export correctness. The existing decode and direct-append rollback tests still cover the row materialization behavior that the playground observes.

## Boundary review

- No byte-split publish, table overlap, or concurrency setting was made default.
- No new dependency was added.
- The change is test-only profile instrumentation plus one glossary term.
- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` was not made `Clone` and was not wrapped in `Arc`.
- No DFS, scanner, or context I/O type was exposed as a normal production API parameter.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- Edited `components/packed_to_iceberg` functions remain under 100 lines.

## Obvious next delegated loop

Yes. The new split says `order_line` is not dominated by common-handle cloning or direct vector push. The next smallest loop should explain the `~0.242s` materialization control-flow/profile bucket, for example by comparing the current profiled path with a lower-instrumentation profile that preserves only outer buckets, before changing decoder structure.
