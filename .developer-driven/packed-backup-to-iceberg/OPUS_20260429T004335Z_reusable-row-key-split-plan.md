# OPUS: reusable row-key split plan

## Intent

前数篇已明：`order_line` 若先作 Row-Key Split Plan，publish body 可免三 shard 原壁之若干迟滞；然 planning pass 自身常七十余秒，故 total 尚不胜 default。今轮取最小可见一着：使 caller 可把已成之 `PackedExportTableSplitPlan` 复用于 publish，令 publish call 内不再重作 planning scan。

调用之形仍归 `PackedExportContext`；plan 只是 in-memory fact，不执 DFS，不执 scanner：

```rust
let plan = ctx
    .plan_table_row_key_splits(&resolved_table, 5_000_000)
    .await?;

let facts = ctx
    .publish_initial_table_under_with_row_key_split_plan(
        &resolved_table,
        "tmp/warehouse/root",
        &plan,
    )
    .await?;
```

Business value 在 repeated run 与 scale-out rehearsal：一份 snapshot/table 之 safe range map 若已由某处取成，后续 publish worker 可直用 range map，而非每次 publish 又先扫 all visible keys。此不令 split publish 成 default；若把 setup planning 一并计入，真实 `order_line` 本轮仍慢于 shard-aligned default。

## Shape of the change

旧 opt-in split publish：

```text
publish call ─► planning scan visible row keys ─► planned scan tasks ─► Parquet/DFS
```

今添 supplied-plan spell：

```text
previously derived plan ─► validate table/shard/key bounds ─► planned scan tasks ─► Parquet/DFS
```

Context 于 publish 前验数事：database/table 名、shard count、range row_count 总和、非空 range 之半开次序、同 shard chain、以及 non-empty plan 对每个当前 shard 之覆盖。验讫，`PackedExportPublishReport.row_key_split_plan.elapsed` 为 zero，示 publish call 未付 planning pass。

## Playground teaching story

小 snapshot 先教 API：五行 `Analytics.Orders`，target=2，plan 得 `[2, 2, 1]`。同一 plan 先走原 opt-in path，再走 supplied-plan path；两次 manifest record counts 俱为 `[2, 2, 1]`，而 supplied-plan publish report 之 planning elapsed 为 zero。此不是 fixture 原样回响：range boundaries 由 snapshot scanner 取成，再经 publish scanner、Parquet writer、manifest reader 复证。

```text
cargo test -p packed_to_iceberg --features testexport \
  playground_plan_table_row_key_splits_from_snapshot -- --nocapture

test tests::playground_plan_table_row_key_splits_from_snapshot ... ok
```

复以 real TPCC300 `order_line` 行四 core / 十六 GiB cap。此 playground 先取 reusable plan，然后以 supplied-plan publish；live chunk elapsed 自 publish start 计，故首批不再含 planning wait：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_REUSE_SPLIT_PLAN_TARGET_ROWS=5000000 \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

Compact progress/result：

```text
Playground reusable_split_plan table=test.order_line ranges=20 rows=90016327 target_rows=5000000 setup_elapsed_seconds=71.739
Playground live_chunk table=test.order_line elapsed_seconds=23.080 part=0 shard=2 rows=500000 parquet_bytes=16338571 scan_decode_seconds=16.126 parquet_encode_seconds=6.911 dfs_write_seconds=0.040
Playground live_chunk table=test.order_line elapsed_seconds=23.343 part=1 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=16.581 parquet_encode_seconds=6.719 dfs_write_seconds=0.040
Playground live_chunk table=test.order_line elapsed_seconds=23.980 part=2 shard=1 rows=500000 parquet_bytes=16339503 scan_decode_seconds=16.730 parquet_encode_seconds=7.209 dfs_write_seconds=0.040
Playground table=test.order_line shards=3 parquet_files=181 rows=90016327 parquet_bytes=2938423545 max_file_rows=500000 max_file_bytes=16350068 elapsed_seconds=1103.251 timing_chunks=181 scan_decode_seconds_sum=3111.699 parquet_encode_seconds_sum=1065.639 dfs_write_seconds_sum=7.256 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/c460b1a6-bc60-4276-a92e-ba0be34c72df/test/order_line/metadata/00000-f38b4d02-efda-4009-87ea-ae08502d060f.metadata.json
Playground reused_split_plan_setup table=test.order_line setup_elapsed_seconds=71.739 publish_plus_setup_seconds=1174.990
Playground split_publish table=test.order_line split_ranges=20 split_rows=90016327 split_target_rows=5000000 split_plan_elapsed_seconds=0.000

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 46 filtered out; finished in 1175.46s
```

今可分辨二时：publish call 自身 `1103.251s`，比旧 default `1119.053s` 略快约 `15.802s`；若把 reusable plan setup `71.739s` 算入，则 `1174.990s`，仍慢于 default 约 `55.937s`。故此 seam 只为已有 plan / repeated publish / 后续 scale-out 而开，不可据此改 default。

| mode | setup/planning s | publish/body s | total incl setup s | rows | files |
| --- | ---: | ---: | ---: | ---: | ---: |
| shard-aligned default | 0.000 | 1119.053 | 1119.053 | 90,016,327 | 181 |
| split publish plans inside publish, 5M | 72.982 | 1086.881 | 1159.863 | 90,016,327 | 181 |
| supplied reusable split plan, 5M | 71.739 | 1103.251 | 1174.990 | 90,016,327 | 181 |

## What changed

- Added `PackedExportContext::publish_initial_table_with_row_key_split_plan(...)`.
- Added `PackedExportContext::publish_initial_table_under_with_row_key_split_plan(...)` for the existing warehouse-root caller shape.
- Publish internals now choose scan tasks from either context intent or a supplied split plan.
- Supplied plans are validated against the current resolved table and current shard-bounded table row-key ranges before scanning.
- The selected-table playground accepts `PACKED_TO_ICEBERG_PLAYGROUND_REUSE_SPLIT_PLAN_TARGET_ROWS` and prints setup time plus publish-plus-setup time.
- Added `Reusable Row-Key Split Plan` to `TERMS.md`.

## Hardened behavior

One regular test was extended: `playground_plan_table_row_key_splits_from_snapshot` now reuses the derived plan through the new public context method and reads the produced manifest counts.

Test-hardening judgment: keep it. It is not addition-only because removing the supplied-plan publish seam breaks the exercised API. It is not a happy-path single-point check because the same derived boundaries pass through independent scanner, Parquet/object write, and Iceberg manifest read paths. It is not tautological fixture echo because expected publish counts are re-derived from real in-process snapshot keys, not handed to the publisher as rows.

## Validation

Targeted correctness:

```text
cargo test -p packed_to_iceberg --features testexport \
  playground_plan_table_row_key_splits_from_snapshot -- --nocapture

1 passed; 0 failed
```

Default in-process publish smoke stayed green:

```text
cargo test -p packed_to_iceberg --features testexport \
  playground_build_iceberg_table_batch_from_packed_export_context -- --nocapture

1 passed; 0 failed
```

Real capped selected-table probe is shown above and completed successfully under `taskset -c 0-3` plus `ulimit -v 16777216`.

Formatting, lint, and local size guard:

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
packed_to_iceberg function length guard: ok
```

`make clippy` completed; workspace still emits pre-existing warnings outside `packed_to_iceberg`. The strict crate clippy command completed without a warning from this crate.

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped.
- No `Dfs`, scanner, context I/O handle, or object writer type became a production API parameter.
- `PackedExportTableSplitPlan` remains an in-memory fact; passing it to context does not grant it I/O power.
- Metadata, parquet facts, resolved table, and publish report types remain descriptive data.
- The bounded scan queue and bounded data-file write queue remain bounded.
- Caller ergonomics stay close to existing publish spells: default publish is unchanged; supplied-plan publish is explicit and narrow.
- Since total including setup remains slower than default for this real run, split publish remains experimental and non-default.

## Obvious next delegated loop

Yes: the next smallest pressure is a no-prepass split hint experiment, bounded to table+shard key ranges, to see whether safe byte/lexicographic ranges can avoid the 70s-class setup altogether without relying on a previously derived plan.
