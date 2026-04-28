# OPUS: row-key split publish opt-in

## Intent

前篇已能作 Row-Key Split Plan，知 `order_line` 三 shard 可裂为二十段；然此 plan 自身须再扫可见 row key，一次已费约七十余秒。故今轮不遽改 default，而作一小而可见之 publish seam：调用者若愿支付 planning pass，可令 `PackedExportContext` 以 safe planned row-key ranges 调度 bounded scan queue。

调用之形仍以 context 为唯一 I/O 主体。default spell 不变；欲试 split publish，则先立一项 context intent：

```rust
ctx.enable_publish_row_key_splits(5_000_000)?;
ctx.publish_initial_table_under(&resolved_table, warehouse_root).await?;
```

若不用此 intent，`publish_initial_table_under` 仍循旧 shard-aligned schedule。此乃刻意：真实 `order_line` 量测显示，三 scan workers 下 split range export 本体稍快，而加上 split planning 反较慢；故今日只使 caller 可选择、可观测，不使 default 负此成本。

## Shape of the change

旧 publish queue 只知 shard range：

```text
shard 0 ┐
shard 1 ├─ bounded scan queue ─► bounded Parquet/object write queue
shard 2 ┘
```

今 opt-in path 先由 context 自行取 plan，再把 plan ranges 变为 scan tasks：

```text
plan: shard 0 split 0..6, shard 1 split 0..6, shard 2 split 0..5
          │
          ▼
planned range tasks ─► bounded scan queue ─► bounded Parquet/object write queue
```

此中无 `Dfs`、`SnapshotKvScanner` 或 object writer 流出 public API。`PackedExportPublishReport` 添一段 compact fact：`row_key_split_plan`，载 target rows、shard count、range count、row count、与 plan elapsed。Progress observer 仍只在 data file 完成后触发；planning fact 只入 final report。

## Playground teaching story

先以小 snapshot 教其义。五行 `Analytics.Orders`，target=2，planner 得 `[2, 2, 1]`。继而启用 split publish，仍以同一 public publish spell 落 Iceberg table；manifest 亦得三份 data file，record counts 为 `[2, 2, 1]`。此非仅验 fixture 原样回返：split keys 由 snapshot scanner 导出，再经 publish scanner、Parquet write、manifest read 回证。

```text
cargo test -p packed_to_iceberg --features testexport \
  playground_plan_table_row_key_splits_from_snapshot -- --nocapture

test tests::playground_plan_table_row_key_splits_from_snapshot ... ok
```

再令真实 TPCC300 `order_line` 于四 core / 十六 GiB virtual memory 下行 opt-in split publish：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SPLIT_TARGET_ROWS=5000000 \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

首批 live chunks 约在 99s 现身；其前约 74.7s 是 row-key split planning，随后三 scan workers 同扫 shard 0 之 planned ranges：

```text
Playground live_chunk table=test.order_line elapsed_seconds=98.975 part=2 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=16.961 parquet_encode_seconds=7.285 dfs_write_seconds=0.042
Playground live_chunk table=test.order_line elapsed_seconds=99.092 part=0 shard=0 rows=500000 parquet_bytes=16309698 scan_decode_seconds=16.839 parquet_encode_seconds=7.525 dfs_write_seconds=0.040
Playground live_chunk table=test.order_line elapsed_seconds=99.378 part=1 shard=0 rows=500000 parquet_bytes=16340215 scan_decode_seconds=16.867 parquet_encode_seconds=7.785 dfs_write_seconds=0.040
```

总表如下：

```text
Playground table=test.order_line shards=3 parquet_files=181 rows=90016327 parquet_bytes=2938423545 max_file_rows=500000 max_file_bytes=16350068 elapsed_seconds=1167.911 timing_chunks=181 scan_decode_seconds_sum=3043.760 parquet_encode_seconds_sum=1015.697 dfs_write_seconds_sum=7.285 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/054ca2c4-faaf-4169-93ab-2f1e1a412954/test/order_line/metadata/00000-0bc08ea1-6b7d-4624-a939-e787bbfab213.metadata.json
Playground split_publish table=test.order_line split_ranges=20 split_rows=90016327 split_target_rows=5000000 split_plan_elapsed_seconds=74.685
```

与前篇 persistent shard scan 相较：

| mode | plan s | total s | total minus plan s | rows | files | scan/decode sum s | encode sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| shard-aligned default | 0.000 | 1119.053 | 1119.053 | 90,016,327 | 181 | 3124.987 | 1115.533 |
| opt-in row-key split publish | 74.685 | 1167.911 | 1093.226 | 90,016,327 | 181 | 3043.760 | 1015.697 |

此量说明二事。其一，planned ranges 确能把原 shard wall 切开；扣除 plan，publish 本体快约 25.8s。其二，planning pass 费约 74.7s，净计反慢约 48.9s。故在今日三 scan workers、5M rows/range 之条件下，不宜令 default publish 自动先 plan。

## What changed

- Added `PackedExportContext::enable_publish_row_key_splits(target_rows_per_range)` and `disable_publish_row_key_splits()` as opt-in context intent.
- Let packed publish turn a `PackedExportTableSplitPlan` into bounded scan tasks when the intent is enabled.
- Kept existing shard-aligned publish as the default for `publish_initial_table_under`.
- Added `PackedExportRowKeySplitPublishReport` and attached it to `PackedExportPublishReport` so playgrounds can see planning cost and range count.
- Added `PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SPLIT_TARGET_ROWS` for the real selected-table playground.
- Added `Row-Key Split Publish` to `TERMS.md`.

## Hardened behavior

One regular test was extended: `playground_plan_table_row_key_splits_from_snapshot` now plans five real snapshot rows, rescans the plan ranges, enables split publish, and reads the produced Iceberg manifest counts `[2, 2, 1]`.

Test-hardening judgment: keep it. It is not addition-only, because deleting planned-range publish collapses the manifest back toward one shard/file path. It is not a happy-path single-point assertion, because the same derived boundaries are checked through independent scanner and publish/manifest paths, with a neighbor table present. It is not tautological fixture echo: the split boundaries are derived from visible row keys, not handed in as expected output.

The real TPCC300 probe remains ignored; it is environment-bound and slow, so it stays playground evidence rather than CI hardening.

## Validation

Regular split-plan + split-publish proof:

```text
cargo test -p packed_to_iceberg --features testexport playground_plan_table_row_key_splits_from_snapshot -- --nocapture

test tests::playground_plan_table_row_key_splits_from_snapshot ... ok
```

Default in-process publish/read path still works:

```text
cargo test -p packed_to_iceberg --features testexport playground_build_iceberg_table_batch_from_packed_export_context -- --nocapture

test tests::playground_build_iceberg_table_batch_from_packed_export_context ... ok
```

Real selected-table TPCC300 opt-in split publish under required cap completed:

```text
test tests::Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 46 filtered out; finished in 1168.36s
```

Formatting and linting:

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

`make clippy` completed; workspace still prints existing warnings outside this crate. The strict `packed_to_iceberg` clippy command completed without a warning from this crate. The function length guard over `components/packed_to_iceberg/src/*.rs` found no function above 100 lines.

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped.
- No `Dfs`, `SnapshotKvScanner`, context I/O handle, or object writer type became a production API parameter.
- Split plan and publish report types remain in-memory facts only.
- The bounded scan queue and bounded data-file write queue remain bounded; no row chunks are enqueued without limit.
- Progress observer semantics remain per completed data file; split planning is reported only in `last_publish_report`.
- Default caller ergonomics remain the simple publish spell; split publish is explicit because its real planning cost did not repay itself for current `order_line` settings.
- No new dependency was added.

## Next pressure

The obvious next delegated loop is experimental rather than defaulting this path: seek a configuration that repays the 70s-class planning pass, likely by testing planned-range scan worker count or task ordering under the same four-core cap. Until that proof exists, shard-aligned publish should remain default.
