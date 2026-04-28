# OPUS: live chunk progress observer

## Intent

前篇 `order_line` 一表行三十一分钟有奇，至末方得 structured chunk facts。长途 probe 若半途无讯，则调度、并发、memory pressure 皆难早判。故今轮取一小而可见之变：`PackedExportContext` 增一观测 hook，使 streamed row chunk 写成 Parquet data file 后，即以 `PackedExportDataFileTiming` 告知调用者；selected-table playground 便据此吐 `Playground live_chunk ...`。

默认不用此 hook，则 publish 如旧；真实 I/O 仍只在 `PackedExportContext` 内行之，observer 所见只是 in-memory timing fact。

调用形如下：

```rust
ctx.set_publish_progress_observer(|timing| {
    eprintln!(
        "part={} shard={} rows={} parquet_bytes={}",
        timing.part_index,
        timing.shard_index,
        timing.row_count,
        timing.parquet_bytes,
    );
});
let facts = ctx.publish_initial_table_under(&resolved_table, warehouse_root).await?;
ctx.clear_publish_progress_observer();
```

并行 publish 时，此讯按 data file 完成先后而来；终局 `last_publish_report()` 仍按 part index 排列，供事后汇总。

## Playground teaching story

为证“未终而可见”，不再重跑 `order_line` 半小时。取 `orders`：此乃同一真实 TPCC300 MinIO packed backup，九百万 rows，十八个 row chunks；足以见 live progress，且四 core / 十六 GiB cap 下约四分钟毕。

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=orders \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

首数条 progress 已在 metadata 写出之前出现：

```text
Playground live_chunk table=test.orders elapsed_seconds=15.344 part=0 shard=0 rows=500000 parquet_bytes=1417919 scan_decode_seconds=13.180 parquet_encode_seconds=2.151 dfs_write_seconds=0.012
Playground live_chunk table=test.orders elapsed_seconds=28.415 part=1 shard=0 rows=500000 parquet_bytes=1417476 scan_decode_seconds=13.084 parquet_encode_seconds=2.142 dfs_write_seconds=0.008
Playground live_chunk table=test.orders elapsed_seconds=41.481 part=2 shard=0 rows=500000 parquet_bytes=1417434 scan_decode_seconds=13.063 parquet_encode_seconds=2.146 dfs_write_seconds=0.007
```

末后总表仍如旧可 grep：

```text
Playground table=test.orders shards=1 parquet_files=18 rows=9000000 parquet_bytes=25516942 max_file_rows=500000 max_file_bytes=1417919 elapsed_seconds=237.448 timing_chunks=18 scan_decode_seconds_sum=235.274 parquet_encode_seconds_sum=38.566 dfs_write_seconds_sum=0.135 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/orders/2/a121061a-928d-4095-969c-9b39a82eba28/test/orders/metadata/00000-e2537e4e-29c7-42ba-b3b2-1a38db384954.metadata.json
```

此教一事：后续若再量 `stock` 或 `order_line`，无需久候全表 metadata；每个 completed Parquet file 已给出 shard、part、rows、bytes、scan/decode、encode、DFS write 诸事实。

## What changed

- `PackedExportContext::set_publish_progress_observer(...)`：设 row-chunk progress observer。
- `PackedExportContext::clear_publish_progress_observer()`：去之。
- Parallel write queue 于 worker 写毕 data file 后触发 observer；sequential path 于每 part 写毕后同样触发。
- Selected-table / customer / all-table playground helper 设 observer，并打印 `Playground live_chunk ...`。

## Hardened behavior

此轮没有另立新 test；另立一枚只看 callback 被调用之小 test，易成 happy-path single-point。取而代之，把断言并入既有 `playground_build_iceberg_table_batch_from_packed_export_context`：该 test 已经通过 in-process snapshot publish 一张表，今又断言 observer 看到的 timing 与 `last_publish_report().data_files` 一致且非空。

Test-hardening 自检：此非 synthetic echo；它经由 `SnapshotKvScanner`、decode、Parquet encode、object write、manifest metadata 之既有业务链路。新增断言虽专验 observer seam，但寄于较宽 publish feature test，不另造孤立 happy-path case。

## Validation

Targeted snapshot publish feature test：

```text
cargo test -p packed_to_iceberg --features testexport playground_build_iceberg_table_batch_from_packed_export_context -- --nocapture

running 1 test
test tests::playground_build_iceberg_table_batch_from_packed_export_context ... ok
```

Real selected-table TPCC300 playground under the required cap completed as above:

```text
test tests::Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 44 filtered out; finished in 237.89s
```

`make format` completed. `make clippy` completed; the workspace still prints pre-existing deprecation warnings outside this change, while `packed_to_iceberg` itself emitted no new warning in the run.

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- The new observer sees only `PackedExportDataFileTiming`; it receives no `Dfs`, scanner, context I/O handle, object writer, or metadata builder.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped. The publish workers clone only the internal writer handle and an observer callback handle.
- Metadata, parquet, resolved table, and report types remain in-memory facts.
- No new dependency was added.
- Functions under `components/packed_to_iceberg` remain under 100 lines.

## Next pressure

Obvious next delegated loop remains performance-facing rather than observability-facing: use these live facts to decide whether a larger table (`stock` or `order_line`) needs finer scan parallelism, better shard splitting, or scale-out partitioning before another full all-table attempt.
