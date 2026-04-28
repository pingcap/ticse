# OPUS: all TPCC budget proof

## Intent

前篇既使 `test.customer` 于四 core、十六 GiB virtual-memory cap 下落为约二百九十三秒，今轮不再先改 production path。最小有益一步，乃持同一 public seam：

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, warehouse_root)
    .await?;
```

而问全 TPCC business tables：此 seam 今可否于十五分钟内尽数化 Parquet、写入 DFS-backed Iceberg warehouse？

Playground 已有 all-table budget report，故本轮只取真实 packed backup 试之。若 budget gate 已能证明不能及期，则其 caller-visible 价值即是给后继调优一条实数界：先知“未达标”，并知当前最慢已见表与 stage sum。

## Playground teaching story

令同一真实 MinIO packed meta 作源，束于四枚 CPU 与十六 GiB virtual memory：

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report \
  -- --ignored --nocapture --test-threads=1
```

此 all-table playground 先按 scaleout priority 逐表 publish，并于每表后估算：若已用秒数加“当前平均每表秒数 × 剩余表数”已过 900 秒，则十五分钟之问已得否证，遂止。此非 full success path；是 budget proof path。

Compact report 如下：

| table | shards | rows | parquet files | parquet bytes | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.district` | 1 | 3,000 | 1 | 251,965 | 0.190 | 0.098 | 0.066 | 0.006 |
| `test.item` | 1 | 100,000 | 1 | 7,540,830 | 3.075 | 2.035 | 0.998 | 0.021 |
| `test.customer` | 4 | 9,000,000 | 20 | 4,460,966,489 | 290.304 | 517.647 | 332.986 | 9.355 |
| `test.history` | 1 | 9,000,000 | 18 | 195,362,414 | 207.121 | 203.124 | 71.035 | 0.506 |

其总行曰：

```text
Playground budget proof: exported_tables=4 remaining_tables=5 elapsed_seconds=501.568 budget_seconds=900 slowest_table=test.customer
Playground tpcc300 all-table parquet export: exported_tables=4 target_tables=9 rows=18103000 parquet_files=40 parquet_bytes=4664121698 elapsed_seconds=501.568 budget_seconds=900 budget_met=false slowest_table=test.customer slowest_seconds=290.304 warehouse_root=tmp/packed-to-iceberg-playground/all-tpcc/2/9424da99-cce6-46b2-86f3-42d41b6a901e
```

此教二事：

1. 目前十五分钟全表目标未成。四表已耗 501.568 秒；余五表以当前平均速率推之，必过 900 秒。
2. 已见最慢仍是 `test.customer`，但 `test.history` 虽仅一 shard，scan/decode sum 亦有 203.124 秒。DFS write 总和仍小，故 object write 非今之壅处。

因 playground 自身 budget gate 已发，今轮未继续强行导余五表。此即本轮之 concrete blocker：继续导 `orders`、`new_order`、`warehouse`、`stock`、`order_line` 将不再改变“十五分钟内不能完成”的答案，且会消耗远超本轮所需之真实 MinIO time。

## Hardened behavior

未增 regular unit test，亦未改 playground code。此轮所证乃真实 packed backup、真实 DFS write、真实 CPU/memory cap 下之 wall-clock budget fact；若把“当前必慢于十五分钟”固化为普通测试，会随后续优化而成为反向负担。既有 ignored playground 已覆盖可观测 report shape：逐表 row/file/timing，及 final `budget_met=false` / `true`。

## Validation

Targeted real playground completed under the requested resource cap:

```text
test tests::Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report ... ok

Playground tpcc300 all-table parquet export: exported_tables=4 target_tables=9 rows=18103000 parquet_files=40 parquet_bytes=4664121698 elapsed_seconds=501.568 budget_seconds=900 budget_met=false slowest_table=test.customer slowest_seconds=290.304 ...
```

No Rust files changed, so `make format` and `make clippy` were not required for this loop.

## Boundary review

- Production API unchanged: caller still enters publish through `PackedExportContext`.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped.
- No DFS, scanner, or context I/O type was exposed as a new production parameter.
- Metadata, parquet, resolved table, and report values remain in-memory shapes.
- No function in `components/packed_to_iceberg` was edited.

## Next pressure

Obvious next delegated loop: choose the next measurement that reveals why the all-table budget misses after four exported tables. The cleanest small seam is likely a real playground run/report focused on the next unexported large table (`orders`, `stock`, or `order_line`) or a no-break all-table reporting mode, so that the next slowest table/stage is known rather than inferred.
