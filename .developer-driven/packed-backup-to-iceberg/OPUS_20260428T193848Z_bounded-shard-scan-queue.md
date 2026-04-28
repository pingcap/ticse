# OPUS: bounded shard scan queue

## Intent

前篇以 timing report 问 `test.customer`，得一明数：二十枚 row chunk 之 scan/decode 合约五百二十一秒，Parquet encode 合约三百三十一秒，DFS write 不及十秒。既 DFS 非壅处，则再增 object write worker 无益。

今轮取最小有益一步：public spell 仍不易：

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, warehouse_root)
    .await?;
```

但 packed publish 内部不复一条 foreground scan 逐 shard 独行。今置 bounded shard scan queue：至多二名 scan worker，各持 context 内部之 snapshot scanner handle，按 shard range 顺次产出 row chunk；队列 buffer 仅一格，随后仍喂入既有三名 bounded data-file write worker。于是 scan/decode 可跨 shard 相叠，而在途 batch 仍有上界。

## Shape of the change

原来之形大略如此：

```text
scan shard 0 chunk 0 -> encode/write queue
scan shard 0 chunk 1 -> encode/write queue
...
scan shard 1 chunk 0 -> encode/write queue
```

今为：

```text
scan worker A: shard 0, then shard 2  ┐
                                      ├─ bounded shard scan queue (1 batch)
scan worker B: shard 1, then shard 3  ┘
                                      └─ existing bounded data-file write queue (3 jobs)
```

此 queue 是 crate-private。caller 不得、亦不必传 `Dfs`、`KvScanner`、或 context I/O type。`PackedExportContext` 自身仍非 `Clone`，亦未入 `Arc`；worker 只得 context 内部已有之 cloneable scanner handle，与 encode/write worker 使用内部 object writer 同义。

Row chunk 仍以 `INITIAL_DATA_FILE_ROW_LIMIT = 500_000` 为界。Part number 由 publish coordinator 在收到 batch 时单调给出；故并行后 part 序可显 scan 到达次序，而非强称 key order。Iceberg data file 互不依赖，manifest 仍按 part index 排列。

## Playground teaching story

先以旧 report 为问：若 full chunk scan/decode 近三十秒，而四 shard 各自独立，则何以令 shard 互相等候？令二名 scan worker 同时读不同 shard，再仍由旧 write queue 编 Parquet。

同一真实 MinIO packed backup，同一四 core 与 16 GiB virtual-memory cap 下，再导 `test.customer`：

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

其总行曰：

```text
Playground table=test.customer shards=4 parquet_files=20 rows=9000000 parquet_bytes=4460966489 max_file_rows=500000 max_file_bytes=247823585 elapsed_seconds=292.773 timing_chunks=20 scan_decode_seconds_sum=525.087 parquet_encode_seconds_sum=333.551 dfs_write_seconds_sum=9.696 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/customer-chunks/2/bdd7736b-a68b-4266-bef5-c5a827594349/test/customer/metadata/00000-e946cfb2-2ffd-4afc-89f9-42cffa796408.metadata.json
```

逐 chunk 观之：

| part | shard | rows | parquet bytes | scan/decode s | parquet encode s | DFS write s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 500000 | 247713201 | 28.596 | 18.032 | 0.530 |
| 1 | 1 | 500000 | 247782737 | 28.695 | 18.056 | 0.521 |
| 2 | 1 | 500000 | 247710762 | 28.522 | 18.261 | 0.535 |
| 3 | 0 | 500000 | 247723871 | 28.989 | 18.112 | 0.538 |
| 4 | 1 | 500000 | 247809238 | 29.073 | 18.205 | 0.524 |
| 5 | 0 | 500000 | 247802338 | 29.134 | 18.214 | 0.532 |
| 6 | 1 | 500000 | 247818577 | 29.065 | 18.248 | 0.538 |
| 7 | 0 | 500000 | 247775940 | 29.020 | 19.347 | 0.540 |
| 8 | 0 | 210354 | 104605961 | 12.545 | 9.972 | 0.247 |
| 9 | 1 | 500000 | 247728835 | 31.167 | 18.911 | 0.520 |
| 10 | 1 | 139582 | 69653153 | 8.330 | 5.413 | 0.166 |
| 11 | 2 | 500000 | 247731110 | 29.557 | 19.209 | 0.539 |
| 12 | 3 | 500000 | 247763129 | 29.446 | 18.425 | 0.538 |
| 13 | 2 | 500000 | 247823585 | 29.419 | 18.309 | 0.539 |
| 14 | 3 | 500000 | 247782514 | 28.970 | 18.265 | 0.543 |
| 15 | 2 | 500000 | 247710918 | 29.156 | 18.223 | 0.551 |
| 16 | 3 | 471906 | 233840181 | 27.481 | 17.312 | 0.528 |
| 17 | 2 | 500000 | 247757807 | 29.051 | 18.150 | 0.529 |
| 18 | 2 | 500000 | 247719135 | 28.592 | 18.151 | 0.525 |
| 19 | 2 | 178158 | 88713497 | 10.279 | 6.733 | 0.215 |

此表有二教：

1. scan/decode sum 仍约五百二十五秒，说明单 chunk 成本未被粉饰；wall-clock 却由前篇约五百三十九秒降为二百九十三秒，乃 shard scan 相叠之功。
2. part 0/1 分别出自 shard 0/1，后续亦交错；此正是 scan queue 在发挥，而 DFS write 仍只占约十秒总和。

于是可界定 `test.customer` 今日主压：单 worker scan path 每 500k rows 仍约二十九秒；二 worker 已把 customer publish 降至约四分五十三秒。若欲再进，须审 scan/decode 本身成本、row chunk memory、或让 encode 与 scan 更精细地按 CPU budget 调和。

## Hardened behavior

未增 regular unit test。此改动之价值在真实 packed backup 上的 scheduling 与 wall-clock；若以 synthetic fixture 固化“二 worker 必快”，易成 addition-only 或 tautological fixture。既有 ignored real playground 已守住可见形状：`test.customer` 行数为 9,000,000，`timing_chunks == parquet_files`，且每 timing row 皆非空；今轮沿用之。

## Validation

Small in-process publish path passed:

```text
test tests::playground_publish_initial_iceberg_table_to_s3_dfs ... ok
```

Real TPCC300 customer playground passed under four cores and 16 GiB virtual-memory cap; output shown above:

```text
test tests::Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report ... ok
```

Formatting completed clean. `make clippy` completed; workspace still emits pre-existing chrono/dead-code warnings outside this change. The stricter local guard for this crate also completed:

```text
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` is still not `Clone`, and is not wrapped in `Arc`.
- Parallel scan uses only crate-private worker structs and context-owned scanner handle; no DFS/scanner/context I/O type becomes a production API parameter.
- Metadata, parquet, resolved table, and batch values remain in-memory conversion shapes.
- Existing bounded data-file write queue is unchanged at three jobs; new scan queue is bounded to two workers and one buffered batch.
- Functions in `components/packed_to_iceberg` remain under 100 lines.

## Next pressure

Obvious next delegated loop: run the all-business-table TPCC300 playground with the new shard scan queue to see whether the fifteen-minute budget is now met, or else identify the next slowest table/stage from the same report stream.
