# OPUS: bounded data-file write queue

## Intent

前篇既已将 `test.customer` 切为二十枚 row chunk，然 publish 之律仍是：scan 一 chunk，encode 一 Parquet，write 一 object，然后方行下一 chunk。于是四 core 之机，多时只做一枚 data file 之事；九百万 rows 虽已不成巨物，十五分钟 all-table 之愿仍远。

今轮取最小有益一步：旧 public spell 不易：

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, "tmp/warehouse-root")
    .await?;
```

变者在 spell 之后。`publish_initial_table_under` 于 row chunk 扫出之后，不再亲自逐枚 encode/write 至尽；它把已成之 `IcebergColumnBatch` 放入有界队列。队列同时至多三枚 data-file job：各 job 于 blocking worker 编 Parquet，再用 context 内部 I/O handle 写 DFS。前台则继续扫下一 chunk。三枚 job 加一条 scan 前台，正合四 core playground 之 budget。

## Bounded Data File Write Queue

今法形如：

```text
foreground: scan row chunk -> build IcebergColumnBatch -> enqueue part N
worker 0..2: encode Parquet bytes -> write DFS object -> return DataFile descriptor
foreground: collect descriptors in part order -> write manifest -> write metadata
```

队列之界为：

```rust
const INITIAL_DATA_FILE_WRITE_CONCURRENCY: usize = 3;
```

此数非 public knob。调用者不须知 shard，不须知 scanner，不须知 DFS handle。若当前 future 不在 Tokio runtime 中，publish 仍走旧 sequential path，以免把 runtime 之要求泄给 caller。真实 MinIO playground 以 DFS runtime 驱动，故走并行 path。

为守边界，新增之 I/O 能力藏于 crate-private `PackedExportObjectWriter`。它只从 `PackedExportContext` 内部取出，持有内部 `PackedExportIo`，不使 `PackedExportContext` `Clone`，亦不以 `Arc<PackedExportContext>` 行世。`ResolvedExportTable`、metadata type、Parquet batch type 仍只做内存转换；真实 read/write 仍归 context seam 之内。

## Playground teaching story

旧象如下：同一 `test.customer`，row chunk 已成二十 files，然逐枚 publish，时近十四分半：

```text
Playground table=test.customer shards=4 parquet_files=20 rows=9000000 parquet_bytes=4460966489 max_file_rows=500000 max_file_bytes=247823585 elapsed_seconds=854.014
```

今仍不取 synthetic。只导 `test.customer` 一表，因此前 OPUS 已证此表为瓶颈；全 TPCC 九表会越过一轮人时，而此 slice 仍经 MinIO/S3、packed meta、snapshot scan、Parquet encode、DFS write、manifest、metadata 全链路：

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

校正后之 output：

```text
Playground table=test.customer shards=4 parquet_files=20 rows=9000000 parquet_bytes=4460966489 max_file_rows=500000 max_file_bytes=247823585 elapsed_seconds=528.279 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/customer-chunks/2/b5e6a911-5361-47fb-ae75-c455c4167bd6/test/customer/metadata/00000-9c5be68f-de94-433c-bdb6-7435962cd69e.metadata.json
```

于是可知：

- public call 面未变；
- `test.customer` 仍九百万 rows，二十 Parquet files，单 file 仍不越五十万 rows；
- elapsed 由 854.014 秒降至 528.279 秒，约快 38%；
- 其时已在 `taskset -c 0-3` 与 `ulimit -v 16777216` 下得之。

此尚非 all-table 十五分钟之终局，然已把 customer 之最慢一表由“几吞尽 budget”降为“可为余表留时”。

## Hardened behavior

未增 regular unit test。此轮所改乃 throughput 与 bounded scheduling；synthetic 小表只能证明同样 bytes 回来，易成 tautological fixture，亦难证四 core 下之收益。既有 ignored real playground 仍为本轮探针，并以真实 `test.customer` 断言 row count、file count、row limit。

Targeted small publish validation 仍过：

```text
test tests::playground_publish_initial_iceberg_table_to_s3_dfs ... ok
```

Real TPCC300 customer playground 亦过，见上。`make format` clean。`make clippy` 完成；workspace 仍报既有 unrelated chrono deprecation warnings。`packed_to_iceberg` 另以 `cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings` 过，未生本 crate warning。

## Boundary review

- `PackedExportContext` 未 `Clone`，未被 `Arc` 包裹。
- 共享 I/O 能力为 crate-private `PackedExportObjectWriter`，不出 production API。
- `Dfs`、`SnapshotKvScanner`、context I/O type 未成为 caller 参数。
- public publish seam 仍是 `&mut PackedExportContext` 方法。
- data-file descriptors 按 part index 排序后入 manifest，故 worker 完成次序不影响 metadata 叙述。
- 并发上界为三，队列中至多三枚 row chunk 参与 encode/write；memory 不随二十 chunk 全量膨胀。

## Next pressure

今轮 output 显示 files 仍多在数十秒间隔落下，scan、decode、encode 仍可能交错受限。下一轮若继续 delegation，宜在同一 real playground 上加 per-chunk timing facts（scan/decode、Parquet encode、DFS write 分开），再决定是并行 scan shard，抑或调 row limit / encode path。
