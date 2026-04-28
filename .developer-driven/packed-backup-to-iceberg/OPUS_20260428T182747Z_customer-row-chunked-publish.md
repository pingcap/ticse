# OPUS: customer row-chunked publish

## Intent

前篇已得一真象：`test.customer` 四 shard，四 Parquet files，九百万 rows，约 4.45GB；一表用时约 864 秒，几尽十五分钟之限。此非 schema 之阻，亦非 metadata 之阻，乃单 shard payload 过巨，进度与内存皆不可细观。

今轮取最小有益一步：仍由旧 seam 发令，然在 shard 内再切 row chunk。调用者之 spell 不改：

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, "tmp/warehouse-root")
    .await?;
```

变者唯所生 data files：大 shard 不复一口吞为一份巨型 Parquet，而是每 `500_000` rows 至多一 file。`PackedExportContext` 仍为唯一 real I/O public type；scanner、DFS、content context 皆不外露。

## Row-Chunked Publish

旧 Shard-Streaming Publish 已能逐 shard 处理：

```text
one shard range -> one ExportColumns -> one Parquet file
```

然 `customer` 之单 shard 约二百余万 rows，故一 file 可逾 1GB。今改作：

```text
one shard range -> many row-limited ExportColumns -> many Parquet files
```

同步 scan worker 每次自当前 key 起读，满 `INITIAL_DATA_FILE_ROW_LIMIT = 500_000` rows 即停，并以 last key 之后的最小 key 续扫。publish side 写完一 chunk，方取下一 chunk；memory law 遂成“一 row chunk 加一 Parquet payload”，非“一整 shard 加一 Parquet payload”。

为免 chunk path 多余复制，fresh field id 亦添一条 consume-self 内部路：

```rust
let batch = table
    .build_iceberg_table_batch(chunk.columns)?
    .into_fresh_field_ids()?;
```

Public `with_fresh_field_ids(&self)` 仍在，旧 caller 无感。

## Playground teaching story

先看旧题所露之病：

```text
Playground table=test.customer shards=4 parquet_files=4 rows=9000000 parquet_bytes=4450263811 elapsed_seconds=863.579
```

四 files，故每 file 约 1.1GB；playground 只见四次落盘，难知一 shard 内何处耗时。

今试一真数据 slice，仅导 `test.customer`，因全 TPCC 九表仍会耗尽人时；此 slice 正对瓶颈表，且仍经 MinIO/S3 与 `PackedExportContext` 完整路径：

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

校正后之核心 output：

```text
Playground table=test.customer shards=4 parquet_files=20 rows=9000000 parquet_bytes=4460966489 max_file_rows=500000 max_file_bytes=247823585 elapsed_seconds=854.014 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/customer-chunks/2/97c0ea0e-2209-42bf-8243-cf5f8ddc08a4/test/customer/metadata/00000-996320e4-6c7d-4dcc-9dc1-d60665984d0c.metadata.json
```

于是可见：

- `customer` 仍九百万 rows；
- Parquet files 由 4 增至 20；
- 单 file row 上界正为 500,000；
- 最大 Parquet file 约 247.8MB，不复 1GB 级；
- 单表耗时约 854 秒，略低于前次，但仍不足以使九表十五分钟达标。

此轮价值不宣称已达 budget；其价值是将最大 payload 降阶，并令下一轮可按 file/chunk 粒度观测与并行。

## Hardened behavior

新增者为 ignored real playground：

```text
Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report
```

它非默认 hardened unit test。它依赖本地 MinIO 与真实 TPCC300 backup，并写约 4.46GB Parquet；故保留为 Playground 教具与回归探针。其 assertions 只护住本轮事实：`test.customer` row count、files 多于 shard、max file rows 不越 row limit。

未增 regular unit test。理由：此行为的价值在真实 object-store 与真实 packed backup 下显形；synthetic 小表难证明 customer 瓶颈已被切细，反易成 tautological fixture。

## Boundary review

- `PackedExportContext` 未 `Clone`，未被 `Arc` 包裹。
- 新 scan chunk helper 均为 crate-private；DFS、scanner、context I/O type 未成为 production API 参数。
- metadata、Parquet、resolved table types 仍只做 memory conversion。
- Public publish call 面未变，caller 不必知 shard 或 row chunk。
- 新 file naming 以 monotonic part index 产生 data files；manifest / metadata 仍由 descriptors 汇总，Iceberg reader 由 metadata location 入门。

## Validation

Targeted publish tests passed after the change:

```text
test tests::playground_publish_initial_iceberg_table_to_s3_dfs ... ok
test tests::playground_build_iceberg_table_batch_from_packed_export_context ... ok
```

The second test covers the `publish_initial_table_under` path on an in-process snapshot, hence the row-chunked publish route for a small table. Real TPCC300 customer playground passed under 4 CPU cores and 16GiB virtual-memory cap, yielding the 20-file report above.

Formatting completed. Workspace clippy completed; output retained existing unrelated chrono deprecation warnings in other crates. The changed crate also passed `cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings`; the same stricter command without `--no-deps` is blocked before this crate by an existing `log_wrappers` self-named-constructor lint.
