# OPUS: order_line scan worker coverage

## Intent

前测 `order_line` 三 shard，而 bounded shard scan queue 仅二 scan workers。其分工如 `0,2 / 1`：shard 2 须待 shard 0 之后方始，虽有 live progress，长尾犹在。今轮取最小可见之改：scan worker 上限由二进三，使 TPCC300 `order_line` 三 shard 皆得同时开工；public spell 不变：

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, warehouse_root)
    .await?;
```

调用者仍只见同一 `PackedExportContext`。变化在内部 scheduler：scan/decode 前级多一 worker，后级 bounded Parquet/object write queue 仍三 worker，queue 仍有界，故 memory 不随 chunk 数纵放。

## Shape of the change

旧形：

```text
scan worker A: shard 0, then shard 2  ┐
scan worker B: shard 1                ├─ one-slot scan queue ─► 3 write workers
```

今形：

```text
scan worker A: shard 0  ┐
scan worker B: shard 1  ├─ one-slot scan queue ─► 3 write workers
scan worker C: shard 2  ┘
```

故此轮名曰 Scan Worker Coverage：worker count 至少覆 table shard fan-out，则每 shard 首个 row chunk 不再排队等同 worker 上之前一 shard。

## Playground teaching story

令真实 MinIO packed backup 仍点名 `order_line`，并以四 core / 十六 GiB virtual memory 约束之：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

首批 live chunks 即见三 shard 同发；completion order 可乱，part index 仍由 publish coordinator 赋之：

```text
Playground live_chunk table=test.order_line elapsed_seconds=21.911 part=0 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=16.160 parquet_encode_seconds=5.708 dfs_write_seconds=0.043
Playground live_chunk table=test.order_line elapsed_seconds=23.932 part=2 shard=2 rows=500000 parquet_bytes=16338571 scan_decode_seconds=16.857 parquet_encode_seconds=7.025 dfs_write_seconds=0.040
Playground live_chunk table=test.order_line elapsed_seconds=23.978 part=1 shard=1 rows=500000 parquet_bytes=16339503 scan_decode_seconds=16.799 parquet_encode_seconds=7.137 dfs_write_seconds=0.041
```

末行总表：

```text
Playground table=test.order_line shards=3 parquet_files=181 rows=90016327 parquet_bytes=2938423545 max_file_rows=500000 max_file_bytes=16350068 elapsed_seconds=1139.686 timing_chunks=181 scan_decode_seconds_sum=3184.939 parquet_encode_seconds_sum=1052.354 dfs_write_seconds_sum=10.241 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/b992dc8d-2b14-4507-b75d-2e29c058e011/test/order_line/metadata/00000-34bae013-d6a4-43b0-9b16-ecd2583e9c17.metadata.json
```

与前测二 worker 相较：

| scan workers | elapsed s | rows | parquet files | scan/decode sum s | encode sum s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 1911.197 | 90,016,327 | 181 | 2927.456 | 868.605 |
| 3 | 1139.686 | 90,016,327 | 181 | 3184.939 | 1052.354 |

wall-clock 省约 771.5s（约四成）。sum 反升，示三 scan workers 与三 encode workers 在四 core 上争 CPU；然三 shard 不复串尾，故总时大降。按 shard 合计如下：

| shard | chunks | rows | parquet bytes | scan/decode sum s | encode sum s | DFS write sum s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 65 | 32,391,148 | 1,057,299,512 | 1135.758 | 346.314 | 5.555 |
| 1 | 62 | 30,996,196 | 1,011,690,451 | 1096.588 | 369.429 | 2.518 |
| 2 | 54 | 26,628,983 | 869,433,582 | 952.590 | 336.616 | 2.166 |

此教二事：一者，`order_line` 之大瓶颈确是 shard scan coverage，非 DFS write；二者，三 worker 后单表仍约十九分钟，尚未入十五分钟，全表更未可轻言达标。

## What changed

- `INITIAL_DATA_FILE_SCAN_CONCURRENCY` 从 `2` 改为 `3`。
- 注释明示此三 worker 是为四 core playground 下覆盖 TPCC300 `order_line` 三 shard fan-out。
- `TERMS.md` 增 `Scan Worker Coverage`，说明 bounded shard scan queue 何谓覆盖一表 shard fan-out。

## Hardened behavior

未增 regular unit test。若固化“scan worker count 等于三”或“part 0/1/2 来自三 shard”，只会测 scheduler 常数与 synthetic ordering，易成 addition-only / happy-path single-point。今轮价值在真实 packed backup 的 wall-clock 与 live progress；既有 ignored real playground 已断言 selected table 行数非零、Parquet files 非零、timing chunks 与 files 相等、且每 chunk 非空。

## Validation

Small in-process publish/read path：

```text
cargo test -p packed_to_iceberg --features testexport playground_build_iceberg_table_batch_from_packed_export_context -- --nocapture

test tests::playground_build_iceberg_table_batch_from_packed_export_context ... ok
```

Real selected-table TPCC300 playground under required cap completed；compact output shown above：

```text
test tests::Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 44 filtered out; finished in 1140.16s
```

Formatting and linting:

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

`make clippy` completed; workspace still prints pre-existing deprecation/dead-code warnings outside this crate, while `packed_to_iceberg` emitted no new warning in the strict crate run.

Function length guard over `components/packed_to_iceberg/src/*.rs` found no function above 100 lines.

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped.
- No `Dfs`, `SnapshotKvScanner`, `PackedExportContext`, or object writer type became a production API parameter.
- Scan queue, write queue, and object writer remain crate-private internals; metadata/parquet/resolved table/report types remain in-memory facts.
- Existing bounded write queue and one-slot scan queue remain in place; only scan worker cap changed from two to three.
- No new dependency was added.

## Next pressure

Obvious next delegated loop is no longer “cover all `order_line` shards”; that is done. The next pressure is to cut the remaining single-shard scan/decode wall, likely by splitting each large shard range into finer parallel ranges or by explicit scale-out partitioning, because even fully covered `order_line` still takes about 1139.7 seconds under the four-core cap.
