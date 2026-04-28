# OPUS: selected TPCC table probe

## Intent

前篇 all-table budget gate 至 `history` 而止，余表之真实耗时未明。今轮不改 production export path，惟添一条可点名单表之 real playground：

```bash
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=orders \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

其益在 caller-visible diagnostic：同一真实 MinIO packed backup、同一 `PackedExportContext::publish_initial_table_under(...)` seam、同一 DFS-backed Iceberg write，可量任一 TPCC business table。默认表为 `orders`，因其正是 budget gate 之后第一张未量大表。

## Playground teaching story

束四 CPU 与十六 GiB virtual memory，点名 `orders`：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=orders \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

Compact report 如下：

| table | shards | rows | parquet files | parquet bytes | max file rows | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.orders` | 1 | 9,000,000 | 18 | 25,516,942 | 500,000 | 233.398 | 231.223 | 38.607 | 0.128 |

一行原文，可供后人 grep：

```text
Playground table=test.orders shards=1 parquet_files=18 rows=9000000 parquet_bytes=25516942 max_file_rows=500000 max_file_bytes=1417919 elapsed_seconds=233.398 timing_chunks=18 scan_decode_seconds_sum=231.223 parquet_encode_seconds_sum=38.607 dfs_write_seconds_sum=0.128 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/orders/2/3620b859-8e52-4895-9c62-9aa097494012/test/orders/metadata/00000-42bc98ca-6bd5-4cae-9c84-4d627eb12b81.metadata.json
```

十八 chunk 皆为 500,000 rows；每 chunk scan/decode 约 12.76--12.89 秒，Parquet encode 约 2.14--2.15 秒，DFS write 约 0.007 秒。故 `orders` 之壅，亦在单 shard scan/decode；object write 仍非主耗。

## What changed

新增 ignored real playground：

```rust
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=orders
```

不设此 env 时默认 `orders`。playground 先从真实 packed meta load schema，按 TPCC business table 名寻表，再交由既有 `publish_playground_tpcc_table` 输出 row/file/timing report。既有 customer playground 复用同一 resolver helper，以免两处各自拼 target。

## Hardened behavior

未增 regular unit test。此轮所固者是 ignored real playground diagnostic，而非生产语义。若把 `orders` 的 233 秒 wall-clock 或 9,000,000 行数固成常规测试，须依赖本机 MinIO、真实 bucket、CPU cap，且会随后续优化与 fixture 更新而脆弱；不宜入 ordinary suite。

按 test-hardening 自检：未新增 regular test，故无 addition-only / happy-path single-point / tautological fixture test 可留。新增 playground 是外部真实数据量测入口，目的为诊断，不作 CI gate。

## Validation

Targeted real playground under required cap completed:

```text
test tests::Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 44 filtered out; finished in 233.83s
```

Rust validation:

```text
make format
# passed

CARGO_BUILD_JOBS=4 make clippy
# passed; output still contains existing chrono deprecation warnings outside this loop
```

## Boundary review

- Production API unchanged; real I/O still enters only through `PackedExportContext`.
- `PackedExportContext` remains not `Clone` and not `Arc`-wrapped.
- No DFS, scanner, or context I/O type became a production API parameter.
- Metadata, parquet, resolved table, and report values remain in-memory shapes.
- New code is test/playground-only; no new dependency.
- New/edited functions in `components/packed_to_iceberg` remain below 100 lines.
- Caller ergonomics are one env var plus existing cargo test name; no need to edit code to switch among TPCC tables.

## Next pressure

Obvious next delegated loop: use the same selected-table playground for another remaining large table, most likely `stock` or `order_line`, so the post-gate slowest table/stage is known by measurement rather than guessed.
