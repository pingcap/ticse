# OPUS: order_line TPCC table probe

## Intent

前篇量 `stock`，三千万 rows 已费 805.158 秒，几尽十五分钟之限。然 TPCC300 中尚有 `order_line` 未尝；此表随订单分行，row 数或冠诸表。故今轮但执一事：仍用 selected-table playground，仍束四 CPU 与十六 GiB virtual memory，量 `order_line` 自真实 MinIO packed backup 至 DFS-backed Iceberg/Parquet 之耗时。

此轮不改 production path。调用面仍是既有 library seam，真实 I/O 仍独归 `PackedExportContext`：

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, warehouse_root)
    .await?;
```

## Playground teaching story

令 playground 点名 `order_line`：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=order_line \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

Compact report 如下：

| table | shards | rows | parquet files | parquet bytes | max file rows | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.order_line` | 3 | 90,016,327 | 181 | 2,938,423,545 | 500,000 | 1,911.197 | 2,927.456 | 868.605 | 7.822 |

一行原文，可供后人 grep：

```text
Playground table=test.order_line shards=3 parquet_files=181 rows=90016327 parquet_bytes=2938423545 max_file_rows=500000 max_file_bytes=16350068 elapsed_seconds=1911.197 timing_chunks=181 scan_decode_seconds_sum=2927.456 parquet_encode_seconds_sum=868.605 dfs_write_seconds_sum=7.822 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/fe102797-ac79-44a8-9419-e5504015fae3/test/order_line/metadata/00000-6b6295b2-2d46-4da2-ae96-956cb422b2ae.metadata.json
```

按 shard 合诸 chunk：

| shard | chunks | rows | parquet bytes | scan/decode sum s | encode sum s | DFS write sum s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 65 | 32,391,148 | 1,057,299,512 | 1,056.119 | 313.851 | 3.138 |
| 1 | 62 | 30,996,196 | 1,011,690,451 | 1,017.686 | 300.070 | 2.518 |
| 2 | 54 | 26,628,983 | 869,433,582 | 853.649 | 254.688 | 2.167 |

百七十八枚 full chunk 各 500,000 rows；其均值约为 scan/decode 16.263 秒、Parquet encode 4.824 秒、DFS write 0.043 秒。`order_line` row 较窄，九千万余 rows 仅成约 2.94 GB Parquet，远小于 `stock` 之 9.17 GB；然 row 数甚众，scan/decode 遂成大宗。stage duration 可相叠，sum 非 wall-clock，然 wall-clock 亦已 1,911.197 秒，单表即逾十五分钟约 1,011 秒。

此亦教人一事：长跑时虽有 S3 create-file log 可作 heartbeat，structured `Playground chunk ...` 与总表 facts 仍至末尾方显。若后续须反复量此等巨表，最小有益改进当是让 playground/report path 在每个 completed chunk 时吐出简短 progress，而非待全表完毕。

## What changed

无 Rust 改动，无 production API 改动。此轮只把 selected-table playground 用于最后一张未量之超大 TPCC business table，并以 OPUS 留下真实 MinIO、真实 DFS-backed Iceberg write、真实 CPU/memory cap 下之量测。

## Hardened behavior

未增 regular unit test。此量测依赖本机 MinIO fixture、CPU affinity、virtual-memory cap、chunk scheduler、Snappy Parquet writer、与当前 object-store latency；固成 ordinary test 会慢且脆，亦不能稳定表达产品 invariant。

按 test-hardening 自检：此轮未新增 regular test，故无 addition-only / happy-path single-point / tautological fixture test 可留。量测事实只入 OPUS，不入 CI gate。

## Validation

Targeted real playground under required cap completed:

```text
test tests::Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 44 filtered out; finished in 1911.66s
```

No Rust files changed, so `make format` and `make clippy` were not required for this loop.

## Boundary review

- Production API unchanged; all real scan/publish I/O remains behind `PackedExportContext`.
- `PackedExportContext` remains not `Clone` and not `Arc`-wrapped.
- No DFS, scanner, or context I/O type became a production API parameter.
- Metadata, parquet, resolved table, and report values remain in-memory shapes.
- No function in `components/packed_to_iceberg` was edited; the under-100-line constraint is unaffected.
- Caller ergonomics remain one env var over the existing selected-table playground; for long probes, the ergonomics gap is progress visibility, not parameter shape.

## Next pressure

Obvious next delegated loop: minimally improve streaming progress/reporting for long selected-table probes. `order_line` alone runs for about 31.9 minutes, and today the structured per-chunk facts are easiest to consume only after completion; live chunk-level progress would make further scale-out experiments observable before another half-hour run ends.
