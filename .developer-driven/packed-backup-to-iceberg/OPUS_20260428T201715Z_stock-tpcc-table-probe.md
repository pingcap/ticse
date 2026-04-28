# OPUS: stock TPCC table probe

## Intent

前篇已以 selected-table playground 量 `orders`，知 9,000,000 rows 约二百三十三秒，壅在单 shard scan/decode。余下大表中，`order_line` 行数当更巨，然其一试或甚久；`stock` 在 TPCC300 中为 30,000,000 rows，且 stock payload 较宽。故今轮先量 `stock`：若此表已近十五分钟，则 all-table target 之压力不待猜而明；若其 stage pattern 异于 `orders`，后续方知该调 scan/decode 抑或 Parquet encode。

此轮不改 production path。真实 I/O 仍由唯一 public seam 入：

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, warehouse_root)
    .await?;
```

## Playground teaching story

令同一真实 MinIO packed backup 作源，束四 CPU 与十六 GiB virtual memory，点名 `stock`：

```bash
ulimit -v 16777216
PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE=stock \
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

Compact report 如下：

| table | shards | rows | parquet files | parquet bytes | max file rows | elapsed s | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `test.stock` | 7 | 30,000,000 | 63 | 9,170,343,819 | 500,000 | 805.158 | 1,357.097 | 1,103.706 | 20.817 |

一行原文，可供后人 grep：

```text
Playground table=test.stock shards=7 parquet_files=63 rows=30000000 parquet_bytes=9170343819 max_file_rows=500000 max_file_bytes=152803332 elapsed_seconds=805.158 timing_chunks=63 scan_decode_seconds_sum=1357.097 parquet_encode_seconds_sum=1103.706 dfs_write_seconds_sum=20.817 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/stock/2/dad2036b-4e4e-4c1c-a602-8c2999f2850e/test/stock/metadata/00000-4d64ece2-f32d-4028-b989-8312a76a7d3e.metadata.json
```

Shard 观测，合诸 chunk 为下表：

| shard | chunks | rows | parquet bytes | scan/decode sum s | encode sum s | DFS write sum s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 9 | 4,451,008 | 1,360,149,530 | 199.690 | 164.190 | 3.271 |
| 1 | 9 | 4,268,797 | 1,304,898,811 | 190.734 | 157.986 | 2.771 |
| 2 | 8 | 3,823,756 | 1,168,779,217 | 173.989 | 141.626 | 2.485 |
| 3 | 8 | 3,870,653 | 1,183,023,413 | 177.993 | 142.781 | 2.535 |
| 4 | 9 | 4,167,765 | 1,274,336,216 | 189.117 | 153.643 | 3.609 |
| 5 | 9 | 4,271,781 | 1,305,821,344 | 195.176 | 156.766 | 2.795 |
| 6 | 11 | 5,146,240 | 1,573,335,288 | 230.397 | 186.719 | 3.353 |

五十六枚 full chunk 各 500,000 rows；其均值约为 scan/decode 22.578 秒、Parquet encode 18.336 秒、DFS write 0.345 秒。故 `stock` 与 `orders` 不同：scan/decode 仍大，然 Parquet encode 亦为同量级重压；DFS/object write 仍小。

此表单独已耗 805.158 秒，距十五分钟 budget 仅余约 94.842 秒。既 `district`、`item`、`customer`、`history`、`orders` 已各有实测，`stock` 现为已测最慢表，且一表几占全局 budget。后续若要破全表十五分钟，不能只修 object write；须先审 scan/decode 与 wide-row Parquet encode 之 CPU 成本，或改调度以更多 scale-out worker 分摊。

## What changed

无 Rust 改动，无 production API 改动。此轮只把 selected-table playground 用于一张新大表，并以 OPUS 留下真实 MinIO、真实 DFS-backed Iceberg write、真实 CPU/memory cap 下之量测。

## Hardened behavior

未增 regular unit test。`stock` 的 805 秒 wall-clock、30,000,000 行、9.17 GB Parquet bytes 皆依赖本机 MinIO fixture、CPU cap、当前 codec 与 scheduler；固成 ordinary test 会既慢且脆。既有 ignored real playground 已守住 caller-visible report shape：row/file/timing facts、非空 chunk timings、metadata location。

按 test-hardening 自检：此轮未新增 regular test，故无 addition-only / happy-path single-point / tautological fixture test 可留。量测事实只入 OPUS，不入 CI gate。

## Validation

Targeted real playground under required cap completed:

```text
test tests::Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 44 filtered out; finished in 805.66s
```

No Rust files changed, so `make format` and `make clippy` were not required for this loop.

## Boundary review

- Production API unchanged; all real scan/publish I/O remains behind `PackedExportContext`.
- `PackedExportContext` remains not `Clone` and not `Arc`-wrapped.
- No DFS, scanner, or context I/O type became a production API parameter.
- Metadata, parquet, resolved table, and report values remain in-memory shapes.
- No function in `components/packed_to_iceberg` was edited; the under-100-line constraint is unaffected.
- Caller ergonomics remain one env var over the existing selected-table playground.

## Next pressure

Obvious next delegated loop: measure `order_line` with the same selected-table playground. It is the last unmeasured very large TPCC table and may exceed `stock`; if it runs too long, the lack of streaming progress in the playground may itself become the smallest reporting gap to close.
