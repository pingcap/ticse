# OPUS: persistent shard scan

## Intent

前轮已使 `order_line` 三 shard 同时起行；然每一 shard 仍以 row chunk 为度，凡五十万行便复开一回 `for_each_visible_kv_in_range`：建 schema、建 columns、开 iterator、seek 至 last key 之后。其费未必为大宗，然正当单 shard scan/decode wall 之前，宜以最小改验之。

今轮之改，名曰 Persistent Shard Scan：一个 scan worker 对一个 shard-aligned range 只行一遍 `SnapshotKvScanner::for_each_visible_kv_in_range`。行至五十万，则就地 flush 成一份 row chunk，交既有 bounded write queue；iterator 不因 chunk 边界而重开。调用方之 spell 不变：

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, warehouse_root)
    .await?;
```

## Shape of the change

旧形，shard 内亦复分段重启：

```text
shard 0: scan 0..500k, seek next; scan 500k..1m, seek next; ...
shard 1: scan 0..500k, seek next; scan 500k..1m, seek next; ...
shard 2: scan 0..500k, seek next; scan 500k..1m, seek next; ...
```

今形，shard worker 自持 `InitialShardScanStream`：

```text
shard 0: one scanner pass ─┬─ chunk 0 ─► write queue
                           ├─ chunk 1 ─► write queue
                           └─ ...
```

`InitialShardScanStream` 所持者，皆是一 shard scan 之内事实：`ExportRowSchema`、当前 `ExportColumns`、row count、chunk timer、shard index、以及 bounded queue sender。满五十万行则 `flush`，以 `mem::replace` 换出满 chunk，再建空 columns 续扫。于是 memory 仍随一个 row chunk 有界，public I/O seam 亦未增。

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

首批 live chunks 仍见三 shard 同发；part 按 coordinator 取号，completion order 可乱：

```text
Playground live_chunk table=test.order_line elapsed_seconds=23.455 part=1 shard=2 rows=500000 parquet_bytes=16338571 scan_decode_seconds=16.571 parquet_encode_seconds=6.838 dfs_write_seconds=0.044
Playground live_chunk table=test.order_line elapsed_seconds=23.713 part=0 shard=0 rows=500000 parquet_bytes=16273146 scan_decode_seconds=16.230 parquet_encode_seconds=7.441 dfs_write_seconds=0.041
Playground live_chunk table=test.order_line elapsed_seconds=23.842 part=2 shard=1 rows=500000 parquet_bytes=16339503 scan_decode_seconds=16.853 parquet_encode_seconds=6.947 dfs_write_seconds=0.040
```

末行总表：

```text
Playground table=test.order_line shards=3 parquet_files=181 rows=90016327 parquet_bytes=2938423545 max_file_rows=500000 max_file_bytes=16350068 elapsed_seconds=1119.053 timing_chunks=181 scan_decode_seconds_sum=3124.987 parquet_encode_seconds_sum=1115.533 dfs_write_seconds_sum=7.334 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/selected-tpcc/order_line/2/ccc20da6-6872-44de-92bf-57ab7e4c2764/test/order_line/metadata/00000-3384abe9-07a6-4410-bd83-9dd4e170dd57.metadata.json
```

与前轮三 scan workers、chunk-by-chunk reopen 相较：

| scan path | elapsed s | rows | parquet files | scan/decode sum s | encode sum s | DFS write sum s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| reopen per row chunk | 1139.686 | 90,016,327 | 181 | 3184.939 | 1052.354 | 10.241 |
| persistent shard scan | 1119.053 | 90,016,327 | 181 | 3124.987 | 1115.533 | 7.334 |

Wall-clock 省约 20.6s；scan/decode sum 省约 60.0s。其利为小，亦有所示：反复开 iterator / seek 非大瓶颈，真正长墙仍是单 shard 行 decode 与四 core 下 encode 争 CPU。

按 shard 合计：

| shard | chunks | rows | parquet bytes | scan/decode sum s | encode sum s | DFS write sum s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 65 | 32,391,148 | 1,057,299,512 | 1115.133 | 390.514 | 2.642 |
| 1 | 62 | 30,996,196 | 1,011,690,451 | 1074.741 | 388.086 | 2.516 |
| 2 | 54 | 26,628,983 | 869,433,582 | 935.108 | 336.933 | 2.175 |

## What changed

- `InitialDataFileScanQueue` 之 worker 不复以 `next_start` 循环重开 scanner；改为对每个 shard range 建 `InitialShardScanStream`，在同一次 `for_each_visible_kv_in_range` 内产出 row-limited chunks。
- `InitialShardScanStream` 以有状态 helper 承载 shard 内 chunk state，保持 bounded handoff，不增 public API。
- 删去仅为旧 parallel path 转发的 `scan_table_column_chunk_from_scanner` crate helper。
- `TERMS.md` 增 `Persistent Shard Scan`。

## Hardened behavior

未增 regular unit test。欲固化此改，须构造超过 `INITIAL_DATA_FILE_ROW_LIMIT`（五十万行）的 synthetic shard，方能观察“同一 scanner pass 产多 chunk”；此类测试既重，且多半只证明 fixture 行数被原样导出，易成 tautological fixture test。既有 real ignored playground 已验真实 `order_line` 之 181 个 data files、非空 chunks、row/file/timing facts；本轮以真实 TPCC300 capped run 为主证。

## Validation

Small in-process publish/read path：

```text
cargo test -p packed_to_iceberg --features testexport playground_build_iceberg_table_batch_from_packed_export_context -- --nocapture

test tests::playground_build_iceberg_table_batch_from_packed_export_context ... ok
```

Real selected-table TPCC300 playground under required cap completed；compact result shown above：

```text
test tests::Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 44 filtered out; finished in 1119.50s
```

Formatting and linting：

```text
make format
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

`make clippy` completed; workspace still prints pre-existing warnings outside this crate. The strict `packed_to_iceberg` clippy run emitted no warning from this crate. Function length guard over `components/packed_to_iceberg/src/*.rs` found no function above 100 lines.

## Boundary review

- `PackedExportContext` remains the only public type that performs real I/O.
- `PackedExportContext` remains neither `Clone` nor `Arc`-wrapped.
- No `Dfs`, `SnapshotKvScanner`, `PackedExportContext`, or object writer type became a production API parameter.
- New stream helper is crate-private and owns only in-memory chunk state plus the existing bounded queue sender.
- Metadata, parquet, resolved-table, and report types remain in-memory facts.
- Existing bounded scan queue and bounded data-file write queue remain; only shard-internal scan/chunking changed.
- No new dependency was added.

## Next pressure

Persistent Shard Scan was a useful small cut, but it did not move `order_line` below fifteen minutes. The obvious next delegated loop is now stronger evidence for true intra-shard parallelism: derive safe row-key split points inside each large shard (or add a real probe proving why byte/range partitioning is unsafe) so one shard’s decode wall can be divided across workers rather than merely avoiding per-chunk reopen cost.
