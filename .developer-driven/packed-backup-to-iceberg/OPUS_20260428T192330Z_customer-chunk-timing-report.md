# OPUS: customer chunk timing report

## Intent

前篇已置 bounded data-file write queue，使 `test.customer` 之二十枚 row chunk 可于四 core 内交错 encode/write。然其后只知总时，未知每 chunk 之时耗究竟落于 scan/decode、Parquet encode，抑或 DFS write。若不先明此数，便易误调 row limit，或贸然并行 shard scan。

今轮取最小有益一步：public publish spell 不改：

```rust
let facts = ctx
    .publish_initial_table_under(&resolved_table, warehouse_root)
    .await?;
```

publish 后，caller 若欲观测，可问同一个 context：

```rust
if let Some(report) = ctx.last_publish_report() {
    for file in &report.data_files {
        eprintln!(
            "part={} shard={} rows={} scan={:.3}s encode={:.3}s write={:.3}s",
            file.part_index,
            file.shard_index,
            file.row_count,
            file.scan_decode_elapsed.as_secs_f64(),
            file.parquet_encode_elapsed.as_secs_f64(),
            file.dfs_write_elapsed.as_secs_f64(),
        );
    }
}
```

此 report 只载事实，不改 Iceberg metadata，不改 object key，不改 queue size。其 stage duration 可相叠：foreground 正 scan 后一 chunk 时，bounded queue 内前数 chunk 仍可 encode/write，故各 stage sum 非 wall-clock。

## Publish report shape

新 public value 仅为 observation：

```rust
pub struct PackedExportPublishReport {
    pub data_files: Vec<PackedExportDataFileTiming>,
}

pub struct PackedExportDataFileTiming {
    pub part_index: usize,
    pub shard_index: usize,
    pub row_count: u64,
    pub parquet_bytes: u64,
    pub scan_decode_elapsed: Duration,
    pub parquet_encode_elapsed: Duration,
    pub dfs_write_elapsed: Duration,
}
```

`PackedExportContext` 自身仍不 `Clone`，亦不以 `Arc<PackedExportContext>` 行世。worker 仍只持 crate-private `PackedExportObjectWriter`。report 写在 context 内，因 publish 本需 `&mut PackedExportContext`，无需 mutex，亦无需把 DFS / scanner type 漏给 caller。

## Playground teaching story

仍以真实 MinIO packed backup 为师，不作 synthetic 大表。Playground 用同一 seam publish `test.customer`，然后读 `ctx.last_publish_report()` 印出每 row chunk 三段时耗：

```bash
ulimit -v 16777216
CARGO_BUILD_JOBS=4 taskset -c 0-3 \
  cargo test -p packed_to_iceberg --features testexport \
  Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report \
  -- --ignored --nocapture --test-threads=1
```

其总行曰：

```text
Playground table=test.customer shards=4 parquet_files=20 rows=9000000 parquet_bytes=4460966489 max_file_rows=500000 max_file_bytes=247823585 elapsed_seconds=539.332 timing_chunks=20 scan_decode_seconds_sum=521.413 parquet_encode_seconds_sum=330.872 dfs_write_seconds_sum=9.518 metadata=s3://juncen-native-br/tmp/packed-to-iceberg-playground/customer-chunks/2/893b1013-2830-4248-a23f-3b2efb8921ae/test/customer/metadata/00000-09c83446-6337-4e4b-b0b7-5857d2b23c87.metadata.json
```

逐 chunk 观之：

| part | shard | rows | parquet bytes | scan/decode s | parquet encode s | DFS write s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 500000 | 247713201 | 28.806 | 18.186 | 0.518 |
| 1 | 0 | 500000 | 247723871 | 28.907 | 18.251 | 0.512 |
| 2 | 0 | 500000 | 247802338 | 28.905 | 18.209 | 0.512 |
| 3 | 0 | 500000 | 247775940 | 28.919 | 18.339 | 0.513 |
| 4 | 0 | 210354 | 104605961 | 12.137 | 7.917 | 0.241 |
| 5 | 1 | 500000 | 247782737 | 29.166 | 18.219 | 0.519 |
| 6 | 1 | 500000 | 247710762 | 28.895 | 18.405 | 0.519 |
| 7 | 1 | 500000 | 247809238 | 28.924 | 18.411 | 0.523 |
| 8 | 1 | 500000 | 247818577 | 28.786 | 18.387 | 0.522 |
| 9 | 1 | 500000 | 247728835 | 28.783 | 18.372 | 0.530 |
| 10 | 1 | 139582 | 69653153 | 8.080 | 5.380 | 0.165 |
| 11 | 2 | 500000 | 247731110 | 29.296 | 18.290 | 0.539 |
| 12 | 2 | 500000 | 247823585 | 28.895 | 18.339 | 0.539 |
| 13 | 2 | 500000 | 247710918 | 28.920 | 18.343 | 0.526 |
| 14 | 2 | 500000 | 247757807 | 29.019 | 18.358 | 0.538 |
| 15 | 2 | 500000 | 247719135 | 28.949 | 18.429 | 0.540 |
| 16 | 2 | 178158 | 88713497 | 10.357 | 6.760 | 0.204 |
| 17 | 3 | 500000 | 247763129 | 29.299 | 18.452 | 0.524 |
| 18 | 3 | 500000 | 247782514 | 29.034 | 18.445 | 0.531 |
| 19 | 3 | 471906 | 233840181 | 27.337 | 17.381 | 0.503 |

此表有三教：

1. Full 500k-row chunk 几乎恒为 scan/decode 约 28.8--29.3s，encode 约 18.2--18.5s，DFS write 约 0.5s。
2. Partial shard-tail chunk 按 rows 缩短，故 report 确随 row chunk 而非随 shard 粗粒度而生。
3. DFS write 仅约九秒总和，非今时主压；scan/decode 为最大单段，encode 亦重，但已有三 worker 与 foreground 相叠。

由此，下一步之优化取向始明：若要逼近 all-table 十五分钟，宜先思 shard/range scan-decode 并行或 scan path 降本；贸然再增 DFS writer 并发，所得甚微。

## Hardened behavior

未增 regular unit test。Timing 数值随机器、MinIO、page cache 漂移；以 synthetic fixture 固化 duration，易成 tautological fixture 或 happy-path single-point test。今轮只把 ignored real playground 加硬：`test.customer` 必须有 `timing_chunks == parquet_files`，且每条 timing row 皆有正 row count。此守住 observability 形状，而不把性能秒数写死。

## Validation

Small in-process publish path passed:

```text
test tests::playground_build_iceberg_table_batch_from_packed_export_context ... ok
```

Real TPCC300 customer playground passed under four cores and 16 GiB virtual-memory cap; output shown above:

```text
test tests::Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report ... ok
```

Formatting completed clean. `make clippy` completed; workspace still emits pre-existing unrelated chrono/dead-code warnings outside `packed_to_iceberg`. To guard this crate, the stricter local check also passed:

```text
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

## Boundary review

- `PackedExportContext` remains the only public type doing real I/O.
- `PackedExportContext` is still not `Clone`, and is not wrapped in `Arc`.
- New report types are pure facts; they hold no DFS, scanner, runtime, or context handle.
- Production caller need not pass any new parameter; publish seam stays `&mut PackedExportContext`.
- Data-file descriptors are still sorted by part index before manifest write; timing report is sorted by the same key.
- The bounded write queue remains at three jobs; timing collection does not change scheduling.

## Next pressure

Obvious next delegated loop: use these facts to try the smallest scan/decode-side experiment, likely shard/range scan parallelism within the same four-core budget, while preserving the bounded encode/write queue and the same public publish spell.
