# 是轮记：以 shard 为节，分表而行

今轮所择，非广作新制，但正一处大壅：
先前 `publish_initial_table_to_s3_dfs_from` 虽已可写 multi-file Iceberg，然其上游仍先聚一整张表为一枚 `IcebergTableBatch`；
表若巨，则未及落首个 parquet，内存已为全表所系。

故此轮所进者曰：**Shard-Aligned Batch**。
先以 `SnapshotKvScanner::shard_scan_ranges(start, end)` 把一张表之 `Table Row Key Range` 顺 shard 边界剖为数段，
复以 `ResolvedExportTable::build_iceberg_table_batches_by_shard_from(&ctx)` 各段成批；
而既有之 `publish_initial_table_to_s3_dfs_from`，今不再先成“全表一批”，乃径取此诸 shard 批次，交与既有 multi-batch publish path。

其义有二：

1. **内存不复随全表膨胀**：一时只须容一 shard 之 rows/batch。
2. **后日可 scale-out**：诸批天然可分派于异 worker，各写各之 parquet/data file，而元数据链仍可续成一表。

是为“未并行，而先开并行之门”。

---

## 小教习：先观 scanner 何以分段

若三 shard 次第相衔：`[a,d)`, `[d,g)`, `[g,z)`；
今欲扫 `b..k`，则新口不复只答“有三 shard”，而能明示所当行之三段：

```rust
assert_eq!(
    scanner.shard_scan_ranges(b"b", b"k"),
    vec![
        (b"b".to_vec(), b"d".to_vec()),
        (b"d".to_vec(), b"g".to_vec()),
        (b"g".to_vec(), b"k".to_vec()),
    ]
);
```

此即导出之新骨架：
先得 shard-aligned ranges，后使每段各自解 row、成 batch、写 parquet。

---

## 再试一小局：caller 不改辞，而 publish 已改其行

caller 仍只写旧式一语：

```rust
let facts = table
    .publish_initial_table_under_s3_dfs_from(&ctx, &dfs, "warehouse")
    .await?;
```

然其内里，已不再先聚全表。
今先行：

```rust
let batches = table.build_iceberg_table_batches_by_shard_from(&ctx).await?;
```

随后以既有：

```rust
IcebergTableBatch::publish_initial_table_batches_to_s3_dfs(&batches, dfs, table_root).await?
```

故 caller 之 seam 依旧，导出之步法则已由“整表一跃”改为“分 shard 而进”。

---

## 实地验之：小景与真景

### 其一，小景

近身 playground 仍以一枚极小 `PackedExportContext` 为试。
`publish_initial_table_under_s3_dfs_from` 旧用法不改，而 metadata 仍能生于：

```text
s3://mock-bucket/warehouse/analytics/orders/metadata/00000-....metadata.json
```

此示新旧 caller seam 相安：
今轮所易者，在内里之 batching，不在外面之调用礼法。

### 其二，真景（tpcc300 packed backup）

以 MinIO 中真 `tpcc300` packed meta 为据，
取首个既支持 Iceberg primitive、又真跨多 shard、且各 shard batch 非空之 TPCC business table，
试作：

```rust
let (table, batches) = real_non_empty_shard_batched_iceberg_export(&ctx);
```

所验者三：

```rust
assert!(ctx.scanner.shard_count(&start, &end) > 1);
assert!(batches.len() > 1);
assert!(batches.iter().map(|b| b.rows.len()).sum::<usize>() > 0);
```

此非 synthetic fixture 自说自话，乃真 packed backup 中之实表。
所见者明：
该表之 row range 本跨多 shard；今轮新法确已将其化为多枚 shard-aligned batches，
而非再返旧路、先攒作一整表大批。

---

## 此轮所固者

仅固一则小而要之试：

- `snapshot_reader::tests::shard_scan_ranges_split_input_by_shard_boundaries`

其守者非 happy-path 之饰，乃 shard batching 之地基。
若后人误改 range 切分，则导出批次边界即乱，
或重叠，或漏段，皆足坏后续 scale-out 之凭依。

其余则仍以 playground 为验。
盖今轮所定者，重在**把“全表一批”改成“按 shard 成批”**，
而非遽广铺并行调度。

---

## 小结

是轮所取之最小完全步，曰：

> **令 table export 先成 shard-aligned batches，并使默认 publish path 直接用之。**

故其益不在“更快一时”，而在“更能长大”：
10TiB 之路，不可徒恃 scale-up；
须先把一表拆成可独立搬运之数段。
今已得其段法，其后无论并发写 parquet、分 worker、抑或按 shard 远派，皆有可循之阶矣。
