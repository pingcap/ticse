# 是轮小记：令 `PackedExportContext` 可径成 `Iceberg Table Batch`

前轮既得 `PackedExportContext::scan_export_table_rows(...)`，则 caller 已不必亲执 `KvScanner`。然若欲更进一步，仍须自为二事：先扫行，再以自由函数 `build_iceberg_table_batch(...)` 合成批次。此一步虽小，终嫌接口分裂。

今轮所为，止于续此前缝：**已解之表，得由 `PackedExportContext` 直接化为 `Iceberg Table Batch`。**

```rust
let ctx = PackedExportContext::from_packed_backup(&packed, dfs, master_key);
let resolved = ctx
    .load_resolved_export_tables(&[ExportTableTarget::new("db", "tbl")])
    .await?;
let batch = ctx.build_iceberg_table_batch(&resolved[0]).await?;
```

于是调用之路，今可简为：

```text
PackedBackup
-> PackedExportContext
-> ResolvedExportTable
-> Iceberg Table Batch
```

caller 无须再自持 `ExportTableRows` 作中转。

## 此法何所为

新法本身不添新编码规则，亦不变 `Iceberg Table Batch` 之形；它只是把“扫行”与“合批”收回同一 context，使 library seam 更顺手。

其义可视作：

```rust
impl PackedExportContext {
    pub async fn build_iceberg_table_batch(
        &self,
        table: &ResolvedExportTable,
    ) -> Result<IcebergTableBatch, String> {
        let rows = self.scan_export_table_rows(table).await?;
        build_iceberg_table_batch(table, rows)
    }
}
```

小而完整，正宜此时。

## 先试其病

以真 packed backup 为戏场，初取 `warehouse` 表，冀其常见而易验。遂见：

```text
column w_tax type Some(NewDecimal) is not yet supported by the Iceberg batch seam
```

此非 context 失手，乃当前 `Iceberg Table Batch` 之范围尚窄：今只纳 `Long` 与 `String` 两类 primitive。故 `warehouse.w_tax` 之 decimal，未可遽入。

## 乃为之正

于是校验不复执着于 `warehouse` 一名，而改为：**先由 snapshot 自身 schema 觅一张当前 batch seam 真能承受之表**。若其中恰有 `warehouse` 且其列皆可映射，则取之；不然，取第一张所有列皆已受支持之表。

其意可略写为：

```rust
let (database_name, table_name) = dbs
    .iter()
    .flat_map(|db| {
        db.tables
            .iter()
            .filter(|table| table_supports_iceberg_batch(table))
            .map(move |table| (&db.name.o, &table.name.o))
    })
    .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
    .or_else(|| {
        dbs.iter().find_map(|db| {
            db.tables
                .iter()
                .find(|table| table_supports_iceberg_batch(table))
                .map(|table| (&db.name.o, &table.name.o))
        })
    })
    .unwrap();
```

继而：

```rust
let resolved = ctx
    .load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )])
    .await?;
let batch = ctx.build_iceberg_table_batch(&resolved[0]).await?;
```

则所得 `batch` 已可直观其外形：

```text
batch.database_name == 所选数据库名
batch.table_name == 所选表名
batch.fields 非空
诸 row 之长度皆与 fields 相等
```

于是可证：**真 packed backup 上，`PackedExportContext` 已能由已解表，径出 Iceberg-facing batch。**

## 与 caller 何益

先前 caller 若欲自 packed snapshot 走到 writer 前之批次，须显式保留一段中间态：

```rust
let rows = ctx.scan_export_table_rows(&resolved[0]).await?;
let batch = build_iceberg_table_batch(&resolved[0], rows)?;
```

今则可缩作一语：

```rust
let batch = ctx.build_iceberg_table_batch(&resolved[0]).await?;
```

少一层搬运，亦少一层心智切换。

## 后之最小一步

既已得 `Iceberg Table Batch`，后继最自然者，便是择一更小 writer seam：令其受此 batch，而吐出一份 Iceberg data/metadata 所需之最初对象，仍勿遽牵连 CLI 与 DFS 全路。