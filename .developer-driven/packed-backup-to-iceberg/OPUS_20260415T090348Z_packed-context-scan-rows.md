# 是轮小记：使 `PackedExportContext` 更进一步，可自解表而扫其行

前轮既得：

```rust
let ctx = PackedExportContext::from_packed_backup(&packed, dfs, master_key);
let resolved = ctx
    .load_resolved_export_tables(&[ExportTableTarget::new("db", "tbl")])
    .await?;
```

然至于扫行，caller 仍须退回自由函数，再把 `KvScanner`、`keyspace_id`、`read_ts` 一一掏出，略嫌烦碎。今轮所加，不过一小步：**既已有 `PackedExportContext`，便可直接令其扫一张已解之表。**

## 今所增者

今 `PackedExportContext` 新得一法：

```rust
let rows = ctx.scan_export_table_rows(&resolved[0]).await?;
```

于是调用之缝，今可作：

```text
PackedBackup
-> PackedExportContext
-> ResolvedExportTable
-> ExportTableRows
```

caller 不必复自传 `keyspace_id`、`read_ts`、`scanner` 三物。

## 先试其病

以真 `PackedBackup` 为戏场，初意欲直指一表：

```rust
let resolved = ctx
    .load_resolved_export_tables(&[ExportTableTarget::new("tpcc300", "warehouse")])
    .await?;
```

然此举于眼前此份 real packed backup 之 developer context 中，竟报：

```text
database tpcc300 not found
```

此非 `scan_export_table_rows` 之过；病在**我先验地臆定了 snapshot 中数据库之名**。

## 乃为之正

故改以 snapshot 自家之 TiDB Meta 为准：先由 `load_schema(...)` 取今此 `PackedExportContext` 中真实可见之库表；若其中有 `warehouse`，便取之；若无，则退而取第一张可见表。然后再令 context 直扫其行。

```rust
let dbs = load_schema(
    ctx.kv_scanner(),
    &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
    ctx.read_ts(),
)
.await?;
let (database_name, table_name) = dbs
    .iter()
    .flat_map(|db| db.tables.iter().map(move |table| (&db.name.o, &table.name.o)))
    .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
    .or_else(|| dbs.iter().find_map(|db| db.tables.first().map(|table| (&db.name.o, &table.name.o))))
    .unwrap();

let resolved = ctx
    .load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )])
    .await?;
let rows = ctx.scan_export_table_rows(&resolved[0]).await?;
```

所见便可直晓：

```text
resolved.len() == 1
rows.column_names 非空
```

是则可证：**真 packed backup 上，`PackedExportContext` 已不独能“解出一张表”，亦能顺势“扫出此表诸行”。**

## 其义

此轮不广开新 abstraction，亦未遽把 `Iceberg Table Batch` 绑入 context。只做一件 library-facing 小事：将“解表之后如何扫行”收回 `PackedExportContext` 自身。后继若欲再进，最自然者，便是令 context 继续前推一寸，使 caller 可由此直达 Iceberg-facing batch。