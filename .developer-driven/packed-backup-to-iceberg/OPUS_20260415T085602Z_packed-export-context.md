# 是轮小记：自 `PackedBackup` 直成导出之上下文

前轮既得以 `Object Key` 取真 packed meta，然调用者犹须自备诸物：

- `read_ts`
- `keyspace_id`
- `TxnChunkManager`
- `SnapCtx`
- `Vec<ShardMeta>`
- `SnapshotKvScanner`

其势近于“黑魔法开坛”。今轮所裁，只求一小缝：**既已得 `PackedBackup`，便可一手化为当前导出链路所需之 snapshot context。**

## 今所立者

今增一物：

```rust
let ctx = PackedExportContext::from_packed_backup(
    &packed,
    dfs,
    MasterKey::new(&[7u8; 32]),
);
```

于是 caller 不复手搓诸般参数，只须复用：

```rust
let dbs = load_schema(
    ctx.kv_scanner(),
    &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
    ctx.read_ts(),
)
.await?;
```

若已知欲取之表，则更可直达：

```rust
let resolved = ctx
    .load_resolved_export_tables(&[ExportTableTarget::new("db", "tbl")])
    .await?;
```

其要有二：

1. `SnapshotKvScanner::without_engine(...)`：不假预先打开之 kvengine，径由 packed shard 的 `ChangeSet` 造扫描口。
2. `PackedContentDfs`：读 shard 文件时，不再臆造 `file_id -> object key`，而以 packed meta 中的 `content_file_refs` 为准。

## 先试其病

以真物为试：

```rust
let packed = get_packed_backup_meta_by_object_key(
    dfs.as_ref(),
    "tpcc300/7628844331459966093/_meta/20261504/070237.meta",
)?;
let ctx = PackedExportContext::from_packed_backup(&packed, dfs, MasterKey::new(&[7u8; 32]));
let dbs = load_schema(
    ctx.kv_scanner(),
    &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
    ctx.read_ts(),
)
.await?;
```

初试之下，schema 未出，反见 `NoSuchKey`。其故不在 `load_schema`，亦不在 `read_ts`；病在 **packed meta 所记某些 `file_abs_path` 犹带旧此前缀 `backup/`**。读者若径信其字面，则会去求：

```text
backup/tpcc300/7628844331459966093/...sst
```

而眼前 MinIO 中真物却在：

```text
tpcc300/7628844331459966093/...sst
```

## 乃为之正

故 `PackedContentDfs` 今循 `content_file_refs` 取 key；若 key 以 `backup/` 起，又可试其去此前缀之式。

于是再行同一动作：

```rust
let db = dbs.iter().find(|db| !db.tables.is_empty()).unwrap();
let table = &db.tables[0];
let resolved = ctx
    .load_resolved_export_tables(&[ExportTableTarget::new(
        db.name.o.clone(),
        table.name.o.clone(),
    )])
    .await?;

assert_eq!(resolved.len(), 1);
assert_eq!(resolved[0].database_name, db.name.o);
assert_eq!(resolved[0].table_info.name.o, table.name.o);
```

今则可通。是谓：**真 packed meta 已不仅可“读其 meta”，且可化为当前导出链路前段所用之 snapshot context，并在其上解析出一张真实 TiDB 表。**

## 其义

此轮未遽及 row scan、Iceberg writer、DFS 落盘；但已将入口缩成一小而实用之 library seam：

```text
PackedBackup -> PackedExportContext -> KvScanner / resolved tables
```

后继若欲再进，只消于 `ctx` 之上续接“resolved table -> row scan”即可，无须再教 caller 四散拼装 snapshot 诸器。