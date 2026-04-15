# 是轮小记：以 `Object Key` 直取 packed meta

前路虽已有

```text
ResolvedExportTable -> scan_export_table_rows(...) -> ExportTableRows -> build_iceberg_table_batch(...) -> IcebergTableBatch
```

然尚缺一着：**真个 packed meta 如何自 MinIO/S3 入门？**

旧法 `get_packed_backup_meta(dfs, name)`，心中先自添一层：

```text
packed_backup/<name>
```

此于本仓自家产物固可；然今番手中实物，其身已自有 `Object Key`：

```text
tpcc300/7628844331459966093/_meta/20261504/070237.meta
```

若仍强加 `packed_backup/`，则所取非其物矣。

## 先试其误

设 bucket 已由 DFS 指定为 `backups`，而我只知此 `Object Key`。若仍用旧口：

```rust
let packed = get_packed_backup_meta(
    dfs.as_ref(),
    "tpcc300/7628844331459966093/_meta/20261504/070237.meta".to_owned(),
)?;
```

其意其实成了去找：

```text
packed_backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta
```

此与真物不合。病不在 proto 解码，病在**入门之 key 已偏**。

## 改以 exact key

今增一小口：

```rust
let packed = get_packed_backup_meta_by_object_key(
    dfs.as_ref(),
    "tpcc300/7628844331459966093/_meta/20261504/070237.meta",
)?;
```

此法不复改写路径，只把 caller 所给 `Object Key` 原样交与 DFS。于是“bucket 由 DFS 管，object key 由 caller 定”，其分际乃清。

试之于眼前真物，可即见其非空：

```text
cluster_id > 0
backup_ts  > 0
keyspace_id > 0
shards.len() > 0
```

此虽未遽成 `SnapshotKvScanner`，然真实 packed meta 已得自 MinIO/S3 入库中之 seam。后续若欲由 real packed backup 再进一层，便可在此之上接 `PackedBackup -> snapshot view`，不必先迁就 `packed_backup/` 之命名旧例。

## 其义

此轮所立，甚小而要：

- 旧口 `get_packed_backup_meta(...)` 仍存，供仓内约定路径者使用
- 新口 `get_packed_backup_meta_by_object_key(...)` 专为 exact key
- 二者共用同一段 proto 解码，不使 caller 为“取何 key”与“如何解码”两事交杂

于是 library 向真实 packed backup 又前进一步：**先能无欺地把真 meta 取到手，然后方谈其后之 shard、snapshot、table row。**
