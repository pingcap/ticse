# 是轮小记：立离线扫描之口

今欲导 packed backup 之表，若徒知“如何解一行”，而不知“如何自 snapshot 取其 KV”，犹有舟而无楫。是轮所立者，乃一公共之读口：`SnapshotKvScanner`。

## 其所司

此物受四者：

- `read_ts`
- 一具 `kvengine::Engine`
- 若干 `ShardMeta`
- 一具 `SnapCtx`

既得此四，便可跨 shard 依 key range 读“此时可见之 KV”。其身又实现 `schema::KvScanner`，故 TiDB meta 之装载，可直以此为源。

## 试看其用

若已得某离线 engine 与其 shard metas，则可作：

```rust
let scanner = SnapshotKvScanner::new(read_ts, kv, metas, snap_ctx);
scanner.for_each_visible_kv_in_range(start, end, |key, user_meta, value| {
    // key 为 outer key，value 为此 read_ts 下可见之值
    true
})?;
```

若所求者乃 TiDB schema meta，则更可直交 `load_schema`：

```rust
let dbs = load_schema(Arc::new(scanner), &keyspace_prefix, read_ts).await?;
```

于是“扫 meta”与“扫行数据”，皆归一口，不复分流。

## 一处关节

kvengine 有时先藏部分表文件于 metadata，而未即装入 shard data。此辈今记作 `Deferred Tables`。故 `SnapshotKvScanner` 每逢取 shard snapshot，先察 `snap.has_unloaded_tables()`；若其有之，则先 `load_unloaded_tables`，再取新 snapshot。如此离线扫描，方不致见其半而失其余。

## 何以宜居 `native_br`

此口所为，正在“以备份中之 shard snapshot 读 KV”。其义属 storage seam，而不属 CLI。置之 `components/native_br/src/snapshot_reader.rs`，则日后无论 Iceberg 导出、校验工具、抑或后台任务，皆可共此一口。
