# 是轮小记：以真 snapshot 试扫描之口

既立 `SnapshotKvScanner`，尚须一试其于真 shard snapshot 中果能行。是轮不更牵 TiDB meta，只取一具真实 kvengine snapshot，写入数条可见 KV，而后以 scanner 依 range 取之。

## 试看其式

可先于 test engine 中写入三键，再以 shard snapshot 化 `ShardMeta`，遂立 scanner：

```rust
let scanner = SnapshotKvScanner::new(
    TimeStamp::new(1),
    engine.clone(),
    vec![meta],
    new_default_snapshot_read_ctx(dfs, master_key, txn_chunk_manager),
);
```

继而扫一段：

```rust
let pairs = <SnapshotKvScanner as KvScanner>::scan(
    &scanner,
    &key1,
    &key4,
    TimeStamp::new(1),
)
.await?;
```

若其中先写入三项，则所得意可记为：

```text
[(key1, v1), (key2, v2), (key3, v3)]
```

## 其所证者

此试不问表名，不问 Iceberg；但它确证了最中间那段要紧之桥：

- scanner 以真 `SnapAccess` 而行
- range 边界按 outer key 生效
- 读出者乃 `read_ts` 下可见之值

有此一桥，则前轮所迁入 library 之“定表”与“解行”，方有可靠之下游数据源可接。后续若更进一层，把 table row prefix 接上去，便已离 Iceberg data file 不远矣。
