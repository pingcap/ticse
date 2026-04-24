# 是轮小记：使 `SnapshotKvScanner` 临扫而后载其 deferred SST

今轮所定者甚小：
不更广铺导出链路，只守一处关节——
当 restore-mode engine 内之 shard 尚藏 row-store SST 于 metadata，而未实载入 shard data 时，
`SnapshotKvScanner` 取 snapshot，须先察其 `Deferred Tables`，然后临时载入，再行扫描。

此义今已落在 `get_snap()` 之 engine path 中；
是轮所为，乃以一则极小而真实之教习，把此关节钉牢。

---

## 何谓“未载之 shard”

在 restore-mode engine 中，`prepare_change_set(... table_filter ...)` 可以只记住 SST 之 metadata，
而暂不把文件装入 shard 的 live data。
此时：

```rust
assert!(restore_engine.get_snap_access(1).unwrap().has_unloaded_tables());
```

上句之意甚明：
此 shard 并非无表，乃“表在册中，身未入室”。
若扫描者只取旧 snapshot 而不再动作，则所见常止于其半。

---

## 试一小局

今以一枚最小 row 为试。
先在 source engine 写入一条 `WRITE_CF` 记录，复调用 `flush_shard_for_restore`，
使其真成 L0 SST；
然后以 restore-mode engine 重受其 snapshot，却用 `table_filter` 故意把 `FileType::Sst` 留作 deferred：

```rust
let prepared = restore_engine.prepare_change_set(
    snapshot.clone(),
    PrepareOpts {
        table_filter: Some(Arc::new(|_, file_meta| file_meta.file_type != FileType::Sst)),
        ..Default::default()
    },
)?;
assert!(!prepared.unloaded_tables.is_empty());
restore_engine.ingest(prepared, true)?;
assert!(restore_engine.get_snap_access(1).unwrap().has_unloaded_tables());
```

此时 shard 中确有数据，然扫描口尚未见其全体。

于是更设 `SnapshotKvScanner`，而以 restore engine 现有 shard meta 为据：

```rust
let restore_meta = ShardMeta::new(2, &restore_engine.get_snap_access(1).unwrap().display());
let scanner = SnapshotKvScanner::new(read_ts, restore_engine.clone(), vec![restore_meta], snap_ctx);
let pairs = block_on(scanner.scan(&start_key, &end_key, read_ts))?;
```

所欲观者有二：

```rust
assert_eq!(pairs, vec![(start_key, b"v1".to_vec())]);
assert!(!restore_engine.get_snap_access(1).unwrap().has_unloaded_tables());
```

前者言：扫描者终得其 row；
后者言：所得非偶然，实由于 scanner 先行装入 deferred SST，故 shard 已由“表未入室”转为“表已具足”。

---

## 此处所教者

`SnapshotKvScanner` 之 engine path，不可只把 `shard.new_snap_access()` 视作终点。
对 packed backup / restore 场景而言，`SnapAccess` 有时只是“半成之门”。
真正稳妥之次序乃是：

1. 先取 `SnapAccess`
2. 若 `has_unloaded_tables()`，则 `load_unloaded_tables(...)`
3. 再取一遍 fresh snapshot
4. 始以之扫描

于是 caller 仍只须求一段 key range；
而“此 shard 之表是已装、未装、抑或方待装”之烦恼，皆内敛于 scanner 之内。

---

## 是轮所固化者

今轮只固化一则测试，置于：

- `tests/cloud_engine/native_backup/snapshot_reader.rs`

其所以可留者，不为单纯 happy-path，
乃为守一条 restore-mode shard completeness 之边界：
若删去 on-demand `load_unloaded_tables`，
scanner 于 deferred SST shard 上即会重见“有 metadata 而无 row”之旧患。
