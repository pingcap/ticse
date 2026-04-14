# 是轮小记：定一表之 Row Range，而后以真 snapshot 扫其 KV

前数轮已得两器：其一，可自 TiDB meta 定表；其二，`SnapshotKvScanner` 已能自真实 shard snapshot 取可见 KV。然若欲导一张表，尚缺一小桥：**怎样把“此表之 row 前缀”变成 scanner 可直接食用之半开区间**。

今轮所加者，正是此桥：

```rust
let (start, end) = table_row_key_range(keyspace_id, table_id);
let pairs = kv_scanner.scan(&start, &end, read_ts).await?;
```

其意甚简：

- `start` 乃 `keyspace prefix + encode_row_key_prefix(table_id)`
- `end` 乃此前缀之后，下一字典序之键
- 故此区间只收此表之 record keys，可直供后续 row decode 之用

## 先试一段太宽之扫法

设真 snapshot 中有二条 raw KV：

- 表 `42` 一条 common-handle row
- 表 `43` 一条别表 row

若贪简便，以“表 42 的 row 起点”直扫到整个 keyspace 之末：

```rust
let mut broad_start = ApiV2::get_keyspace_prefix_by_id(1);
broad_start.extend_from_slice(&encode_row_key(42, i64::MIN));
let broad_pairs = scanner
    .scan(&broad_start, &ApiV2::get_keyspace_end_by_id(1), read_ts)
    .await?;
```

所得便会太广：

```text
[(table42_row_key, "row-42"), (table43_row_key, "row-43")]
```

是则可知：**scanner 本身无误，误者在 range。** 若 range 不精，则后表之 KV 亦会随之而来。

## 改以 `Table Row Key Range`

今改用新桥：

```rust
let (start, end) = table_row_key_range(1, 42);
let pairs = scanner.scan(&start, &end, read_ts).await?;
```

此时所得乃：

```text
[(table42_row_key, "row-42")]
```

于是义理分明：

- `SnapshotKvScanner` 负责“从 packed-backup snapshot 依 range 取 KV”
- `table_row_key_range` 负责“把一张表的 row 空间界清楚”
- 后续若要接 `ExportRowSchema` 去解行，只须消费这批 raw row KVs 即可

## 其所以有用

此步虽小，却是 library seam 中很实的一针线。

昔者只知“scanner 可扫 arbitrary range”，今则更进一步，知“如何以表为单位，向 scanner 索取 raw rows”。于是从 **定表** 到 **扫表行**，已可首尾相接。下步若再将 scanned KV 逐条喂入 `ExportRowSchema`，便可得一张表的解码行流矣。
