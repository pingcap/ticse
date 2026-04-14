# 是轮小记：既得已解析之表，遂自 snapshot 扫行而得内存中 rows

前轮既能：

1. 自 TiDB meta 解析出 `ResolvedExportTable`
2. 以 `table_row_key_range(...)` 定一表之 row 半开区间
3. 以 `SnapshotKvScanner` 取此区间内之 raw KV
4. 以 `ExportRowSchema` 解一条 TiDB record KV

然尚有一小隙：**真实 snapshot 扫得之 key，仍带 keyspace prefix；而 `ExportRowSchema` 所欲者，乃去此前缀之后之 TiDB record key。** 若调用者每次都手剥此前缀，再逐条解码，则 library seam 仍嫌零碎。

今轮所加者，乃一极小之桥：

```rust
let rows = scan_export_table_rows(
    Arc::new(scanner),
    keyspace_id,
    read_ts,
    &resolved_table,
)
.await?;
```

所得是：

```rust
ExportTableRows {
    column_names: vec!["id".into(), "name".into()],
    rows: vec![vec![Some("7".into()), Some("alice".into())]],
}
```

## 先试直接拿 snapshot key 去解

设 `analytics.orders` 之 row 已在 packed-backup snapshot 中，而其 key 形如：

```text
keyspace prefix + table record key
```

若径直如此：

```rust
let (start, end) = table_row_key_range(KEYSPACE_ID, resolved[0].table_info.id);
let pairs = scanner.scan(&start, &end, read_ts).await?;
let schema = ExportRowSchema::new(&resolved[0].table_info)?;
let row = schema.decode_record_key_value_as_strings(&pairs[0].0, &pairs[0].1)?;
```

便会露出症结：

```text
record key expected: invalid data type: record or index key expected
```

其故不在 row value，而在 key 仍含 keyspace prefix。`ExportRowSchema` 识 TiDB row key，却不认外层 keyspace 壳。

## 改由 `scan_export_table_rows(...)` 统之

今以新桥行之：

```rust
let resolved = load_resolved_export_tables(
    Arc::new(scanner.clone()),
    KEYSPACE_ID,
    read_ts,
    &[ExportTableTarget::new("analytics", "orders")],
)
.await?;

let rows = scan_export_table_rows(
    Arc::new(scanner),
    KEYSPACE_ID,
    read_ts,
    &resolved[0],
)
.await?;
```

所得即为：

```rust
assert_eq!(rows.column_names, vec!["id", "name"]);
assert_eq!(rows.rows, vec![vec![Some("7".into()), Some("alice".into())]]);
```

此中所行者，有三而已：

- 先以 `table_row_key_range` 缩定此表 row 空间
- 次以 `SnapshotKvScanner` 取可见 raw KVs
- 复剥去 keyspace prefix，然后交 `ExportRowSchema` 解为列序一致之 row

## 其义

于是从“定表”到“得 rows”之路，今可一气呵成：

```rust
ResolvedExportTable -> scan_export_table_rows(...) -> ExportTableRows
```

是步尚未写 Iceberg，然**一张已解析之表，今已可离线化为内存中的有序列名与行值**。下游若欲接 Iceberg schema、data file writer，所需者已不再是 raw KV，而是这批可直接消费之 rows 矣。