# 是轮小记：通 `DATETIME`，始得 `orders`

前此 `IcebergTableBatch` 只识 `Long` 与 `String`。
故凡 TPCC 表中有 `DATETIME` 者，虽行可扫、值可见，至 batch seam 便止。
`orders.o_entry_d` 即其显例。

今轮所加，不过一门：
**使 TiDB `DATETIME` 可入 batch seam，继而写成 Iceberg `timestamp` 与 parquet `TIMESTAMP_MICROS`。**

其路甚直：

```rust
match FieldTypeTp::from_i32(column.field_type.tp) {
    Some(FieldTypeTp::DateTime) => Ok(IcebergPrimitiveType::DateTime),
    // ...
}
```

值入 batch 时，不再只存字串，乃先析为微秒数：

```rust
parse_tidy_datetime_micros("o_entry_d", "2024-04-20 13:14:15.123456")
// => 1713618855123456
```

而 schema 一侧，则明言其为 Iceberg `timestamp`：

```rust
IcebergSpecPrimitiveType::Timestamp
```

parquet 一侧，则以 `INT64 + TIMESTAMP_MICROS` 落之。
如此，metadata、parquet、reader 三者所见，乃同一物，不复“表面曰时间，实则纯文”。

## 近处小试：先观 batch 中之时刻

令一小表仿 `orders`：

```rust
let rows = ExportTableRows {
    column_names: vec!["o_id".into(), "o_entry_d".into()],
    rows: vec![vec![
        Some("1".into()),
        Some("2024-04-20 13:14:15.123456".into()),
    ]],
};
let batch = build_iceberg_table_batch(&table, rows)?;
```

今所见不复是普通字串，而为：

```text
Some(DateTimeMicros(1713618855123456))
```

是知 batch seam 已肯认此列为时间，而非暂借 `String` 苟容之。

## 试之于真 packed backup：`orders` 可发而 DuckDB 可读

让我们试真物，不执假样。
先于真实 packed backup 中寻有 `orders` 之库，再取其表：

```rust
let resolved = ctx.load_resolved_export_tables(&[
    ExportTableTarget::new(database_name, "orders"),
]).await?;
let batch = ctx.build_iceberg_table_batch(&resolved[0]).await?;
```

初试时，吾直指 `tpcc.orders`。
然真库之名未必恰是 `tpcc`，是以当先由 schema 中寻“哪一库含 `orders`”，再定目标。
既改此法，则入口不为库名所缚，而直依真 packed schema 行事。

继而发布至本地 MinIO：

```rust
let facts = batch
    .publish_initial_table_to_s3_dfs(dfs.as_ref(), &table_object_key)
    .await?;
```

再令 DuckDB 由 `metadata_location` 直读：

```text
duckdb count == batch.rows.len()
```

于是可知：
`DATETIME` 已不止“能过 batch”，亦能穿 parquet、manifest、metadata，而为真实 reader 所受。
TPCC 之 `orders`，遂由此一步而开。

## 此步所定之法

- `DATETIME` 于 export seam 内，今有专属 primitive，不再借 `String` 栖身；
- parquet 落盘用 `TIMESTAMP_MICROS`，与 Iceberg `timestamp` 相应；
- 真实 packed backup 验得 `orders` 可发可读；
- 调用者仍只交 `build_iceberg_table_batch` 与 publish seam，不须另施时间转换之术。

后之最易见者，乃同属时间门类之余支：
若再通 `DATE`、`TIME`、`TIMESTAMP`，则 `history`、`order_line` 一类含时列之表面，可更广而平。 
