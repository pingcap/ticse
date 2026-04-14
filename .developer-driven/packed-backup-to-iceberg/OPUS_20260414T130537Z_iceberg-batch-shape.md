# 是轮小记：以 `ResolvedExportTable + ExportTableRows` 结一小小 `Iceberg Table Batch`

前轮已得：

```rust
let rows = scan_export_table_rows(
    Arc::new(scanner),
    keyspace_id,
    read_ts,
    &resolved_table,
)
.await?;
```

其物虽可用，然仍只是：

```rust
ExportTableRows {
    column_names: vec!["id".into(), "name".into()],
    rows: vec![vec![Some("7".into()), Some("alice".into())]],
}
```

此尚近于“导出时看的 strings”，未成“写 Iceberg 时吃的 batch”。故今轮只做一桥：**先把一张已解析之表，与其已解之 rows，收束为一份小小的 `Iceberg Table Batch`。** 仍不涉 DFS，亦不写文件。

## 新接口

今可如此：

```rust
let batch = build_iceberg_table_batch(&resolved_table, rows)?;
```

所得形如：

```rust
IcebergTableBatch {
    database_name: "Analytics".into(),
    table_name: "Orders".into(),
    fields: vec![
        IcebergField {
            name: "id".into(),
            nullable: false,
            data_type: IcebergPrimitiveType::Long,
        },
        IcebergField {
            name: "name".into(),
            nullable: true,
            data_type: IcebergPrimitiveType::String,
        },
    ],
    rows: vec![vec![
        Some(IcebergValue::Long(7)),
        Some(IcebergValue::String("alice".into())),
    ]],
}
```

是批次有二义：

- `fields`：定 writer 所见之列名、nullable、primitive type
- `rows`：把原先全为字符串之 cell，先化为一小撮 typed values

今轮只纳 `Long` 与 `String`。此非终局，只是先定 batch 外观，使后续 writer 有可依之入口。

## 先试一失：列名若乱，则不可徒信 row position

试作一例：

```rust
let err = build_iceberg_table_batch(
    &resolved,
    ExportTableRows {
        column_names: vec!["name".into(), "id".into()],
        rows: vec![vec![Some("alice".into()), Some("7".into())]],
    },
)?;
```

其症即现：

```text
row columns ["name", "id"] do not match resolved table columns ["id", "name"]
```

此处所露之理甚要：`ExportTableRows` 虽含 row values，然若列序与 `ResolvedExportTable` 不合，后面把第一个 cell 当作 `Long`、第二个当作 `String`，便会误入歧途。

故今之 `build_iceberg_table_batch(...)` 先做一层校验：**列名与顺序，须与 resolved table 所定 schema 一致。**

## 改正之后

今改用正序 rows：

```rust
let batch = build_iceberg_table_batch(
    &resolved,
    ExportTableRows {
        column_names: vec!["id".into(), "name".into()],
        rows: vec![vec![Some("7".into()), Some("alice".into())]],
    },
)?;
```

则得：

```rust
assert_eq!(batch.fields[0].data_type, IcebergPrimitiveType::Long);
assert_eq!(batch.rows[0][0], Some(IcebergValue::Long(7)));
assert_eq!(batch.rows[0][1], Some(IcebergValue::String("alice".into())));
```

于是路径已成：

```text
ResolvedExportTable
+ ExportTableRows
-> build_iceberg_table_batch(...)
-> IcebergTableBatch
```

## 其义

今之 seam，尚小而清：

- 上承 TiDB row 解码
- 下启 Iceberg writer
- 中间不再交 raw KV，亦不再只交裸字符串表格

可以说：**row 已离 TiKV 语境，而未遽入 DFS 语境；恰在 writer 之前，得一中层 batch 形。**

后之可进者，或增更多 Iceberg primitive type，或令真正 file writer 直接食此 `IcebergTableBatch`。今轮止于此，已足使“从 snapshot 到 Iceberg-facing batch”之路，首尾更分明矣。
