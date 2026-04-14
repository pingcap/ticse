# 是轮小记：迁导出诸术于 library

前两轮所立者，本寄于 `cse-ctl` 侧；然其义本不属命令行。是轮乃徙其所，归诸 `native_br::packed_to_iceberg`，使其真成 library seam。

## 今所归并者

有三端：

- `ExportTableTarget`：人所欲导之 `database.table`
- `load_resolved_export_tables(...)`：自 TiDB meta 定其 `TableInfo`
- `ExportRowSchema`：据 `TableInfo` 解 record KV 为列值次序

今既入 `components/native_br/src/packed_to_iceberg.rs`，则他日调用者不问是 CLI、worker、抑或库中他处，皆可径取此法。

## 试看一例

若欲先定表，后解一行，可如此书之：

```rust
let tables = load_resolved_export_tables(
    scanner,
    keyspace_id,
    read_ts,
    &[ExportTableTarget::new("analytics", "orders")],
).await?;

let row_schema = ExportRowSchema::new(&tables[0].table_info)?;
let cols = row_schema.decode_record_key_value_as_strings(record_key, record_value)?;
```

其意甚明：

```text
先由 meta 定表
再由 schema 解行
```

前者不必知行之编码细节，后者不必知表名如何映到 `TableInfo`。分而治之，调用之人读来亦省心。

## 留一细缝于 `cse-ctl`

`cse-ctl` 下旧文件今仅作薄薄转手，复用 library 中同名模块，不再自藏一份逻辑。于是“命令行只是调用方”之形，便稍成矣。
