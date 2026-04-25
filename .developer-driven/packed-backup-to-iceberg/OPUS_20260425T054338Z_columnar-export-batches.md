# OPUS: Columnar Export Batches

## 旨

今定二物之正名与正形：`ExportColumns` 与 `IcebergColumnBatch` 皆以 `columns` 为本。`ExportColumns` 仍持 TiDB 原物：每列是 `ColumnInfo` 加一串 `Datum`。及至 `build_iceberg_table_batch`，方依 `ColumnInfo` 决定 Iceberg field 与 value 之型。

此改动贴近 Parquet。Parquet 写者本逐 column 写页；若批次本已 columnar，则 `id` 一列、`name` 一列可径入 writer，无须每写一列又横扫全 row。

## 法

调用者今须明书 column vector，不设旧 row 入口：

```rust
let batch = IcebergColumnBatch {
    database_name: "Analytics".to_owned(),
    table_name: "Orders".to_owned(),
    fields: vec![
        test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
        test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
    ],
    columns: vec![
        vec![Some(IcebergValue::Long(7)), Some(IcebergValue::Long(8))],
        vec![Some(IcebergValue::String("alice".to_owned())), None],
    ],
};

assert_eq!(batch.row_count(), 2);
```

第一列是 `id = [7, 8]`，第二列是 `name = ["alice", NULL]`。结构本身即示其列式意图。

## Playground

设一 Playground 以二行二列写 Parquet：

```text
id column   = [7, 8]
name column = ["alice", NULL]
```

旧形之问题在于 `ParquetColumnValues` 要携 `field_idx` 与全体 rows，然后每列写出时再由 row 取第 `field_idx` 个 cell。此举使 batch 虽将通往列式文件，内存却仍为横排。

今改为：

```rust
let column = &batch.columns[field_idx];
field.write_parquet_column(column, &mut column_writer)?;
```

其后 Playground 读回 Parquet，可见同一事实：

```text
row_count = 2
schema field ids = [1, 2]
first row = (7, "alice")
second row = (8, NULL)
```

外部所见 row 未变；内部之主形已顺 Parquet 之列路。

## 约

`scan_table_columns` 产出 `ExportColumns`；其中尚无 Iceberg type mapping，只有 TiDB `ColumnInfo` 与 `Datum`。`build_iceberg_table_batch` 再将其 typed 化为 `IcebergColumnBatch`。二者在生产路径中校验 column 数与诸 column 长度，空表亦保留空 column vector，故 schema 不因无 row 而散失。
