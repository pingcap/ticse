# OPUS: TypeCodec

## 旨

今置 `TypeCodec` 于 `components/packed_to_iceberg/src/type_codec.rs`。TiDB `ColumnInfo` 变 Iceberg field type 之事，归此一 type。

旧 value enum 已去。`IcebergColumnBatch` 不再复制另一套 value enum；其 columns 为 `IcebergColumn { field, values }`，将 Iceberg type 与 `Datum` vector 成对保存。Parquet writer 逐列据 Iceberg primitive 解释 `Datum`，如整数、UTF-8 text、decimal text、timestamp micros。

`ExportColumns` 仍只持 TiDB 原物：`ColumnInfo` 与 `Datum`。scan 与 decode 阶段不预知 Iceberg 类型；待 `build_iceberg_table_batch` 时，只由 `TypeCodec` 生成每列 Iceberg field。

## 法

- `iceberg_field`：由 `ColumnInfo` 造 Iceberg `NestedField`，含 field id、nullability 与 primitive type。
- `iceberg_primitive_type`：封 TiDB type 到 Iceberg primitive 之映射；`DateTime` 与 `Timestamp` 同归 Iceberg timestamp。
- Parquet writer 以 `Datum + Iceberg primitive` 写列；不再经中间 enum 周转。

旧 extension traits 已去。`export.rs` 不再载 TiDB/Iceberg mapping 细节，只托 `TypeCodec`。

## 验

- `make format`
- `cargo test -p packed_to_iceberg --features testexport`
- `make clippy`
