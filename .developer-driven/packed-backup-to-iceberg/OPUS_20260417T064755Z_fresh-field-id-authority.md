# 是轮小记：以 `with_fresh_field_ids` 定新表 field id 之权

前轮知一患：`Iceberg Table Batch` 若自挟旧 id（如 101、205），入官方 `TableMetadataBuilder` 时，builder 竟别起新号，改作 1、2。于是 parquet 一边与 metadata 一边，各奉其主，所谓 **Field ID Drift** 是也。

今轮不遽造 metadata artifact，先定一条极薄之法：

```rust
let fresh = batch.with_fresh_field_ids()?;
```

此举专为 **新建 Iceberg 表** 而设。今之 export seam 只出顶层 primitive 列，故 fresh id 之法甚直：依列次，自 1 起编。

于是 caller 但记一事：

```rust
let fresh = batch.with_fresh_field_ids()?;
let parquet = fresh.encode_parquet_bytes()?;
let creation = fresh.to_iceberg_table_creation(table_location)?;
```

Parquet 与新表 metadata，自此共用同一组 id，不复两歧。

## 且先试其病

姑设一张小表，批次中仍带旧号：

```rust
let batch = IcebergTableBatch {
    database_name: "Analytics".to_owned(),
    table_name: "Orders".to_owned(),
    fields: vec![
        IcebergField { field_id: 101, name: "id".to_owned(), nullable: false, data_type: IcebergPrimitiveType::Long },
        IcebergField { field_id: 205, name: "name".to_owned(), nullable: true, data_type: IcebergPrimitiveType::String },
    ],
    rows: vec![],
};

let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
    batch.to_iceberg_table_creation("s3://mock-bucket/warehouse/analytics/orders")?,
)?.build()?.metadata;
```

所见乃：

```text
metadata.current_schema().field_by_id(101) == None
metadata.current_schema().field_by_id(1).name == "id"
```

是则 builder 之意已明：**新表自当 fresh-numbered**，不肯承 batch 所携旧号。

## 今以 fresh id 先行一着

改以新 helper：

```rust
let fresh = batch.with_fresh_field_ids()?;
let parquet = fresh.encode_parquet_bytes()?;
let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
    fresh.to_iceberg_table_creation("s3://mock-bucket/warehouse/analytics/orders")?,
)?.build()?.metadata;
```

今其相照如此：

```text
fresh.fields[0].field_id == 1
fresh.fields[1].field_id == 2
parquet schema field ids == [1, 2]
metadata current schema field ids == [1, 2]
```

病未必尽除于天下，然于“**新表由此 batch 起造**”之一路，field id 之法统已先收束：先 fresh，后并行去写 parquet 与 metadata。

## 以真 packed backup 一验

若取本题所用之 MinIO packed meta：

```rust
let ctx = real_packed_export_context();
let batch = ctx.build_iceberg_table_batch(&resolved[0]).await?;
let fresh = batch.with_fresh_field_ids()?;
let parquet = fresh.encode_parquet_bytes()?;
let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
    fresh.to_iceberg_table_creation("s3://mock-bucket/warehouse/db/table")?,
)?.build()?.metadata;
```

则可逐列见之：parquet schema 中之 field id，与 metadata current schema 中之 field id 及列名，皆一一相应。于是此 helper 非徒戏于 synthetic batch，亦可安置于真 packed backup 之链路中。

## 此层之益

今 caller 不必先猜“究竟该信 TiDB column id，抑或 builder 新号”。
对 **新建 Iceberg 表** 而言，可先明言：

```rust
let fresh = batch.with_fresh_field_ids()?;
```

此后凡 parquet、data-file、table metadata，皆当奉 `fresh` 为准。

## 后之最小一步

下一步最自然者，便是以 `fresh` batch 为 authority，写出第一份真正的 **table metadata artifact**：

```text
fresh batch
-> parquet object
-> data file descriptor
-> table metadata json
```

若此既成，再接 manifest 与 snapshot，路乃真贯矣。
