# 是轮小记：先成新表之 `Iceberg Table Metadata Artifact`

前轮既定：凡 **新建 Iceberg 表**，其新列号当以 `with_fresh_field_ids()` 为法统。
然若止于此，caller 所得者，不过 fresh batch 而已；欲见真正 metadata 真物，尚须自拼 builder，再自转 JSON，手数未免散。

故今轮但行一小步：
于 `IcebergTableBatch` 上增一罅：

```rust
let artifact = batch.build_initial_table_metadata_artifact(
    "s3://mock-bucket/warehouse/analytics/orders",
)?;
```

所得 `artifact` 含二物：

```rust
artifact.metadata   // 官方 TableMetadata
artifact.json_bytes // 其 JSON bytes
```

此即今轮所谓 **Iceberg Table Metadata Artifact**。
虽尚未写入 `metadata/` object key，然其身已是真正 Iceberg table metadata，可为后续 manifest、snapshot、DFS 落盘之根。

## 先观旧法之繁

若不用新 helper，而欲自一份 batch 生 metadata JSON，则须层层自转：

```rust
let fresh = batch.with_fresh_field_ids()?;
let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
    fresh.to_iceberg_table_creation(
        "s3://mock-bucket/warehouse/analytics/orders",
    )?,
)?.build()?.metadata;
let json = serde_json::to_vec(&metadata)?;
```

此法固非不可，然有两病：

1. caller 须自记“先 fresh，后 builder”；
2. metadata 真物与其 JSON artifact 分处数步，易散于调用者手。

## 今以新 helper 收束之

今但用一呼：

```rust
let artifact = batch.build_initial_table_metadata_artifact(
    "s3://mock-bucket/warehouse/analytics/orders",
)?;
let parsed: iceberg::spec::TableMetadata =
    serde_json::from_slice(&artifact.json_bytes)?;
```

所见便明：

```text
artifact.metadata == parsed
artifact.metadata.current_schema().field_by_id(1).unwrap().name == "id"
artifact.metadata.current_schema().field_by_id(2).unwrap().name == "name"
```

是知此 helper 内部已先奉 `with_fresh_field_ids()` 为权，继而造官方 `TableMetadata`，终以 JSON bytes 出之。

## 且试其病与其正

姑设一小表，旧列号故作 101、205：

```rust
let batch = IcebergTableBatch {
    database_name: "Analytics".to_owned(),
    table_name: "Orders".to_owned(),
    fields: vec![
        IcebergField { field_id: 101, name: "id".to_owned(), nullable: false, data_type: IcebergPrimitiveType::Long },
        IcebergField { field_id: 205, name: "name".to_owned(), nullable: true, data_type: IcebergPrimitiveType::String },
    ],
    rows: vec![vec![
        Some(IcebergValue::Long(7)),
        Some(IcebergValue::String("alice".to_owned())),
    ]],
};
```

若只问“builder 可否收此 batch”，则答案虽是“可”，然 metadata artifact 尚未现前。
今改以新 helper：

```rust
let artifact = batch.build_initial_table_metadata_artifact(
    "s3://mock-bucket/warehouse/analytics/orders",
)?;
```

即得可直观之结果：

```text
JSON["format-version"] == 2
JSON["location"] == "s3://mock-bucket/warehouse/analytics/orders"
JSON["last-column-id"] == 2
```

于是先前只在内存中隐约成形之物，今已成一份可传、可写、可再读之 metadata artifact。

## 以真 packed backup 一观

若取 MinIO 中真实 packed meta 所解出之一张可导表，亦可如是：

```rust
let ctx = real_packed_export_context();
let resolved = ctx
    .load_resolved_export_tables(&[ExportTableTarget::new("tpcc", "warehouse")])
    .await?;
let batch = ctx.build_iceberg_table_batch(&resolved[0]).await?;
let artifact = batch.build_initial_table_metadata_artifact(
    format!(
        "s3://mock-bucket/warehouse/{}/{}",
        batch.database_name.to_lowercase(),
        batch.table_name.to_lowercase(),
    ),
)?;
```

再以 `serde_json::from_slice` 反读其 `json_bytes`，则可逐列见其 field id 与 fresh batch 相应。
此即说明：此物非徒戏于 synthetic batch，亦可接住真 packed backup 所导之 schema。

## 此层之益

今后调用者若欲自 packed backup 迈向 Iceberg metadata，可先得：

```text
batch
-> Iceberg Table Metadata Artifact
   - TableMetadata
   - JSON bytes
```

此层虽小，而已真：
metadata 不复只是“将来大概可写”的意思；
而是已经可被读取、再解析、再送往 DFS/object-store 之实体。

## 后之最小一步

下一小步最自然者，乃为此 artifact 定其 **metadata object key** 与写入之法，至少先安置初始 `metadata/*.metadata.json`；
若再进一步，则可续接 manifest 与 snapshot，使 DuckDB 所见之路渐通焉。
