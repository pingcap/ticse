# 是轮小记：先成 `TableCreation` 之罅，而未遽写 table metadata

前此已得两件要物：

```text
Iceberg Table Batch -> official Schema
Iceberg Data File Descriptor -> official DataFile
```

看似下一步便可直入 `TableMetadataBuilder`，写出第一份 table metadata。
然细试之，忽见一患：**field id 会漂移**。

故今轮不强作半真半假的 metadata root，先把 **schema + table root location** 收束为官方 `TableCreation`，使后续 catalog / metadata writer 有一正式入口可承之。

今其用法如此：

```rust
let creation = batch.to_iceberg_table_creation(
    "s3://mock-bucket/warehouse/analytics/orders",
)?;
```

所得者乃官方 `iceberg::TableCreation`，其中 schema 仍保 batch 所定之 field id。

## 试之：先看新 seam 是否真能守住 field id

姑设一张小表，列 id 不取 1、2，而取更像真实演进后之号：101 与 205。

```rust
let batch = IcebergTableBatch {
    database_name: "Analytics".to_owned(),
    table_name: "Orders".to_owned(),
    fields: vec![
        IcebergField {
            field_id: 101,
            name: "id".to_owned(),
            nullable: false,
            data_type: IcebergPrimitiveType::Long,
        },
        IcebergField {
            field_id: 205,
            name: "name".to_owned(),
            nullable: true,
            data_type: IcebergPrimitiveType::String,
        },
    ],
    rows: vec![],
};

let creation = batch.to_iceberg_table_creation(
    "s3://mock-bucket/warehouse/analytics/orders",
)?;
```

此时但观 `creation`：

```text
location = s3://mock-bucket/warehouse/analytics/orders
schema.field_by_id(101).name = id
schema.field_by_id(205).name = name
```

是则新 seam 所做者甚薄，却甚要紧：
它不再叫 caller 自行拼 `TableCreation`，亦不使 field id 在入口处先自散乱。

## 再试一步：若径投 `TableMetadataBuilder` 呢？

今姑将上物直送官方 builder：

```rust
let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(creation)?
    .build()?
    .metadata;
```

初意以为可直成 table metadata，然所见却是：

```text
metadata.current_schema().field_by_id(101) = None
metadata.current_schema().field_by_id(1).name = id
metadata.current_schema().field_by_id(2).name = name
```

于是病灶明矣：
`TableCreation` 中本存之 101、205，至新 table metadata builder 内，竟被重排为 1、2。

此事于泛泛建表未必为病；
但于吾辈此链路，则 parquet 与 data-file 一侧早已认定 field id，若 table metadata 另起炉灶改号，便成 **Field ID Drift**，内外不相照。

## 故今轮之改正

不以“已经能生出某份 JSON”自喜，先停在较真之处：

```text
Iceberg Table Batch
-> official Schema
-> official TableCreation   ✅ 今轮所定
-> Table metadata artifact  （且缓，待 field id 法统明定）
```

如此一来，后续无论是：

- catalog create-table path，
- metadata root writer，
- 或另立 field-id normalization / preservation 之法，

皆可自此官方 `TableCreation` 起步，而不必重从 batch 手拼 schema 与 location。

## 此层之益

今后调用者若要把 packed backup 中之一张表接入 Iceberg 建表语境，只须：

```rust
let creation = batch.to_iceberg_table_creation(table_location)?;
```

便得官方对象。其益有三：

1. **location 不再散落于 caller 手中胡乱拼装**；
2. **schema 仍与 batch 所见者同一份**；
3. **metadata builder 会改号** 这一事实，被清清楚楚隔在下一层，而不再暗中发生。

## 后之最小一步

下一小步最自然者，当是：

**定一条 field id 之法统** ——
或使 parquet / schema / table metadata 共用同一组新号，
或寻得可保旧号写入 metadata root 之法。

待此义既明，方可放心去写第一件真正的 Iceberg table metadata artifact。 
