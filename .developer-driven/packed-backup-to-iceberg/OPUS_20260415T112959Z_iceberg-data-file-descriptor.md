# 是轮小记：自 `Iceberg Data File Facts` 更上一步，成 `Iceberg Data File Descriptor`

前此之链路已至于：

```text
Iceberg Table Batch
-> Iceberg Parquet Bytes
-> write_to_object_key(...)
-> Iceberg Data File Facts
```

然 `Iceberg Data File Facts` 所知者尚少：仅 `object_key`、`file_size_bytes`、`row_count` 而已。

若后面欲写 manifest，或欲先拼一份最小 table metadata，尚欠一层 **metadata-facing 之单文件描写**：至少须有

- `location`
- `file_format`
- `file_size_bytes`
- `record_count`

故今轮所立之薄层，便是：

```rust
let facts = parquet.write_to_object_key(dfs.as_ref(), object_key.clone()).await?;
let descriptor = facts.describe_for_s3_dfs(dfs.as_ref())?;
```

其所得物为：

```rust
IcebergDataFileDescriptor {
    location,
    file_format: IcebergDataFileFormat::Parquet,
    file_size_bytes,
    record_count,
}
```

## 何以不径借 `iceberg` crate 造真 `DataFile`

姑一察之，`iceberg 0.9.0` 所需 toolchain 较今仓所钉者为新。
是故此轮不强牵入 crate API，而先把 **caller 真正会向后续 metadata 层索取之 shape** 定清。

此举虽薄，却不虚：后续即便将来改接真实 Iceberg crate，此 `Descriptor` 亦正是一层可替换之罅口。

## 且作一小试：若 object key 含空白，当如何

先取一枚 mock 之已落盘事实：

```rust
let facts = IcebergDataFileFacts {
    object_key: "tmp/packed to iceberg/analytics/orders.parquet".to_owned(),
    file_size_bytes: 517,
    row_count: 2,
};
let descriptor = facts.describe_for_s3_dfs(&dfs)?;
```

初看似可把 bucket 与 key 直接硬拼为：

```text
s3://mock-bucket/tmp/packed to iceberg/analytics/orders.parquet
```

然此中空白裸露，尚非良好 URI。

于是改以 `Url` 按 path segment 造之，不手写转义。改后所得，便明白了：

```text
location = s3://mock-bucket/tmp/packed%20to%20iceberg/analytics/orders.parquet
file_format = parquet
record_count = 2
file_size_bytes = 517
```

由是可见：`Descriptor` 所做者，不是重写 parquet，乃是把 **object-store 上之一枚文件** 正名为 **Iceberg metadata 可认之单文件描述**。

## 再试真物：以本地 MinIO 中之 packed backup 为验

今仍用真源：

```text
bucket = juncen-native-br
object key = backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta
```

自真实 packed backup 取一张可化 `Iceberg Table Batch` 之表，落一枚临时 parquet key：

```text
tmp/packed-to-iceberg/2/281474976710655/281474976710602.parquet
```

然后将其事实上提为 descriptor：

```rust
let facts = parquet.write_to_object_key(dfs.as_ref(), object_key.clone()).await?;
let descriptor = facts.describe_for_s3_dfs(dfs.as_ref())?;
```

此时可直接观其形：

```text
location = s3://juncen-native-br/tmp/packed-to-iceberg/2/281474976710655/281474976710602.parquet
file_format = parquet
file_size_bytes = 517
record_count = 2
```

于是链路又前进一步：

```text
offline snapshot rows
-> Iceberg Table Batch
-> Iceberg Parquet Bytes
-> Iceberg Data File Facts
-> Iceberg Data File Descriptor
```

## 此层之益

今后 metadata writer 不必再自知：

- bucket 名何在
- object key 何以成 URI
- parquet 文件格式应写作何值
- `row_count` 何时改名为 `record_count`

凡此细目，皆收束于 `IcebergDataFileFacts` 之上提方法内。

## 后之最小一步

既已得 `Iceberg Data File Descriptor`，则下一小步最自然者，当是：

**以一份 schema 与一枚（或数枚）descriptor，拼出第一件真正的 Iceberg metadata artifact。**

若仍当薄取，则可先成一份最小 manifest/data-file entry 所需之 materialization；若机缘成熟，再续及 table metadata 之根文件。