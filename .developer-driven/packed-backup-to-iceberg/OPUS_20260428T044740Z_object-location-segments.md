# OPUS: ObjectLocation segment 法

## 旨

Iceberg metadata 记完整 location，例如：

```text
s3://mock-bucket/warehouse/orders/metadata/manifest.avro
```

DFS 写对象时只要 bucket 内 key，例如：

```text
warehouse/orders/metadata/manifest.avro
```

旧法以 `IcebergLocation` 在两边来回转：先把 key 拼成 location，临写 DFS 时又把 location 拆回 key。此中多处重复验 `s3`、bucket、path segment，读者难辨何处是事实源头。

今法置 `ObjectLocation` 为 verified type。一旦构成，后续方法只信其内在字段，不再重验。

## 形

`ObjectLocation` 持三事：

```rust
ObjectLocation {
    bucket: String,
    storage_schema: String,
    segments: Vec<String>,
}
```

其中 `segments` 是 object key 之分段形。它不是本地 filesystem path，故不用 `std::path::Path`；它只表示 bucket 内 URI-style object segments。

构造自 key：

```rust
let loc = ObjectLocation::from_s3_key(
    "mock-bucket",
    "warehouse/orders/metadata/manifest.avro",
)?;
```

其后 DFS 所需 key 由 segment 合成：

```rust
assert_eq!(loc.key(), "warehouse/orders/metadata/manifest.avro");
```

Iceberg 所需 location 由同一组 segment 填入 URL：

```rust
assert_eq!(
    loc.location(),
    "s3://mock-bucket/warehouse/orders/metadata/manifest.avro"
);
```

由外部 Iceberg metadata 回来时，则以 location 入门：

```rust
let loc = ObjectLocation::from_location_for_s3_bucket(
    "mock-bucket",
    "s3://mock-bucket/warehouse/orders/metadata/manifest.avro",
)?;
assert_eq!(loc.key(), "warehouse/orders/metadata/manifest.avro");
```

此处只在 constructor 内验 bucket 与 segment；一旦得 `ObjectLocation`，`key()`、`location()`、`child()` 皆作纯转换。

## 用

表根先成 verified location：

```rust
let table_location = self.object_location("warehouse/orders")?;
```

数据文件不再走 location -> key 反解，而是从同一 verified value 分别取两面：

```rust
let data_location = table_root.initial_data_location_for_batch(batch_idx, batch_count);
let parquet_facts = self
    .write_parquet_object(&parquet, data_location.key())
    .await?;
descriptors.push(parquet_facts.describe_at_location(data_location.location())?);
```

manifest 亦同理：

```rust
let manifest_location = table_root.initial_manifest_location();
let manifest_object_key = manifest_location.key();
let manifest_path = manifest_location.location();
```

`manifest_object_key` 供 DFS write；`manifest_path` 入 Iceberg manifest-list。二者同源，不再互相推回。

## 辨

若 key 中有空 segment：

```rust
ObjectLocation::from_s3_key("mock-bucket", "warehouse//orders")
```

constructor 得到 segments：

```text
["warehouse", "", "orders"]
```

空 segment 破坏 object key 规范，故此值不能成为 `ObjectLocation`。修正后：

```rust
let loc = ObjectLocation::from_s3_key("mock-bucket", "warehouse/orders")?;
assert_eq!(loc.key(), "warehouse/orders");
assert_eq!(loc.location(), "s3://mock-bucket/warehouse/orders");
```

此即 verified type 之意：坏值不得入内，入内者无须层层守门。

## 今貌

`PackedExportContext` 只记当前 DFS bucket，并以 `object_location(...)` / `object_location_from_location(...)` 作为 Iceberg 与 DFS 之间的边界。

`IcebergTableLocation` 不再解析字符串 path；它持一个 `ObjectLocation`，追加 `data` 或 `metadata` segment 后，回另一个 `ObjectLocation`。故 data file、metadata JSON、manifest、manifest-list 四类 artifact 皆循一法生成。
