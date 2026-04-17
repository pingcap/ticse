# 是轮小记：收三段为一缕，使 caller 但取 `metadata_location` 而去

前轮既成 manifest chain，然调用之法犹烦：
先写 parquet，次造 descriptor，再接初始 snapshot，又写 manifest/list，终乃写 metadata JSON。
若调用者稍失手，忘先行 `with_fresh_field_ids()`，则 parquet 与 metadata 之 field id 或复参差，是谓前轮已知之 `Field ID Drift`。

故今轮所取最小一步，乃于 `IcebergTableBatch` 上添一高一层之 seam：

```rust
let facts = batch
    .publish_initial_table_to_s3_dfs(&dfs, "warehouse/analytics/orders")
    .await?;

let metadata_location = facts.metadata_location;
```

此法但问两事：

- 何批次可发为 Iceberg
- 其表根 object key 置于 bucket 何处

其余诸务，皆内收于 library 之中：

1. 先正 field id，使 parquet 与 metadata 同出一法统；
2. 生成 `data/00000-<uuid>.parquet`；
3. 以同一 fresh batch 造首份 table metadata；
4. 接上 `Initial Append Snapshot`；
5. 真写 manifest 与 manifest-list；
6. 终写 `metadata/00000-<uuid>.metadata.json`，回其 `metadata_location`。

## 试之以一简批

姑设一批次，列 id 与 name，而其 field id 故意不用 1、2，仍取 101、205：

```rust
let batch = IcebergTableBatch {
    database_name: "Analytics".into(),
    table_name: "Orders".into(),
    fields: vec![
        IcebergField {
            field_id: 101,
            name: "id".into(),
            nullable: false,
            data_type: IcebergPrimitiveType::Long,
        },
        IcebergField {
            field_id: 205,
            name: "name".into(),
            nullable: true,
            data_type: IcebergPrimitiveType::String,
        },
    ],
    rows: vec![
        vec![
            Some(IcebergValue::Long(7)),
            Some(IcebergValue::String("alice".into())),
        ],
        vec![Some(IcebergValue::Long(8)), None],
    ],
};
```

今但一呼：

```rust
let facts = batch
    .publish_initial_table_to_s3_dfs(&dfs, "warehouse/analytics/orders")
    .await?;
```

随后不必猜度中间物是否皆具；径自依 reader 之路反观：

```text
metadata JSON
-> snapshot.manifest_list
-> first manifest
-> parquet data file
```

所见者可一言蔽之：

```text
facts.metadata_location = s3://mock-bucket/warehouse/analytics/orders/metadata/00000-....metadata.json
manifest_entry.file_path = s3://mock-bucket/warehouse/analytics/orders/data/00000-....parquet
parquet schema field ids = [1, 2]
metadata current schema highest_field_id = 2
```

是则今法不徒“代 caller 串函数”而已，亦顺手绝却 field-id 漂移之患。

## 复试之于真 MinIO

若以本地 MinIO 中真实 packed backup 选一张可导之表，今亦只须：

```rust
let facts = batch
    .publish_initial_table_to_s3_dfs(dfs.as_ref(), table_object_key.clone())
    .await?;
```

便可得：

```text
tmp/packed-to-iceberg/<keyspace>/<db>/<table>/data/00000-....parquet
tmp/packed-to-iceberg/<keyspace>/<db>/<table>/metadata/<uuid>-m0.avro
tmp/packed-to-iceberg/<keyspace>/<db>/<table>/metadata/snap-....avro
tmp/packed-to-iceberg/<keyspace>/<db>/<table>/metadata/00000-....metadata.json
```

而 `facts.metadata_location` 即 reader 可执之始点。

## 此层之义

至此，调用者已不必亲执下列仪节：

- 先 freshen field ids
- 自拟 parquet object key
- 自造 data-file descriptor
- 手工串接 snapshot 与 manifest publish
- 末了再写 metadata

今之 `Export Library Seam`，已较前一轮更近“发布一张表”之真意。

## 后之最小一步

下一小步，宜令此 publish seam 更近 reader 验证：
以返回之 `metadata_location`，接上一段最薄的本地读取证明；
若可，则以 DuckDB 或 Iceberg reader 于 `/workspace/ext-bin` 直开其表，而证链路终可由 metadata 起读也。
