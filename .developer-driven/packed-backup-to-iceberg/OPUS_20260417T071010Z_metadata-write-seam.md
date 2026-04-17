# 是轮小记：为首份 `Iceberg Table Metadata Artifact` 安其 `metadata/*.metadata.json`

前轮既得 **Iceberg Table Metadata Artifact**：
有官方 `TableMetadata`，亦有其 JSON bytes。
然若止于此，物虽真，而未有居所。
caller 若欲落于 DFS/object-store，往往须自做两事：
一曰自拼 `metadata/00000-....metadata.json` 之名；
二曰再把 `s3://bucket/...` 反拆回 `Object Key`。

此二事若散于 caller 手中，最易生一小病：
`metadata_location` 与 DFS 所写之 key，未必同源；
bucket、path、或 `metadata/` 子目录，稍一手滑，便两岐矣。

故今轮但作一针：
令 artifact 自能为当前 S3/MinIO-backed DFS 分配首份 metadata location，并真写入之。

```rust
let artifact = batch.build_initial_table_metadata_artifact(
    "s3://mock-bucket/warehouse/analytics/orders",
)?;
let facts = artifact.write_initial_metadata_for_s3_dfs(dfs).await?;
```

所得 `facts` 即 **Iceberg Metadata File Facts**：

```text
facts.object_key
facts.metadata_location
facts.file_size_bytes
```

其义甚明：
同一回写入，同时得 DFS 所用之 key，与 Iceberg reader/catalog 可指认之 location。

## 先观旧局之隘

旧局之中，artifact 仅持 JSON bytes。
若欲落盘，caller 须自作黑魔法般之拼接：

```rust
let guessed_key = format!(
    "warehouse/analytics/orders/metadata/00000-{}.metadata.json",
    some_uuid,
);
dfs.put_object(guessed_key.clone(), artifact.json_bytes.clone(), guessed_key)
    .await?;
```

此法非不能成，然病在“法统不一”：

- table root location 在 artifact 里；
- `metadata/` 子路径在 caller 脑中；
- `Object Key` 又要由 caller 自行从 bucket/location 倒推。

是以此轮改之：
由 artifact 自分配首份 metadata file location，
再据 DFS bucket 反求 object key，然后一气呵成地写入。

## 今以新罅收束之

先试一小表：

```rust
let artifact = batch.build_initial_table_metadata_artifact(
    "s3://mock-bucket/warehouse/analytics/orders",
)?;
let facts = artifact.write_initial_metadata_for_s3_dfs(&dfs).await?;
```

即可见：

```text
facts.object_key
== "warehouse/analytics/orders/metadata/00000-<uuid>.metadata.json"

facts.metadata_location
== "s3://mock-bucket/warehouse/analytics/orders/metadata/00000-<uuid>.metadata.json"
```

再反读所写对象：

```rust
let stored = dfs.get_object(
    facts.object_key.clone(),
    facts.object_key.clone(),
    GetObjectOptions::default(),
).await?;
let parsed: iceberg::spec::TableMetadata = serde_json::from_slice(&stored)?;
```

其要点只二：

```text
stored == artifact.json_bytes
parsed == artifact.metadata
```

于是首份 metadata 已非“将来可写之意”，
而是真居于 `metadata/00000-<uuid>.metadata.json` 之物。

## 试其病与其正

先前之病，在 caller 若先知 table root location：

```text
s3://mock-bucket/warehouse/analytics/orders
```

却仍须自手拆 bucket、凑 key、添 `metadata/`，
则 location authority 分裂为三处。

今则改为：

1. artifact 以内中 table root 为本；
2. 分配 `metadata/00000-<uuid>.metadata.json`；
3. 校 bucket 与 DFS storage name 相合；
4. 由同一 location 反得 `Object Key`；
5. 遂写 JSON bytes。

故 caller 不必再同时管理“table location 之 URL 形”与“DFS object key 之相对路径形”。

## 以真 packed backup 一观

若取 MinIO 中真实 packed backup 所解出之表，亦可如是：

```rust
let table_object_key = format!(
    "tmp/packed-to-iceberg/{}/{}/{}",
    packed.keyspace_id,
    resolved.database_id,
    resolved.table_info.id,
);
let artifact = batch.build_initial_table_metadata_artifact(format!(
    "s3://{}/{}",
    dfs.get_storage_name(),
    table_object_key,
))?;
let facts = artifact.write_initial_metadata_for_s3_dfs(dfs.as_ref()).await?;
```

于是首份 metadata 即安于：

```text
tmp/packed-to-iceberg/<keyspace>/<db>/<table>/metadata/00000-<uuid>.metadata.json
```

其 bytes 可再读回，而仍与 artifact 中之 `TableMetadata` 相等。
此足见：
此 seam 非徒戏于 mock DFS，亦可直通本地 MinIO 与真实 packed backup。

## 此层之益

今后路径已可写成：

```text
IcebergTableBatch
-> Iceberg Table Metadata Artifact
-> Iceberg Metadata File Facts
   - object_key
   - metadata_location
   - file_size_bytes
```

此层虽小，而颇关键：
`metadata/*.metadata.json` 之第一锚点既立，
后续 manifest、snapshot pointer、乃至 DuckDB 所需入口，皆可据此续成。

## 后之最小一步

下一小步，自然是把这首份 metadata file 变成“可被表入口指向”之物：
或立一个最小 metadata pointer/seam，
或续作首份 manifest list / snapshot 根，
使 `/workspace/ext-bin` 中 DuckDB 得有可寻之门焉。
