# 是轮小记：使 `Initial Append Snapshot` 不徒悬名，而真有首份 manifest chain 可循

前轮已令新表 metadata 有 `current_snapshot`。
然其势犹“立太子而未给印绶”：
`snapshot.manifest_list` 之址虽已宣告，桶中实物尚无。
reader 若循 metadata 而来，只见门牌，不见门内册牍。

故今轮所作，只取最小一段：
**为这第一条 snapshot 真写出一份 manifest file，与其 manifest-list avro。**

新添之 library seam 如下：

```rust
let appended = artifact.with_initial_append_snapshot(&descriptor)?;
let manifest_facts = appended
    .write_initial_snapshot_manifests_for_s3_dfs(dfs, &descriptor)
    .await?;
```

此法不问 CLI，不问人手拼路径；
caller 但持：

- 一份已接上 `Initial Append Snapshot` 的 `IcebergTableMetadataArtifact`
- 一份已落盘之 `IcebergDataFileDescriptor`

即可令 DFS / MinIO 中生出：

- 首份 `...-m0.avro` manifest file
- `snapshot.manifest_list` 所指之 manifest-list avro

并回得 `Iceberg Snapshot Manifest Facts`，供后续 metadata publish 或 reader 验证之用。

## 先观其病

先前若只写 metadata，而不写 manifest chain：

```rust
let appended = artifact.with_initial_append_snapshot(&descriptor)?;
let snapshot = appended.metadata.current_snapshot().unwrap();
let object_key = iceberg_s3_object_key(
    &dfs.get_storage_name(),
    snapshot.manifest_list(),
)?;
```

此时 `object_key` 固可算出，
然其所指对象实未生：

```text
snapshot 已有 manifest_list location，
然 bucket 中尚无该 avro。
```

是故 reader 之路至此而绝。

## 今之改法

今不自造 Avro 细节，
乃借官方 Iceberg writer 落笔；
但 writer 所喜者是 `OutputFile`，
而我辈当前 library seam 所有者是 DFS/object-store。

于是取一折衷而不失清楚之法：

1. 以内存 `memory:///...` 作一时寓舍；
2. 令官方 `ManifestWriter` 先写首份 manifest；
3. 将所得 `ManifestFile` 之 `manifest_path` 改回真正 S3 location；
4. 再以官方 `ManifestListWriter` 写出 manifest-list avro；
5. 读回两份 bytes，遂以 `dfs.put_object(...)` 送至 MinIO / S3。

其间 caller 无须知：

- manifest metadata 如何组装
- added entry 于 v1 / v2 何时继承 snapshot id
- manifest list 之 sequence number 何从而来
- manifest/list 各自 object key 如何自 `s3://bucket/...` 反推出

此皆藏于 library seam 内矣。

## 试之一回

先作一份最小 data file 描写：

```rust
let descriptor = IcebergDataFileFacts {
    object_key: "warehouse/analytics/orders/data/00000.parquet".to_owned(),
    file_size_bytes: 517,
    row_count: 2,
}
.describe_at_location(
    "s3://mock-bucket/warehouse/analytics/orders/data/00000.parquet",
)?;
```

若只接 snapshot，而不写 manifest chain，
则 `snapshot.manifest_list()` 只是“应有此物”之记。

今改用新法：

```rust
let appended = artifact.with_initial_append_snapshot(&descriptor)?;
let facts = appended
    .write_initial_snapshot_manifests_for_s3_dfs(&dfs, &descriptor)
    .await?;
```

随后反读两份 avro：

```rust
let manifest_list = ManifestList::parse_with_version(...)?;
let manifest = Manifest::parse_avro(&manifest_bytes)?;
```

即可直见：

```text
manifest_list.entries()[0].manifest_path == facts.manifest_location
manifest.entries()[0].file_path() == descriptor.location
manifest.entries()[0].record_count() == 2
```

于是路径成矣：

```text
metadata.current_snapshot
-> manifest_list avro
-> first manifest avro
-> parquet data file
```

此非徒“有 snapshot 名义”，
乃真能循链而下。

## 以真 MinIO 一观

若以真实 packed backup 中一张可导表试之，
先写 parquet，次接 `Initial Append Snapshot`，
再调用：

```rust
let facts = appended
    .write_initial_snapshot_manifests_for_s3_dfs(dfs.as_ref(), &descriptor)
    .await?;
```

则可在 MinIO 中见：

```text
tmp/packed-to-iceberg/.../metadata/<uuid>-m0.avro
tmp/packed-to-iceberg/.../metadata/snap-<snapshot_id>-1-<uuid>.avro
```

且反读其 avro，
一者记首份 manifest，
一者记首个 parquet data file。

是则今轮所写，并非纸上结构，
乃真可落于 object store 者。

## 此层之益

今路径遂成：

```text
Iceberg Parquet Bytes
-> Iceberg Data File Facts
-> Iceberg Data File Descriptor
-> Initial Append Snapshot
-> Iceberg Snapshot Manifest Facts
```

至此，metadata 所悬之那一根线，
终于接到了可读之 manifest chain 上。

## 后之最小一步

下一小步，宜收束 caller 之手数：
**把 parquet 写入、manifest chain 写入、metadata JSON 写入，合成一条更高一层之 publish seam。**

如此调用者便不必分三段手工编排；
其所得只是一处最终 `metadata_location`，
而 reader / DuckDB 亦可据此更近于真读。