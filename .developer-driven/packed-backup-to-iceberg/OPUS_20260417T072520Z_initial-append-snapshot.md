# 是轮小记：为新表 metadata 接上第一条 `Initial Append Snapshot`

前轮已能写出首份 `Iceberg Table Metadata Artifact`，
然其状犹如新城立籍，而无一户入册：
`current_snapshot` 为空，`refs.main` 亦无所指。
故 Iceberg reader 纵得 metadata JSON，
所见仍只是“此表已建，而内容未生”。

今轮所补者甚小，然关节在此：
**以一份既成之 `Iceberg Data File Descriptor`，为新表 metadata 接上第一条 `Append` snapshot 边。**

于是 caller 可先写 parquet，
再以此 descriptor 回填 table metadata：

```rust
let descriptor = parquet_facts.describe_for_s3_dfs(dfs)?;
let artifact = batch.build_initial_table_metadata_artifact(table_location)?;
let appended = artifact.with_initial_append_snapshot(&descriptor)?;
```

此时 `appended` 不再是空表之籍，
而已含：

- `current_snapshot_id`
- `snapshots[<id>]`
- `refs.main`
- 一处预留之 `manifest_list` location

## 先看旧局之病

若只写首份 metadata JSON：

```rust
let artifact = batch.build_initial_table_metadata_artifact(table_location)?;
assert!(artifact.metadata.current_snapshot().is_none());
```

此断言固真，然亦暴露其病：
reader 由此入门，只知 schema 与 table location，
却不知当前当读何 snapshot。

换言之，
data file 虽已可写，metadata file 虽亦可落，
中间却少了那一根把“表内容”系到“表入口”上的线。

## 今之所作

今添一小法：

```rust
let appended = artifact.with_initial_append_snapshot(&descriptor)?;
```

其内所为，不过数事：

1. 确认当前 metadata 尚是新表空态；
2. 以 fresh metadata 之 `next_sequence_number()` 取首个 sequence number；
3. 生成一枚新 snapshot id；
4. 于 `metadata/` 下预留一处 manifest list location，形如：
   `snap-<snapshot_id>-1-<uuid>.avro`；
5. 以 `Append` 之义，写入：
   - `added-data-files = 1`
   - `added-records = <record_count>`
   - `added-files-size = <file_size_bytes>`；
6. 令 `refs.main` 指向此 snapshot，并使其成为 `current_snapshot`。

是以 caller 无须自理 snapshot id、main branch、summary、或 manifest list 命名。
只要手中已有那份 `Iceberg Data File Descriptor`，便可把“文件已存”推进到“metadata 已知此文件当属当前表”。

## 试之一回

先作一份最小 descriptor：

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

再把它接入新表 metadata：

```rust
let appended = artifact.with_initial_append_snapshot(&descriptor)?;
let snapshot = appended.metadata.current_snapshot().unwrap();
```

此时可见：

```text
snapshot.sequence_number() == 1
snapshot.summary().operation == Append
snapshot.summary().additional_properties["added-records"] == "2"
snapshot.manifest_list()
  == "s3://mock-bucket/warehouse/analytics/orders/metadata/snap-<id>-1-<uuid>.avro"
```

而 `refs.main` 亦已与之同指：

```rust
assert_eq!(
    appended.metadata.snapshot_for_ref("main").unwrap().snapshot_id(),
    snapshot.snapshot_id(),
);
```

于是我们终于越过了“空 metadata”这一步：
metadata 已知当前表之第一条 snapshot，
虽 manifest list avro 尚未真正落笔，
然 table content 之入口已不复悬空。

## 以真 MinIO 一观

若用真实 packed backup 解出一表，
先写 parquet 至 MinIO：

```rust
let parquet_facts = parquet.write_to_object_key(dfs, parquet_object_key).await?;
let descriptor = parquet_facts.describe_for_s3_dfs(dfs)?;
let appended = artifact.with_initial_append_snapshot(&descriptor)?;
let facts = appended.write_initial_metadata_for_s3_dfs(dfs).await?;
```

再反读其 metadata JSON，
可见其中已含 `current_snapshot`，
且 `manifest-list` 已指向该表 `metadata/` 目录下之 avro 预留位。

此足证：
今轮所立之边，并非纸上空谈；
它已可随真实 parquet 与真实 MinIO metadata 同时成形。

## 此层之益

今后路径可写作：

```text
Iceberg Parquet Bytes
-> Iceberg Data File Facts
-> Iceberg Data File Descriptor
-> Initial Append Snapshot
-> Iceberg Table Metadata Artifact (non-empty current snapshot)
```

此一步虽未令 reader 竟可全读，
却已把“data file 已有”与“table metadata 所认之当前内容”接通。

## 后之最小一步

下一小步，宜最务实：
**把此 `manifest_list` location 真写成 avro，并续出其所引之首份 manifest file。**
若此二物成，则 metadata 中这条 `Initial Append Snapshot` 便不徒有名，
而 DuckDB / Iceberg reader 亦始有望循其门而入矣。
