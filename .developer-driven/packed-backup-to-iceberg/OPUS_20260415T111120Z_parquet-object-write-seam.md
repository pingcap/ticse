# 是轮小记：为 `Iceberg Parquet Bytes` 添 object-write 之罅

前轮既得：

```text
PackedBackup
-> PackedExportContext
-> Iceberg Table Batch
-> Iceberg Parquet Bytes
```

然 parquet 仍卧内存之中，未尝着于 `Iceberg Warehouse`。故今轮所取者甚薄：

**使一份 `Iceberg Parquet Bytes` 能写入某 `Object Key`，并回一枚极小之 `Iceberg Data File Facts`。**

其新用法止于此：

```rust
let parquet = batch.encode_parquet_bytes()?;
let facts = parquet
    .write_to_object_key(dfs.as_ref(), object_key.clone())
    .await?;
```

所得 `facts` 只记三事：

- `object_key`
- `file_size_bytes`
- `row_count`

此三者尚未成 Iceberg manifest entry，然其骨已具；后之 metadata seam，可据此续作。

## 所以要单列此层

若无此层，则 caller 必自知：

- object-store 写口在 `Dfs`
- `put_object` 需连给两次 key / file_name
- file size 应自 bytes 另算
- row count 应自 parquet payload 另挟

今则这些细事，皆收于 library seam 之内。caller 只需给定 `Object Key`。

## 且作一小试

先取一份两行小 batch：

```rust
let parquet = batch.encode_parquet_bytes()?;
let facts = parquet
    .write_to_object_key(&dfs, "tmp/packed-to-iceberg/analytics/orders.parquet")
    .await?;
let stored = dfs
    .get_object(
        "tmp/packed-to-iceberg/analytics/orders.parquet".to_owned(),
        "tmp/packed-to-iceberg/analytics/orders.parquet".to_owned(),
        GetObjectOptions::default(),
    )
    .await?;
```

此时可直观其义：

```text
facts.object_key == "tmp/packed-to-iceberg/analytics/orders.parquet"
facts.row_count == 2
stored == parquet.bytes
```

是知此 seam 所做者甚专：**不复重写 parquet，只将既成 payload 安置于 object store，并把后续 metadata 所需之最少事实带回。**

## 及试于真 packed backup，而见其病

既欲以真实 MinIO/S3 验之，初以寻常 `block_on(...)` 驱此 async write seam，遂得一语：

```text
there is no reactor running, must be called from the context of a Tokio 1.x runtime
```

其故不玄：真 `Dfs` 背后乃 S3 client；写 object 时，须有 Tokio runtime 承之。

故其法当正为：

```rust
let facts = dfs.get_runtime().block_on(
    parquet.write_to_object_key(dfs.as_ref(), object_key.clone()),
)?;
let stored = dfs.get_runtime().block_on(
    dfs.get_object(
        object_key.clone(),
        object_key.clone(),
        GetObjectOptions::default(),
    ),
)?;
```

于是 async caller 仍可直 `await`；sync caller 亦不必自铸 runtime，但借 `dfs.get_runtime()` 足矣。

## 既正其病，再试真物

今以真源：

```text
bucket = juncen-native-br
object key = backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta
```

自 `PackedBackup` 取一张可化 `Iceberg Table Batch` 之表，写向一条显然临时之 key：

```text
tmp/packed-to-iceberg/2/281474976710655/281474976710602.parquet
```

其可见之结果甚明：

```text
create file tmp/packed-to-iceberg/2/281474976710655/281474976710602.parquet, size 517
read file tmp/packed-to-iceberg/2/281474976710655/281474976710602.parquet, size 517
```

又有：

```text
facts.file_size_bytes == 517
stored == parquet.bytes
```

是则真 packed backup 上，链路已达：

```text
offline snapshot rows
-> Iceberg Table Batch
-> Iceberg Parquet Bytes
-> object write
-> Iceberg Data File Facts
```

## 与后步之关系

自今以后，metadata writer 不必再回头触 parquet encoder，亦不必直接知 `put_object` 细节；只需承接 `Iceberg Data File Facts`，便可续造 data-file location、file size、row count 诸项。

## 后之最小一步

既有 `Iceberg Data File Facts`，后继最小而自然者，当是：

**把此 facts 再薄薄上提一层，化成 Iceberg metadata 所需之 data-file description（至少 location / file size / record count），而暂不急作全套 manifest tree。**
