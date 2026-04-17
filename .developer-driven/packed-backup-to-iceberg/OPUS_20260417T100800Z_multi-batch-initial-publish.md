# 是轮小记：并数批而一表，首照仍唯一链

前此 publish seam，只能受一份 `IcebergTableBatch`，遂写一 parquet，而后成一条初始 snapshot。
今轮所进，止于一小步：
**使数份同 schema、同表名之 batch，可以并发于同一新表之首照；data file 可有多枚，而 metadata / snapshot / manifest-list 仍只成一条初链。**

此步故意不改旧门面。
旧法：

```rust
batch.publish_initial_table_to_s3_dfs(dfs, table_object_key).await?
```

仍可如故。
新法不过添一静态入口：

```rust
IcebergTableBatch::publish_initial_table_batches_to_s3_dfs(
    &batches,
    dfs,
    table_object_key,
)
.await?
```

其义甚直：
先验诸 batch 是否同属一表、字段是否相合；
再各写一 parquet；
后以一份初始 metadata，挂上一条 `Append` snapshot；
而 snapshot summary 中 `added-data-files`、`added-records`、`added-files-size`，皆总计诸文件之数。
manifest 中则列尽诸 data file，reader 仍只需由 `metadata_location` 入手。

## 试之于近处：二批三行，观其 manifest

先以小 batch 分作二段：

```rust
let batches = split_iceberg_batch_rows(&batch, 2);
let facts = IcebergTableBatch::publish_initial_table_batches_to_s3_dfs(
    &batches,
    &dfs,
    "warehouse/analytics/orders",
)
.await?;
```

所得 metadata 再开其首照，可见：

```text
added-data-files = 2
added-records = 3
manifest entries = 2
```

是知“多批”并未化作多条 snapshot，
而是**一 snapshot 纳两 data file**。
此正今轮所求之最小支持。

## 试之于真库：`test.warehouse` 裂而为二，DuckDB 仍可读

再取真实 packed backup 中之 `warehouse` 表，
先分其行：

```rust
let batches = split_iceberg_batch_rows(&batch, (batch.rows.len() / 2).max(1));
```

初试时，吾以 `1000` 为 chunk size。
然 `warehouse` 只 300 行，竟未成“多批”，
测试遂以“expected enough rows to split”而止。

于是知问题不在 publish seam，乃在取样太阔。
改以“半数为界”，则 300 行自裂为二批。
再行 publish：

```rust
let facts = IcebergTableBatch::publish_initial_table_batches_to_s3_dfs(
    &batches,
    dfs.as_ref(),
    table_object_key,
)
.await?;
```

其后令 DuckDB 由 `metadata_location` 直读：

```text
duckdb count = 300
batch rows   = 300
```

于是可知：
虽 parquet 已分作两 object，
但首份 Iceberg metadata 链仍自洽，
DuckDB 可循其 `manifest_list`、至 manifest、终达二 data file，而尽得其行。

## 此步所定之法

- 调用者若只有一批，仍走旧 API；
- 调用者若已自行分批，可直接交多份 `IcebergTableBatch`；
- publish seam 自守 field id 归一、schema 相容校验、data object 命名、manifest 落盘，调用者不必另施黑术；
- 初始 snapshot 仍是一条，故后续若要续接真正 transaction / append builder，路亦较平。

后之可进者，昭然矣：
既已能“一表多文件而一首照”，
下一小步便可思如何把真实导出扫描本身分批流出，而不必先把整表尽收于一大 batch 之中。
