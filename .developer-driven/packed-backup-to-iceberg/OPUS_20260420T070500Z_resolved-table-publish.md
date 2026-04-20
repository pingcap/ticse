# 是轮小记：使已解析之表直达初次 publish

前轮已使 `ResolvedExportTable` 自领 `scan` 与 `build`。
然 publish 之际，调用者仍须亲执一段中介之物：

```rust
let batch = resolved[0].build_iceberg_table_batch_from(&ctx).await?;
let facts = batch
    .publish_initial_table_to_s3_dfs(dfs, "warehouse/analytics/orders")
    .await?;
```

此法非误，然意有未尽。
既曰“已解析之表”，则其表名、列次、row 解码之法，皆在其身；
若只是为了走到初次 publish，仍教调用者先取 batch、再奉 batch 以入 publish，
则手势尚多一转。

故今轮只收一小步：
把“从 `PackedExportContext` 造 batch，而后 publish”为一气之法，
归于 `ResolvedExportTable` 自身。

今可如此：

```rust
let facts = resolved[0]
    .publish_initial_table_to_s3_dfs_from(
        &ctx,
        dfs,
        "warehouse/analytics/orders",
    )
    .await?;
```

其义甚明：
- `ctx` 只供 snapshot 读视图；
- `resolved[0]` 自知何表、何列、何 row schema；
- `dfs` 与 `table_object_key` 则专司落物与定址。

调用者遂不必再捧着 `IcebergTableBatch` 来回传递，
除非他当真要在 publish 之前亲观、分批、或复用此 batch。

## 小试其法

先以近身 playground 试之。设有一张 synthetic 的 `analytics.orders`，
其 row 可由 packed snapshot 直接解出。

试作一呼：

```rust
let published = resolved[0]
    .publish_initial_table_to_s3_dfs_from(
        &ctx,
        &dfs,
        "warehouse/analytics/orders",
    )
    .await?;
```

所得可直观为：

```text
published.object_key 以 warehouse/analytics/orders/metadata/00000- 起首
published.metadata_location == s3://mock-bucket/<object_key>
```

初看之下，似只少了一行；
其实所去者，正是 caller 之小负担：
“我只是要把这张已解析之表发为初始 Iceberg 表，为何还须亲接一份 batch？”
今则不然。

## 复以真实 packed backup 观之

再取真实 packed backup 中之 `tpcc.orders`，可径行：

```rust
let facts = resolved[0]
    .publish_initial_table_to_s3_dfs_from(&ctx, dfs.as_ref(), &table_object_key)
    .await?;
```

其后 reader 仍可自 `facts.metadata_location` 入门，
见其 datetime 列与 row 数皆与先前 batch path 相协。
是知此改所移者惟职责之归宿，
非更其数据之义也。

## 所存之意

`IcebergTableBatch` 仍有其位：
若调用者欲分批、欲查 schema、欲手造 parquet bytes，皆可直取之。
但若所求只是“此表自 packed snapshot 直达初次 publish”，
则 `ResolvedExportTable` 今已可亲自引路。

后之最小一步，或可再看 table root object key 之择定，
是否亦可更近表身，而不劳调用者反复拼接。