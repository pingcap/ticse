# 是轮小记：使已解析之表自择 warehouse 之下所居

前轮既令 `ResolvedExportTable` 可自 `PackedExportContext` 直达 publish，
然调用者仍须先手写整条表根 object key：

```rust
resolved[0]
    .publish_initial_table_to_s3_dfs_from(&ctx, dfs, "warehouse/analytics/orders")
    .await?
```

此亦可行，然尚有微劳。
`analytics/orders` 其实非 caller 新知，乃已解析之表自身所自有者。
若 caller 所欲，不过曰“请置此表于 `warehouse` 之下”，
却仍教其亲拼 `database/table`，是犹使向导既识路，行者仍自持地图也。

故今轮只进一小步：
把“于某 warehouse root 之下，为此表择其 table root object key”
归于 `ResolvedExportTable`。

今有二法：

```rust
let key = resolved[0].table_object_key_under("warehouse")?;
```

得：

```text
warehouse/analytics/orders
```

若欲一步 publish，则可更直：

```rust
let facts = resolved[0]
    .publish_initial_table_under_s3_dfs_from(&ctx, dfs, "warehouse")
    .await?;
```

其意甚简：
- `warehouse` 由 caller 定；
- `analytics/orders` 由已解析之表自定；
- parquet、manifest、metadata 诸物，仍由 publish seam 自办。

## 小试其法

先以近身 playground 观之。设有一张已解析之 `Analytics.Orders`。
我若只言其 warehouse root：

```rust
let published = resolved[0]
    .publish_initial_table_under_s3_dfs_from(&ctx, &dfs, "warehouse")
    .await?;
```

则其 metadata object key 可直观为：

```text
warehouse/analytics/orders/metadata/00000-....metadata.json
```

初看似只省一段字串；
然其所省者，正是 caller 不当复述之知识。
表既已 resolve，库名与表名便不必再由外界手拼。

## 此法所补之病

试更细看旧手势：

```rust
let table_object_key = format!("warehouse/{}/{}", db, table);
resolved[0]
    .publish_initial_table_to_s3_dfs_from(&ctx, dfs, table_object_key)
    .await?;
```

此处之病，不在 `format!` 本身，
而在 caller 被迫重述 resolved table 早已持有之事实。
若 `db`、`table` 与 resolved table 稍有参差，
publish 之址便与表义分离。

今则改为：

```rust
let table_object_key = resolved[0].table_object_key_under("warehouse")?;
```

若 root 本身不整，如 `warehouse//exports`，
则此法当场拒之；
若 root 端正，则自动续上小写之 `database/table`。

## 所存之意

此轮未更改 parquet、manifest、metadata 之法统，
亦未引入新 Context。
所移者惟一件小事：
**table root object key 之 child path，今由 `ResolvedExportTable` 自领。**

后之最小一步，可再视 multi-batch publish 一侧，
是否亦当受同一 warehouse-root 之手势，
使 caller 于 publish seam 前后，不复反复拼写表之去处。