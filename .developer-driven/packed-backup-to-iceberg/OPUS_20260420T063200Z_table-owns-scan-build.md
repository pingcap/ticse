# 是轮小记：使已解析之表自领 scan 与 build

前轮已知 TPCC 九张业务表，今皆可过 batch seam。
然调用之间，尚有一层小小别扭：

```rust
let resolved = ctx.load_resolved_export_tables(&targets).await?;
let batch = ctx.build_iceberg_table_batch(&resolved[0]).await?;
```

`ctx` 持 snapshot，`resolved` 持 table metadata；
而“此表当扫何 range、当成何 batch”，其实都与 **此表** 更相应。
若仍令调用者左右搬运 `ctx` 与 `resolved`，则 seam 虽通，手势未雅。

故今轮只收一寸：
把“从 packed export context 中扫描此表，并立成 batch”两步，归于 `ResolvedExportTable` 自身。

今之用法如下：

```rust
let resolved = ctx.load_resolved_export_tables(&targets).await?;
let rows = resolved[0].scan_rows_from(&ctx).await?;
let batch = resolved[0].build_iceberg_table_batch_from(&ctx).await?;
```

其义甚直：
- `ctx` 只供 snapshot 读视图；
- `resolved[0]` 自知 table id、column order、field shape；
- 调用者不必再记“先问 context 再把表递回去”的小仪式。

## 小试其法

先以近身 playground 试一张 synthetic `analytics.orders`：

```rust
let resolved = block_on(ctx.load_resolved_export_tables(&[
    ExportTableTarget::new("analytics", "orders"),
]))
.unwrap();
let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
```

所得可直观为：

```text
batch.database_name == "Analytics"
batch.table_name == "Orders"
```

此处所破之结，不在数据正确性本身，而在调用之势：
从前要记 `ctx.build_iceberg_table_batch(&resolved[0])`；
今则对着“已解析之表”行其事，语意顺矣。

## 复验真 packed backup

再取真实 TPCC packed meta，择一张可导表而试：

```rust
let resolved = block_on(ctx.load_resolved_export_tables(&[
    ExportTableTarget::new(database_name.clone(), table_name.clone()),
]))
.unwrap();
let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
```

所见可会为：

```text
batch.table_name == warehouse
batch.fields 非空
每一 row 之列数皆与 fields 相等
```

于是可知，新手势不但辞顺，亦仍能贯通真实 packed backup 之 scan→decode→batch 链路。

## 所存之意

此改不增新 type-family，不广拆旧路，只把一段本属表身之职责，收回表身。
后若再进一小步，宜看 `load_resolved_export_tables` 之后，是否可再少一层 caller 持有与传递之烦；
但今轮至此，已足使 packed-to-iceberg seam 更近 library 之体。