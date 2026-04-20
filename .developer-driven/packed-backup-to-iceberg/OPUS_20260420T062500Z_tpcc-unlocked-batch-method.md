# 是轮小记：验 TPCC 既通，遂收 batch 归于表

前轮既通 `DATETIME`，然尚有一问未决：
**真 packed backup 中，TPCC 今尚有何表为 batch seam 所拒乎？**

今不先广改，先问真物。
取真实 packed meta，读其 schema，只拣 TPCC 九张业务表：

```rust
let business_tables = dbs
    .iter()
    .flat_map(|db| {
        db.tables
            .iter()
            .filter(|table| is_tpcc_business_table_name(&table.name.o))
            .map(move |table| (db.name.o.clone(), table.name.o.clone(), table))
    })
    .collect::<Vec<_>>();
```

继而试看何者尚不为 `table_supports_iceberg_batch` 所纳：

```rust
let unsupported = business_tables
    .iter()
    .filter(|(_, _, table)| !table_supports_iceberg_batch(table))
    .map(|(db, table, _)| format!("{db}.{table}"))
    .collect::<Vec<_>>();

assert!(unsupported.is_empty());
```

所见乃空：

```text
[]
```

是知就**当前所欲之 TPCC 九表**而言，`DATETIME` 已足开门。
`warehouse`、`district`、`customer`、`history`、`new_order`、`orders`、`order_line`、`stock`、`item`，今皆可过 batch seam。

既知“缺门”暂闭，则此轮不再添新 type-family，转做一件更小而近身者：
把“由 resolved table 生 batch”之事，收回 `ResolvedExportTable` 自身。

旧时调用如此：

```rust
let batch = build_iceberg_table_batch(&resolved, rows)?;
```

表在左，行在右，而真正主其 schema 者，仍是 `resolved` 本身。
于是今改为：

```rust
let batch = resolved.build_iceberg_table_batch(rows)?;
```

此改看似微，然义理更顺：
- 列之次序，由此表定；
- field 之生成，由此表定；
- row text 何以转作 typed batch，亦由此表定。

调用者于是少记一层自由函数，只须对着“已解析之表”行其本分。

再取 `orders` 一试，不止看 schema，且令其真写出 Iceberg metadata，复以 DuckDB 读之：

```rust
let batch = ctx.build_iceberg_table_batch(&resolved[0])?;
let facts = batch.publish_initial_table_to_s3_dfs(dfs.as_ref(), &table_object_key).await?;
let count = duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_location);
```

其意可直观为：

```text
DuckDB count == batch.rows.len()
```

是则可知两事并立而不悖：
一则，真 TPCC 诸业务表今已尽入 batch 门内；
二则，batch 之生成归于表自身，调用之势较前更近情合理。

后之最小一步，宜再看 `packed_to_iceberg.rs` 中其余“表自知其事，而今仍散作自由函数”者；
若能再收一小簇归位，则 seam 可更匀整，而不劳大拆大补。
