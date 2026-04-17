# 是轮小记：补 `DECIMAL` 一隅，使 `warehouse` 得出冰山

前轮已证：publish seam 所回 `metadata_location`，DuckDB 可直读。
然所取者尚非 tpcc 业务表。其阙不在 MinIO，不在 manifest chain，乃在 batch seam 尚未肯纳 `DECIMAL`。

今轮只补最小一步：
把 TiDB `NewDecimal` 先收为 `IcebergPrimitiveType::String`。

此举看似退一格，其实有二利：

1. `scan_export_table_rows` 早已把 `Datum::Dec` 写成十进制文本；
2. 先保其字面，不伤精度；待后日真写 Iceberg decimal primitive，再议其型制不迟。

故改动只在 schema 判型之一处，而 parquet / metadata / DuckDB 诸路皆可沿旧 seam 前行。

## 先试之，乃知“tpcc 表”未必名在 `tpcc`

吾人先取真实 packed backup 中可导之非空表，原欲以“database 名含 `tpcc`”为据。
试之则见：

```rust
let (table, _batch) = real_non_empty_iceberg_export(&ctx);
assert!(table.database_name.to_ascii_lowercase().contains("tpcc"));
```

其意外所示者乃：

```text
expected a tpcc business table, got test.warehouse instead
```

于是知此份真实数据里，tpcc 业务表实居 `test` 库，而 `warehouse` 正其表名。
故 selector 不当执库名，当认业务表名。

## 正其取样之法

今以表名识 tpcc 业务表，并仍先取 `warehouse`：

```rust
targets.sort_by_key(|(database_name, table_name)| {
    (
        !is_tpcc_business_table_name(table_name),
        !table_name.eq_ignore_ascii_case("warehouse"),
        database_name.clone(),
        table_name.clone(),
    )
});
```

而 `DECIMAL` 列之判型则只添这一转：

```rust
Some(FieldTypeTp::NewDecimal) => Ok(IcebergPrimitiveType::String)
```

如此一来，`test.warehouse` 便可跨过 batch seam：
`w_id` 仍为 `Long`，`w_tax` 与 `w_ytd` 则暂作 `String`，其值仍是 `0.0725`、`300000.00` 之类十进制文本。

## 再试之，则 `warehouse` 已可通到底

今复行旧路，不过换成真 tpcc 业务表：

```rust
let (table, batch) = real_non_empty_iceberg_export(&ctx);
assert!(is_tpcc_business_table_name(&table.table_info.name.o));

let facts = batch
    .publish_initial_table_to_s3_dfs(dfs.as_ref(), table_object_key)
    .await?;

let duckdb_row_count =
    duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_location);

assert_eq!(duckdb_row_count, batch.rows.len() as u64);
```

此时所取者，乃 `test.warehouse`。
是则路已分明：

- 真实 packed backup 中之 tpcc 行，先解作 export rows；
- `DECIMAL` 列暂以文本入 `IcebergTableBatch`；
- publish seam 仍写 parquet、manifest、metadata 至本地 MinIO；
- DuckDB 复由 `metadata_location` 入手，竟可读得同数之行。

## 此步之义

今轮未遽求“decimal primitive 一步到位”，
但先以最小改动，解一张非空 tpcc 业务表之阻。

于是后继可进者，便更单纯了：
若欲再开 `district`、`customer`、`history`、`orders` 等表，则当续补 `datetime` 一系，或更进一步，给 `DECIMAL` 真正之 Iceberg primitive 归宿。