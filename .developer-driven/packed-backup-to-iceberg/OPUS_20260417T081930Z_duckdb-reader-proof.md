# 是轮小记：以 DuckDB 直按 `metadata_location`，验其可读

前轮既有 publish seam：

```rust
let facts = batch
    .publish_initial_table_to_s3_dfs(dfs.as_ref(), table_object_key)
    .await?;

let metadata_location = facts.metadata_location;
```

然此 `metadata_location` 虽已可回，尚须一证：
reader 若不经我辈内部 structs，而但执此一条 `s3://...metadata.json`，果能开表否？

今轮所行，正是此最薄一证。

## 先试之，乃见一小病

若徒于真实 packed backup 中，先取“看似可导”之表，则容易撞着空表。
例如先前所遇者，乃 `mysql.dist_framework_meta`；其 metadata chain 虽可成，而 rows 为零。
零表虽亦可读，终不足以示“数据确由 MinIO 上之 metadata chain 流入 DuckDB”。

故今法稍正其取材次序：

1. 先偏求 `tpcc` 名下、且 schema 现可落入今之 `IcebergTableBatch` 者；
2. 若眼下类型面尚未容得 tpcc 诸表，则退而求其次，于同一真实 packed backup 中，取首个**非空**之 exportable table；
3. 然后才以其 `metadata_location` 交 DuckDB。

此改动不碰写侧主干，只把 playground 的取样之法收紧而已。

## DuckDB 之用法

今之 reader-proof，乃直接调用 `/workspace/ext-bin/duckdb`，并设 MinIO 所需之 S3 参数：

```sql
LOAD httpfs;
LOAD iceberg;
SET s3_endpoint='localhost:9000';
SET s3_access_key_id='minioadmin';
SET s3_secret_access_key='minioadmin';
SET s3_region='local';
SET s3_url_style='path';
SET s3_use_ssl=false;
SELECT count(*)
FROM iceberg_scan('s3://juncen-native-br/tmp/packed-to-iceberg/2/281474976710655/281474976710641/metadata/00000-8629096d-d02c-48af-8637-63f609de3019.metadata.json');
```

其所得甚明：

```text
711
```

再窥其前数行：

```text
allow_auto_random_explicit_insert,OFF
authentication_ldap_sasl_auth_method_name,SCRAM-SHA-1
authentication_ldap_sasl_bind_base_dn,
```

是则 DuckDB 所见者，已非徒一份 JSON；
它实由 `metadata_location` 入手，循 manifest-list、manifest，而达 parquet data file，终得真行。

## 今轮所定之小接口

测试侧新添两件薄器：

- `duckdb_count_rows_from_iceberg_metadata_location`：
  专司以 DuckDB 对一条 `metadata_location` 做 `count(*)`。
- `real_non_empty_iceberg_export`：
  专司于真实 packed backup 中，先择 tpcc-friendly 目标；若当前类型面未足，则取首个非空 exportable table。

于是 playground 便只余此等主线：

```rust
let (table, batch) = real_non_empty_iceberg_export(&ctx);
let facts = dfs
    .get_runtime()
    .block_on(batch.publish_initial_table_to_s3_dfs(dfs.as_ref(), table_object_key))
    .unwrap();
let duckdb_row_count =
    duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_location);

assert_eq!(duckdb_row_count, batch.rows.len() as u64);
```

其义甚简：
我方 publish 所得之 `metadata_location`，DuckDB 可直读；
且 reader 所见 row count，与 export batch 自身相等。

## 尚未竟者

今轮虽已证“真实 MinIO-backed publish → DuckDB read metadata_location”之路，
然所取之非空表，尚非 tpcc 业务表本身。
其故不在 DuckDB，亦不在 publish seam；
而在当前 `IcebergTableBatch` 仍只纳 `Long` 与 `String`，故 tpcc 诸表中若含 decimal、time 等型，便未能入选。

故后之最小一步，当是：
先补一类最小而真必要之 tpcc 列型，使 `tpcc` 中至少一张非空表可由同一路 publish，继而仍以 DuckDB 重证之。
