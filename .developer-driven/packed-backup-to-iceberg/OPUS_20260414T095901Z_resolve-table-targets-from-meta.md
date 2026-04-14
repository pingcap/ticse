# 是轮小记：由 meta 定表

欲自 packed backup 导表入 Iceberg，先须知“所欲导者，究竟何表”。此轮不遽读 shard，不遽写 data file，但立一小口，使人可据 TiDB meta，将所指之 `database.table` 解成确切之 `TableInfo`。

## 其口安在

今于现有代码中先立三物：

- `ExportTableTarget`：受人所欲导之目标，今只取库名与表名。
- `ResolvedExportTable`：既解析之后，携 `database_id`、`database_name` 与 `TableInfo` 而归。
- `load_resolved_export_tables(...)`：受一 `KvScanner`、`keyspace_id`、`read_ts` 与目标表列，先行 `schema::load_schema`，复按名寻之。

此法有一好处：后日不论 `KvScanner` 来自 packed backup、来自 live snapshot，抑或别样离线读口，定表之法皆不改。今虽暂着于 `cmd/cse-ctl` 侧，然其义本不属 CLI，当俟后续择其正位，迁入 library seam，使多方共用。

## 试看一例

TiDB meta 之键，大率如此：

- 库：`<keyspace-prefix> + mDBs + encode(DB:<db_id>)`
- 表：`<keyspace-prefix> + m + encode(DB:<db_id>) + 'h' + encode(Table:<table_id>)`

今若 meta 中有一库 `Analytics`，其下有一表 `Orders`，则可如此取之：

```rust
let resolved = load_resolved_export_tables(
    scanner,
    42,
    TimeStamp::new(123),
    &[ExportTableTarget::new("analytics", "orders")],
)
.await?;
```

所得第一项，意可写作：

```text
database_id = 7
database_name = Analytics
table_id = 19
table_name = Orders
```

须注意二事：

- 名之比较，取不分大小写之路。
- 若所请之表不在 meta 中，便直返明白之错，如 `table analytics.payments not found`。

## 此步何以足称一环

前一轮已能据 `TableInfo` 解 record KV。今一轮复能自 TiDB meta 取到该 `TableInfo`。于是导表之事，已分成二段皆明：

- 先由 meta 定表。
- 再由表 schema 解行。

下轮所当为者，便是补上中间那条真正的桥：使 packed backup 自身供出一个 `KvScanner` 或同等读口，令此处不复依 mock，而得真扫 packed snapshot。再后一步，方可由此 library seam 把 Iceberg metadata 与 data file 写入 DFS 所承载之 warehouse。
