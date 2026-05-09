# OPUS: tests 归其 module，playgrounds 独居一卷

## 本轮之义

昔 `components/packed_to_iceberg/src/tests.rs` 兼收二物：一曰小而正之 unit test，一曰需 MinIO / real packed backup / DuckDB 方可行之 playground。二者同处，则读者欲寻 production 约束，须先越过诸多真实数据探针；欲跑 playground，又易误认普通测试。

今分之：

- `playgrounds.rs` 只留 ignored real-data playgrounds 与其量测 helper。
- 各 production module 自藏其 `#[cfg(test)] mod tests`，如 `row_schema` 验 row decode，`parquet` 验 Parquet bytes，`metadata` 验 Iceberg metadata / manifest。
- 共用 fixture 入 `test_util.rs`，专供 crate 内 test / playground 复用，不入 production API。

此改无新调用面，无新依赖；其益在使代码位置复与语义相合。后来者观一 module，即可见其契约；观 `playgrounds.rs`，即可知皆为真实链路探针。

## 界面

今可用一条小 grep 观其边界：

```text
components/packed_to_iceberg/src/tests.rs: no more
components/packed_to_iceberg/src/playgrounds.rs: 19 tests, all ignored
context.rs / export.rs / row_schema.rs / parquet.rs / metadata.rs / error.rs: regular unit tests
```

`lib.rs` 中 test-only module 亦随名而正：

```rust
#[cfg(test)]
mod playgrounds;
```

其名直告读者：此卷非普通 unit suite，乃 playground suite。

## Teaching loop

设读者欲问：“解 TiDB row key 的断言在何处？”今不必开全局 `tests.rs` 搜海量 playground，只入其本体：

```text
components/packed_to_iceberg/src/row_schema.rs
  decode_row_reconstructs_pk_handle_column
  decode_row_reconstructs_row_format_v2_values
  decode_row_reconstructs_common_handle_columns
```

又问：“真实 TPCC300 导出探针在何处？”则其名已指路：

```text
components/packed_to_iceberg/src/playgrounds.rs
  Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report
  Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report
```

于是 unit test 随 module 讲局部法度，playground 随真实 packed backup 讲端到端能力；二者不复互蔽。

## 验证

本轮以 crate 级 test 复核迁移后语义未散：

```bash
cargo test --package packed_to_iceberg --features testexport --lib
```

结果仍为：

```text
31 passed; 19 ignored
```

十九个 ignored 即 `playgrounds.rs` 中真实数据探针；三十一个 passed 即已归位之 module-local tests。

格式与 lint 亦以仓库规矩验之：

```bash
make format
make clippy
```

## Test hardening decision

本轮未新增业务行为，故不另添 test。原有断言只迁居，不扩张。迁移后保留之测试皆仍有实义：或验 row decoding，或验 object key / DFS write seam，或验 Iceberg metadata 与 manifest 事实。未为“rename”本身另造 tautological test。

## 边界复审

- `PackedExportContext` 仍为唯一 public I/O 执行面。
- `test_util.rs` 只在 `#[cfg(test)]` 下编译，不入 normal library surface。
- `playgrounds.rs` 只含 ignored real-data probes；普通 unit tests 已迁至相应 module。
- `components/packed_to_iceberg/src/tests.rs` 已改名为 `playgrounds.rs`，名实相符。
- 此乃测试组织之 refactor，不改 production path 行为。
