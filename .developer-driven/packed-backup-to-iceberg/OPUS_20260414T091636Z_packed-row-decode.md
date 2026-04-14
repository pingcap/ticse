# 是轮小记：packed row decode

此一轮，不敢骤开 Iceberg 落盘之门，先取最小而可验者：立一内中 seam，使人得据 `TableInfo` 与一对 TiDB record KV，还原导出行之列值。所验者凡二：其一，`pk_is_handle`；其二，`common handle`。

## 所用命令

```bash
cargo test -p cse-ctl playground_decode_ -- --nocapture
```

初试未成。编译器言：

- `Datum::Min` / `Datum::Max` 之分支，误将 `to_string()` 当作 `String` 用之。
- `IndexInfo` 与 `IndexColumn` 并无 `Default`，测试夹具不可偷懒。

此教我二事：

- `Datum` 之展示，宜就当下语义直写，不必借未明之便法。
- schema fixture 须近真，不可为省数行字而捏造并不存在之默认值。

既而删未用之 `table_row_range`，并使 common-handle 主键列从完整 column metadata 取 offset，免为 hidden column 所误。复验曰：

```bash
cargo test -p cse-ctl decode_row_reconstructs_ -- --nocapture
```

所见如下：

```text
running 2 tests
test packed_to_iceberg::tests::decode_row_reconstructs_common_handle_columns ... ok
test packed_to_iceberg::tests::decode_row_reconstructs_pk_handle_column ... ok
```

又按仓规，复行：

```bash
make format
make clippy
cargo clippy -p cse-ctl --tests --no-deps -- -D warnings
```

其所见亦当记之：

- 本模块既未接入 CLI，故非测试构建下会生 `dead_code` 警；于是于模块顶加 `#![cfg_attr(not(test), allow(dead_code))]`，使此步可先独立安置。
- `cse-ctl` 尚有旧 clippy 失败在他处，如 `cmd/cse-ctl/src/check_columnar.rs` 与 `cmd/cse-ctl/src/stats.rs`；非此轮所致，故不越俎代修。

## 此步所得

今可定一件小事：离线导出 packed backup 之表行时，不必自造 TiDB row codec。

- row value 中诸列，可用 `cut_row` 与 `decode_col_value` 解之。
- 若主键即整数 handle，其值须自 row key 用 `decode_int_handle` 取回。
- 若主键为 common handle，其 datum 串须自 row key 用 `decode_common_handle` 取回，再以 `split_datum` 逐段剖解。

于是后续之功，便可循此而进：先将 `PackedBackup` 化作可迭代之 snapshot，再把此行解码 seam 接到迭代器上，末后方论 Iceberg schema 与 data file 之写入。今轮止此，不逾矩也。
