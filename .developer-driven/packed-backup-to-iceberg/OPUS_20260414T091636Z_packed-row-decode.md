# 是轮小记：packed row decode

此一轮，不敢骤开 Iceberg 落盘之门，先取最小而可验者：立一内中 seam，使人得据 `TableInfo` 与一对 TiDB record KV，还原导出行之列值。所验者凡二：其一，`pk_is_handle`；其二，`common handle`。

## 其义何在

导出 packed backup 之表行时，不必自造 TiDB row codec。

- row value 中诸列，可用 `cut_row` 与 `decode_col_value` 解之。
- 若主键即整数 handle，其值须自 row key 用 `decode_int_handle` 取回。
- 若主键为 common handle，其 datum 串须自 row key 用 `decode_common_handle` 取回，再以 `split_datum` 逐段剖解。

于是“以表 schema 解一行”之事，便有了稳固的一小段。后来不论调用者是 CLI、后台任务、抑或别种入口，只要它能供出 `TableInfo` 与 row KV，皆可共用此段逻辑。

## 试看一例

若表以整数主键作 handle，而 value 中惟存其余列，则可想见其所得如下：

```text
key   -> row handle = 7
value -> name = alice
decode -> [id = 7, name = alice]
```

若表以 common handle 为主键，则 key 中所藏者乃一串 datum。先以 `decode_common_handle` 取之，再逐段析出，便可得：

```text
key   -> tenant = acme, id = 9
value -> name = bob
decode -> [tenant = acme, id = 9, name = bob]
```

## 安顿之处

此段逻辑今暂栖于 `cmd/cse-ctl` 旁，然此非终局。依新 `TARGET.md`，后续当择近义而稳之所，将其迁入可复用之 library seam，使多种调用方共用；又末后所写 Iceberg 文件，亦当归于 DFS，而非局于本地目录。

于是后续之功，便可循此而进：先将 `PackedBackup` 化作可迭代之 snapshot，再把此行解码 seam 接到迭代器上，终使 library seam 将 Iceberg schema 与 data file 写入 DFS。今轮止此，不逾矩也。
