PackedBackup
`components/native_br/src/packing.rs` 产出的紧凑备份元数据；内含若干 shard 的 `ChangeSet` snapshot，可直接重建离线读视图。

SnapAccess
`kvengine` 对单个 shard snapshot 的离线读入口，可据 `ChangeSet` 直接构造 iterator。

Keyspace Prefix
ApiV2 在用户 key 之前所加的 keyspace 前缀；读 TiDB meta 与表行时，皆须保留此前缀来界定范围。

Handle Column
TiDB 表主键若作 handle，则其值藏于 row key，不一定存于 row value；导出时须自 key 取回。

Common Handle
TiDB 复合主键之 handle；其 datum 序列并不在 row value 中，而编码于 row key，须先 `decode_common_handle`，复以 `split_datum` 逐段析之。

Iceberg Warehouse
Iceberg 表之根目录；其下含 data files 与 metadata files，本次 CLI 以本地 filesystem warehouse 为目标。
