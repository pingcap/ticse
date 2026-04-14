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
Iceberg 表之根目录；其下含 data files 与 metadata files。本题终局须以 `kvengine::dfs` 所代表之 DFS 为其承载，而非止于本地 filesystem。

Export Library Seam
供 CLI、后台任务、或他种调用方共用之导出入口。此题终局之表面，应是 library seam，而非仅 `cse-ctl` 下一条命令。

TiDB Meta Key
置于 keyspace prefix 之后之 TiDB 元数据键。库信息在 `mDBs...` 之下；表信息在 `m + encode(DB:<id>) + 'h' + encode(Table:<id>)` 之下。`schema::load_schema` 便是循此而扫公开库表。
