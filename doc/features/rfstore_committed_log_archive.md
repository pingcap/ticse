# rfstore committed Raft log export

## 目标

本设计为 rfstore 增加一种基于 Raft index 的显式 committed-log backup。它复用 lightweight backup 的部分生成机制，但在独立的 committed-log backup 名字空间中发布自包含的 <u><code>CommittedLogBackupMeta</code></u>；普通 backup 的请求格式和行为保持不变。

`CommittedLogBackupMeta` 同时保存 cluster backup metadata、目标 keyspace 的恢复位置和对象依赖。恢复只读取这一份 meta，不再读取或拼接普通 backup meta。

每个 region 的恢复起点是一份 <u>数据基线（baseline）</u>。baseline 使用正常 Raft snapshot 的 payload，也就是 rfstore 为落后 replica 生成的状态快照内容。它在一个 Raft index 上保存 `Region`、冻结的 `ShardMeta` 和对应的 term，即 Raft leader 的任期编号。`ShardMeta` 是 kvengine 用于描述 region range、版本、文件组成和数据持久化位置的元数据。

baseline 直接保存在 region 的 <u><code>RegionExportState</code></u> 中. 后续的已提交 Raft 日志条目(committed Raft entries)写入不可变的 <u><code>RaftEntrySegment</code></u>. 备份为每个 region 记录 baseline, 日志起始 segment, 以及已经连续发布的最高 Raft index. 恢复先加载 baseline, 再从起始 segment 向后回放至记录的终点.

region epoch 中的 version 表示一次 range 拓扑版本。一次备份使用各 baseline 的 epoch version 和 key range 选择一组 regions，使这些 ranges 首尾相接并完整覆盖目标 keyspace，也就是需要恢复的键空间；本文将这样的覆盖称为 <u>完整的 region tree</u>。恢复在这棵 tree 上只回放会改变用户数据的操作，包括事务写入、事务文件引用（`TxnFileRef`）和外部文件导入（ingest）。

下面先说明 rfstore 如何持续准备 baseline 和增量日志，再说明一次备份如何从中选出完整的 region tree，最后沿这些信息展开恢复流程。

## baseline 与 Raft 日志导出

备份只需要冻结一次选择，baseline 和可回放的日志则由源端提前持续准备。这一过程从一份可独立加载的 baseline 开始。

### 生成 baseline

正常 Raft snapshot 已经提供 baseline 所需的一致数据边界。snapshot payload 包含 `Region` 和 `ShardMeta::to_change_set()`；它的 index 是 `ShardMeta.data_sequence`，term 来自 `ShardMeta` properties 中的 `TERM_KEY`。其中的 file metadata 和 properties 指向行数据、schema、索引和事务文件等依赖。

split 或 merge 产生新的 epoch version 后，rfstore 在新 region 的第一次 initial flush 完成时生成 baseline。initial flush 是拓扑变化后的首次 flush；它把继承的数据物化到当前 region，使 `ShardMeta` 成为自包含的数据描述。后续版本还可以在两个 epoch 变化之间按导出数据量或经过时间生成新 baseline，以缩短回放区间。

snapshot payload 作为 <u>baseline record</u> 直接写入 `RegionExportState`. 正常 snapshot 中的 peer set 和 `ConfState` 描述原 Raft 副本组的成员. 恢复会创建新的 region tree 和 Raft groups, 因此使用 baseline 中的 region identity, epoch version, key range, index, term 和 `ShardMeta` 数据.

baseline record 进入 export state 后, rfstore 还需要记住增量日志在导出流中的位置, 已经连续导出的终点, 以及这段恢复区间所依赖的外部对象. 这些信息共同构成 <u>导出状态(export state)</u>.

### export state

<u><code>RaftLogExportWorker</code></u> 是 rfstore 中负责持续导出 committed Raft entries 的 store 级后台 worker。它为每个 region 在 rfengine 中维护一份 <u><code>RegionExportState</code></u>：

```text
RegionExportState {
    region_id,
    epoch_version,
    key_range,
    baseline,
    base_segment_id,
    end_segment_id,
    exported_index,
    dependency_objects,
    estimated_entry_bytes_since_baseline,
}
```

`baseline` 保存 snapshot payload 及其 region, epoch version 和 index. `base_segment_id` 是增量日志的扫描起点; 当 baseline 已经覆盖 `exported_index` 且没有增量 segment 时, 起止 segment ID 均为 0. `exported_index` 是从 baseline 开始已经连续发布的最高 Raft index. `dependency_objects` 记录增量日志中的 `TxnFileRef` 和 ingest 等数据操作引入的外部文件. baseline 的 `ShardMeta` 所指向的文件直接从 baseline snapshot 取得.

生成新的 baseline 时, worker 首先确认当前已经发布的 `exported_index` 达到 baseline index. rotate 随即把替换 baseline 后的完整 export state 发给对应 Peer, 由 Peer 立即广播给整个 Raft group. 新 baseline 会替换旧 baseline, 不在 segment 中保留历史 baseline records.

当 region 进入新的 epoch version 后, 当前 export state 暂不作为备份候选. 第一次 initial flush 产生的 baseline record 发布后, worker 再切换 export state. 这样, 一个候选位置中的 baseline 和回放区间始终属于同一 epoch version.

export state 给出了已确认的边界，但这条边界还需要随新的 committed entries 持续向前推进。

### 推进日志导出

`RfEngine::persist` 完成后，当前 leader 向 `RaftLogExportWorker` 发送推进消息 <u><code>ExportAdvance</code></u>：

```text
ExportAdvance(region_id, peer_id, durable_commit_index)
```

`durable_commit_index` 是 entries 和 Raft commit state 都已在 rfengine 中持久化的最高 committed index。region 成为 leader 时也发送一次 `ExportAdvance`，使 worker 能继续此前尚未完成的区间。通知可以合并或重发。

worker 按 index 顺序读取当前 export state 之后的 committed entries。读取结果保留完整的 entry 流，包括数据命令、管理命令、region 元数据和不改变状态的 no-op entries。期望的下一条 entry 不存在时，本轮读取停在缺口之前。

读出的 entries 被聚合到 `RaftEntrySegment` 并作为不可变对象发布. worker 同时收集这些 entries 新引入的外部文件依赖. segment 发布成功后, worker 把新的 `exported_index` 和合并后的 `dependency_objects` 交给对应 Peer. Peer 校验自己的生命周期和当前进度, 再把 export state 作为不透明字节更新到 rfengine 内存中. 备份主动 flush partial segment 后即可取得该位置. 这个更新不单独触发本地 WAL sync; Raft-log GC 在持久化 truncation 时必须把当前 export state 写进同一个 write batch. 这样, 崩溃可能丢失尚未持久化的位置并造成重导出, 但不能留下超前于 export state 的持久化 truncation. 备份因此只会看到依赖已经完整记录的连续日志区间.

这份状态也传播给 region 的其他 replicas，使新 leader 可以从已知的连续位置继续导出。主动 transfer leader 时，目标 replica 在回复 pre-transfer request 前先应用其中携带的 export state。如果进程在 segment 发布前退出，重启后从原 `exported_index + 1` 重新读取。如果 segment 已发布而 export state 尚未随 truncation 持久化，重启可能重新导出相同的 entries；恢复按 `(region_id, index)` 识别这些重叠。

至此, export state 记录 baseline 和导出结果, `RaftEntrySegment` 只承载日志本身. 下面先描述恢复所依赖的逻辑内容, 再说明 segment ID 如何支持顺序读取.

### RaftEntrySegment

`RaftEntrySegment` 是一段 <u>有序导出流</u> 的不可变容器。segment IDs 确定恢复时向后读取的顺序；一个 segment 可以同时保存多个 regions 的记录。其逻辑内容包括：

- 用于识别导出流、segment 顺序和编码版本的信息；
- <u>entry records</u>，每条保留 region ID、index、term、entry type、proposal context 和原始 data；
- 按 region ID 和 Raft index 找到记录所需的索引与完整性信息。

entry record 可以沿用 rfengine rlog 对 `RaftLogOp` 的逻辑编码。`RaftLogOp` 是 rfengine 中保存 Raft entry 的记录；proposal context 是 proposal 随附的执行标记。保留原始内容使恢复端可以复用现有解码逻辑，并比较重叠 entries 是否一致。

恢复需要从 `base_segment_id` 稳定地找到后续 segments。因此，segment 使用 PD 的时间戳预言机（timestamp oracle，TSO）分配的值作为 ID，使 ID 单调递增。segment 使用单独的 `FileType`，对象名不带 hash 前缀，便可按 ID 顺序枚举。

源端持续生成的 baseline、entries 和 export state 到此已经构成一组 region 候选位置。一次备份接下来要做的，是从这些局部位置中冻结一组完整的 keyspace 覆盖。

## 备份

选择从每个 store 当前能够提供的恢复位置开始. rfstore 的 backup 接口从 rfengine 的通用 peer state 取得当前各 region 的 export state, 并根据其中直接保存的 baseline 校验 region, epoch version 和 key range. rfengine 不解析或解释这份状态. 每个 <u>候选恢复位置</u> 直接使用一份 <u><code>RegionExportState</code></u> 表示:

```text
RegionExportState {
    region_id,
    epoch_version,
    key_range,
    baseline,
    base_segment_id,
    end_segment_id,
    exported_index,
    dependency_objects,
    estimated_entry_bytes_since_baseline,
}
```

`key_range` 使用 `[start_key, end_key)` 表示. `baseline` 直接给出回放起点. `base_segment_id` 给出 baseline 之后第一段增量日志的位置, `exported_index` 是回放终点. 这段日志与 baseline 使用相同的 region ID, epoch version 和 key range.

单个候选位置只覆盖一段 key range。要得到可恢复的备份，还需要在 cluster 层将它们拼成完整的 region tree。

cloud backup worker 是 cluster 级的备份协调者。它汇总各 stores 返回的候选位置，并把每个 `key_range` 看成从 `start_key` 到 `end_key` 的一条边，从目标 keyspace 的起点寻找一条到终点的路径。找到的路径就是本次备份使用的完整 region tree。暂时无法组成完整覆盖时，调用方稍后重试。

完整的 region tree 确定之后，备份协调者再把 cluster backup metadata、这次选择以及恢复所需的对象引用固定到 `CommittedLogBackupMeta`。

`CommittedLogBackupMeta` 记录选中的 `RegionExportState`, 包括每个 region 的 baseline, range 身份, 导出流起点, 回放终点和对象依赖. baseline 覆盖回放终点时无需读取 segment; 否则恢复端从 `base_segment_id` 开始, 沿有序导出流向后读取到 `exported_index`.

选中 export states 的 `dependency_objects` 随各自的 region 状态直接保存在 `CommittedLogBackupMeta` 中. 这些引用使 baseline 文件, 事务文件和 ingest 文件都能在恢复时取得. 构建 manifest 时使用的 per-store export positions 不保留在内嵌的 `ClusterBackupMeta` 中.

只有 cluster metadata 和 committed-log manifest 都构建完成后，备份协调者才把 `CommittedLogBackupMeta` 写入 `committed_log_backup/<date>/<time>.meta` 并返回成功。此时它已经给出恢复要使用的 region tree、每个 region 的导出流起点和终点，以及全部外部对象依赖。

## 恢复

恢复首先读取一份 `CommittedLogBackupMeta`, 校验其内嵌的 cluster metadata 和 region tree. 按 `key_range` 排序后, 相邻 ranges 必须首尾相接, 但 manifest 不记录或校验目标 keyspace 身份和完整边界. 结构校验通过后, 每个 region 便可以独立加载 baseline, 读取增量日志并回放数据操作.

### 加载 baseline 与日志

对于每个 region, 恢复端先从 `RegionExportState.baseline` 取得 snapshot payload. 它使用正常 Raft snapshot 的文件准备流程加载 `ShardMeta` 所引用的数据文件, 并将 snapshot 物化为可读的 region 数据. 若 `exported_index` 已由 baseline 覆盖, 则不需要读取 segment; 否则从 `base_segment_id` 开始读取增量日志.

随后，恢复端继续沿 segment 顺序读取该 region 的 entries，直到 `exported_index`。同一 segment 中其他 regions 的记录可以直接跳过。读取过程校验 Raft index 连续；遇到相同的 `(region_id, index)` 时，其原始 entry 内容也应当一致。

当 baseline 已经加载、增量 entries 也通过连续性校验后，恢复端才开始解释其中的数据操作。

### 回放数据操作

baseline 保存了回放起点时的用户数据和事务锁。恢复端随后处理普通 KV 写入，以及事务的 `Prewrite`、`Commit`、`OnePc`、`ResolveLock`、pessimistic lock 和 rollback 等操作。位于 baseline 之前的 `Prewrite` 所留下的 lock 也在 baseline 中，因此后续的 compact `Commit`，即省略 mutation 内容的压缩 Commit，可以继续取得 mutation 和 `start_ts`。

`TxnFileRef` 和 ingest 也作为数据操作处理. entry 中的文件 ID 通过对应 `RegionExportState` 保存的对象引用解析, 恢复端取得对应外部文件后, 沿用在线 apply 的事务与 ingest 语义更新 region 数据.

region metadata 和 Raft admin commands 不参与回放。flush、switch memtable 和 compaction 描述 kvengine 的物理组织，恢复端在最终生成 snapshot 时重新安排这些工作。源端 compaction 已清理的旧多版本并发控制（multi-version concurrency control，MVCC）记录可以继续保留；这些历史记录不会改变 `exported_index` 时可见的用户数据。

数据操作的解码和执行可以复用 `CustomRaftLog`、`Applier::exec_custom_log` 和现有 ingest preparation。恢复路径为这些入口提供由 baseline 初始化的 `ShardMeta`、事务锁状态和外部文件访问能力。

回放到 `exported_index` 时，该 region 已经达到备份记录的逻辑数据状态。接下来只需将它固定为目标集群可安装的 snapshot。(批注：不行！这样很可能会产生不可思议的内存占用。）

### 生成恢复 snapshot

每个 region 回放到 `exported_index` 后，恢复端 flush 当前数据，将 `ShardMeta` 的数据边界推进到这条 entry，并生成一份新的正常 Raft snapshot。snapshot index 是 `exported_index`，term 来自该 index 的 entry；当回放区间为空时，index 和 term 直接沿用 baseline。flush 生成自包含的 `ShardMeta`，目标集群的 peer set 和 `ConfState` 则由恢复流程填写。

这些 snapshots 可以沿用现有 Raft snapshot apply 路径安装到目标 stores。所有 regions 安装完成后，它们的 ranges 与 `CommittedLogBackupMeta` 中的完整 region tree 一致，数据状态对应各自记录的 `exported_index`。

## 现有基础设施的复用

上述主线引入了新的导出状态、segment 内容和数据操作回放，其余环节可以接入已有的备份与 snapshot 基础设施。

显式 committed-log backup 复用 lightweight backup 的 store RPC 机制, cluster metadata 收集, cloud worker 编排和对象存储访问. 只有 committed-log 类型的 store RPC 会 flush export 并返回 per-region export states; 普通 backup 不执行这些动作. cloud worker 从返回状态中选择完整的 region tree, 并将选中的状态写入独立的 committed-log backup 名字空间.

正常 Raft snapshot 提供 baseline 的生成、文件准备和最终 snapshot 安装路径。rfengine rlog，即 rfengine 的本地不可变 Raft 日志格式，提供 `RaftLogOp` 编码、checksum 和按 index 读取的基础逻辑。native backup and restore（native BR）流程可以继续负责 cluster metadata、ID 分配、store 启动和 snapshots 的交付。

新的数据路径集中在 `RaftLogExportWorker`、per-region export state、`RaftEntrySegment` 以及恢复端的数据操作回放。
