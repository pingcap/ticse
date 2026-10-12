# Committed log replay 与 checkpoint

## 设计目标

长时间 replay 会不断推高 memtable 占用, 一旦执行失败, 需要重做的工作也更多. 本设计拟在 replay 途中生成 checkpoint, 通过 flush 缓解内存压力, 同时留下可以继续 replay 的持久化起点.

同一份 checkpoint 应能由任意 worker 加载, 从所记录 index 的下一条 log 继续 replay. 本地与远端由此共用一套执行流程, apply committed log 的阶段和职责也应直接体现在 type 与 method 的组织中.

当前第一版只在 replay 途中 flush, 不持久化 checkpoint. 每个 region 累计
256 MiB 的 apply KV 写入量后, 在完整 entry 边界同步 flush; region 完成时也
flush 尾部. Replay Applier 自己维护 metadata, 释放缓存的 snapshot 和 lock cache
后复用 KVEngine 的 L0 flush, 保留源 Raft index 和 metadata sequence. 完成后把
完整的内存 metadata 交回恢复流程. 失败仍从原始 initial_snapshot 重做.

这个阈值不包含预取, 解码, txn 文件和所有 region 的总内存, 单条 entry 也可能
超过阈值, 因此它缓解 memtable 增长, 不提供进程级内存上限. 下文的 checkpoint
持久化, compaction 和跨 worker 调度仍是设计草案.

## 执行边界

现有 tibr apiserver 中的 native_br 恢复编排将承担 Coordinator 的职责: 解析恢复依赖, 将输入就绪的 task 派发给 worker. Worker 接收 snapshot, log source 和目标边界, 返回持久化 checkpoint 及统计信息.

为使远端执行与本地 fallback 保持同构, 先提取以下本地执行单元, 再由 RPC 包装. 没有远端 worker 时, Coordinator 直接调用它:

```text
load snapshot -> replay -> create snapshot
```

Replay 以 region ID 和 epoch 的 range version 确定身份. Worker 可以成组处理 region, 共享 log 读取和解码, 而 checkpoint 按 region 独立生成.

## Checkpoint 的持久化与触发时机

### Snapshot 由 kvengine 生成

Snapshot 必须完整描述 engine 的文件和状态. 为此, 拟在 kvengine 内提供面向 restore 的 snapshot 能力, 复用现有 flush, SST 和 snapshot metadata 格式; 创建时机则由 replay 层决定.

Snapshot 的生成遵循三项约束:

- **Apply 边界**: 在完整 Raft entry 之后暂停该 region 的 apply. Raft 进度取实际消费的 index/term, 包括空写入和仅修改 property 的 log.
- **Snapshot 内容**: 保存完整文件引用和 property, 覆盖 engine 已加载及尚未加载的文件, 并保留后续 replay 所需的 transaction state.
- **发布边界**: Flush 尚未持久化的状态, 待文件持久化完成后再发布 checkpoint. 物理 flush 保持 source Raft 进度和 metadata sequence 各自的语义.

Checkpoint 完成后, 当前 engine 可以继续 apply. 若交由另一个 worker 接续, snapshot 所需的文件和 transaction 引用须在 shared storage 中可用.

### Memory limit 与触发条件

Replay 层在完整 entry 边界分别检查累计写入量与实际内存占用, 据此决定是否生成 checkpoint. 恢复依赖还会要求在指定位置生成 snapshot.

| 触发条件 | 作用 |
| --- | --- |
| 每个 region 累计约 256 MiB replay 写入量 | 暂定的 checkpoint 间隔, 具体取值和统计口径待定. |
| 内存压力 | 通过 checkpoint 中的 flush 缓解 memtable 占用, 具体 memory limit 及统计范围待定. |
| 依赖指定的 index 或跨 worker 的 split/merge 交接 | 保存后继 task 所需的 snapshot, 独立于大小阈值. |

一个 checkpoint 可以引用多个 L0 文件. 当前服务默认的 SST 基础目标为 16 MiB, WRITE_CF 的 L0 拆分软目标为 24 MiB; 这些文件大小与 checkpoint 间隔分别考虑.

### 最终 snapshot 的整理

Region 到达目标 index 后, 仍需 flush 不足阈值的尾部. 为处理 replay 留下的 L0 积累, 当前倾向于在尾部 flush 后执行 L0 -> L1 compaction, 再发布最终 snapshot.

Restore 当前因文件尚未完全加载而禁用了 background compaction. 拟议的最终整理因此需要依据完整 metadata 选择文件, 并保留恢复及继续 replay 所需的 historical version. Compaction 调度策略尚待结合 L0 积累和整理成本确定.

## Split/merge 带来的依赖

### 从 initial_snapshot 重建起点

在 split/merge 扩展中, initial_snapshot 描述一个 `(region, epoch)` 被创建时的依赖, checkpoint 则描述该 epoch 在某个 index 的持久化状态. 前者确定起点如何产生, 后者提供已有的恢复进度.

一个 initial_snapshot 可能要等另一个 epoch 执行到特定 index 才能创建, 而后者又有自己的创建依赖. 恢复因此需要从最终目标递归追溯, 直到找到可加载的 snapshot.

Backup 应分别描述最终 region coverage 和历史 replay 依赖. 即使 ancestor region 已被 split 或 merge, 其创建依赖, 恢复起点, log 和文件仍须可定位. Coverage 校验使用最终目标集合, 文件则按所有 backup 和 consumer 的引用保留.

### 以实际生效的 command 为边界

initial_snapshot 需要指明创建 command 的依赖边界和 output 身份. Parent log 中触发 command 的 index, 与 child region 的起始 index, 分别按各自语义记录. Command 及其 output region 信息应足以还原 range 和 property.

已 committed 的 split 或 prepare-merge 仍可能被拒绝. 建立依赖时, 须以 source 端实际生效的转换为准, 覆盖 prepare, rollback 以及 region ID 不变但 epoch 改变的情况. Source 端的生效结果与恢复端文件布局所要求的安全前置条件, 分别处理.

### 让 split/merge 结果可以交接

Split 一进多出, merge 多进一出, 都构成明确的执行边界. 为让结果能交给另一个 worker, kvengine 需要将其保存为 self-contained checkpoint, 即可独立恢复的 snapshot. 这一能力也须覆盖 split 或 prepare-merge 后尚未完成 initial flush, 仍共享 parent state 的 shard.

重建保持 logical data, transaction state 和 epoch/index/term 语义一致, physical file layout 可以重新生成. Merge 因此有两项文件约束:

- **Source 文件**: Merge 使用 source 在依赖指定边界的状态. 当前 `CommitMerge.source_meta` 携带 source 的物理文件引用; 若 source 由 logical replay 重建, merge 应改用重建 checkpoint 的文件清单.
- **Range 隔离**: Split 后共享的 SST 可能包含越界数据, 后续 merge 扩大 range 时可能使其重新可见. Merge 前需满足 range 隔离条件, 可评估复用 [`trim_over_bound_by_meta`](../../components/kvengine/src/compaction.rs), 裁剪时保持 source Raft 进度.

## Coordinator 如何解析和执行依赖

### Task 与 State

上述依赖可归结为两种工作: 将已有 snapshot replay 到指定位置, 或执行 split/merge command 生成新 epoch 的起点. Coordinator 据此构造由 Replay 和 Create 组成的 task graph, edge 从提供输入的 task 指向使用该输入的 task.

以下记号用于描述这两类 task:

- `R = (region_id, epoch.version)`, 标识 replay 所属的 region 和 range version.
- `State(R, index)`, 表示该位置的 snapshot 引用. 它指向已有 snapshot, 或某个 task 的指定 output.
- `E = (command 所属的旧 R, command index i)`, 标识一次实际生效的创建 command.

| Task | 输入与结果 |
| --- | --- |
| `Replay(R, from, to)` | 消费 `State(R, from)`, 产生 `State(R, to)`; replay 区间为 `(from, to]`, 其中的 log 仍须属于该 epoch. |
| `Create(E)` | 消费旧 `R` 的 `State(R, i - 1)`, merge 另需 source 的精确状态; 产生所需新 epoch 的起始 snapshot. |

Index `i` 由 Create 消费, output 的 index/term 按创建语义确定. 同一次 split 的多个 output 由一个 Create 产生, 后继 task 通过 child epoch 身份选择所需 snapshot.

### 从目标向前追溯

Coordinator 从最终需要的 `State(R, target_index)` 开始建图:

1. **寻找起点**. 选择 epoch 匹配且 index 不大于所需 index 的已有 snapshot. 无可用起点时, 展开对应的 Create 及其输入, 直至落到可加载的 snapshot. 缺失依赖或再次访问正在展开的 node 时, 报告错误.
2. **合并需求**. 按 `(R, index)` 合并相同恢复需求, 按 `E` 合并 Create, 避免为同一需求重复建 task.
3. **划分 replay 区间**. 将同一 epoch 所需的 index 排序, 从可用 snapshot 串成递增区间. 每个被依赖的 index 都须停下并输出 snapshot.
4. **记录执行依赖**. 记录每个 task 尚未完成的前置 task 数量及后继 task. 同一前置 task 即使提供多个 output, 也只计数一次. 一个 task 的全部前置 task 完成后, 它才进入 ready queue.

### 派发与结果接受

Coordinator 按现有并发度从 ready queue 取出 task, 将输入引用解析为具体 snapshot 后派发. 后继 task 的唤醒取决于当前 task 是否完成:

- Replay 中途返回的 checkpoint 更新其可恢复位置; 到达所需 index 后, task 完成.
- Create 所需的 output snapshot 全部持久化并返回后, Coordinator 接受这一整组结果, task 完成.

远端执行失败后, 旧结果仍可能返回. 每次派发因此携带 task 身份和 attempt, 后者标识本次执行尝试. Coordinator 校验结果的 region, epoch, index 及 Create 的 output 集合, 只接受当前 attempt 的有效结果.

远端执行失败时, 旧 attempt 失效, 按以下起点 retry:

- Replay 从已接受的同 epoch checkpoint 继续, 无 checkpoint 时从原输入开始.
- Create 从原输入开始.

文件已上传但结果尚未接受时, 允许重新执行. 本地执行失败, 或依赖与 log 校验失败时, 停止并报告.

全部最终目标 State 完成即成功. 若仍有未完成目标, 但 ready queue 和运行中的 task 均为空, 则报告依赖计划错误.

## 尚待明确的设计问题

- **Memory limit**: 限额的数值与统计范围, 多个 region 并发及 flush 期间的峰值占用, 单条大 entry 的超限边界.
- **Checkpoint 与 compaction 策略**: 256 MiB 的取值和统计口径, checkpoint 成本与重做成本的取舍, L0 积累后的 compaction 调度.
- **Split/merge 依赖的持久表示**: 依赖编码及创建结果的持久发布方式.
