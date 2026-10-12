# Raft log export 启停管理

## 设计范围

本设计以 region 为单位管理 raft log export 的启停, 由外层 TiKV worker 通过 keyspace 接口发起控制. Running/Stopped 决定 exporter 是否工作, `export_state` 记录 baseline 选择和进度演进. 两者职责不同, 所需的一致性保障也不同:

| 对象 | 职责与保障 |
| --- | --- |
| Running/Stopped | 属于 Raft state machine, 按 Raft 顺序生效, 沿用其他 state machine 数据的持久化与恢复保障. |
| `export_state` | 由 [`raft_log_export.rs`](../../components/rfstore/src/store/worker/raft_log_export.rs) 管理进度构造, baseline 选择和 CvRDT 演进; Peer 可以承载持久化与 gossip. |

下文定义目标行为; Enable/Disable PoC 的现状, 职责差异与后续范围在文末说明.

## Backup 需要什么状态

Backup 应捕获一份当时可用于恢复的完整 `export_state`, 满足以下条件:

- Region 身份和 range 与 baseline 匹配.
- `exported_index` 覆盖本次请求捕获的 commit index.
- 恢复所需的 log 和文件已经持久化.

现有状态收集入口见 [`load_committed_log_export_states`](../../components/rfstore/src/store/backup.rs).

一致性针对这份状态及其恢复依赖. 即使 CvRDT 随后选择了另一种组合, 已捕获的结果仍然有效, 其中的引用对象继续遵循 backup 的保留规则.

Running 表示 export log 已启用, baseline 却可能尚未满足 backup 条件. Backup 需在收集时取得可用状态; 现有 Raft log GC 安全约束保持不变.

## 控制状态如何生效

### Propose 与 apply

控制状态与 `export_state` 分开管理:

```text
state = { current: Running | Stopped { error? } }
export_state
```

`state` 随 Raft 持久化, 并沿用重启 replay, Raft snapshot 安装和 split/merge 初始化的保障. `export_state` 的有效性由完整 prologue, 已发布 log 和 dependencies 决定, 与启停次数无关.

TiKV worker 向各 Store 提交 Start/Stop 请求. 请求是否为 Nop, 由 apply 时的控制状态决定:

- 请求与当前 Running/Stopped 相同: 保留原有控制状态和 `export_state`, 包括已有停止原因.
- 切换到 Running: 使用空 `export_state`.
- 切换到 Stopped: 移除 `export_state`, 并可携带说明原因的 `error`.

Metadata 预处理和 KV apply 使用 change set sequence 识别 recovery 中已经反映在 metadata 里的旧 entry.

启停以控制状态切换为边界, 不做 drain; 缺少 baseline 时沿用现有 exporter 行为.

### 异步结果与多次启停

状态切换后, 已在途的上传仍可能返回结果. Disable 清除本地进度和 buffer, 已发布的 immutable log 和 dependencies 继续有效. 完整 `export_state` 因而始终描述同一个 Raft group 的可恢复数据, 多次启停保持这一性质.

Stopped 丢弃 publication 和 gossip; Running 按已有 join 规则接受完整状态, 并校验结果覆盖当前 truncation. 清除后的 exporter 可以采用收到的完整状态, 或从当前 durable metadata 创建完整 prologue. 缺少 prologue 且没有已安装 baseline 的 publication delta 被丢弃. 安全性推导和维护约束见 [rfstore Maintainer Guide](../../components/rfstore/MAINTAINER_GUIDE.md#persistence-pipeline-rfengine-and-io-worker).

## Split/merge 如何继承

### Split

Split 继承 parent region 的 Running/Stopped, 进度则按 region 身份分别处理:

- 新 region 的 Region ID 变化后, Running 使用空 `export_state`, Stopped 没有有效进度.
- 保留原 region ID 且继续 Running 时, `export_state` 沿用现有 exporter 的处理.

Baseline placeholder 属于未来 split/merge 依赖扩展, 用于描述新 epoch 起始 baseline 的创建依赖, 仍归 exporter 管理.

### Merge

Merge 以 apply Commit Merge 时 source 与 target 的 Running/Stopped 为准, 沿用其他 Raft state machine 数据的 merge 保障. 两端的 `export_state` 各自独立. Mode 不一致时结果为 Stopped, 清除本地进度并记录原因; 后续显式 Start 恢复 Running.

| Source | Target | Result |
| --- | --- | --- |
| Running | Running | Running |
| Stopped | Stopped | Stopped |
| Running | Stopped | Stopped, 记录状态不一致的 error |
| Stopped | Running | Stopped, 记录状态不一致的 error |

Source 与 target 的 Running/Stopped 理论上应当一致. 若出现差异, merge 后停止 export, 并在 error 中保留说明原因所需的 context:

- Source 与 target 的 region ID, epoch, Running/Stopped 和已有停止原因.
- 本次 merge 的 index 及 result region 身份.

外层 TiKV worker 将这些信息反馈给用户.

## 管控与查询接口

Enable/disable 通过独立 HTTP API 作用于指定 keyspace, 分别驱动 region 的 Start/Stop. Export 调度和 GC fence 改以 region 的 Running/Stopped 为依据, 移除全局 `enable_raft_log_export` 配置项.

Backup 与管控分开处理. Backup 遇到 `Stopped { error }` 等业务失败时, 直接返回 error 和 context; 重新 enable 由显式管控操作发起. 查询返回 Stopped 则是正常结果, 表达该 region 当时的控制状态.

### 批量查询

设计中的查询接口支持 server 在一轮请求中处理多个 region. 请求携带 region ID 和 epoch 供校验, 响应返回:

```text
region_id -> { current: Running | Stopped { error? } }
```

TiKV worker 在请求 context 中保留 PD 提供的 epoch 和 range, 将响应中的控制状态与这份信息关联.

### 重建 baseline

Range 内重建 baseline 的 HTTP API 是候选扩展, 前置条件是所有 region 均已 enabled. 生成工作仍归 exporter, 具体语义尚待明确.

## RangeRequest 的职责边界

### 共用 range 收集, 各自定义成功

Enable/disable, 状态查询, baseline 重建和 backup 都需要完整覆盖目标 range, 但成功条件各不相同. RangeRequest 因此统一负责 PD routing, 按 Store 批量请求和 region coverage; operation 负责具体请求与单个 region 的完成条件.

执行层使用同一契约:

```text
operation.request_batch(store, regions)
    -> Result<Vec<(RegionId, Output)>, Failure>
```

`Ok` 包含本轮成功的 region 及其 output, `Failure` 表示立即终止. 每个 output 关联本轮请求的 PD metadata; backup 据此保留恢复所需的 self-contained metadata.

### Operation 处理 error

Server 为每个请求的 region 返回成功结果或失败原因. Operation 负责分类和记录日志, 再按上述契约返回成功列表或 `Err`.

`RequestError` 的两个 variant 对应两种处理方式. 整个 HTTP 请求的外层 error 与响应中的 per-region error, 都按同一规则处理:

| RequestError | Operation 的处理 |
| --- | --- |
| `Retryable { message }` | 记录原因后丢弃 error, 成功列表中省略对应 region; 整批可重试时返回空列表. |
| `Failed { message }` | 返回立即终止的 `Failure`, 携带失败原因. |

RangeRequest 只接收成功列表或 `Err`. 再次请求由 region tree 中的 coverage 缺口驱动; PD routing 或 operation 返回 `Err` 时, 整个请求立即中断.

### 以成功结果填补缺口

RangeRequest 在统一 deadline 内维护 region tree, 保存已成功取得的 region 和 output:

1. 根据 region tree 计算目标 range 的缺口. 完整且无重叠地覆盖目标后, 返回按 range 排序的结果.
2. 从 PD 查找缺口对应的 region, 按 Store 分组并行请求 operation.
3. 将成功结果关联本轮 region context 后加入 tree. 新结果替换与其重叠的旧结果.
4. 尚有缺口时, 短暂 backoff 后继续; 超过 deadline 则失败.

这一过程保留已完成的 range, 空成功列表仅表示本轮没有进展. Error 或 timeout 可能发生在写操作生效之后, 重复投递的语义由具体 operation 定义.

## 当前实现与设计余项

Enable/Disable PoC 已接入 per-region Raft 控制和 export state 完整性校验. Backup 与管控共用 [`range_request.rs`](../../components/native_br/src/range_request.rs), 实现取舍见 [Export control PoC](raft_log_export_poc.md).

当前的 baseline 行为与职责分布如下:

- **Prologue 生成**: initial flush 与 metadata commit durable 后, exporter 一起生成 initial snapshot 和非零 segment filter lower bound, 使用 initial snapshot index 作为 prologue 的 join key. lower bound 来自上次 published segment ID; 第一次 publication 前从 1 开始.
- **`export_state` 的职责归属**: Peer 执行 join 和持久化. [`peer_storage.rs`](../../components/rfstore/src/store/peer_storage.rs) 安装 Raft snapshot 时, 只保留已经覆盖该 snapshot 的 published progress, 否则清空进度并由 exporter 生成完整 prologue. snapshot apply 不推进 exported index.

尚未确定的部分集中在三个方面:

- 查询接口的 read consistency.
- 重建 baseline 的具体语义.
- Range 未与 region 边界对齐时, 操作应作用于哪些 region.

控制请求的连续性约束留待实际需求出现后再讨论.
