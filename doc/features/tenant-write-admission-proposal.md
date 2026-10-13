# 租户级写入 Admission 保护方案（提案）

## 目标与证据

保护同一 Store 上的小租户写入尾延迟，同时让大租户在剩余容量内持续写入。
Admission 位于 TxnFile 转换之后、scheduler latch 之前；Raft IO fairness 仍负责
leader/follower 持久化队列的租户公平。本方案不改变 Raft 日志顺序、持久化语义，
也不试图在 TiKV 内提高实例或云盘的物理带宽。

当前 PR 已实现实验性静态 ceiling 与诊断；动态 ceiling、独立保证账本
和资源保留的具体初值、收缩、恢复与 Regulated 规则见
[飞书动态 ceiling 方案](https://pingcap.feishu.cn/wiki/OWsZwPj0TiuNTekxHTfcHwgdnLb)。
本文件保留策略背景和公共 follower 的总体边界，未实现的 guarantee
不能被理解为当前已经可兑现的服务份额。

三台 8C TiKV 的 256 KiB 复现中，offender 平稳完成 38.99 MiB/s 时，victim
服务 P99 为 21.2 ms；平稳目标提高到约 42 MiB/s 后开始出现明显尾延迟。
当前 Store-wide Auto 的整段 offender 完成吞吐降到 37.88 MiB/s，victim P99 却为
359.6 ms：offender 的 10 秒完成速率在 14.94–50.00 MiB/s 间波动，Store 1
存在共享 admission 等待，公共 follower 的 Raft task wait 也仍然偏高。
因此仅限制长窗口平均速率或仅在 Raft IO 队列做公平，都不足以实现入口保护。
上述数值只用于该拓扑验收，不是可移植的生产阈值。

## 预算和策略

沿用当前相对成本 C = B + αK + β，策略速率单位为 cost/s，不把它直接等同于
逻辑 payload MiB/s 或物理盘吞吐。Store 有经压力反馈得到的有效预算 R；
每个受控 keyspace i 有显式配置的最大速率 ceiling C_i、最低服务份额
guarantee G_i，以及最大突发 credit B_i。通过配置中心下发受保护
keyspace 的策略；动态控制启用后其他 keyspace 以零 guarantee 和默认权重
参与受总额度约束的弹性分配。不在数据面根据短时流量
自动给某个租户贴“offender”标签。
策略校验要求 `0 <= G_i <= C_i`、`B_i >= 0`，并明确未配置租户的默认
ceiling、权重和内存上限；任何策略更新都不能重置已经产生的 token 债务。

- **平滑 ceiling**：用每租户的下一可放行时间或等价 GCRA 状态按请求成本
  推进，满足任意窗口的放行成本不超过 C_i × 窗口长度 + B_i。Store 预算 R
  仍是额外上限。C_i 应通过该租户写入、Raft 字节和资源压力标定，不能将
  39 MiB/s 直接写成通用配置。
- **victim guarantee**：在 R 足够时先兑现活跃租户的 G_i，再用按服务
  成本推进的 virtual time，在合格租户之间分配剩余的 `R - ΣG_i`。
  所有放行仍计入 Store 总预算。空闲保证额度可借出，但需留下能立即
  放行一个典型 victim 请求的 guard credit；借用不能突破借入租户的硬
  ceiling。若 R 小于保证额度之和，按明确的策略缩放有效保证份额，并上报
  shortfall，不宣称无法兑现的 SLO。
- **队列选择**：每租户继续 FIFO。缺少租户 ceiling token 的队首只阻塞该
  租户；缺少弹性 Store token 的 offender 队首不能预约整个 Store 的下一次
  grant。先检查其他租户的保证额度，再在仍有资格的租户之间使用
  virtual-service 公平选择，避免 ks1 大请求让 ks2 小请求等同一份共享 token。
- **有界 burst 与大请求**：B_i 初始按约 10–20 ms 的 ceiling credit 试验，
  具体数值依请求大小和延迟验收确定。若单笔请求成本大于 B_i，可在没有
  既有债务时允许至多一笔受限透支；必须先偿还债务才能再放行同租户大包，
  也不能透支其他租户的 guard credit。现有 100 ms 共享 burst 和最多
  250 ms 大请求债务不能未经校准直接沿用为每租户策略。

速率反馈和放行整形需要分开处理。现有 WAL/Apply/LSM 信号继续决定 R，
但 R 的上调应受斜率及稳定窗口约束；压力下降可更快收紧。观察到的
10 秒吞吐振荡不能只靠缩小 token bucket 消除。输出端必须检查 1 秒、
10 秒实际 grant cost/bytes 和 Raft 写入峰值，必要时收紧 pacing 与回退。

## 公共 follower

三节点共 leader 时，限制 offender leader 的源头写入能同时减轻两个 follower。
四节点 leader 分离时，offender leader 的本地 WAL/LSM 信号不代表公共
follower 的剩余容量。后续阶段由 follower 周期性发布带 TTL 的写队列、
持久化和有效容量信号，leader 对相关 voting peer 的预算采取保守约束；
信号过期时降为保守预算并报警。它只是流量反馈，不跨 Region 排序 Raft
日志，也不引入跨租户日志 index 依赖。先在三节点完成本地策略验收，
再用四节点公共 follower 拓扑单独验收远端反馈。

## 指标与归因

当前 PR 已补齐以下归因指标，并新增默认空列表的静态 tenant ceiling；
独立 guarantee 与动态策略仍需随对应机制补齐状态指标：

| 指标 | 含义与使用方式 |
| --- | --- |
| `tikv_write_path_duration_seconds{stage="admission_wait"}` | 被放行命令从入队到 grant 的时间；沿用 `write-path-metrics-keyspaces` 白名单，按 keyspace 和命令类型拆分。 |
| `tikv_write_path_duration_seconds{stage="admission_reject_wait"}` | 被明确拒绝的命令在 admission 中等待的时间，不能混入成功请求的 P99。 |
| `tikv_write_path_events_total` | 分别以 `admission_granted` 和 `admission_rejected` 事件核对两个直方图的采样覆盖率；仅统计被白名单选中的命令。 |
| `tikv_storage_write_admission_resources{kind="reserved_head_*"}` | `reserved_head_count` 为 0/1，`reserved_head_keyspace_id` 在没有预约时为 NaN，另有 `reserved_head_cost` 和 `reserved_head_age_seconds`；它们在 controller 采样时更新，短于监控抓取间隔的预约可能漏掉。 |

已有的全 Store `wait_seconds`、`rate`、`tokens`、`pending_count`、压力状态和
可选的按 keyspace `work_total` 继续使用。阶段 P99 不相加；按 keyspace
admission 等待与 TiKV RPC、Raft task wait 分别观察。不开启
`write-path-metrics-keyspaces` 的生产节点不会产生新的 keyspace 直方图系列。

实现策略时还应同步加入有界白名单指标：每 keyspace 的配置/有效
ceiling 和 guarantee、可用 guard/弹性 token、债务、pending 请求与成本、
按 `guarantee`/`elastic`/`borrowed` 来源分组的 grant cost/bytes/commands、
按 `tenant_ceiling`/`store_budget`/`memory`/`remote_follower` 原因分组的
阻塞与超时计数，以及 follower 预算值/年龄和保证份额 shortfall。
这些指标须在相应机制落地时埋点，不能在尚无策略状态时伪造为零。
不得使用 Region、请求 ID 或无限增长的 keyspace 作为 Prometheus 标签。

## 实现顺序与验收

1. 先上线本 PR 的归因指标，复测现有 Auto，确认 ks2 的 admission wait、
   ks1 的 Store-wide 预约和 follower task wait 各自变化。
2. 实现本地 per-keyspace ceiling、guarantee、guard credit 和租户内预约，
   保留现有 Off/DryRun/Auto 开关与内存、deadline 保护；配置变化时不得
   清除已借额度或债务。先 DryRun 对比预算决策，再小范围 Auto。
3. 在固定 3 × 8C、2+2 TiDB、45 Region 的 256 KiB/目标 45 MiB/s 压力
   下，要求 offender 的短窗口 grant 不反复越过经验安全拐点，victim
   300 QPS 的服务 P99 接近 admission off/平稳 39 MiB/s 的约 21 ms，
   ks2 admission wait 无显著增加，三个 Store 的 Raft task wait 下降，
   且错误、deadline、债务和内存始终有界。对 1 MiB 大请求再测一次，
   防止过小 burst 造成饥饿。A/B/A′ 均需回到基线。
4. 最后在四节点 leader 分离、公共 follower 压力下验收远端反馈；
   检查反馈过期、Store 重启、Region 迁移和预算降低时的保守行为。
