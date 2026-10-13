# 动态租户写入 ceiling 与独立 guarantee（提案）

## 目标与当前实现

IDC 3×8C 的同镜像对照中，offender 完成吞吐保持约 6.98 批/s、Raft WAL
保持约 31.1 MiB/s。静态 200 MiB 相对 cost/s、20 ms burst ceiling 将
victim P99 从 11.16 ms 降到 5.21 ms，leader 物理批次 P99 从约 778 KiB
缩到 127 KiB。Raft IO fair queue 不能抢占已形成的物理批次，因此入口
整形与 Raft IO fairness 需要同时存在。

当前 PR 已实现静态 ceiling 与诊断指标。本提案设计后续动态反馈、
guarantee/elastic 独立账本和保留资源，不表示这些机制已实现。
Admission 仍在 TxnFile 转换之后、scheduler latch 之前；不改变 Raft
日志顺序、持久化与复制语义，也不提升基础设施物理带宽。

## 预算模型：一个 IO 控制器，两个服务账本

沿用 `cost = B + 588 K + 26773 N`。cost/s 不能直接换成 WAL bytes/s、
SQL rows/s 或设备带宽。策略配置受保护租户 `G_i`、权重和 `Cmax_i`；
流量变大不能自动增加 guarantee，未配置保证的租户 `G_i=0`、默认权重 1。

由一个 Store 级 IO 控制器调整弹性额度 `E_io`，再分配各租户 ceiling；
不能让多个租户对同一物理 persist 各自 AIMD、重复收缩。
保留当前安全预算 `R_safe`：Open 时无速率上限，Regulated 时为有限 cost/s。
Bootstrap/未知安全源仍需有界探测，不能视为无上限 Open；冷启动尚未
得到可用预算时不能宣称已兑现 guarantee。
令 `G = sum(G_i)`：

```text
R_safe >= G:
    g_i = G_i
    E_effective = min(E_io, R_safe - G)  // Open 的 R_safe 视为无限
R_safe < G:
    g_i = R_safe * G_i / G
    E_effective = 0

在有需求的租户间按权重水位分配 E_effective，得到 e_i
C_i = g_i + e_i，且 C_i <= Cmax_i
```

`g_i` 是可兑现的保证，`e_i` 是可收缩的弹性速率。动态 ceiling 在
Store Open 时也生效。第一版不借出空闲 guarantee，优先保证账本简单。
`R_safe` 和 `E_io` 用最小值协调，不把两次收缩比例相乘。Raft IO
常规尾延迟调节 `E_io`；原 WAL 严重停顿、Apply、Store 内存仍可收紧
`R_safe`。Region-only L0/memtable 压力应限制对应 Region/租户，不能
仅因一个 offender Region 偏热就消耗整个 Store 的收缩机会。

## 快反馈的数据边界

增加进程内 `RaftIoFeedback`：物理 worker 写 100 ms 分片、1 s 窗口，
admission 每 100 ms 读取，正常调节最多每 1 s 一次。不查询 Prometheus；
导出指标与控制器共用源状态，控制启用不依赖诊断 keyspace allowlist。

| 输入 | 边界和用途 |
| --- | --- |
| physical persist P99、阈值超限比例 | 每次真实 `engine.persist` 只计一次；unit 的共享 persist 不能累加当压力。 |
| batch bytes P99、有限 size class 的 persist 分布 | 同一 batch 关联大小与延迟；独立 size/latency P99 不能证明同一批次的因果。 |
| channel pressure P99、pending P99 | 分别反映接收前、接收后等待；同 envelope、同 keyspace 的控制 channel 样本去重。 |
| queued units/bytes、oldest outstanding age、active persist age | 生产者投递前计入 outstanding；覆盖无完成样本的持续停顿。 |
| admitted/offered cost 的 1 s 窗口、pending cost | actual grant 用于标定，offered/pending 只用于需求判断；完成吞吐用于验收。 |

保留 raw channel/age；控制用 queue 样本只扣除与实际宣布的 intentional
batching pause 重叠的有界时间，沿用现有压力观察器补偿原则。不能
无条件减配置的 1 ms，更不能用两个 P99 相减生成新阶段。`prepare`
用于归因，第一版不作为 IO 容量信号。

物理窗口至少 200 样本才使用 P99；低流量下看阈值超限计数、完成峰值
与 live age，缺样本不表示 Healthy。本地 100 ms 快源超过 500 ms 未刷新
即 stale。记录源时间戳、generation、样本数和有效性；同 epoch 不重复动作。

## 初始值：健康 grant 历史与有界探索

延迟判断给定负载是否健康，不能独立算出安全 cost/s。初值需要健康
admitted cost，或一个明确的保守 bootstrap seed：

1. 连续至少 5 s 的新鲜健康窗口，记录 admitted elastic cost，保存
   最近 30 s 的健康 1 s 速率；首次压力前固定历史，不被降速后的吞吐覆盖。
2. 有有效历史时，以健康 elastic grant 的 1 s P95 加约 10% 余量初始化
   `E_io`，受策略上限限制。先加 20 ms burst 整形，观察完整窗口后再
   判断是否需要降低平均速率。本次约 178 MiB cost/s，可取初值约 200。
3. 没有健康历史则从配置的 bootstrap cost rate 起步，再小步探索；
   “典型 command cost / 探测间隔”可作为种子，不能称为容量估计。
   不在无上限 Open 中注入负载来测容量。重启历史必须有 TTL 和成本
   模型/配置指纹，不能恢复正 token；拓扑/成本形态明显变化要重新标定。
4. 低 demand 或上游限速的健康窗口只是已验证负载，不是容量上限。
   不使用 `throughput * target_latency / P99` 的线性换算：批次、排队与
   服务时间不满足这个比例。之后出现 ceiling-bound demand 才继续探索。

guarantee 来源于合约或受保护负载的单独标定。本次 victim 300 QPS 的
单独运行窗口，admitted cost 的 1 s P95 约 16.56 MiB/s；可配
`G_victim=20 MiB/s`。于是初始 `E_io=200`、总入口额度约 220 MiB cost/s。
物理 WAL 约 31 MiB/s 不参与此成本单位的替换。

## 压力判定、收缩与恢复

延迟目标根据受保护负载的 IO 预算、健康混合窗口和探测结果标定，
不能把阶段 P99 相加反推。健康基线仅在确认无压力时学习，不能把
持续退化吸收到新基线。首轮 IDC 候选参数如下，均需验证：

| 参数 | 候选值 |
| --- | --- |
| physical persist P99 高 / 低阈值 | 1 ms / 0.5 ms；本次 Off 约 1.95 ms，整形后约 0.34 ms。 |
| channel/pending pressure 高 / 低阈值 | 1 ms / 0.5 ms；使用逐样本 pause 补偿后的分布。 |
| live outstanding 严重停顿 | 10 ms、连续三个 100 ms 样本；独立于完成分位数。 |
| 普通收缩 | `E_io_next = 0.8 * E_io`，两次新鲜完整 1 s 窗口确认压力。 |
| 冷却与恢复 | 收缩后观察至少 2 s；低阈值健康至少 5 s；每 2 s 最多增长 5%。 |
| burst 时长 | 首轮固定 20 ms，避免同时调两个变量。 |

queue/backlog 持续上涨，或 physical persist 连续超阈值且与大批次/
受保护租户 IO 暴露上升对应，收缩弹性。高延迟但 batch size 正常、
queue 不增长，尤其小 size class 的服务底噪也高时进入 Hold，检查
动作是否有用。不能因 low busy 忽略突发尾延迟，也不能由 high busy
直接声称设备带宽耗尽；batch size 单独偏大不触发限速。

收缩只调 `E_io`，重算各租户 `e_i/C_i`，不降低可兑现 guarantee。
观察期须覆盖 1 s 反馈、grant 到 IO 的传播和旧 backlog 排空；若旧积压
尚未消失，应延长观察或进入明确安全停顿，不把它反复归因于新 ceiling。
使用动作 epoch 与投递时间/序号水位识别旧工作是否退场，不要求持续
写入的 Store 队列完全清空；反馈必须能区分旧 backlog 与新 grant 的效果。
严重 live stall 立即停止新 elastic grant，由 `R_safe` 安全状态处理
guarantee；一个 stall incident 不能按每个 tick 反复乘 0.8。

弹性已降、batch 已变小、queue 不增长，延迟仍无响应则 Hold 并上报
foreground relief ineffective、背景/远端压力或服务底噪。不能用无限次
收缩声称已解决物理容量问题。

恢复必须同时满足低阈值、新鲜信号、backlog 不增长，以及 Apply/
Store LSM/相应租户限制允许恢复。只有实际 ceiling-bound demand 才增长，
idle 不增速。候选需求条件为连续 3 s elastic grant 达到有效额度的
95%，且 elastic backlog 存在于至少 80% 的窗口；同时 `E_io` 确实是
当前生效的上限，没有更紧的 R_safe/租户/资源限制。仅为平滑 batch
突发产生的短时 pending 不触发增速：本次平均约 178、ceiling=200，
不应因为 20 ms 整形有等待就一路上调。每次只增未来 refill。
保存“需求充分且健康保持 5 s”的
last-good operating limit；探测后有压力则回到 last-good 与当前收缩值
的较小者，冷却后以更小步长探测。stale/缺失信号 Hold，不能回到无限 Open。

## 整形、债务与大 command

无 guarantee 租户的正信用 `B_i = C_i * 20ms`，可用现有 token bucket
或等价 GCRA。有 guarantee 时分为私有 `B_gi=max(g_i*20ms, guard_i)`
与租户 elastic `B_ei=e_i*20ms`；其总和仍须通过 Store burst 校验。
控制 tick 只调整速率；实际 grant 按精确 refill/下一可放行时间唤醒，
不能每 100 ms 集中释放一次额度。速率变化先按旧速率结算到当前时刻，
裁剪正 token 到新上限；负债保留原 cost，不能重置或按新速率重标。
恢复增大容量时不一次填满 bucket，模式切换不清负债。

当前静态 ceiling 允许大 command 借最多 250 ms cost，动态保护模式
需要明确收紧此例外：先测试独立的 20 ms large-command debt 与最大
可接受原子 command cost，一次一笔、还清后再发，只能用本租户 elastic。
elastic lane 还须有 Store 级总债务上限，例如 `E_effective * 20ms`，并
在该 lane 存在大包债务时禁止另一笔大包透支；不能让很多租户各自
借 20 ms 后合成无界 Store 突发。总 grant envelope 要计入正 burst
与允许的 oversized debt；缩速后的旧债仍需偿还，不能按新上限清除。
无法适配界限的原子大 command 需上游拆分或明确吞吐策略；不能静默
透支 victim guard，也不能宣称对任意大小 command 都有低延迟保证。

## Regulated 下的独立 guarantee

按 `g_i` 给租户私有 guarantee bucket refill，按 `E_effective` 给共享
elastic bucket refill。每份额度只生成一次：

```text
sum(guarantee refill rates) + elastic refill rate <= R_safe
一次 grant 的 cost = guarantee_charge + elastic_charge
```

私有 guarantee token 已经是分配后的 Store token，grant 时不能再要求
共享 Store bucket 有 token，否则 offender 会再次堵住 victim。
有 guarantee 的租户也不能再经过混合的 tenant ceiling bucket：其
`C_i=g_i+e_i` 通过两个 lane 的 refill/pacing 上限实现，elastic 债务
不能扣住私有 guarantee。没有 guarantee 的租户可复用当前单 ceiling。
总 rate 加全部有界 burst/debt 仍满足放行 envelope；策略必须校验 guard/
burst/debt 总和，新增租户不能凭空扩大 Store 突发能力。模式/预算状态
切换不能消债或一次填满 guard；旧共享 bucket 的负债归入 elastic
账本，不得由 victim 私有 guarantee refill 代偿。

放行规则：

1. 每租户 FIFO。先选有 guarantee 信用与保留资源的合格队首；多个
   受保护租户用独立 guarantee VT 选择。任何 elastic 债务/预约不能
   使私有 guarantee 失去资格；保护尺寸上限与硬安全条件仍有效。
2. 剩余额度在 eligible elastic 队首之间 cost VT 分配。把现有全局
   `reserved_head` 限定为 elastic-only 预约，每次 poll 都先检查
   guarantee。缺租户 pacing token 的队首只等本租户；已具备本租户
   资格、被 VT 选中的大包可有界预约 elastic 信用避免小包无限插队，
   但不能预约私有 guarantee 或造成整个 Store 提前返回。
3. 成本可以原子分摊到本租户 guarantee 与 elastic；检查完整额度和
   资源后才一次扣款，不得先拿部分额度再预约共享队首。permit 保存
   来源；仅工作确实未开始时退款到原来源，执行完成只释放资源。

guard 至少容纳一个策略标定的典型 victim command；保护的 request
cost 上限明确，不能随一次大包无限增长。第一版不借 guarantee。
后续借用需保留 guard、回收未花借款并记来源，不能复制 Store 信用，
已 grant 的物理 IO 不可抢占。

还须保留 victim 的 pending memory、inflight bytes 和至少一个必要
execution slot。否则 offender 占满全局 slot，即便 victim 有私有 token
也不能执行。第一版不借出最小资源保留；保证不绕过真实进程内存
Critical、关机、deadline 或未知/不可用容量的安全限制。

例如 `G_victim=20`、`E_io=200 MiB cost/s`：Store Regulated 到 `R_safe=150`
时 victim 仍有独立 20，offender 最多 130；若 `R_safe=10`，只能兑现
10、elastic 为 0，报告 10 的 capacity shortfall。多个保证按名义 G
比例缩放。保证指有 demand、大小与资源条件满足时的 admission 服务
份额；不承诺消除同租户 FIFO、scheduler、共享 batch、复制或客户端延迟。

## 公共 follower 与多 Leader

三节点共 Leader 的本轮可先实现本地控制。四节点 Leader 分离须由相关
voting follower 发布带 epoch/TTL 的 queue、物理延迟与到达字节，纳入
相关 Leader 同一个收缩/恢复决策；过期禁止恢复，不能视为 Healthy。

仅把“有压力”发送给多个 Leader 不能保证汇总 grant 或独立份额。
生产方案需要 follower/Store 协调器分配有 TTL 的租户/源 Leader 配额，
避免每个 Leader 都使用全部剩余容量。follower encoded bytes 与入口
cost 的映射须有代际与可信范围，不能直接将 bytes/s 当 cost/s；该协议
单独设计验收。本地 guarantee 不等于整条复制链都有资源保证。

## 必要指标与验收

拟新增指标在机制落地时同时实现，keyspace 标签有界，无 Region/请求 ID：

| 指标组 | 必须解释的状态 |
| --- | --- |
| Raft IO feedback | 1 s 物理延迟/size 分布、样本数、queue pressure、live age、queued bytes、epoch/age/validity；无样本分位数 NaN。 |
| bounded physical batch size class | 同一物理 batch 的大小/延迟关系；persist 调用只记录一次。 |
| Store budget 与 change reason | R_safe、E_io、effective elastic、last-good、cooldown、阈值与源 epoch；Open 用 unlimited 表达，不用速率 0。 |
| tenant budget | G_i/g_i、C_i、burst、私有/elastic credit、债务、pending/inflight cost/bytes/slots。 |
| actual grant cost by guarantee/elastic | 1/10 s 真正 grant，与 B/K/N coverage 核对；内部控制计数不依赖 detailed diagnostics。 |
| tenant block reason | ceiling、private credit、elastic、slot/memory、remote、deadline 的时长与次数。 |
| guarantee shortfall | G_i-g_i 的容量欠额，持续积压下的实际服务欠额；低需求不得误报。 |
| remote TTL 与 relief effectiveness | 源 Leader、过期/背景主导、动作无效与 Hold 是否被显式观察。 |

实现先后：内部快反馈 → shadow 初值/动作 → 动态 elastic ceiling →
guarantee/elastic 账本与资源保留 → 公共 follower 协调。保留静态和
Off/DryRun/Auto；DryRun 无真实等待，不能证明闭环或 guarantee 成功。

验收固定 3×8C、TiDB/Region/Leader 分布，覆盖负载阶跃、脉冲、冷启动、
低 demand 后突然满载、size mix、大 command、physical stall、stale
信号与恢复。以本轮静态 ceiling 为参照，匹配完成吞吐时 victim P99
至少不退化；grant envelope、债务、memory 与 slot 有界，无重复 cut/
正信用跳变、idle 不增速、A′ 恢复。

必须另做 `R_safe > sum(G_i)` 的 Regulated 测试：offender 大包/持续积压/
占满通用 slot 时，victim 仍得到 guarantee；再测 `R_safe < sum(G_i)`
比例降级、shortfall 和总成本不超发。确定性测试覆盖账本守恒、退款、
idle/rejoin、mode/成本变化、deadline。最后单独验收四节点多 Leader
汇总配额与 replica/epoch/TTL 变化，之前不宣称跨 Store 保证。
