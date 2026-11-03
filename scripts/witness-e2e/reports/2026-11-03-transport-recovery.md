# CSE LogOnly witness：PD 不可用恢复验证

当前真实集群运行 TiKV `4cf335e6497687ca06c05cb11fd1ab9234926b14`、
PD `9bea49fbb650d3f5722b34037b2b5e10baa12345`。**保留日志恢复与真实截断后的
W→F snapshot 恢复均通过**，原主和 PD 停止期间完成了普通预写事务的提交与读取。
脚本 `24cb8995e61ef6055b6909734d099680653352d2` 的全 Region PD-down 用例也已
通过，覆盖 71 个受影响 Region 与 8 个业务 Region 的事务。脚本 bf59f7cb1c 的
PD 在线补 Full 也已通过。无故障高密写压首级通过，2048 级因 W peer 指标与
census 相差一个而停止；容量、较小 W 规格和成本验收仍未完成。

所有实现与回归测试均先签名提交并推送
[TiKV draft PR](https://github.com/tidbcloud/cloud-storage-engine/pull/6381)，再验证。

## 环境与镜像来源

只复用 [execution 8215291](https://tcms.pingcap.net/dashboard/executions/plan/8215291)，
资源池为 ksyun-benchbot，布局为 `2:2:1`：两个组各两个 Full Store，另一个
Log Store 只承载 W。Full/W 均为用户允许的 4C/16GiB fallback；W data PVC
请求 5GiB，data 与 Raft 使用不同挂载设备，五个 TiKV 位于不同主机。没有 TiFlash。

2026-11-03 00:21 UTC 的全量 census 确认 142 个 Region 全部符合布局：W 承载
142 个 peer，四个 Full 各 71 个；16 个业务 Region 的 Full peer 也各为 8 个。
这证明当前放置达到 2 倍 peer 密度，尚不证明高密写压下的持续容量或 CPU 优势。

[构建 41544444887](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41544444887)
对应上述确切 TiKV 源码；双架构及合并 manifest 成功，未更新共享 daily 标签。
2026-11-02 23:40:23 UTC，同一 testbed 完成原地升级。五个 TiKV 和 worker
实际 binary source/digest、原 Store ID、固定 capability 及按 id 排序的逐行
SHA256 基线均核对一致。AMD64 leaf 为
`sha256:bbc5b10f4888ad44de00c6fd9b30302f9d05d58ed15e5e116a93a2bb46f4e1c0`。
ARM64 仅核对构建与 registry，未在本环境运行。

截图中的 8250122、8214217 已释放；2026-11-03 00:10 UTC 再次核对 TCMS 为
RELEASED、RMS 为 404，只有 8215291 占用资源，没有额外待分配申请。

## 恢复路径与安全边界

已确认地址的 Raft Store 在缓存过期后仍可重连，异步刷新合并到现有 worker；
PD 临时不可用不会阻塞已知地址的发送回调。回调在缓存锁外执行。
Tombstone/空地址会清除缓存，PD 刷新失败不能复活这些地址。
未知 Store 的首次联系仍依赖 PD；当前结果不证明任意首次联系都能脱离 PD。

snapshot 用例先隔离并重启落后 F，核对新 Pod、Full 身份、源码及新 Raft 连接
确实被拒绝，清除旧 TCP 缓冲后再制造缺口。Full flush 推进共享 DFS 基线，W
以 durable ShardMeta 与控制游标确定 SafeMax；测试临时降低在线 GC 水位来触发
真实安全截断，恢复原水位并确认业务准入正常后才停止原主和 PD。恢复期间 W
保持 LogOnly，不重建用户数据；它给 F 发送正常 Full snapshot、补日志后 typed
transfer。单纯观察最终 Full leader 不足以证明该路径。

在线 GC 时机与启动时业务压力水位分别配置，默认均为 90，GC 不得晚于压力
水位。降低回收时机不会触发业务 critical 锁存；原有物理资源改善要求、SafeMax、
拓扑/恢复 pin 和物理 IO 预算均保留。配置 POST 前记录原值，失败或重启后可以
恢复；旧镜像缺少独立压力水位时，fixture 在改变配置前拒绝继续。

测试进程包装器使用私有可写配置副本，原 ConfigMap 保持不变；它只替换启动
脚本中唯一的配置路径，保留其他参数。配置更新必须完整成功。

## 单 Region 真实恢复结果

以下时间均为 UTC，观测来自同一 testbed 的不同 fixture，不能直接比较两种
恢复路径的性能，也不是 RTO 分位数或 SLA。

| 用例 | 保留日志恢复 | 已截断日志的 snapshot 恢复 |
| --- | --- | --- |
| 通过时间 | 2026-11-02 23:44:58 | 2026-11-02 23:47:43 |
| Region / W Store | 8829 / 116 | 8829 / 116 |
| 原主 Full / 恢复 Full | 1 / 4088 | 1 / 4088 |
| 故障前要求的 committed index | 193 | 211 |
| 落后 F 的 last index | 日志路径 fixture 校验 | 200 |
| W 的实际截断位点 | 保留所需后缀 | 212，大于 F 的 200 |
| W 控制游标 / durable data / SafeMax | 日志路径 fixture 校验 | 213 / 212 / 212 |
| 原主隔离至 native commit/read 完成上界 | 31.06 秒 | 28.11 秒 |
| 释放落后 F 至 Full 就绪 | 未在此表比较 | 4.79 秒 |
| 原主隔离至 Full 就绪 | 未在此表比较 | 18.40 秒 |

snapshot 的故障窗口日志逐项证明：

- 23:47:17.589，Store 116 的 Region 8829 成为临时 Raft leader。
- 23:47:17.591，W 向目标 Full peer 11528 发送 index 212 的 snapshot；该 peer
  的 next index 为 201，W 的 truncated index 为 212，不能靠原有保留日志完成。
- 23:47:18.260，W 在 term 45 对同一 Full peer 发起 typed transfer。
- Full 4088 随后在 term 46 成为 leader，applied index 为 215，data persisted
  与 truncated index 均为 214。

原主和 PD 在 native commit/read 前后均被再次核对为停止状态。snapshot 用例
提交并读回 1033 字节的独立值，SHA256 为
`aee85af56836ebcbf616a792ee36984eed3e5cb78235de8ffd414964d3f6672d`。
原 GC 水位 90 已在停止原主/PD 前恢复，业务资源状态正常且无 Store recovery
owner。PD 和原主恢复后，SQL 校验为 6 行、`SUM(CRC32(v))=8620354419`，并通过
后续 SQL 写入。故障、事务和策略均已清理；进程测试包装器为下一轮低密测试保留。

两种用例验证的是**故障前已预写的普通事务，通过缓存路由完成提交与读取**。
它们不证明 PD 停止期间新的 SQL 能获得 TSO，也未验证故障后新发起的 prewrite。
本地原始证据分别保留于 `snapshot-gc-boundary.json`、
`snapshot-recovery-log-window.json`、`snapshot-recovery-witness.log`、
`snapshot-recovery-native-pd-down.json` 及对应日志路径文件，均绑定实际 runtime、
namespace、目标 Region/peer 和日志字节窗口。

## 全 Region PD 不可用恢复

2026-11-03 00:42:55 UTC，脚本 24cb8995e6 的全 Region 用例完成：停止 Full
Store 4088 与 PD 后，71/71 受影响 Region 均恢复可用 Full leader，8/8 个受影响
业务 Region 的独立预写事务均提交、读回校验成功。检查期间原 Full 和 PD
保持停止；恢复后 SQL canary、2048 行数据及 checksum 4371214782478 一致，
事务全部清理，GC、调度与故障状态恢复。

全 Region Full 就绪观测上界为 13.73～20.39 秒，各业务 Region 顺序验证的 native
commit/read 上界为 24.45～59.22 秒。顺序验证包含探针调度开销，不能解释成
每个 Region 实际恢复服务的时刻。单次进程故障不等于物理主机断电验收；该次
Full 可以直接赢得选举，逐 Region 的 typed-transfer 不能由角色采样证明。
单 Region 强制落后用例的精确 W→F 日志/snapshot 证据独立保留。

PD 在线补 Full 的第一次尝试在注入故障前，被 SQL RTO signal shell 的未闭合
引号中止，故障和临时 PD 策略已清理。bf59 修复引号，并增加真实执行三种 signal
的 shell 回归。该回归最初因 fixture 缺少 client_pod 失败，cfdedd 补齐 fixture
后完整 214 项通过；可执行脚本未再改变。新尝试只重测补 Full，不重复计算先前已通过的 PD-down 结果。

2026-11-03 00:55:56 UTC，PD 在线用例通过：Full Store 1 停止期间，71/71 个
受影响 Region 恢复 Full leader，并全部在组内备用 Full 补齐数据副本。8 个业务
行持续读写，SQL 读/写 RTO 的最大观测上界为 18.40/21.42 秒；补 Full 完成的
最大观测上界为 165.18 秒。探针触发先于隔离，时间包含故障注入开销。

随后核对从 00:52 起的 72 条已完成 operator 记录与当前活动 operator，未发现
non-witness 转换意图；最终 142 个 Region 的 W 均保持在 Store 116，实时启动
capability 仍为 log-only。此核对范围不扩大为所有未来调度路径的证明。
原 Full、网络和调度已恢复，临时 max-store-down-time 恢复为原来的 1h。

## 首级高密预备观测与采集修正

light profile 的首级完整窗口于 2026-11-03 01:43:41 UTC 完成：512 个业务
Region、654 个总 Region，W 承载 654 peer、四个 Full 各 327 peer。逻辑数据为
512MiB，16 个连接、50% 写，持续 360 秒；吞吐 1571.65ops/s，SQL 读/写 P99
上界为 34.13/74.16ms，W pressure rejection/flush request 增量均为零。

| 单节点观测 | W | Full 四节点平均 |
| --- | ---: | ---: |
| 平均 CPU（core） | 0.319 | 0.329 |
| 采样峰值 RSS（GiB） | 3.70 | 2.13 |
| peer 数 | 654 | 327 |

W 的单节点 CPU 仅低约 3.2%，RSS 高约 73.2%，当前观察不能证明明确资源优势。
该窗口只有 13 个样本，低于事前冻结的 15 个门槛，**不具备容量校准资格**。
它的数值保留用于描述，不能当作 Full 容量失败级；尚无 K 或匹配 3F 成本结论。

原编排器完成窗口后，误在只有一级时调用要求至少两级的 calibrate_stages，
随后退出。窗口结果保持完整，编排失败单独保留。新的编排器先用单级接口验证
观察质量与 SLO，只在至少两级合格观察存在时调用多级校准。校准器也已修正：
观察时长/样本不足直接拒绝校准，避免生成虚假的硬件容量 bracket。

另一个 60 秒只读诊断观察到 client 的 CPU 配额为 0.25 core，371/587 个调度
周期受到限流；同期 user TiDB 没有 CPU 限流。新一轮采用已发布的 benchmark
profile：client 2C/2GiB、user TiDB 4C/8GiB，SYSTEM TiDB 仍为 1C/2GiB，Full/W
仍为 4C/16GiB。仅这两个服务原地滚动，TiKV/PD 没有重启，前后数据校验一致；
实际新 Pod UID、container 和 requests/limits 均通过 discovery 验证。

新窗口配置 1 秒采样，数据、连接数、写入比例、360 秒及 SLO 门槛保持原值。
新旧 workload profile、Pod 代际和 harness 来源分开保存，不能混合成容量 bracket
或匹配成本对照。该轮使用源码 a3747aebf7，在同一 allocation/DFS namespace
进行无故障测试。

## benchmark profile 首级合格观测

2026-11-03 02:48:32 UTC 完成的新窗口通过事前冻结的观察质量与 SLO 门槛：
360 秒、20 个资源样本，逻辑数据仍为 512MiB、16 连接、50% 写。实际采样包含
采集开销，配置的 1 秒间隔不等于 1Hz 实测采样频率。总计 654 个 Region，W
承载 654 peer、四个 Full 各 327 peer。吞吐为 4075.53ops/s，读/写 P99 上界为
3.36/59.58ms，Full 的 W pressure rejection/flush request 增量均为零。

| 单节点观测 | W | Full 四节点平均 |
| --- | ---: | ---: |
| 平均 CPU（core） | 0.532 | 0.683 |
| 采样峰值 RSS（GiB） | 8.73 | 4.24 |
| peer 数 | 654 | 327 |

W 承载 2 倍 peer 时单节点 CPU 低约 22.1%，但 RSS 峰值约为 Full 平均的
2.06 倍，不能据此宣称总体资源或费用更低。窗口前后 client 2C 与 user TiDB 4C
的 CFS `nr_throttled` 均为零。该结果只支持这一观察窗口，不构成 CPU/内存
长期上界；只有一个合格密度级，尚不能给出 Full 容量 K。

窗口末尾 W 的 rfengine 内存日志指标为 7090181655 字节（6.60GiB），用户
memtable 为零。实时配置为 512MiB WAL、2GiB rlog soft limit、8KiB 压缩门槛；
现有实现按压缩后的 WAL epoch 数选择卸载边界，2GiB 是软限制，不是未压缩
日志的硬内存上限。03:01 UTC 的下一密度准备阶段，W RSS 降至 825221120
字节，内存日志降至 337203700 字节；03:03 核对 Pod UID、container ID、零
重启计数及相同 process_start_time，排除了这次下降由进程重启造成。内存回落
不证明持续写入峰值已有界，较高密度仍须继续观察。

原硬件摘要误把同类 72 核宿主机约 25MiB 的可见内存差异标成“W 更小”。
0db4c58092 修正判定：已知相同 instance type 不能证明异构硬件；容量比较
要求 CPU/RAM 均不更大，并且 CPU 核数更少或 RAM 至少少 1%，排除微小的
固件/内核保留差异。原始采样文件保持不变；当前集群的较小物理 W 规格仍为
**未证明**。这不改变本窗口负载和 SLO 的观察事实。

2048 个业务 Region 于 03:04:16 UTC 准备完成，总计 2190 个 Region、四个
Full 各 1095 peer。03:13:38 UTC，测量后的验收拒绝了这一级：W 的 20 个样本
均上报 2191 peer，与 census 的 2190 不同。控制器退出并恢复调度，原始失败
保留；这既不是容量通过，也不能作为 Full 容量失败级生成 K。03:17 再次确认
2190 个 Region 全部符合放置规则、W 没有重启、没有活动故障或临时策略。
完整过滤日志中，构造过的 Region ID 都属于当前 PD inventory；尚不能据此
确定多出的指标来自哪个 peer 实例，也未放宽精确计数门槛。

所有密度级均不注入故障，仍须完成计数差异定位、Full 工作上限、W 持续写入
内存开销、较小规格及独立匹配 3F 的成本验证。

## 恢复后发起 Prewrite 的新用例

174b54ea08 新增 `--post-recovery-prewrite`，只允许用于 PD-down 的日志或
snapshot 恢复。先在健康阶段准备编码行、预留 start/commit/read TSO 与 Full
路由；恢复后的 Full 就绪且确认原 Full/PD 仍停止后，才发出普通 2PC Prewrite、
Commit 与 Get。该用例不依赖故障期间的新 TSO，也不扩大为新 SQL 可用性证明。

独立的 `*-new-write` artifact/journal 保留第一次 Prewrite 尝试的时机，丢失响应
后重试不能把故障前的写入重新标成故障后的写入。若服务器返回的 min_commit_ts
超过预留 Commit TSO，测试直接失败，恢复后 rollback；不临时请求 PD。崩溃于
未确认 Prewrite 后同样通过 durable journal 清理锁并恢复原始行。

该变更已先推送 draft，再通过 227 项离线测试及 make format。**真实集群新用例
尚未执行**：当前 2190 Region 环境仍属于高密阶段，不能在该阶段注入故障。

## 源码对应的本机验证

| 范围 | 独立用例数 | 源码与结果 |
| --- | ---: | --- |
| 配置管理 | 12 | 82e9db64dc 通过，其后产品配置代码未变 |
| 其余 rfstore 单元测试 | 167 | c6fccfb417 通过 |
| 本机恢复 E2E | 7 | c6fccfb417 通过 |
| 完整离线脚本测试 | 227 | 174b54ea08 通过；包含硬件误判与恢复后 Prewrite 回归 |
| 完整 make clippy / make format | — | 4cf335e649 通过，零 warning |
| 脚本更新后的 make format | — | 174b54ea08 通过，未修改 Rust |

179 个 Rust 单元用例覆盖 GC/准入水位独立、非法配置发布前拒绝、原 critical
解除条件、真实 rfengine 保留量、SafeMax/拓扑/恢复 pin、冻结 owner 期间只读
诊断等。本机 7 个 E2E 覆盖 PD-down 日志/snapshot、旧配置、父子依赖及共享 W
的多 Region 恢复，使用 MockTransport，不替代真实集群验收。

更早的 13 个 transport/resolver 单元测试独立通过，未重复算入 179：其中真实
gRPC 回归建立 stream、使地址过期并阻塞 PD 刷新，主动断开 stream，要求新
stream 在 PD 释放前送达 PreVoteResponse；另有 worker 阻塞、刷新合并、回调
重入和地址失效验证。

227 个离线用例执行真实测试 shell，检查只读原配置、退出码、信号及缺失/重复
配置路径；验证 GC 策略 journal 和恢复边界。新的 HTTP 失败处理只保存限长、
脱敏、mode-600 的正文，异常仅给出状态和路径，不重放 POST/DELETE。
workload profile 在 renderer、校准来源和匹配对照中冻结，并绑定实际 Pod UID/资源；
SYS TiDB 的资源复制问题由回归捕获，a374 保留其原预算。
Full peer 平衡先等待已有 operator 结束，再从实际成员组重新规划；回归测试
覆盖 PD 已接受请求但响应丢失、Region 成员信息仍滞后的情况。

## 失败记录与后续验收

以下失败均保留，未改写为通过；后续通过属于明确的新源码/新尝试。

| 源码或阶段 | 已观察失败 | 处理 |
| --- | --- | --- |
| runtime 54892931c6 | snapshot 前置全 Region 收敛超时；另一尝试 W checkpoint 131、control 132，但 truncated 仍为 5 | 清理故障和事务；flush 不等于已发生 GC |
| runtime 310e386142 | 配置内存更新后写回只读目录返回 500；降低 GC 水位连带触发业务 critical 锁存 | 核对原 Store/数据后逐个 Full 重启，普通 rollback 清理事务；后续独立 GC/压力水位与可写配置修复在 4cf 验证 |
| 4cf 的早期本机修复验证 | GC 测试 helper 没有 usage，新增 Normal 断言失败；条件子 shell 的 set -e 未传播 awk 失败 | 使用真实 rfengine usage；显式检查 shell 返回值。Unknown 与物理安全规则未放宽 |
| 全 Region 准备的首次尝试 | 2026-11-03 00:00，PD 的 transfer-peer POST 返回 500，无错误正文 | 未注入故障；同组 Full→Full 的单次诊断请求成功；具体原始拒绝原因未证实，新增错误留存与 pending-operator 防重放后继续 |

全部受影响 Region 的 PD-down 进程故障恢复与 PD 在线补 Full 均已通过。
无故障高密测试使用已发布的固定策略，在同一个 testbed 按相关样本逐级测量，
复用既有 DFS namespace，尚不构成独立匹配 3F 的成本验收。

9b1 脚本的一次测试在超时后清理，记录为失败：65/71 达到原脚本门槛，另 6 个
已是 Full leader 且 apply 完成，但其本地 checkpoint 小于故障副本。旧门槛错误地
比较了不同 Full 的 checkpoint。24cb 改为要求本地 Shard 已初始化、没有安装
snapshot、日志已持久化且完整 apply 要求的 committed prefix；实际事务检查保留。
补 Full 同样要求本地日志与 apply 前缀，并加强初始化/snapshot 状态检查。回归
覆盖不同本地 checkpoint，以及 apply/持久化/Shard/初始化尚未就绪时继续等待。
旧失败未改写为通过。

Full8C/W4C 的新布局只读原生模拟仍因 CPU/fast-disk 不足未通过，未改变实际
资源或创建新环境；该模拟也不等于已证明所有原地升级方式均不可行。
高密仅运行无故障写压，后续仍须校准 Full 的工作上限、保持匹配逻辑数据量，
比较 `2:2:1`/`3:3:1` 与匹配 3F 的 CPU、RSS、data/Raft 与增量 DFS 引用副本成本。
当前均为同类 72 核物理主机；相同 Pod 请求不证明较小 W 硬件 SKU，约 3.6TiB
共享文件系统也不构成 5GiB 的硬 quota。尚不声明 W CPU 更低或已实现货币降本。

完整方案仍有首次联系地址发现、压力下 fresh-peer/snapshot 准入、跨 Region
Full-drain 清理报价、历史 orphan roots、外围组件及 mixed-version 等未完成项。
PR 保持 draft。
