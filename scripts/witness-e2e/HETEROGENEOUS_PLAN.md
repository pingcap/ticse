# 异构密度、低密故障与成本对照计划

状态：harness 已完成一轮 2:2:1 对 2:2:2 的远端原型实测，但该样本使用的
TiKV source 早于最新 admission 修复，且没有形成通过/失败密度 bracket，不能作为
最终验收。优先用最终镜像重跑 2:2:1 对 2:2:2；资源许可后再做 3:3:1 对
3:3:3。实际 SKU、价格及容量限额仍不能以请求值填充。

## 2026-10-29 原型样本（非最终验收）

已在 `ksyun-benchbot` 顺序执行并释放 `witness-20261029-paired-2f1w-a`
（execution 8214297）与 `witness-20261029-paired-3f-b`（execution 8250122）。
两臂冻结相同 TiKV source `baa9a36b9c45597daa06e4d22ec5472fb69ddbd2`、
PD source `9640b12b2680b1d95ba721b2ebade5822a217763`、数据 checksum、
1151 个总 Region，以及 360 秒、并发 4、50% 写的闭环负载。

| 指标 | 2:2:1 | 2:2:2 | 2:2:1 相对变化 |
| --- | ---: | ---: | ---: |
| 吞吐（ops/s） | 1443.09 | 1445.13 | -0.14% |
| 读 P99 上界（µs） | 4482.92 | 4806.30 | -6.73% |
| 写 P99 上界（µs） | 10868.34 | 11086.79 | -1.97% |
| TiKV 总平均 CPU（core） | 1.232 | 1.180 | +4.43% |
| TiKV sampled peak RSS 合计 | 3.68GB | 4.42GB | -16.86% |
| 实际 Pod CPU request | 25 | 29 | -13.79% |
| 实际 Pod memory request | 96.09GB | 113.27GB | -15.17% |
| fast-disk 单位 | 5 | 6 | -16.67% |
| data PVC request | 85GiB | 120GiB | -29.17% |
| Raft PVC request | 40GiB | 30GiB | +33.33% |

单个 W Store 承载 1151 个 W peer，是每组 Full Store 平均 575.5 peer 的 2 倍；
其平均 CPU 为 0.248 core，sampled peak RSS 为 729.8MB。这个结果证明了
`2:2:1` 的单 W 高密放置和 5GiB W data PVC request 能在原型集群运行，但不能
证明 5GiB 是强制磁盘限额或生产容量下界。Full peer 分布仍明显不均衡（各组
min 0/45、max 1151/1106），所以这轮也不是“每个 Full 接近上限”的均衡容量测量。

严格密度校准结果为 `no-passing-stage`：1151-peer 配对样本在 Full leader 上记录
23 次 W pressure write rejection，另一个 254-peer 样本记录 33 次。拒绝次数随
密度不单调，根因是直接使用 raft-rs 会周期清零的 `recent_active`，并非已证明的
W 容量上限；当前分支已用真实 Full Append/Heartbeat response lease 修复，并已接入
共享物理 IO ledger、有限 owner 预付及物理回收流程。新路径要求 TiKV、PD 和
参与成员通过 protocol v3 门禁；旧镜像不能验证这些约束。
因此必须用最终新镜像重新校准，旧样本
不能填写 `K`，也不能据此进入低密 N−1 故障验收。

节点发现显示两臂所有 TiKV 都落在同一类 72-core、约 404GB RAM 的宿主机，W
没有更小物理 SKU，故物理异构结论仍为 `not-demonstrated`。没有带来源证明的
价格输入，货币成本保持 `unmeasured`；上表只能作为请求量和运行时资源差额。

## 公平拓扑

| shape | 每 Region | TiKV Store | 每 Full 的平均 peer 数 | 单 W peer 数 |
| --- | --- | --- | --- | --- |
| 2:2:2 | 3F，A/B/C 各一份 | 6 Full | R/2 | 无 |
| 2:2:1 | 2F1W，A/B/W 各一份 | 4 Full + 1 W | R/2 | R，单 Full 的 2 倍 |
| 3:3:3 | 3F，A/B/C 各一份 | 9 Full | R/3 | 无 |
| 3:3:1 | 2F1W，A/B/W 各一份 | 6 Full + 1 W | R/3 | R，单 Full 的 3 倍 |

`R` 包括独立 PD 集群的全部 Region，系统/引导 Region 也计入 W 压力。数据集中的应用 Region 单独记录。准备阶段分别平衡活跃表和其他 Region 的 Full peers，再校验总数；仅总数相等仍可能掩盖写压集中。`table_peer_counts` 和全部 peer 的分布都纳入报告。不同 run 的 Region ID 可以不同，但逻辑表、key range、数据/校验和与负载必须匹配。报告各 Store 的 min/mean/max 分布，不能只以 R/n 掩盖不均衡。

三个 `TIDB_CLUSTER` 分别持有静态 `witness-e2e-group=A/B/C|W` 标签，后两个用 `cluster.name=tc` 共享第一个的 PD；每组一条 count=1 的 PD capability + group 规则。所有 TiKV Pod 使用 Operator 实际生成的 `app.kubernetes.io/name=tidb-cluster` 和 `app.kubernetes.io/component=tikv` 标签，在本次独立 namespace 内执行 required host anti-affinity；discovery 必须验证全部 TiKV 实际位于不同 host。Pod 请求变小不等于底层 VM SKU 变小或独占硬件，必须另留 node/实例证据。

A/B/C/W 是 PD 放置分组，不是物理 AZ 证明。2026-10-29 的实时节点清单中，
`ksyun-benchbot` 的 11 个节点均没有 zone 标签。因此当前形状只验证不同 host
的异构放置和节点故障，不能据此宣称跨 AZ 容灾。跨 AZ 验收还需要权威的
failure-domain 标签，并由 discovery 验证每组实际所在的 AZ。

当前 test-infra `main` 的 typed `TiDBClusterComponentSpec` 虽不声明组件级
`nodeSelector`，但创建路径会把 raw spec 以 unstructured map 合并到 TiDBCluster，
且随仓库固定的 Operator v1.6 CRD 明确支持 component `nodeSelector`、`affinity`
和 `storageVolumes`。renderer 因此支持重复传入 `--full-node-selector KEY=VALUE`
与 `--witness-node-selector KEY=VALUE`：2F1W 必须成对提供，3F 对照只提供相同的
Full selector。selector 会进入高密校准和低密运行的冻结 identity，不能在看到
结果后改变。discovery 会把每个 Store 角色绑定到实际 Kubernetes node，并保存 instance-type
标签、CPU/RAM capacity/allocatable、拓扑以及哈希后的 provider identity。配对报告
只有在 W node 的 CPU/RAM 不大于任一 Full node 且至少一项严格更小时才标记
`verified`；同规格标记 `not-demonstrated`，缺 capacity/RBAC 证据标记
`unverified`。这份证据仍不等于独占租户或账单价格。

RMS builder 对 raw spec 采用 unstructured merge，并对 storageVolumes 有专门的
默认卷合并逻辑，因此 affinity、nodeSelector 和独立卷具备源码级下发路径。实际
deployment 仍必须通过 discovery 验证全部 Store 的 selector label、不同 host、
PVC/PV/StorageClass 和 data/Raft 不同 device；任一字段被静默丢弃都会使测量失败
并走 owned cleanup。ksyun-benchbot 的聚合资源 API 不暴露可选机型 label/SKU，
所以真实提交前还需要资源池提供方给出权威的小规格 W 与 Full label 映射，不能猜值。
现有 `legacy` 3F2W 功能形状仍独立保留。

截至 2026-10-16，test-infra 仓库固化的逐机成本基线中，`ksyun-benchbot`
列出的 11 台机器全部是同一金山云机型：72 逻辑 CPU、60 可调度 CPU、
3366 CNY/月。2026-10-27 的 RMS 实时总量为 540 CPU，等于 9 台上述
60-core 节点当前可用容量。现有证据没有更小 W 机型或可区分大小机的 label，
因此不能为本池编造 selector，也不能把 0.5 CPU/2GiB 的 W Pod request 当成
更便宜的物理节点。若高优先级队列清空但池配置不变，可先不带 selector 完成
2:2:1/2:2:2 的功能和资源开销对照；报告必须把物理异构标为
`not-demonstrated`、货币成本标为 `unmeasured`。只有资源池新增小规格节点并提供
权威 label/SKU/价格后，才能运行 selector 版本并形成物理节点降本结论。

## 请求规格与调度器口径

下面是当前 renderer 的开发对照请求，不是测得的硬件容量、IOPS 或报价：

| 角色 | 当前 fallback CPU | 当前 fallback RAM | 独立 main data PVC | 独立 Raft PVC | IOPS/底层 SKU |
| --- | --- | --- | --- | --- | --- |
| 每 Full | 4 core | 16GiB | 20GiB，fast-disks | 5GiB，local-path | 待 PV/设备/账单证明 |
| 单 W | 4 core | 16GiB | **5GiB，local-path，仍必须挂载** | **20GiB，fast-disks** | 独立选型；不能假定随 data 盘缩小 |

目标异构规格仍是 Full `8C/32GiB`、W `4C/16GiB`；当前资源池无法稳定满足该
请求时，两者统一回退到 `4C/16GiB`，W 绝不能大于 Full。该 fallback 可验证功能、
peer 密度和运行时开销，但不能证明计算规格降本。
renderer 的 `--full-tikv-cpu 8 --full-tikv-memory 32Gi --witness-tikv-cpu 4
--witness-tikv-memory 16Gi` 可显式请求目标规格；默认值仍为双 4C/16GiB。
两臂的 Full 请求必须一致，高密校准与低密故障执行的 Full/W 请求也必须完全一致。
这些是 Pod request/limit，实际 W 节点是否为较小硬件 SKU 仍以 discovery 的节点
capacity、类型标签和计费证据为准。

W Raft 请求先大于 Full，是为了预留集中 peer 的日志空间；20GiB 仍只是候选值。最终应按保留日志峰值、raw WAL/async backlog、metadata image、compaction 临时文件、unlink/dirsync 延迟和物理 owner reserve 重新定容量及 IOPS。独立 PVC 不自动证明独立物理设备，必须核对 mount device ID/FSID；相同设备的费用与物理压力不能重复计算。 Full/W 两臂都要求 data/Raft 的 mounted device ID 可读、非 overlay 且不同；同设备记 `separation_verified=false`，缺字段或 overlay 记 unknown。新形状在 discovery/首次观测即 gate，证据不完整不能继续独立盘成本结论。即使 device ID 不同，底层磁盘层级/物理 SKU 仍需 PV 与设备证据。

比较形状的 Full/W 主日志均显式设置 `log.file.max-size=100`（配置单位 MB）、`max-backups=3`；active 文件与轮转文件都计入 main data 使用量。该保留策略不是整个 data 盘的硬容量预算。

共享请求保持一致：PD 500m/1GiB、TiDB 1core/2GiB、worker 500m/2GiB、client 250m/512MiB、MinIO 1core/2GiB、SDK 预算 500m/500MiB。MinIO 需要容纳并发 flush/copy；所有服务的 Pod/container 身份在写压窗口前后保持一致，存储服务重启也会使该窗口无效。各 monitor 均零副本且四个容器的 requests/limits 显式为零。TCMS 仍逐容器向上取整 CPU，并为每个 cluster 计 500m/1GiB synthetic monitor：

| shape | 实际 Pod CPU 上界含 SDK | TCMS CPU 估计 | TCMS RAM 估计 | fast-disk 单位 |
| --- | --- | --- | --- | --- |
| 2:2:1 | 25.75 | 29.5 | 97268MiB | 5 |
| 2:2:2 | 29.75 | 33.5 | 113652MiB | 6 |
| 3:3:1 | 33.75 | 37.5 | 130036MiB | 7 |
| 3:3:3 | 41.75 | 45.5 | 162804MiB | 9 |

按当前冻结 manifest，2:2:1 相对 2:2:2 的静态请求差额为：实际 Pod CPU
`25.75 vs 29.75`（-13.4%），TCMS 调度 CPU `29.5 vs 33.5`（-11.9%），TCMS RAM
`97268MiB vs 113652MiB`（-16384MiB，-14.4%），fast-disk 单位 `5 vs 6`
（-16.7%）。TiKV main data PVC 合计 `85GiB vs 120GiB`（-35GiB，-29.2%），
独立 Raft PVC 合计 `40GiB vs 30GiB`（+10GiB，+33.3%），两类 PVC 合计
`125GiB vs 150GiB`（-25GiB，-16.7%）。这些只是调度/容量请求差额；没有
运行时使用量、底层 SKU、独占关系和账单证据时，不能换算成已实现的货币节省。

以 manifest 重新计算 preflight，不能沿用旧的低规格资源常量，也不能通过降低
fractional CPU requests 绕过 TCMS 向上取整。公平对照顺序运行并彻底清理，不能
同时占用两组资源。最终镜像重跑前仍须 TCMS dryrun 与 fresh RMS/TPS/priority
预检；本节开头的原型 execution 不能替代这次预检。

2026-10-29 两个已执行原型 run 的 fresh preflight 都按 RMS total 减
non-testbed 和全部 testbed occupation，并确认没有更高优先级 pending execution。
2:2:1 提交前 free CPU 34.379、memory 1633313972480B、fastDisk7，请求
29.5/100382277632B/5；2:2:2 提交前 free CPU 89.679、memory
1840126714112B、fastDisk11，请求 33.5/117562146816B/6。TCMS pool metadata
不持久化 fastDisk，不能把其零字段当 RMS 的实际零盘；vcore 汇总也不能替代
occupation 扣减。最终镜像重跑仍需重新采样，不能沿用这些历史可用量。

现有 RMS 聚合接口及 TCMS pool metadata 未提供可核实的 KEC 小实例 SKU、真实地域/账单、StorageClass IOPS 或卷强制配额。没有借用别的 namespace/kubeconfig/credentials 查询。不得把 `local-path` 的 5GiB request、PVC status.capacity 或较小 Pod request 当成实际 5GiB 限额、独立 EBS SKU 或降本证据。

渠道参考：[KCI 自动创建云盘文档](https://docs.ksyun.com/documents/42038)列出
SSD3.0/EHDD 最小 10GB、ESSD PL0/PL1 最小 40GB。该限制只适用于文档中的
KCI 渠道；不能据此推断本次 KCE/benchbot/local-path 的实际 SKU、强制容量或价格。
若以后使用该渠道，须按其真实盘型和最小容量重算，不能把本模板的 5GiB request
当作可购买的 5GiB 云盘。当前 5GiB local-path 仍仅用于软件占用验证。

## 两种密度阶段

2026-11-03 的同环境新镜像重测先使用
[`ksyun-4c16g-density.json`](policies/ksyun-4c16g-density.json) 冻结判定条件，
不在看到结果后调整。全局数据固定为 65536 行、每行 8192 字节，即 512MiB；
闭环负载固定 16 个连接、50% 写，每级先只读预热 60 秒，再测 360 秒，每 10 秒
采样。表 Region 依次为 512、2048、4096、8192，保持逻辑数据和负载一致。
该策略的 SQL 端到端 P99 上限为 100ms、吞吐下限为 1000ops/s，Full 平均 CPU
上限为 3.2 core、采样 RSS 上限为 13GiB，W pressure rejection/flush request
增量均要求为零。这是此配置下的实验判定条件，不是产品 KV SLA；只有出现
有效的通过/失败 bracket 才填写容量 K，否则只报告实测下界。现有 TiDB 请求
为 1 core，若它或其他共享服务先饱和，不能把该瓶颈表述为 Full 的硬件极限。
此阶段沿用已授权的全 4C/16GiB fallback，不注入故障；未测得的较小硬件 SKU
和账单成本继续单独标明。
测量时长或样本数不足会使观察失去校准资格，不能被当作容量失败级，也不能
与较低密度的通过级合成 K。保留该观察供描述性分析，补足采集条件后另做一个
完整窗口；原 SLO 门槛不变。

首轮 light profile 的 360 秒窗口只得到 13 个样本，未达到预设的 15 个。
另一个 60 秒只读诊断确认 driver 的 0.25 core 配额发生 371/587 个周期的限流，
同期 user TiDB 没有 CPU 限流。因此后续完整窗口使用显式
`--workload-profile benchmark`：driver 为 2C/2GiB、user TiDB 为 4C/8GiB，
SYSTEM TiDB 保持 1C/2GiB，Full/W 仍为原 4C/16GiB。配置采样间隔改为 1 秒，
实际采样间隔继续从时间戳报告；数据、16 连接、50% 写、360 秒及 SLO 门槛不变。
新旧 workload profile 分别留存，不能合并成容量 bracket 或匹配成本对照。
renderer/identity、校准来源与对照均绑定 profile；discovery 还验证 driver/SQL
实际 Pod UID、container、requests/limits，不能只记录目标资源值。

**高密：仅稳态与极限，不注入故障。** 用 `--density-mode high`，并在 render 时用 `--slo-policy` 冻结严格校验后的策略文件 SHA；逐级增加 R，观察 Full 的 RSS/CPU/IO/心跳与前台 P99 是否达到预先定义 SLO。当前没有已证明的 Store max-Region 硬 cap；`K` 是本次相同 source/spec/workload 下的可持续每 Full peer 数，不是 split 请求 key 数或一个 owner 的数量。先固定总数据 D 与全局负载、只改变逻辑 Region 分区数以隔离 metadata 密度；若另做固定每 Region 数据/负载的联合扩展，必须独立标明两个轴都在增加。每级 warmup/观察时长一致，记录 sampled peak 的采样间隔和漏峰风险。优先复用同一 testbed，逐级冻结不同 density/steady label，以 `calibrate.py --stage RUN DENSITY_LABEL STEADY_LABEL` 选择各级；校验 namespace/owner UID、Pod/container 和进程身份保持一致，窗口不重叠且按密度递增，并明确标注为相关样本。不同 run 仍要求独立 DFS namespace。`calibrate.py` 仅在一个通过级和严格更高的失败级共同形成 bracket 时输出 `calibrated_full_region_limit`。没有失败级只记 lower bound，失败后更高一级又通过则拒绝非单调证据。失败级也保留原始证据，不再自动增资源。

**低密：满足 N−1 后才故障。** 组内补 Full 要求 `R <= (n-1)*K`，即故障前每 Full 平均至多 `(n-1)*K/n`：n=2 为 50%K，n=3 为 2/3K；实际每 Full 也不能超 K。render 必须传入 `--full-region-calibration` 指向同 shape 独立高密测试产生的 bracketed artifact；工具校验并冻结 artifact/source/image/pool/policy SHA、render/run/calibrate/compare 等可执行 harness 源码的联合 SHA，以及校准时的 runtime TiKV digest 后从中导出 K，拒绝手填 `--full-region-limit`。低密 discovery 的实际 TiKV digest 必须等于该校准 digest。低密配置 `max-store-down-time=1s`、`max-peer-down-duration=1s` 以加速故障判定；高密分别为 1h 和 10s，避免正常 heartbeat 抖动被持续误判为 down peer。两臂同阶段保持相同调度参数。

单 W 没有其他 Log Store 可供异节点补 W，只做原节点/原卷重启与全 Region 控制水位检查。增加备用 W 才能测替换，备用规格和时间费用必须另计。高密模式在故障入口及进程/网络原语处拒绝 suspend/isolate/restart。

## 操作与证据

先冻结两臂相同的全部 source SHA 和 image digest、workload 镜像/seed、SQL schema、key range、数据校验和、Region 划分和 SLO。旧 PD 镜像不满足新路径的 protocol v3 门禁；TiKV 与 PD 都须以最终已测试 SHA 重新构建和冻结，功能样本不能当最终物理预算验收。

```bash
python3 scripts/witness-e2e/render.py ... --shape 2:2:1 --density-mode high --slo-policy "$FROZEN_SLO_POLICY" --output "$NEW_PRIVATE_RUN"
python3 scripts/witness-e2e/run.py preflight --directory "$NEW_PRIVATE_RUN"
python3 scripts/witness-e2e/run.py prepare-density --directory "$OWNED_RUN" --target-regions 256 --rows 16384 --value-bytes 1024
python3 scripts/witness-e2e/run.py census --directory "$OWNED_RUN"
python3 scripts/witness-e2e/run.py steady --directory "$OWNED_RUN" --seconds 300 --interval 15 --concurrency 4 --write-percent 50
# 汇总同一 shape 的多个独立高密 run；只有通过+更高失败形成 bracket 才产出 K。
python3 scripts/witness-e2e/calibrate.py --policy "$FROZEN_SLO_POLICY" --run "$DENSITY_1" --run "$DENSITY_2" --output "$PRIVATE_REPORT/calibration.json"
# 两臂完成相同 density/steady 后，在私有目录生成配对报告。
python3 scripts/witness-e2e/compare.py --witness "$WITNESS_RUN" --control "$CONTROL_RUN" --output "$PRIVATE_REPORT/comparison.json"
# 仅低密；先具备 bracketed 校准证据，再在 render 时传入
# --full-region-calibration /private/path/calibration.json，由工具导出 K。
python3 scripts/witness-e2e/run.py node-fault --directory "$OWNED_RUN" --fault-store "$OWNED_FULL_ID" --replace-full
python3 scripts/witness-e2e/run.py node-fault --directory "$OWNED_RUN" --fault-store "$OWNED_FULL_ID" --pd-down
python3 scripts/witness-e2e/run.py restart --directory "$OWNED_RUN"
```

这些是待授权且通过 fresh preflight 后的操作示意，不是本轮已执行命令。每个 run 新建私有目录、独立凭据与 bucket/prefix；不复用已取消的 execution。沿用 README 的单 owner、原始 deadline、唯一取消、finally restore 与精确清理流程。

- `census` 验证 PD count、完整唯一 Region ID、每个 peer 的 capability/group/本地 peer ID、W 无 data shard，并在前后核对全部 membership/epoch。64 个 peer 一批、client 最多 4 并发，逐 peer JSONL 保存；零 peer Store 也保留。期间 membership 变化则拒绝混合样本。它是有起止时间的观测窗口，不伪装成全局原子快照。
- `prepare-density` 首档只重建本 run 的 `density_probe` 表，以固定 seed、行数、value 大小和整数 key range 生成最多 1GiB 的确定性数据；按精确 key 边界分批创建最多 10,000 个表 Region，等待全部 Region 的 group/capability 收敛，再执行全量 census。输出冻结请求与实际表/全集群 Region 数、checksum、每 Store/group 的 min/mean/max 以及 W 相对平均 Full 的实测 peer 倍数。两臂必须使用相同参数。同 testbed 后续档使用 `--reuse-density-label PREVIOUS`，保留同一张表，仅将 Region 数增加为前档的严格整数倍；核验旧 Region 身份与前档文件 SHA-256，不重建表，部分 split 可按相同边界重试。行数、value 大小、seed、key range 和重置后的 checksum 必须一致。校准器拒绝把重建表或未关联前档的样本当作同 testbed 的连续容量曲线。历史写入仍影响 MVCC/GC，相关样本不宣称物理磁盘状态完全相同。
- `steady` 用固定 seed 和相同 concurrency/write-percent 对冻结表执行闭环点读写，同时采 Store metrics 和 data/Raft 文件系统快照。读请求返回 version 与 payload checksum；写请求只递增定长 version 列，结束后验证行数、payload bytes 和累计写数。输出吞吐及 1% 对数桶的 P50/P95/P99 latency upper bound。它是相同客户端并发下的闭环对照，不冒充 open-loop 饱和 SLO；连续资源峰值仍需外部 telemetry。
- 每次 steady metrics 快照必须覆盖全部已发现 Store 的无标签 `process_start_time_seconds`、CPU、RSS，以及 W peer/applied 和 witness-pressure counter。pressure rejection/flush-request 在 Full leader 上递增，名字表示 W 引起的压力，不表示指标所在节点角色；校准必须检查 Full 聚合值。进程身份改变、counter 回退、缺 Store 或缺指标均拒绝结果。报告按 Store 计算连续观测窗口的平均 CPU、采样 RSS 峰值和 counter delta，再按 Full/W 角色汇总；2F1W/3F 对照报告比较两臂 TiKV 进程总 CPU/RSS，并单列 W 角色开销。RSS 仍是离散采样峰值，不能声称为连续最大值。
- `compare.py` 只接受 `2:2:1` 对 `2:2:2` 或 `3:3:1` 对 `3:3:3`，要求两臂 DFS 隔离且 source/image、运行时 TiKV digest、数据 checksum、应用/总 Region 数、负载参数完全一致；任一 discovery、density、steady、volume 或 node-role 绑定证据不完整就拒绝报告。它分列实际 node 规格、请求/上报卷容量、steady 期间实际 data/Raft `statfs` capacity 与每 Store 采样最低 available、main-data 文件峰值及闭环吞吐/延迟；`statfs` 能证明实际挂载视图但仍不是 StorageClass 强制 quota 或计费 SKU，main-data 文件样本也不代表 Raft 文件或连续峰值。两臂若都有同模式 `node-fault-live-pd.json` 或 `node-fault-pd-down.json`，还会比较相同受影响 Region 数下的协议 P50/P95/P99/max；live-PD 另从逐 row 原始证据计算读写 RTO 分布。只有一臂有故障证据则拒绝比较。
- `observe` 不产生故障；保存每 Store 原始 metrics、data/Raft 的 df/statfs/device ID、data 盘全部普通文件的逻辑/已分配字节、du、TiKV 主日志与备份字节、有效日志配置、cgroup IO/CPU/memory 与 diskstats。保存采样峰值，连续峰值需额外 telemetry；host diskstats 包含其他进程时不能归为本 Pod。比较完成时核对 Region membership 不变。
- PVC request、PVC/PV reported capacity、实际 mount capacity/available、设备/FSID、StorageClass/provisioner、云卷 handle、配额证据与计费 SKU 分列。读取被 RBAC 拒绝时记 unknown；未经配额证明不声称 local-path 真的限制 5GiB。验证限额若需填盘测试，另立受控方案，不能在共享节点随意执行。
- `node-fault` 先全量 census 和 N−1 校验，冻结所有受影响 Region 及 commit/data-persisted 水位，保留精确 PID/container/start identity 的故障恢复。报告逐 Region 协议 Full 就绪的观测时间上界、未恢复列表、W Leader 被采样的 Region。PD 在线时，还把故障 Full 的应用 Region 与冻结的 density Region 取交集，逐一核对 `SHOW TABLE ... REGIONS` 的整数 split 边界，为每个受影响应用 Region 选择一个真实 row；后台最多 16 连接先证明基线读写，ready 握手后从故障触发前持续探测，直到协议恢复后每个目标 row 再次读写成功。`sql-rto-live-pd.json` 保存逐 row 失败/恢复上界和最大成功间隔；RTO 包含注入时间，零失败也必须连同观测间隔解释。该探针会递增 version，必须放在 steady 之后。live-PD 与 PD-down 各自使用不可覆盖的结果/进度文件；同一模式重跑须新 run。`--replace-full` 仅允许 PD 在线，保持故障直到每个受影响 Region 的组内新 Full peer 被证明可用。异常或结果落盘失败也先恢复 owned 故障。
- PD 不可用时仅按缓存的 Region/peer 身份直接读本地诊断，**read_write_rto 为 null**；恢复 PD 后 SQL canary 独立列。TiDB 需要 PD/TSO，因此不把 SQL 探针当成 PD-free 数据面证据；完整 PD-free 读写 RTO 仍需冻结的无新 TSO direct-KV probe。自动 transfer 的严格结论还需逐 Region 结构化日志；角色采样不能单独证明 transfer 意图。单 Region legacy log/snapshot fixture 不替代多 Region 结果。

## 指标与账本

每 Store 采 CPU 核秒/峰值/限流、RSS/峰值、peer 数、Ready/心跳延迟、网络收发与重传、日志 retained bytes/files/GC lag、data/Raft 分设备 IOPS/带宽/延迟/队列及空闲。W 还看 `rfstore_witness_peer_count`、`rfstore_witness_log_only_applied_entries_total`、表示 checkpoint 后恢复尾部的 `rfstore_witness_retained_log_bytes`、包含可选旧历史的 `rfstore_witness_physical_retained_log_bytes` 与 snapshot operations；Full leader 还看 W 压力导致的 rejection/flush-request counters。高密稳态必须覆盖低于/越过 90% Raft 盘水位时的保留和 SafeMax 截断行为。Root 实现中的物理 P/W/sample-age/generation/owner/limits/usage 指标按最终激活版本采集，不把尚未激活的提示当硬 reserve。

低密另留 GC/control burst、单 owner 多 Region 排队、W 2x/3x peer density、Full replacement backlog、自动 transfer 阶段及恢复长尾。RTO 分协议/数据可读写/补副本三种，报告全受影响集合的 P50/P95/P99/max、未恢复数量和观察误差；不填无测量支持的数值。

成本按同地域、同周期、同计费模式/折扣核算：计算/内存（若 SKU 捆绑则不伪造拆分价格）、节点固定开销、data 盘容量/IOPS、Raft 盘容量/IOPS、S3 容量和请求、网络及快照/恢复增量、共享 PD/TiDB/worker/client 成本。实例内含本地盘不得再重复加价。MinIO 功能计数不是真实 KS3 账单。优先真实 benchbot/账单 SKU 与成交价；[KEC 公开价](https://docs.ksyun.com/documents/37393)、[EBS 公开价](https://docs.ksyun.com/documents/37451) 仅可作注明日期/地域/型号的参考，不替代当前缺失的实际价格。

总节省 `(C_3F-C_2F1W)/C_3F`；只看同价 Full 的 TiKV 节点部分为 `(n*C_F-C_W)/(3*n*C_F)`。它们是核算式，不是测得节省。没有真实规格、账单及 SLO 对齐的观测，最终成本百分比保持未测。

配对报告默认将 cost 写成 `unmeasured`。只有显式提供私有 `--pricing`
JSON 才计算成本：价格证据必须绑定准确 run ID/shape、地域、币种、计费模式、
周期、带时区的观测时间、原始来源 SHA-256，以及 `total-owned-testbed` 范围的
included/excluded 类目；每条 SKU 行项目必须满足数量乘单价等于小计且合计等于
该臂总价。账单和价格原始文件不得提交到仓库或 run 目录。

## 模板依据

- [RMS TiDBCluster model](https://github.com/pingcap/test-infra/blob/main/common/model/resource/tidbcluster.go)：heterogeneous `cluster.name`、replicas/maxReplicas、显式资源请求。
- [RMS TiDBCluster builder](https://github.com/pingcap/test-infra/blob/main/sdk/resource/impl/k8s/tidbcluster_client.go)：raw unstructured spec 合并、独立卷合并和组件移除；实际部署仍须验证最终 operator/affinity/nodeSelector/volume 结果。
- [TCMS simulator](https://github.com/pingcap/test-infra/blob/main/services/simulator/resource/testbed.go)：每容器 CPU ceil、synthetic monitor/SDK 与 fast-disk 单位；不提供实际 IOPS/KSyun SKU。
- [RMS statistics](https://github.com/pingcap/test-infra/blob/main/services/rms/service/resource/statistics.go) 与 [TPS priority](https://github.com/pingcap/test-infra/blob/main/services/tps/pkg/schedulers/priority.go)：live occupation 扣减、同池高优先级阻塞。
- [ksyun-benchbot 逐机成本基线](https://github.com/pingcap/test-infra/blob/a4f61b33ef17aa7b336fb9c1d5862ee92ec5b6f9/docs/ksyun-baremetal-decommission/evidence/2026-10-16-ksyun-azure-hourly/node-cost-baseline.json)：当前池内节点机型、可调度 CPU 和月租证据；它是 2026-10-16 快照，运行时仍须重新核对实际 node label/capacity。
