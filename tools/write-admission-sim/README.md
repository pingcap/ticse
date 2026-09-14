# Write admission simulator

本机、确定性的虚拟时间写路径实验程序。参考 `../yatp-sim` 的配置化负载、
Off/Auto 配对、分阶段统计和独立 HTML/JSON 报告，但**不是实时负载发生器**。
无需启动 TiKV、PD、TiDB，也不访问集群或执行物理 IO。

核心原则：**直接编译当前 feature 的 `controller.rs`，不维护第二套 admission 算法**。
仅在控制器外围模拟执行时间、队列、WAL 批处理、Apply 和后台 debt。

## 快速运行

在本测试分支的仓库根目录执行：

```sh
cargo run --offline --manifest-path tools/write-admission-sim/Cargo.toml --release -- \
  --config tools/write-admission-sim/configs/wal-bottleneck.json \
  --mode compare \
  --output tools/write-admission-sim/target/wal-bottleneck
```

输出 `report.html` 和 `report.json`。HTML 不加载任何网络资源。
`compare` 用同一有效配置依次跑 Off/Auto；`all` 增加 DryRun；也可只指定
`off`、`dryrun` 或 `auto`。重复使用同一输出目录会覆盖其中的这两个报告文件。
首次运行如果依赖尚未缓存，去掉 `--offline` 下载公开 Rust 依赖即可。

控制器默认取本工具所在仓库的
`src/storage/txn/write_admission/controller.rs`。修改 feature 控制器后重新运行
`cargo run` 会重新编译。也可以在**构建时**选择另一个 checkout：

```sh
CSE_SOURCE_ROOT=/absolute/path/to/feature-checkout \
  cargo run --offline --manifest-path tools/write-admission-sim/Cargo.toml -- \
  --config tools/write-admission-sim/configs/baseline.json
```

报告记录实际编入的源文件路径、控制器 SHA-256 和模拟模型 SHA-256，包含未提交源码修改。
使用与生产 crate 相同的 Rust 2018 edition。修改环境变量
后直接执行旧二进制不会改变控制器，必须重新构建。不修改源 checkout，不复制
控制器，不导入整个 TiKV Cargo workspace；工具有独立 lockfile。

## 实现边界

```text
定时开环 / 完成触发闭环
  → 生产 admission 状态机（Auto：公平排序 + 资源约束 + 自适应预算）
  → 模拟 per-tenant memtable flow-control（异步重试，不占 CPU worker）
  → Scheduler CPU FIFO / 固定 worker 数
  → 共享 WAL FIFO / 单 worker / 批处理 / 固定开销 + bytes ÷ capacity
  → Apply FIFO / 固定 worker 数
  → 释放 admission reservation、增加 memtable debt
  → 固定 response 延迟 → 客户端完成

memtable → 模拟 flush → L0 debt → 模拟 compaction
       WAL / Apply age + busy、LSM occupancy → 100 ms 控制器采样
```

| 内容 | 保真范围 |
| --- | --- |
| 成本 α/β、VT 排序、活跃租户生命周期、token/debt、Bootstrap/Open/Regulated、准入 deadline、pending/inflight 约束、恢复 | 原样运行生产 `Controller`，原控制器单测也一起编译执行 |
| Off/DryRun | 按生产 wrapper 语义绕过排队；DryRun 仅记录通过的成本，不限流，不维护影子队列 |
| WAL 压力分类 | 调用生产 `wal_health`；20 ms age 与 busy 门槛由生产代码决定 |
| WAL/Apply 观测生产者 | **模拟实现** oldest outstanding age、completed peak 和 busy 时间并集；不运行实际 `WorkTracker` 的锁/时钟/线程路径 |
| Apply 与 LSM 分类 | 对齐本分支 sampler：Apply age ≥100 ms，LSM ratio ≥1；不是直接编译 `Sampler`，生产 sampler 改动需同步审查这里 |
| 引擎、Raft、CPU、IO | 全部是服务模型；无真实 Raft quorum、Region 调度、latch 冲突、线程竞争、磁盘、压缩或对象存储 |

因此，这个程序适合验证状态机、反馈响应、饥饿/过度降速、历史成本起点、
恢复和模型下的等待迁移。**不能证明真实 TiKV 多租户 isolation，不能用于
SKU 容量、物理 IO 或 α/β 的最终标定，也不能把模拟 P99 称为 SQL/TiKV 实测 P99。**
`yatp-sim` 运行真实 YATP worker，能测运行时开销；本工具不测这些开销。

## 两类压力实验

### 1. 执行模型自然产生压力：闭环实验

| 配置 | 实验目的 |
| --- | --- |
| `baseline.json` | 无注入的 noisy/small 对照；仍可能由负载自然产生拥塞，不能把“无注入”解释为“无压力” |
| `wal-bottleneck.json` | 8–14 s 把 WAL capacity 降为 2%，保留其他服务能力 |
| `apply-bottleneck.json` | 8–14 s 把 Apply 服务时间放大 200 倍 |
| `lsm-pressure.json` | 8–14 s 把 compaction capacity 降为 1%；较低 L0 soft limit 用于观察积压、LSM 慢采样、恢复 |
| `batching-only.json` | 单租户，50 ms 主动 WAL 批处理等待；检查原始 age 上升但不误报真实 WAL 拥塞 |

服务耗时在一次服务**开始时**取配置，已开始的 WAL batch/Apply 不在故障边界
被抢占或重新计时；新任务使用恢复后的能力。后台 fluid debt 在故障边界切换
速率。队列积压不会随故障移除而消失。

WAL batch 合并队头请求直到 byte cap，单个超大请求可独占一个 batch。
每轮取 batch 前可等待 `wal_batch_pause_us`；age 仅扣除与最近一次实际主动等待
的重叠时间，跨轮等待仍计入。此批处理策略只是显式假设，不等价于 rfstore 的
完整实际合批算法。Apply 由 WAL 完成后开始观测；未建模 Raft commit 等待。

后台 debt 是无写放大的 fluid 模型：有 memtable 时按总 flush capacity 排空，
不同租户按现有 memtable 字节比例分配；flush 字节进入 L0，随后由 compaction
排空。LSM ratio = max(总 memtable/soft, L0/soft)。per-tenant flow-control 门槛
独立于 store soft limit，可用于构造“租户开始 flow-control，但 store ratio <1”
的场景。它**不是**实际 RegionLimiter，未模拟逐 Region L0、ChangeSet 与缓存。

### 2. 直接注入反馈：控制器契约测试

`feedback-script.json` 包含 WAL、Apply、LSM 组合压力，WAL 冻结和内存压力。
通过配置数组指定半开区间：

```json
{
  "pressure_overrides": [
    {"domain":"wal", "signal":"pressured", "start_ms":6000, "end_ms":8000},
    {"domain":"apply", "signal":"unknown", "start_ms":9000, "end_ms":9500},
    {"domain":"memory", "signal":"pressured", "start_ms":12000, "end_ms":12500}
  ]
}
```

- `domain`：`wal`、`apply`、`lsm`、`memory`。
- `signal`：`healthy`、`hold`、`pressured`、`unknown`、`freeze`。
  Memory 仅支持 healthy/pressured，直接设置生产内存保护 gate。
- 同一 domain 的区间不得重叠；不同 domain 可同时注入。
- WAL/Apply 的 override 在下一次 100 ms 采样生效。LSM override 仅在独立
  `lsm_sample_ms` 周期发布时生效，不伪造每 100 ms 一个新 LSM epoch。
- `freeze` 保留原 generation/采样时间，让生产控制器自己判定信号过期。
  WAL/Apply 过期门槛为 500 ms，LSM 为 30 s；恢复后再发布新 epoch。
- 无 override 时，反馈重新由执行模型产生；不是强制恢复 Healthy。
- Memory 压力阻止新 grant，但已准入的执行和完成继续推进。
- 直接注入不改变对应模块的服务能力，可能与观测 age/ratio 不一致。
  **这类实验的 P99 不能解释成真实故障下的收益。**

Scheduler 的并发和耗时可调、排队可观测，但当前 feature 没有独立 Scheduler
压力域，所以本程序不会把它自行接进控制反馈。要评估新增压力域，必须先明确
修改生产控制器／采样器，而不是仅修改模拟器得到乐观结果。

## 配置与负载语义

JSON 使用 `src/config.rs` 中的默认值，未知字段报错；报告保存完整有效配置。
改变 JSON 即可调整服务能力、请求规模、α/β、内存预算、并发和压力时间线。
嵌套 `pipeline`/`fault` 对象可只提供需要覆盖的字段；`tenants` 数组整体替换。

| 顶层参数 | 默认 / 含义 |
| --- | --- |
| `duration_ms` / `drain_ms` | 25000 / 30000；生成结束后最多再等 30 s 完成在途请求 |
| `cooldown_ms` | 10000；请求 drain 后继续观察后台 debt 和反馈恢复，但不超过 `duration_ms + drain_ms` 的总时限 |
| `warmup_ms` | 3000；独立报告初始阶段，包含生产 Auto 的 Bootstrap；不跳过其逻辑 |
| `report_interval_ms` | 100；报告粒度，不改变生产控制器 100 ms 采样周期 |
| `lsm_sample_ms` | 10000；LSM 的独立采样周期，epoch/原始时间会保留 |
| `max_wait_ms` | 3000；Auto 准入 deadline，不是已准入操作超时 |
| `key_cost` / `request_cost` | 取当前编译的 `CostModel::default()`；本分支 588 / 26773 |
| `inflight_count` / `inflight_bytes` | 256 / 256 MiB；模拟器传给原控制器的约束，不代表自动读取节点配置 |
| `pending_bytes` / `tenant_pending_bytes` | 256 / 128 MiB；原控制器会另加 entry overhead |
| `max_events` | 5,000,000；超限报错，不产生伪成功结果 |

`pipeline` 各字段及默认值见 `src/config.rs`：`*_us` 为虚拟微秒，
`*_bytes_per_sec` 为模型字节率，`*_soft_bytes` 为 debt 门槛。
`fault` 默认区间 8–14 s，各 factor 默认 1；capacity factor 越小越慢，
Apply time factor 越大越慢。将系数改动与服务模型分开：**估算 cost 不是实际
服务量**，改变 α/β 不会自动改变模拟 CPU/IO 开销。

每个 tenant 的 `qps` 非 null 为开环，null 为闭环。tenant ID 必须唯一。
本版本一个 tenant 一个请求类别；每个请求代表一个 scheduler command，
不是一个 SQL batch。默认 noisy 为 400 keys/400 KiB 命令、并发 32，
5–15 s；small 为 1 key/128 B、300 QPS、并发 32，0–25 s。
**这些默认值不是对 Cursor 的 SQL batch=4000 场景的精确还原。**

- 开环 arrival(n) = start + floor(n × 1,000,000 / qps) 微秒，结束时刻不包含。
  并发耗尽时记 `suppressed`，不会积累一个隐藏的客户端等待队列。
- 闭环保持指定 outstanding 数；完成后立即补发，准入拒绝后 1 ms 重试。
  Off/Auto 负载生成规则相同，但闭环实际发送序列随服务反馈改变，这是预期行为。
- Auto reservation 在模拟 Apply 完成时释放；额外 response 时间仍占用客户端
  outstanding，但不占 controller inflight。
- 在途命令不主动取消。drain 到期仍未完成的命令保留 `unfinished`，
  `fully_drained=false`；不会悄悄丢弃后宣称完成。请求 drain 后继续采样
  `cooldown_ms`，可观察 LSM 慢采样后的恢复。请求 drain 不代表 LSM debt
  已排空，报告另外保存最终 memtable/L0 字节、drain 时间和 cooldown 是否完成。
- 事件同刻按插入次序处理，每个事件后驱动控制器；独立 wake 使用原
  `next_wakeup()`。这是确定性的调度假设，不模拟生产线程间 race。

## 如何读报告

- `counts` 给出 offered/submitted/suppressed/admitted/completed/rejected/
  unfinished 与估算 grant cost，不能只看成功请求 P99。
- `phases` 按 warmup、租户起止、故障和反馈注入边界拆分。`windows` 是固定时间窗。
  **均按完成时间归窗**：前一阶段提交、后一阶段完成的任务会带入后者。
  窗口 completed QPS 不是 offered QPS；drain 完成计入全局 counts，但不混入
  生成阶段的窗口。无完成样本的延迟为 null/N/A，不是零。
- 延迟为虚拟 offer→response；分别记录 admission、flow-control、scheduler
  queue、WAL queue+service、Apply queue+service。各阶段 P99 **不可相加**。
- `pressure` 保存完整采样序列，包括 raw/adjusted WAL age、busy、live/sampled
  LSM ratio、source generation/age、原始 source health、队列、内存 gate。
  `source_health` 尚未做控制器 freshness 判断，冻结后即使原始状态 Healthy，
  控制器也可能因过期进入 Bootstrap。
- `transitions` 保存每次 state/rate 变化、原因、前后 budget、近期实际成功
  准入成本率和 tokens；不要用两个 Open 快照否认中间发生过调节。
- `slow_requests` 保存最慢的最多 40 个完成请求的各阶段时间戳。
- 报告全部来自模拟器本身，不通过 Prometheus label 匹配或 missing→0 兜底。

推荐流程：先用隔离场景验证每个压力域和恢复，再固定配置比较 Off/DryRun/Auto；
随后围绕实际集群观测的服务时间、请求分布、在途量、压力时间线约束模型。
只把对多组合理模型都稳健的改动送回真实集群验证，避免把模型调成预期答案。

## 开发检查

```sh
make -C tools/write-admission-sim test
make -C tools/write-admission-sim format
make -C tools/write-admission-sim clippy
```

`format` 检查格式；需要格式化时执行
`cargo fmt --manifest-path tools/write-admission-sim/Cargo.toml`。
`clippy` 对本独立 crate 的所有 target 启用 `-D warnings`。
不需要构建整个 TiKV workspace。测试包括编入的生产控制器原单测和模拟器
压力/恢复、确定性、Off/DryRun 一致性、批处理扣除、计数守恒等契约测试。
