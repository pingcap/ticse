# Restore Throughput Limiter（限速器）方案架构审查与问题清单

面向分支：`cp-4038-to-dedicated`（落地 PR #4038：native_br restore throughput limit）。

本文目标：
- 复述当前方案的端到端设计，明确“限什么、在哪里限、依赖什么、失败如何降级”。
- 以严格架构评审视角审查：正确性、可运维性、可扩展性、性能与规模、兼容性、可观测性、失败模式。
- 给出按优先级排序的问题清单与可落地的改进建议（含需要你确认的决策点）。

---

## 1. 背景与目标（为什么要限速）

Keyspace restore 的关键阶段是对大量 region/shard 发送 `/restore-shard` 请求，触发 store 从对象存储加载 SST/Blob/Columnar 等文件，并落盘、更新元数据、通过 raft 复制到 voters。

在无约束情况下，restore 容易在短时间内形成：
- 对象存储出口（或 VPC 带宽）突刺；
- store 的网络/磁盘/CPU 突刺（并发下载 + 解密/解压 + 校验 + 落盘）；
- raft log/replication 压力（每个 shard restore 本质是 raft 命令传播到 voters 并 apply）。

本次引入的 ThroughputLimiter 的目标是：
- 在 restore 的“快路径”（restore snapshots 阶段）对整体吞吐做上限约束；
- 在重复 restore / 重试等场景下，尽量避免“对已存在文件重复计量”导致过度限速；
- 输出可观测性（pending / restored）支撑 CLI/线上排障。

---

## 2. 当前方案概览（它现在是怎么工作的）

### 2.1 调用链（从入口到限速点）

入口注入有两条：

1) CLI：`cse-ctl restore keyspace`
- 通过 `--max-throughput`（默认 `500MiB`）决定是否创建 limiter（`0` 表示不创建）。
- 通过 `--calibrate-restore-size-threshold`（可选）决定是否启用“向 TiKV 校准”。
- 生成 `Option<Arc<ThroughputLimiter>>` 传入 `native_br::restore_keyspace_with_cfg(..., limiter)`。

2) cloud worker：
- `NativeBrConfig` 增加 `restore_rate_limit: native_br::limiter::RateLimitConfig`。
- `restore_rate_limit.enable=true` 时创建 limiter，挂到 restore context。

限速点：
- `native_br::restore_keyspace::request_restore_snapshot(...)` 在每次向 leader store 发 `/restore-shard` 前，按“估算的恢复数据量（bytes）”执行 token-bucket 等待：`limiter.consume_restore_size(estimated_restore_size).await`。

并发控制叠加：
- dedicated 原有 semaphore 限制 in-flight restore 请求数：`Semaphore::new(concurrency_factor * store_count)`。
- 现方案是在 semaphore 约束内，再叠加 ThroughputLimiter（吞吐约束）。

### 2.2 ThroughputLimiter 的职责边界

当前 ThroughputLimiter 的职责是“在 client/orchestrator 一侧限制 restore-shard 请求的发起速率”，并不直接控制 store 端的数据拉取速率。

含义是：
- 它限制的是“restore 操作被提交到 raft 的速度（按估算 bytes 折算）”；
- store 端真正的数据拉取/落盘发生在收到并 apply raft log 之后，存在一定的异步性与延迟；
- 因此它更像是“全局节流阀（regulator）”，不保证瞬时带宽严格不超过某个值，但会把长期平均压在阈值下（取决于 `async_speed_limit` 的 limiter 语义）。

### 2.3 数据量估算（estimate_snapshot_size_locally）

估算输入来自 `ChangeSet.restore_shard`（本质是 `ShardMeta.to_change_set()` 的 snapshot），内部携带文件元信息列表。

当前估算逻辑：
- L0：用 protobuf 的 `L0Create.size`（文件 size）。
- Table：用 `TableCreate.meta_offset` 推断文件大小（乘一个经验系数）。
- Blob：用 `BlobCreate.meta_offset` 作为粗略大小（TODO：更准确）。
- **注意：目前没有把 Columnar / VectorIndex 等其他文件类型纳入估算。**

然后在发起请求前：
- 计算 region 中 voter 的个数 `replicas`；
- `estimated_restore_size = snapshot_size.estimated_size * replicas`；
- 将该值作为 limiter 的 token 消耗单位（bytes）。

### 2.4 “校准”机制（calibrate_restore_size_from_tikv）

当“总估算量 >= 阈值”时，会尝试校准：
- client 向每个 voter store 的 status server 调用：
  - `/kvengine/files_with_type?filter=sst`
- store 返回：该 store 当前已存在的 `sst` file ids 集合（全量列表）。
- client 对比 snapshot 的文件列表，剔除“在 store 上已存在的 sst id”，只对缺失的文件按 size 求和。
- 对所有 stores 的缺失文件 size 做求和，得到“校准后的 restore bytes”（近似于“真正需要拉取/落盘的数据量”）。

测试环境通过 cloud_server status server 增加了 `/kvengine/files_with_type` 路由支持。

---

## 3. 架构评审（详细观点与依据）

### 3.1 正确性：我们到底在限制什么？

**关键事实：`/restore-shard` 是 leader 接收、通过 raft 命令复制到 voters，并在各 store apply 的流程。**

证据链（简述）：
- status server `/restore-shard` 把请求转换成 `CasualMessage::RestoreShard` 发给 raft router。
- peer_fsm 只允许 leader propose（`!is_leader` 直接 NotLeader），并把 change set 作为 custom request propose 到 raft。
- applier 在 apply change set 时执行 `ctx.engine.apply_change_set(&cs)`，这会在各 voter 节点 apply（即各 voter 可能都要下载/落盘对应文件）。

因此，“乘 replicas”这一选择在大方向上是自洽的：它意图限制的是集群总 IO（按每个 voter 都需 restore 的假设）。

但仍需明确两个“约束含义”：
- 该 limiter 约束的是“发起 restore 的节奏”（按估算 bytes），不是 store 的真实瞬时带宽。
- 真实 IO 取决于 store apply 的异步执行、对象存储的并发、raft replication 的延迟；因此 limiter 输出/指标是“估算口径”，不是精确的“已实际传输字节数”。

这并不是坏事，但需要把这一语义写进文档和指标解读，否则很容易误用（例如拿 `restored_data_size` 当作真实对象存储流量）。

### 3.2 估算覆盖面不完整：Columnar / VectorIndex 未被计量

`ShardMeta.to_change_set()` 会把 `FileType::Columnar` 写入 `snapshot.columnar_creates`，并把 `vector_indexes` 写入 snapshot。

当前 `estimate_snapshot_size_locally` 只统计：
- l0_creates / table_creates / blob_creates

带来的风险：
- 如果 restore 包含 Columnar 文件（或未来更多类型），限速器会显著低估 restore bytes，导致“限速器看似开启但实际不限速/限不住”。
- 这类问题通常是线上才出现（因为测试数据可能没有 columnar）。

建议：
- 至少把 `columnar_creates` 的 size 纳入估算（可用 `meta_offset` 类似 table 的方式，或先保守按 `meta_offset`）。
- 把 `vector_indexes` 的相关文件大小纳入（如果 snapshot 里能得到足够信息；否则先保守估算或显式标注“不计量”并在启用时告警）。

### 3.3 校准触发条件的 replicas 口径不一致（阈值判断 vs 实际计量）

当前实现中，“是否需要校准”的判断是在 `restore_snapshots` 阶段一次性做的：
- 先把所有 snapshot 的 `estimated_size` 求和得到 `total_snapshot_size`；
- 再乘一个固定常量 `REPLICAS`（目前为 3）与阈值对比，得到 `need_calibrate`；
- 然后把同一个 `need_calibrate` 传给每个 snapshot 的请求逻辑。

但实际发请求时，`estimated_restore_size` 是按“当前 region 的 voter 个数”计算（来自 PD 返回的 region peers）。

这会导致两个问题：
- 当 region 的 voter 数并非固定 3（例如未来支持 5 replicas、或 joint consensus/异常拓扑），`need_calibrate` 可能被错误地开启/关闭；
- 即使绝大多数 region 是 3 replicas，只要存在少量偏差，校准的“是否开启”就不再是严格意义上的阈值控制，而是近似控制。

建议：
- 如果长期假设 dedicated 始终是 3 replicas：至少把这一前提写进注释与文档，避免未来扩展踩坑。
- 如果希望支持变动 replicas：把 `need_calibrate` 的判断延迟到 per-snapshot（按该 snapshot 对应 region 的 voter 数决定），或在聚合时按 region 实际 replicas 加权。

### 3.3 估算字段兼容性：`meta_offset == 0` 会导致“静默失效”

table/blob size 依赖 `meta_offset` 推断。如果旧备份、旧版本、或某些路径没有填充 `meta_offset`：
- 估算可能接近 0；
- limiter 仍会被创建，但 `consume(0)` 不等待；
- 指标与 CLI 进度会出现“瞬间完成/吞吐极高”等误导性现象。

这种“静默失效”是架构上最危险的一类问题：系统表面正常，但约束失效且难以排查。

建议最少做到：
- `meta_offset==0` 时做显式处理（告警 + 保守估算/降级策略）。
- 文档明确说明：限速是“best-effort based on estimate”，并列出估算依赖字段。

### 3.4 校准机制的关键扩展性问题：API 返回“全量 sst id 列表”会爆炸

`/kvengine/files_with_type?filter=sst` 当前返回的是“该 store 上所有 shard 的所有 local sst 文件 id 集合”。

这在规模化场景下存在显著风险：
- 返回体可能非常大（sst 文件数随运行时间/负载增长），请求/响应会占用大量 CPU、内存、网络带宽；
- client 需要把整个集合反序列化成 `HashSet<u64>`；
- 即便 client cache TTL=5min，也仍然会在每次 restore job（或每次 TTL 过期）触发一次“全量枚举”。

本质上，这个接口不是“point query”，而是“inventory dump”，其复杂度与 store 规模强相关，难以长期作为在线校准手段。

更合理的接口形态（长期方向）：
- 由 client 传入“待检查 file ids 列表”，store 返回“存在/不存在”的子集（O(#ids) 而非 O(#all_files)）。
- 或提供 bloom filter/摘要（低带宽）并允许一定误差。
- 或在 restore-shard 响应/回调里回传“实际拉取/跳过”字节数（最贴近真实）。

补充：当前校准也只覆盖 `sst`。
- 对于 blob/columnar/vector index 等类型，即便它们已存在于 store，本机制也无法剔除，从而在“重复 restore”场景仍可能过度计量/过度限速。
- 这不是正确性 bug（更保守），但会削弱“校准”的收益，需要在文档里明确，并作为后续迭代方向。

### 3.5 校准失败的失败模式：可能导致“高频打 store + 高噪声日志”

当前 `StoreFiles::refresh()` 的缓存更新时间只在成功时更新。

如果 store 不支持该 API、或返回 404/500、或网络不可达：
- refresh 返回 Err；
- update_time 不更新；
- 后续每次校准都会再次触发对该 store 的请求；
- 一个大 restore job 中可能产生“每个 snapshot * 每个 store”的额外请求风暴。

虽然 restore 主流程会在校准失败时回退到本地估算继续跑（可用性不挂），但性能与噪声会明显抖动，且难以从外部定位（用户只会看到 restore 慢/日志刷屏）。

建议：
- 引入“负缓存/退避”：失败也更新 `update_time`（或者单独维护 `last_fail_time`），在 TTL 内不重复尝试；
- 或对明确的“不支持/404”进行“永久降级”（直到进程重启或配置变化）。

### 3.6 refresh 的并发一致性：TTL 到期时存在“羊群效应”

refresh 逻辑目前是：
- 先检查 TTL；
- 再获取 write lock；
- 在 write lock 内执行网络请求。

问题：多个并发请求在 TTL 过期的同一时刻都会通过 TTL check，然后排队拿 write lock，最终导致短时间内连续发出多次重复的 refresh 请求。

建议：
- 在获取锁后再次检查 TTL，或用 CAS/状态机确保同一时刻只有一个 refresh 在 flight。
- 或将 refresh 变成单飞（singleflight）模式。

### 3.7 limiter 的“退款（unconsume）语义”不一致，可能导致异常场景显著变慢

`request_restore_snapshot` 在部分错误路径上会调用 `limiter.unconsume(estimated_restore_size)`，但在某些“提前 return”的错误上不会退款（例如 epoch_not_match / disk_full）。

这带来的影响取决于你对“失败是否应计入吞吐预算”的架构选择：
- 如果吞吐预算代表“真实数据传输/落盘”，则这些错误应当退款，否则会把大量“未发生的数据传输”计入预算，导致 restore 额外变慢。
- 如果吞吐预算代表“系统总体压力（包括失败重试带来的额外开销）”，则不退款更保守，但需要明确一致的策略，并解释为什么某些错误退款、某些不退款。

目前的状态是“混合策略且缺少解释”，这会给未来维护带来不确定性。

建议：
- 明确列出错误分类与退款策略：
  - 明确不会产生大量 IO 的错误（NotLeader、EpochNotMatch、RegionNotFound 等）建议退款；
  - 可能已经产生部分 IO 的错误（DiskFull 等）可以选择不退款或部分退款（但需要有依据）。
- 并将策略写进注释/文档，避免后续改动造成更混乱的语义。

### 3.8 配置设计的契约问题：CLI 默认值改变是重大行为变更

cloud worker 默认 `restore_rate_limit.enable=false`（默认不启用）。

但 CLI 侧 `--max-throughput` 默认值为 `500MiB`，等价于“默认启用限速”。

这属于“默认行为契约”的重大变化：
- dedicated 环境中，运维工具通常默认追求最短 RTO（默认全速），除非明确打开限速；
- 反过来，在多租户环境，默认限速更安全。

建议把它升级为显式决策：
- 明确 dedicated 的默认应当是 `0`（不启用）还是 `500MiB`（启用）；
- 如果选择默认启用，需要在 CLI 输出中显著提示，并记录在 release note/变更说明。

此外，`RateLimitConfig.enable` 在不同入口的语义并不完全一致：
- cloud worker 以 `enable` 作为是否创建 limiter 的开关；
- CLI 则以 `--max-throughput > 0` 作为开关，并固定把 `enable` 设为 true。

建议：
- 统一开关语义（例如 CLI 也尊重 config.enable，或者移除 enable 改为 Option 配置），避免后续维护者误解。

### 3.9 可观测性口径：pending/restored 与真实吞吐并不等价

当前新增指标：
- `native_br_restore_pending_data_size`（gauge）：pending 的“估算 bytes”（包含等待 limiter 的时间）。
- `native_br_restored_data_size`（counter）：累计“估算/校准后的 bytes”（不是 store 实际 IO bytes）。
- `native_br_restored_kv_size`（counter）：从 store 返回的 `kv_size`（更像逻辑数据大小，不是文件传输量）。

它们的价值：
- 能回答“限速器工作没工作”（pending 是否积压、restored 是否平滑增长）。

但它们不能回答：
- “对象存储实际出/入流量是多少？”
- “store 实际落盘/下载耗时在哪里？”

建议（非必须，但会显著提升线上可运维性）：
- 增加 limiter wait time 的 histogram（每次 consume 的等待时长）。
- 增加校准调用次数/成功次数/失败次数、响应体大小等指标（否则校准相关抖动难定位）。
- 在 CLI 侧把“估算吞吐”与“真实进度”区分展示（至少文案区分）。

---

## 4. 问题清单（按优先级）

> 这里的 P0/P1/P2 是按“上线风险与排障成本”排序，不代表实现成本。

### P0：估算覆盖面不完整（未计量 Columnar/VectorIndex 等）
- 现象：启用限速后仍出现实际吞吐失控，尤其在含 columnar 的 keyspace restore 中。
- 根因：`estimate_snapshot_size_locally` 只统计 l0/table/blob。
- 影响：限速器不具备“全量覆盖”的正确性保证，属于功能性缺陷。
- 建议：补齐估算覆盖，至少对 `columnar_creates` 做估算；对 `vector_indexes` 做显式策略（计量/不计量+告警）。

### P0：`meta_offset==0` 导致限速器“静默失效”的兼容性风险
- 现象：开启限速但 restore 几乎不等待；指标/进度异常；线上无法解释。
- 根因：table/blob size 依赖 meta_offset 推算。
- 影响：限速器可能在“恢复旧备份/混合版本”场景失效。
- 建议：meta_offset==0 时显式告警并采用保守估算/降级策略；或在 restore 前做一次“估算有效性检测”，不满足则拒绝启用或提示风险。

### P0：CLI 默认开启限速是重大行为变更（需要明确决策）
- 现象：dedicated 用户未显式配置就变慢。
- 根因：CLI `--max-throughput` 默认 `500MiB`。
- 建议：把默认值作为产品/运维决策确认；若保留默认开启，务必在 CLI 输出/文档中显著提示。

### P1：校准失败可能触发请求风暴（缺少负缓存/退避）
- 现象：启用校准但集群不支持接口时，大 restore 期间对每个 snapshot 重复请求 store，造成额外压力和日志噪声。
- 根因：refresh 失败不更新时间戳，导致每次都重试。
- 建议：失败也更新 update_time（或单独维护失败退避）；对 404/认识到“不支持”做长期降级。

### P1：校准接口返回全量文件集合，规模化不友好
- 现象：store status server CPU/内存/带宽被 `/kvengine/files_with_type` 拉高；restore 校准阶段反而成为瓶颈。
- 根因：接口形态是 inventory dump。
- 建议：长期改为“批量存在性查询”或“摘要/bloom”；短期至少控制调用频率（TTL、阈值）并增加观测。

### P1：refresh 并发下的羊群效应（TTL 到期会重复请求）
- 影响：放大校准接口压力，尤其在 TTL 较小或高并发 restore 下。
- 建议：singleflight / double-check TTL / CAS 状态机。

### P2：limiter 退款策略不一致（错误路径）
- 影响：在 epoch_not_match 等频繁重试场景中可能显著变慢；语义不清晰增加维护风险。
- 建议：统一“哪些错误退款”的策略，并把策略写进注释/文档；必要时按错误类型区别处理。

### P2：可观测性不足（难定位“慢在 limiter 还是慢在 store”）
- 建议：补充 limiter wait time、校准调用统计等指标；并在日志中降低噪声（例如按 store 做 rate-limit log 或首次失败 log）。

---

## 5. 建议的演进路线（可落地的 next steps）

### 5.1 立即需要你确认的决策

1) dedicated 的 CLI 默认是否应限速？
- 选项 A：默认不限速（`--max-throughput` 默认 `0`，由用户显式开启）。
- 选项 B：默认限速（保留 `500MiB`），但需要明确写入文档与 CLI 提示。

2) 是否要求“新版本工具恢复旧版本备份”也能正确限速？
- 如果要求，则必须补 `meta_offset==0` 的兼容策略（否则会静默失效）。

3) restore 的主要保护目标是什么？
- 对象存储带宽预算？单 store 的磁盘 IO？全局集群压力？
- 目标不同，会影响“是否按 store 做 limiter / 是否乘 replicas / 是否对失败退款”等关键策略。

### 5.2 短期（P0/P1）推荐改动方向
- 补齐估算覆盖（Columnar/VectorIndex）。
- 校准失败负缓存，避免请求风暴。
- 单飞 refresh，避免 TTL 羊群。
- 明确/统一 CLI 默认与 enable 语义（CLI/worker 口径一致）。

### 5.3 中长期（结构性改进）
- 重新设计校准接口：从“全量枚举”转为“按需查询/摘要”，避免规模化瓶颈。
- 在 store side 输出更贴近真实的“restore 需要下载/跳过的 bytes”（例如在 restore_shard response 或新的 metrics 中），让 limiter 从“估算驱动”逐步走向“反馈闭环”。

---

## 6. 附：当前方案优点（值得保留）

- 模块边界清晰：limiter 位于 `native_br`，通过 `Option<Arc<...>>` 注入，易于灰度与回滚。
- 与 dedicated 的并发控制能叠加：semaphore 控并发、limiter 控吞吐，两种约束互补。
- 校准失败自动降级：不影响 restore 可用性（但需要修正失败模式的性能风险）。
