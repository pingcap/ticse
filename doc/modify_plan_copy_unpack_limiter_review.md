# 对 `Modify-Plan.md`（Copy/Unpack 限速器）实现计划的架构审查

本文只评议 `Modify-Plan.md` 的“计划/方案本身”，不评议已经实现或其他 PR 的代码落地。

---

## 1. 我对计划目标的理解

计划意图是在两个流程里给“文件复制/搬运”加一个吞吐限速：
- **CopyPacked**（cloud_worker 的 Copy API）：把 packed backup 的 content files 复制到目标 prefix；
- **Unpack**（cse-ctl unpack-backup）：把 packed backup 的 content files 复制到当前集群 DFS，并对非 blob 文件做 file id remap。

限速的对象是 `S3Fs::raw_copy_object(...)` 调用的发起节奏（你在计划中称为“限制 raw_copy_object 的速率”）。

---

## 2. 总体评价（方向对，但计划存在关键设计漏洞）

### 优点
- **边界清晰**：只对 Copy/Unpack 路径加限速，不引入 PD 校准等复杂度，避免“为了限速引入更多网络依赖”。
- **输入可控**：大小信息主要来自 packed backup 自带的 `ChangeSet.snapshot` 元数据；对缺失类型给默认值，工程上可落地。
- **兼容性思路正确**：默认 `0` 表示不限速，对既有调用路径风险较小（前提是入口默认值确实是 0）。

### 必须修正的 P0 问题（否则方案很可能达不到预期，甚至变慢/突刺）
**P0-1：`raw_copy_object` 在当前实现里是“服务端拷贝”，并不消耗客户端带宽**

在本仓库实现中，`components/kvengine/src/dfs/s3.rs` 的 `raw_copy_object` 是：
- 发一个 `PUT`，带 `x-amz-copy-source` header；
- 客户端不上传对象数据，也不下载源对象数据；
- 语义更接近“对象存储内部 copy”。

因此，“限速适用场景：某些云厂商 copy_object 会占用本地带宽”的背景描述**与当前代码路径并不一致**。

这不意味着限速没价值，但你要重新明确**你在限制的到底是什么**：
- 若目标是“限制本机带宽”，当前 `raw_copy_object` 不能保证（因为本机理论上不走 data path）。
- 若目标是“限制对象存储 copy 负载 / 降低 429 / 限制 copy request 的规模效应”，则需要把文档与验收指标改成这个口径。

**P0-2：计划中的 limiter 放置点有严重的并发/流水线问题（会把限速变成‘先等完再一起发’，并造成请求突刺）**

你计划在循环里 **先** `limiter.consume(file_size).await`，**再** `futures.push(async move { raw_copy_object... })`。

但 `FuturesUnordered` 里的 future **只有在 `FuturesUnordered` 被 poll（如 `try_next().await`/`try_for_each`）时才会真正开始执行**。

这会导致一个非常反直觉的结果：
- 你在“生产阶段”await limiter，**但 copy future 并没有真正开始跑**；
- 前 `max_conc` 个任务很可能要等到你第一次 `try_next().await` 或 for_each drain 才会一起启动；
- 于是 limiter 的效果变成：**先为一批文件累计等待时间**，然后**批量并发启动 copy** → 既“变慢”，又可能在启动瞬间造成突刺（并不等价于“平滑限速”）。

这在 `CopyPackedRun::copy_ssts` 和 `UnpackRun::move_files` 两处都会发生。

结论：如果不调整 limiter 的调用位置/驱动方式，当前计划很可能得不到“按字节节流”的效果。

---

## 3. 计划中的其他问题与缺口（建议补齐）

### 3.1 文件类型覆盖不完整（size map 与默认策略）

计划的 `build_file_size_map` 只覆盖：
- L0 / Table / Blob / Columnar

但 `content_file_refs` 里实际还可能包含（至少在 key 命名上已存在）：
- `TxnChunk`（txn/*.txn）
- `Schema`（schema/*.schema）
- `VectorIndex`（vec/*.vec）
- `EncryptionDict`（encryption/*.dict）

其中 `VectorIndex/EncryptionDict` 计划没有提到；它们会落到默认值路径，可能造成明显偏差。

建议在计划里明确：
- **哪些 file type 会出现**（以 `FileType` 枚举为准，而不是只看 ChangeSet 的 create 列表）；
- **每种类型的 size 获取策略**（来自 snapshot 元数据 / 默认值 / 可选 HEAD）。

### 3.2 默认值策略需要更“保守且可解释”

你给了：
- Schema 默认 1MB；
- TxnChunk 默认 16MB（并在代码片段里把“除了 Schema 以外都默认 16MB”）。

风险点：
- 如果 TxnChunk 实际远大于 16MB，你的 limiter 会系统性低估，从而失去限速意义；
- 如果目标是“防止 copy 过快冲击对象存储”，**高估比低估安全**。

建议：
- 把默认值定义成“保守上界”（例如对 TxnChunk 用 64MB/128MB 级别的保守值，或按 config 估一个上界）；
- 或者当 limiter 启用时，对“无法从元数据推导大小”的类型做一次性 HEAD（只对 unknown 类型做，不必全量）。

### 3.3 单位与接口命名不一致（MB vs MiB）

计划中的参数名是 `max_throughput_mb`，但换算用的是 `mb * 1024 * 1024`，这实际上是 **MiB/s**。

建议二选一：
- 参数/文档用 `MiB`（例如 `max_throughput_mib`），严格一致；
- 或保持 `MB` 但按 1e6 换算（不建议，仓库里多数用 ReadableSize 的 1024 体系）。

### 3.4 复用与一致性：复制了一份 table size multiplier

你在计划里把 `TABLE_SIZE_MULTIPLIER=1.022` 又拷贝了一份。

风险：未来某处修正 multiplier，Copy/Unpack 与 restore 的估算口径会发散。

建议：
- 将“从 meta_offset 推导估算大小”的逻辑抽成一个公共函数/常量（比如放到 `native_br::limiter` 或一个新的 `size_estimator` 模块），Copy/Unpack 和 restore 共用。

### 3.5 观测与验收标准不明确（测试计划需要更可操作）

你写的验收方式是“监控 S3 请求速率/看 copy 完成时间”，这在服务端 copy 语义下并不可靠：
- request rate ≠ bytes/s；
- copy 完成时间受对象存储内部实现、并发、重试影响很大，容易 flaky。

建议在计划里明确可验证的指标：
- 以“计划估算的 total_bytes”为基准，验收 `elapsed >= total_bytes / limit`（允许一定误差）；
- 或增加一个内部观测指标（例如 limiter wait time histogram，或每秒发起的 estimated bytes），让测试能对“限速是否生效”给出确定性判断。

---

## 4. 我建议的修正版实现思路（替换 P0-2 的漏洞）

核心原则：**把 `consume()` 放到“真正执行 copy 的 future 内部”，并保证 limiter 在并发任务间共享。**

这样即便 futures 同时启动，它们也会在 limiter 上排队，从而实现真正的速率整形。

一个可落地的结构（伪代码）：

1) 共享 limiter（`Limiter` 需可 Clone/Arc）；
2) `FuturesUnordered` 负责收集任务；
3) 每个任务内部顺序：
   - `limiter.consume(size).await`（限速排队）
   - `raw_copy_object(...).await`（真正发请求）

并发控制建议独立于 limiter：
- 仍保留 `max_conc`（建议改为 `>=` 判断并解释为什么是 128）；
- 但让“等待 limiter”不要占用并发 slot（可用 semaphore：拿到 token 后再 acquire permit）。

这样你得到的是：
- limiter 控制速率（bytes/s 的调度上限）；
- semaphore 控制并发（in-flight request 上限）；
- 两者语义清晰且互相独立。

---

## 5. 需要你在计划中补充确认的架构决策

1) **限速目标到底是什么？**
- 保护本机带宽？保护对象存储？减少 429？控制 copy job 的“对外部系统影响”？
- 不同目标决定你更应该做 bytes limiter 还是 request limiter，是否需要 metrics，以及默认值策略。

2) **是否要求跨 provider 行为一致？**
- 如果某些 provider 的 copy 真的是“客户端搬运”（但当前实现是 header-only），那需要确认是否存在另一路实现/后端（否则计划前提不成立）。

3) **默认值策略的安全边界**
- Unknown 类型大小是“尽量准”还是“宁可保守慢”？
- 这影响你是否应当引入 HEAD 校准或更大的默认值。

---

## 6. 对 `Modify-Plan.md` 的建议改动清单（你可以直接按此更新计划）

**必须改（P0）**
- 修正文档背景：明确 `raw_copy_object` 当前语义是服务端 copy，限速目的应改为“限制 copy 操作负载/节奏”，而不是“本地带宽”。
- 调整 limiter 放置点：`consume()` 必须位于实际执行 copy 的 future 内部（或用 tokio::spawn + semaphore），避免“先等完再一起发”的漏洞。

**强烈建议（P1）**
- 补齐 file type 覆盖：至少把 `VectorIndex/EncryptionDict` 纳入“默认策略表”。
- 明确单位：MB vs MiB。
- 提供可验证的验收口径：用 total_estimated_bytes 推导最短耗时，并对误差给出合理范围；或增加内部指标。

**可选优化（P2）**
- 抽公共估算逻辑，避免 multiplier 口径分裂。
- 增加 limiter wait time 观测/日志，便于线上排障（尤其当用户投诉 copy/unpack 变慢时）。

