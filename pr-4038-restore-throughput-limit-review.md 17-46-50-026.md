# PR #4038（native_br: Restore throughput limit）代码变动详解（用于 Review / dedicated cp）

> 分支：`cp-4038-to-dedicated`  
> 目标：把 PR #4038（源提交 `65da984f9`）在 `dedicated` 上落地（落地提交 `c3e2d7ebc`），并避免回归 `dedicated` 独有能力（尤其是 `cse-ctl restore keyspace --packed`）。

---

## 1. 术语：什么是 ChangeSet？

这里的 **ChangeSet** 指 `kvenginepb` 的 `enginepb::ChangeSet`（定义见 `components/kvenginepb/src/changeset.proto:19`）。

- 它本质是“一个 shard 的一次元数据变更包（manifest edit）”：描述了这次操作对 shard 产生了哪些文件级变化与动作。
- 同一个结构会承载不同类型的操作（部分字段）：`flush`、`compaction`、`snapshot`、`split`、`ingest_files`、`destroy_range`、`truncate_ts`、`trim_over_bound`、以及本次改动重点的 `restore_shard` 等（见 `components/kvenginepb/src/changeset.proto:19`）。

### 1.1 在本次改动中，ChangeSet 的作用

本次 PR 的限流发生在 **restore snapshots** 这条链路里：restore 会对每个要恢复的 shard 生成一个 `ChangeSet`，其中 `restore_shard` 字段携带了 snapshot 所需的文件列表（L0/Table/Blob 等）。

- `components/native_br/src/restore_keyspace.rs` 中 `restore_snapshots(...)` 入参是 `Vec<pb::ChangeSet>`，每个元素代表一次 `/restore-shard` 请求要提交给 store 的“恢复指令包”。
- `ThroughputLimiter::estimate_snapshot_size_locally(cs)`（`components/native_br/src/limiter.rs`）直接读取 `cs.restore_shard` 中的 `l0Creates/tableCreates/blobCreates` 来估算“将要恢复的数据量”，据此做 token-bucket 限流。

换句话说：**ChangeSet 是“限流估算数据量”的载体**，限流逻辑是基于 ChangeSet 携带的 snapshot 文件元信息来进行的。

### 1.2 在一般写入路径（flush/compaction/split）中，ChangeSet 的作用

在 kvengine 的正常写入生命周期里，ChangeSet 也大量出现：

- flush：`Engine::flush_normal(...) -> Result<pb::ChangeSet>`（`components/kvengine/src/flush.rs`）会构造 `ChangeSet.flush`，记录新产生的 L0 文件（含 file id、key range、size 等）。
- compaction：`Engine::compact(...) -> Result<pb::ChangeSet>`（`components/kvengine/src/compaction.rs`）会构造 `ChangeSet.compaction/major_compaction`，记录新建表与删除表等。
- split：`Engine::split(...)`（`components/kvengine/src/split.rs`）使用 `ChangeSet.split` 描述分裂后的新 shard 元信息等。
- ingest/apply：引擎侧会把 ChangeSet 作为“可准备/可应用”的输入（例如 `Engine::ingest(...)` 在 `components/kvengine/src/engine.rs`），并据此加载/准备文件、更新 shard 元数据与状态。

可以把它理解成：**RocksDB 的 VersionEdit/MANIFEST 在这个工程里的等价物（但更通用，且跨模块通过 protobuf 传输）**。

---

## 2. 这次改动要解决什么问题？

restore keyspace 时会向 TiKV stores 发送大量 `/restore-shard` 请求，并触发 store 从对象存储加载 SST/Blob 等文件。若不受控，容易造成 restore 吞吐过高、对集群网络/IO 产生冲击。

本次 PR 引入“按估算恢复数据量的吞吐限流”：

- 通过预估每个 snapshot 的恢复数据量（bytes），在发送 restore 请求前消耗 token；
- 使整体 restore 过程的平均吞吐不超过配置的 `max_throughput`；
- 可选：当总量很大时，向 TiKV store 查询“已存在 SST 文件”，从而校准估算（避免重复恢复导致的过度计量/过度限流）。

---

## 3. 主要代码变更与调用链（从入口到限流点）

### 3.1 CLI：`cse-ctl restore keyspace`（`cmd/cse-ctl/src/restore.rs`）

- 新增参数（来自 #4038）：
  - `--max-throughput <ReadableSize>`：默认 `500MiB`，`0` 表示禁用限流。
  - `--calibrate-restore-size-threshold <ReadableSize>`：可选，超过阈值时启用“向 TiKV 校准”。
- dedicated 保留参数：
  - `--packed`：restore packed backup（dedicated 原有能力），本次 cp 特别保留避免回归。
- `create_limiter(...)` 生成 `Option<Arc<ThroughputLimiter>>`，并传入 `restore_keyspace_with_cfg(..., limiter)`。

Review 注意：

- CLI 默认 `max_throughput=500MiB` 意味着 **默认开启限流**（行为变化，需要确认是否符合 dedicated 的预期）。

### 3.2 cloud worker：native_br 配置注入（`components/cloud_worker/src/native_br.rs`）

- `NativeBrConfig` 新增 `restore_rate_limit: native_br::limiter::RateLimitConfig`。
- `NativeBrManager::new(...)` 在 `restore_rate_limit.enable` 时创建 limiter，并挂到 context 里供 restore 任务使用。

### 3.3 核心：restore snapshots 限流发生点（`components/native_br/src/restore_keyspace.rs`）

关键点：

- `restore_snapshots(...)` 处理 `Vec<pb::ChangeSet>`（每个 ChangeSet 对应一次 shard restore 请求）。
- 对每个 snapshot：
  1) 估算（或校准）本次恢复需要的 bytes；
  2) `limiter.consume_restore_size(estimated_bytes).await` 执行 token-bucket 等待；
  3) 再发 `/restore-shard` 请求。

并发控制（dedicated 原有）也保留：

- 通过 semaphore 控制同时 in-flight 的 restore 请求数（`store_count * restore_snapshot_concurrency_factor`）。
- 本次合并后的行为是：**semaphore（并发） + limiter（吞吐）叠加生效**。

---

## 4. ThroughputLimiter 与校准机制

### 4.1 ThroughputLimiter（`components/native_br/src/limiter.rs`）

- `RateLimitConfig`：
  - `max_throughput`：token-bucket 速率（bytes/s）
  - `calibrate_restore_size_threshold`：默认 `u64::MAX`（等同禁用校准）
  - `store_req_timeout` / `store_cache_ttl`：校准请求的超时与缓存 TTL
- `estimate_snapshot_size_locally(cs: &pb::ChangeSet)`：
  - 从 `cs.restore_shard` 汇总 `l0Creates/tableCreates/blobCreates` 估算单副本大小；
  - 再乘以 region 的 voter replicas 得到总恢复量估算；
  - 注意：`L0Create.size` 有 size 字段；table/blob 走 meta_offset 估算逻辑（见实现）。

### 4.2 TiKV 校准：StoresFiles（`components/native_br/src/tikv.rs`）

- 通过 store status server API：`/kvengine/files_with_type?filter=sst` 获取“当前 store 已存在的 SST file ids”。
- 对比 `snapshot_size.files`，只对“store 上不存在”的文件做 size 求和，作为校准后的 restore bytes。

测试环境支持该 API：`components/cloud_server/src/status_server/mod.rs` 新增 `/kvengine/files_with_type` 路由。

---

## 5. 指标与进度

新增指标见 `components/native_br/src/metrics.rs`：

- `native_br_restore_pending_data_size`（IntGauge）：当前 pending 的估算恢复数据量
- `native_br_restored_data_size`（IntCounter）：累计已恢复的估算数据量（按估算/校准值）
- `native_br_restored_kv_size`（IntCounter）：累计 store 返回的 kv bytes（不同维度）

并为上层进度展示预留接口：`ReportRestoreStepTrait::report_pending_restore_data_size(...)`。

---

## 6. 测试相关变动

- 新增 limiter 测试：`tests/cloud_engine/native_backup/limiter.rs`
- 随签名/能力变更适配：
  - `components/test_cloud_server/src/cluster.rs` 新增 `create_restore_limiter_randomly(...)`
  - `tests/random/test_all.rs` / `tests/random/test_native_br.rs` 补齐 limiter 传参
  - `tests/cloud_engine_failpoints/cases/test_native_br.rs` 等用例更新

---

## 7. CP 过程中做的“非简单复制粘贴”工作（Review 需要注意）

cherry-pick 到 `dedicated` 时存在冲突，做过手工合并/取舍（这些操作有些不会在最终 diff 中显式体现）：

- `cmd/cse-ctl/src/restore.rs`：原 PR 版本不包含 `dedicated` 的 `--packed` packed restore；本次手工合并保留 `--packed` 并同时接入 limiter 参数链路。
- `components/native_br/src/restore_keyspace.rs`：把 dedicated 的 semaphore 并发控制与 PR 的 throughput limiter 逻辑合并为“叠加约束”。
- `tests/random/test_all.rs`：去掉原 PR 中 `use_builtin_dfs` 相关分支（dedicated 不存在），改为按 dedicated 结构直接创建/传递 limiter。
- 冲突但最终保持 dedicated 现状（因此最终提交里不一定能看到差异）：
  - `cmd/cse-ctl/src/check_columnar.rs`：dedicated 已不使用该模块，冲突时保持删除。
  - `components/kvengine/src/limiter.rs`：解决冲突后保留 dedicated 的 tag-aware 版本（最终无净新增 diff）。

---

## 8. Review 清单（建议）

- 行为变更：CLI 默认 `--max-throughput=500MiB` 是否应该保持？是否需要改为默认 `0`（unlimited）？
- 校准 API：
  - 真实 TiKV 是否支持 `/kvengine/files_with_type`？不支持时的降级行为是否接受（倾向保守、更慢）。
- 估算准确性：table/blob 的 size 估算是否合理、是否会导致过度限流或限流不足。
- 指标语义：`restored_data_size`（估算）与 `restored_kv_size`（响应 kv bytes）是否被正确理解与使用。
- 并发与吞吐：semaphore 与 limiter 叠加是否符合 dedicated 线上期望。

