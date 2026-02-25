# IA（Tiered Storage）设计实现与源码阅读指南

> 面向对象：已经了解 `kvengine` 基础架构，希望系统掌握 IA（Infrequent Access）/分层存储在 TiKV Cloud Engine 中的设计、实现与读码路径。

## 1. 目标与边界

IA 的核心目标是：

- 在不改变远端 DFS（如 S3）作为真值源的前提下，降低本地磁盘/内存占用成本。
- 对“低频访问”文件提供可控缓存（内存 + 本地盘），并在命中时减少远端读延迟。
- 对读路径透明：上层 `File` 读取接口不需要感知文件是否在本地。

这是一个典型的 latency/cost tradeoff：

- 命中本地 segment：低延迟。
- 未命中：回源 DFS，延迟更高，但本地容量占用低。

非目标/当前限制：

- 自动回迁（IA -> Local）目前未实现（`IaAutoFile` 会告警并忽略）。
- auto IA 主要针对 SST（见 `prepare.rs` 的 `try_open_local_auto_ia_file` 断言）。

## 2. 全局架构：谁负责什么

### 2.1 模块分工

- `kvengine`：IA 核心能力。
  - `IaManager`：segment 缓存、回源、并发、动态容量。
  - `IaFile`：文件类型感知的 segment 边界与读路径封装。
  - `IaAutoFile`：基于 `StorageClassSpec` 的自动迁移（当前仅 local->IA）。
  - `IaGcRunner`：IA 本地目录 GC（meta/segment/tmp）。
- `rfstore`：控制平面与 store 侧本地文件 GC。
  - schema worker 决定 shard 的 storage class，并触发 `STORAGE_CLASS_KEY` 变更。
  - peer 周期检查触发 auto transition。
  - gc worker 清理本地文件并委托 IA 目录 GC。
- `cloud_worker`：worker 进程（remote cop）侧 IA。
  - 独立 `IaCtx` 启动与 `local_gc` 循环。
- `cloud_server`：server 侧配置注入与启动策略。
  - 组装 `kv_opts.ia`，并强制开启动态容量（server 侧）。

### 2.2 本地目录布局

`create_ia_ctx` 会创建：

- `.../ia/segment`：缓存的 segment 文件（`.seg`）
- `.../ia/meta`：table meta 文件（`.meta`）

命名约定：

- segment：`{file_id}-{start_off}-{end_off}.seg`
- table meta：`{:016x}.{file_type}.meta`

## 3. IA 数据模型与关键抽象

### 3.1 可 IA 化文件类型

`FileMeta::can_use_ia()` 决定哪些文件可走 IA：

- `Sst`：仅 `WRITE_CF` 且 level > 0
- `Columnar`
- `VectorIndex`
- `FtsPackedFile`
- `FtsDedicatedFile`
- `Blob`

这点很关键：L0 SST 不会自然进入 IA（除 `force_ia` 的特定路径），因此 L0 行为与 ln 行为不同。

### 3.2 IaManager（核心控制器）

`IaManager` 负责：

- segment 读路径：cache -> local store -> DFS 回源。
- segment 元数据（`LocalSegmentMap`）与真实数据位置（InMem/InStore）。
- 并发控制：
  - 全局 DFS 并发 semaphore
  - keyspace 级并发 semaphore
  - 同 segment 去重加载（`loading_segments` 双检锁）
- 队列淘汰：S3-FIFO（small/main/ghost）。
- 动态容量调整与 manifest 持久化。
- sync read 限流保护。

### 3.3 S3-FIFO 双队列

`queue.rs` 中的 `S3Fifo` 是单线程队列核心：

- `small_queue`：内存队列。
- `main_queue`：本地存储队列（segment 已落盘）。
- `ghost_queue`：基于 fingerprint 的近似“见过集合”，帮助决定是否直入 main。

高层行为：

- 新访问：命中则提升 freq；未命中按规则进 small/main。
- small 淘汰：
  - `freq > 1` -> 转移到 main。
  - 否则进入 ghost 并剔除。
- main 淘汰：按 `freq==0` 淘汰（期间衰减）。

并发与竞态处理点：

- move 到 main 是异步落盘，落盘后用 compare-and-set 把状态 `InMem -> InStore`。
- 若期间 segment 已被并发淘汰，会主动删掉刚落盘文件，避免磁盘泄漏。

### 3.4 IaFile（文件语义 + segment 语义）

`IaFile` 是 IA 读路径的上层 `File` 抽象：

- 按文件类型解析 footer/index，生成 `segment_offsets`。
- 通过 `align_to_segment` 强制一次请求只能落在**单个 segment** 内。
- 数据区（`off < table_meta_off`）读 segment；meta 区读 `table_meta_file`。

各类型边界来源（典型）：

- SST：基于 index block 边界 + data boundary。
- Columnar：按 table offsets / pack 信息。
- Vector/FTS/Blob：按各自 footer + 索引语义。

### 3.5 IaAutoFile（自动迁移）

`IaAutoFile` 组合 `ia_file + optional local_file`：

- 读路径优先 local_file；无 local 时走 `IaFile`。
- `try_transit(current_ts)` 根据 `StorageClassSpec` 目标 tier 决策。
- 当前只实现 `local -> IA`，`IA -> local` 不执行（告警 + `NoChange`）。

## 4. 关键流程（按时序）

### 4.1 启动与启用条件

#### kvengine（tikv-server）

`engine.rs:create_ia_ctx`：

- 条件：`ia.mem_cap > 0 && ia.disk_cap > 0`
- 创建 `ia/segment` + `ia/meta`
- 构建 `IaManager`

#### cloud_server 注入策略

`tikv_server.rs` 里：

- 若使用 builtin DFS（未配置外部 s3 endpoint/bucket），会禁用 IA（`IaConfig::disabled()`）。
- 注入 `kv_opts.ia` 后强制 `dynamic_capacity = true`（server 侧）。

#### cloud_worker（remote cop worker）

`cloud_worker::Config::is_ia_enabled()`：

- 条件：
  - remote cop enabled
  - `data_dir` 非空
  - `ia.mem_cap > 0 && ia.disk_cap > 0`
- `create_ia_ctx` 中强制 `opts.dynamic_capacity = false`（worker 侧）。

### 4.2 Prepare/加载流程

入口在 `prepare.rs`：

1. `FilePrepareType` 从 shard/snapshot 的 `StorageClassSpec` 推导：
   - `must_be_ia` -> `Ia`
   - `can_be_ia` -> `AutoIa(spec)`
   - 否则 `Local`
2. `convert_for_prepare_table` 再按文件类型细化：
   - `Columnar/Vector/FTS/Blob` 默认 IA
   - `Sst` 受 spec 与 `force_ia` 影响
3. 先尝试本地打开（local / ia meta）
4. miss 才远端加载
   - IA：只拉 table meta（非全文件）
   - AutoIa：按规则决定是否同时拉本地数据

这条路径决定了“同一份 DFS 文件”在本地是以 local file 还是 IA file 挂载。

### 4.3 Segment 读取（核心热路径）

`IaManagerCore::read_segment` 关键步骤：

1. 校验 range 必须在目标 segment 内。
2. 读本地缓存（InMem/InStore）。
3. miss 时对该 ident 加锁（`loading_segments`），再二次检查缓存。
4. 真 miss 才回源 DFS（带全局+keyspace 并发限制）。
5. 回源成功后放入 InMem，再交给 FIFO 管理。

关键细节：

- `prefetch_segment` 用空 buffer 触发加载，不实际拷贝。
- `get_segment_handle` 可拿到底层 handle，保证后续 mmap/访问期间资源有效。
- `read_segment_from_local_store` 在空 buffer 场景不会校验文件存在，这是一种有意的 prefetch 优化。

### 4.4 Table meta 的本地缓存

`IaFile::prepare_table_meta`：

- 优先读本地 `.meta`，命中时按策略更新 mtime。
- miss 才去 DFS 读取 `[table_meta_off, EOF)`。
- 回写本地采用 tmp + rename，避免部分写入。

mtime 策略由 `IaManager::access_table_meta` 控制，不会在第一次访问就强制 `set_mtime`，用于降低频繁重启场景的 fs 开销。

### 4.5 Storage Class 变更与自动迁移

控制面（schema worker）：

1. `schema.rs` 读取 schema 与 shard overlap。
2. 如存在跨表 overlap，需要先 split region（保证 storage class 语义边界）。
3. 通过 `STORAGE_CLASS_KEY` 提交 ChangeSet。

数据面（apply）：

- `apply_update_storage_class` 按 `ln_tables` 重载文件对象。
- 更新/清理 shard property 中的 storage class spec。

运行时自动迁移：

- `peer_fsm::check_schema` 中，leader 会检查并触发 transition。
- `shard.try_transit_storage_class()` 遍历 `WRITE_CF` ln tables，对 `IaAutoFile` 执行 `try_transit`。
- 成功数上报到 `ENGINE_STORAGE_CLASS_TRANSITION_COUNTER{type="to_ia"}`。

### 4.6 GC 流程（两层）

#### rfstore 本地 GC（store 侧）

`rfstore::worker::GcRunner`：

- 清理常规本地文件：`*.sst/*.tmp/*.schema/*.vec/txn` 等。
- 遇到 `ia` 目录时，委托 `IaGcRunner`。

这里有一个容易忽略但非常关键的点：**tiered storage 的“降本”主要靠本地 `.sst` 被 GC 掉**。

- `kvengine::ShardDataCore::get_local_sst_files(distinguish_ia=true)` 会返回 `(local_files, ia_files)`：
  - `local_files`：需要保留在本地数据目录（`local_dirs`）的文件 id（例如 L0、以及 sync 表）。
  - `ia_files`：**async-backed** 的文件 id（`IaFile` / `IaAutoFile`），用于 IA 目录（meta/segment）相关逻辑（例如 `IaGcRunner` 的 ignore 集）。
    - 注意：`ia_files` 里不一定都已经是 `StorageClass::Ia`；auto IA 在迁移前也会出现在 `ia_files` 中（见 `test_storage_class.rs` 的断言）。
- `rfstore::worker::gc::GcRunner::remove_garbage_files()` 扫描本地 `*.sst` 时，只会把 `local_files` 当作“仍在使用”，因此：
  - **must-be IA**：表会以 `IaFile` 形式加载，不再进入 `local_files`，本地 `.sst` 会在超过 `local_file_gc_timeout` 后被删掉。
  - **auto IA**：迁移前（仍有 local 文件）会同时出现在 `local_files` 和 `ia_files`；迁移到 IA 后（`IaAutoFile::transit_to_ia()` 丢弃 local_file）会从 `local_files` 消失，于是本地 `.sst` 变成可 GC 的“垃圾文件”。
  - `IaAutoFile` 的迁移本身**不会直接删除磁盘文件**，依赖这一层 GC 完成本地空间回收（同时避免与读路径文件句柄产生竞态）。

#### IA 专用 GC（IaGcRunner）

- meta GC：清理超过 `meta_lifetime` 且不在 ignore 集的 `.meta`。
- segment GC：按 `segment_interval` 扫描 `.seg`，移除不在 `IaManager` segment map 里的泄漏文件。
- tmp GC：清理超过 `tmp_lifetime` 的 `.tmp`。

#### cloud_worker local_gc

`LocalGcRunner` 仅跑 IA GC 循环（默认 1h 间隔）。

### 4.7 动态容量调节

数据来源链路：

- `pd.rs` 周期汇总 `kv_engine_stats.ia.data_size`
- 调 `IaManager::notify_total_data_size(data_size)`

策略：

- `main_cap = total_data_size * ratio`
- `main_cap` clamp 到 `[main_queue_min_cap, configured_main_cap]`
- `small_cap` 按 main cap 比例缩放，并不低于 small min cap
- 定期持久化 manifest（当前只持久化 main queue cap）

## 5. 设计不变量与正确性约束

以下约束在读码和改代码时必须优先守住：

1. **单 segment 读取约束**
   - `align_to_segment` 不允许单次 read 跨 segment；跨 segment 读取需要上层拆分。

2. **segment 状态机约束**
   - 本地状态只有 `InMem / InStore / NotExist`。
   - 异步落盘后使用 CAS（位置匹配）从 `InMem -> InStore`，避免并发覆盖。

3. **回源去重约束**
   - 同一 `FileSegmentIdent` 在同一时刻仅允许一个远端加载任务，其他请求复用结果。

4. **GC 安全约束**
   - 只删“未被 IA manager 跟踪”的 segment。
   - 删除失败/NotFound 需要容忍（与异步淘汰并发）。

5. **storage class 与 region 边界一致性**
   - schema overlap 不清晰时先 split，再更新 storage class，避免一个 shard 混杂冲突规则。

## 6. 配置项速查（关键项）

### 6.1 `kvengine.ia`（`IaConfig`）

典型项（见 `ia/util.rs`）：

- `mem-cap`：small queue 容量（内存）。
- `disk-cap`：main queue 容量（本地盘）。
- `segment-size`：segment 大小，默认 1MiB。
- `freq-update-interval`：访问频率更新间隔，默认 60s。
- `dfs-concurrency` / `dfs-keyspace-concurrency`：回源并发。
- `fd-cache-capacity`：本地 fd cache 容量。
- `table-meta-mtime-interval`：meta mtime 更新间隔（默认 1h）。
- `dynamic-capacity` + `cache-cap-to-total-data-size-ratio`：动态容量。
- `disable-sync-read` / `sync-read-timeout`：同步读保护。
- `force-ia`：强制 SST 走 IA prepare（特定路径）。
- `auto-ia-check-interval`：auto transition 检查间隔。

### 6.2 rfstore 本地文件 GC

`raft_store`：

- `local_file_gc_timeout`（默认 30m）
- `local_file_gc_tick_interval`（默认 10m）

### 6.3 cloud_worker local_gc

- `local_gc.interval`（默认 1h）
- `local_gc.ia.meta_lifetime / segment_interval / tmp_lifetime`

## 7. 观测与排障

### 7.1 IA 关键指标

- `kv_engine_ia_manager_segments_disk_size`
- `kv_engine_ia_manager_segments_memory_size`
- `kv_engine_ia_main_queue_capacity`
- `kv_engine_ia_small_queue_capacity`
- `kv_engine_ia_read_segment_duration_seconds`
- `kv_engine_ia_read_segment_cache_miss`
- `kv_engine_ia_sync_read_counter`
- `kv_engine_sc_transition_counter{type="to_ia"}`

### 7.2 常见问题定位

1. 读延迟突然升高
   - 看 `cache_miss` 与 read duration 直方图是否同时上升。
   - 检查 `dfs_concurrency` 是否打满，或 keyspace 热点导致 keyspace permit 竞争。

2. 本地 IA 目录膨胀
   - 看 `segments_disk_size` 与 queue cap 是否匹配。
   - 检查 `IaGcRunner` 是否运行（rfstore / cloud_worker 各自路径）。

3. auto IA 未生效
   - 确认 shard `StorageClassSpec` 是否 `can_transit_to_other_sc()`。
   - 确认 peer 周期检查在 leader 上执行。
   - 注意只支持 local->IA，不能自动回迁到 local。

4. 同步读告警/超时
   - `IaFile::read` 会走 sync-read guard（并发阈值+timeout）。
   - 若业务需要大量同步读，优先改调用方使用 async 读。

## 8. 推荐源码阅读顺序

建议按“入口 -> 核心机制 -> 控制面 -> 保障面”阅读：

1. 入口与上下文
   - `components/kvengine/src/engine.rs`（`create_ia_ctx`）
   - `components/kvengine/src/context.rs`（`IaCtx`）
   - `components/cloud_server/src/tikv_server.rs`（配置注入、dynamic capacity 策略）
   - `components/cloud_worker/src/lib.rs`（worker 启动条件与 local_gc）

2. IA 核心
   - `components/kvengine/src/ia/manager.rs`
   - `components/kvengine/src/ia/queue.rs`
   - `components/kvengine/src/ia/types.rs`
   - `components/kvengine/src/ia/util.rs`

3. 文件语义
   - `components/kvengine/src/ia/ia_file.rs`
   - `components/kvengine/src/ia/ia_auto_file.rs`

4. 加载/读取链路
   - `components/kvengine/src/prepare.rs`
   - `components/kvengine/src/read.rs`
   - `components/kvengine/src/table/columnar/reader.rs`（prefetch）

5. Storage class 控制面
   - `components/rfstore/src/store/worker/schema.rs`
   - `components/rfstore/src/store/peer_fsm.rs`
   - `components/kvengine/src/apply.rs`
   - `components/kvengine/src/meta.rs`
   - `components/kvengine/src/shard.rs`

6. GC 与容量反馈
   - `components/kvengine/src/ia/gc.rs`
   - `components/rfstore/src/store/worker/gc.rs`
   - `components/cloud_worker/src/local_gc.rs`
   - `components/rfstore/src/store/worker/pd.rs`

7. 指标与统计
   - `components/kvengine/src/metrics.rs`
   - `components/kvengine/src/stats.rs`

## 9. 测试地图与建议跑法

### 9.1 单元测试（优先）

- `components/kvengine/src/tests/test_ia_file.rs`
  - sync read 并发保护、tiny meta segment offsets 匹配。
- `components/kvengine/src/tests/test_ia_auto_file.rs`
  - auto IA 规则、local->IA 迁移、IA->local 忽略行为。
- `components/kvengine/src/tests/test_storage_class.rs`
  - stats/GC 视角下 local 与 IA 文件集合、auto IA 统计。

### 9.2 集成测试

- `tests/cloud_engine/gc/mod.rs`（`test_local_file_gc`）
- `tests/cloud_engine/storage_class/mod.rs`
- `tests/cloud_engine/transaction/ia.rs`
- `tests/cloud_engine/engine_basic/test_remote_coprocessor.rs`

### 9.3 建议命令（按仓库约定）

```bash
# 例：跑 cloud_engine 相关集成测试（testexport 很重要）
cargo test --package tests --test cloud_engine --features testexport test_local_file_gc

# 如需验证 storage class
cargo test --package tests --test cloud_engine --features testexport test_storage_class_with_schema_manager
```

## 10. 改动 IA 代码时的审查清单

1. 是否破坏了 `align_to_segment` 单 segment 读取约束？
2. 是否维持了 `InMem/InStore` 状态转换的 CAS 语义？
3. 是否考虑了异步 move/remove 与 GC 并发竞态？
4. 是否引入了新的同步读路径，触发 `sync_read` 限流风险？
5. storage class 变更是否与 region 边界一致（必要时先 split）？
6. 是否补充了对应层次测试（unit + integration）？

---

如果你接下来想做“定制化读码”（例如只看 `IaManager` 和 `S3Fifo` 的并发正确性，或只看 storage class 迁移），可以在此文档基础上再切一份 1-2 天可执行的读码计划。
