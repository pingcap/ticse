---

整体执行方式（建议）

- 每个 Step 都用 2 个 agent：
  - Implementer：按 Implementation Prompt 实现/写文档/跑验证
  - Reviewer：按 Review Prompt 做深度 review（只 review，不改代码）
- Reviewer 提出问题后，再开一个 Fixer（可以复用 Implementer）按 review 清单逐条修正，并再次跑验证。
- 你只在 4 个 Gate 介入确认关键产出：
  - Gate A：Step 0 设计文档 v1
  - Gate B：Step 7 最小端到端闭环（60K 数据集）
  - Gate C：Step 11 Correctness + Perf 报告（60K/1M + vectors_scanned）
  - Gate D：Step 12 1M QPS / recall 回退定位、最小修复与复验
  - Gate E：Step 13 1M 导入性能回退修复与全量复验
  - Gate F：Step 14 1M warmed QPS 残余回退定位、最小修复与复验

---

Step 1 — SPFresh 元数据：AppliedBaseTs + IndexState + IncrementalOwnerLease（稳定编码）+ 事务内读写 + 单测

Implementation Prompt
你是 infra Rust AI agent。在 cloud-storage-engine repo 内为 spfresh 增加增量 CDC 所需的最小 index metadata：
- `AppliedBaseTs(u64)`：索引覆盖的 base-table watermark
- `IndexState(u32)`：BUILDING/READY/NEEDS_REBUILD（/vector_search gate）
- `IncrementalOwnerLease`：单写者租约（owner_id + lease_expire_ts）

【标准（硬约束）】
- 无限上下文：不清楚就读代码，禁止猜测；仍不清楚提 <=3 问并停。
- 简洁：只加最小必要 API；不做泛化“任意 meta”除非能证明更简单。
- 生产质量：编码稳定、错误清晰、单测覆盖关键行为。
- 高性能：避免额外分配/clone；不要引入锁争用。
- 分模块：这一步只做 spfresh meta，不触及 CDC/worker。

【必须先读】
- /DATA/disk1/qiuyang/projects/cloud-storage-engine/AGENTS.md
- components/spfresh/MAINTAINER_GUIDE.md
- components/spfresh/src/index_meta.rs
- components/spfresh/src/encoding.rs（encode_index_metadata_key）
- components/spfresh/src/txn.rs / kvtxn.rs / kvstore.rs（事务模型、snapshot txn）
- 了解现有 IndexConfig meta 的读写方式（kvstore.rs）

【任务】
1) components/spfresh/src/index_meta.rs：
   - 新增 `IndexMetaItem::{AppliedBaseTs, IndexState, IncrementalOwnerLease}`（repr u32，编号稳定）
   - 编号必须明确写死并解释“为什么这样选最稳”（避免未来冲突/兼容问题）
2) components/spfresh/src/encoding.rs：
   - 新增 value 的 encode/decode（固定二进制；不要 JSON）：
     - `AppliedBaseTs`: u64（固定 8 bytes，大端）
     - `IndexState`: u32（固定 4 bytes，大端；枚举转换要有明确错误）
     - `IncrementalOwnerLease`: 稳定布局（必须写在注释里，例如 `lease_expire_ts:u64 | owner_id_len:u32 | owner_id_bytes...`）
3) 事务 API（尽量最小）：
   - 在 components/spfresh/src/txn.rs 为 Txn trait 增加最小 get/put 方法（不做“任意 meta”）：
     - `get/put_applied_base_ts`
     - `get/put_index_state`
     - `get/put_incremental_owner_lease`
   - 语义要求：
     - snapshot txn 的 `get_*` 必须工作
     - snapshot txn 的 `put_*` 必须返回明确错误（不能 silent no-op）
   - components/spfresh/src/kvtxn.rs 实现
   - 更新所有测试 Txn 实现（index.rs 里有 test Txn）
4) components/spfresh/src/kvstore.rs：
   - 增加 snapshot 读取 `AppliedBaseTs` + `IndexState` 的 helper（供 /vector_search 使用）
   - 禁止用进程内 cache 替代该 MVCC snapshot 读（否则破坏“索引变更 + watermark 原子可见”）
5) 单测（必须，且短）：
   - `AppliedBaseTs`：未写入时 None；commit 后 Some；rollback 后不可见
   - `IndexState`：未写入时 None；commit 后 Some；rollback 后不可见
   - `IncrementalOwnerLease`：commit 后可读到正确值；rollback 后不可见
6) 文档一致性（必须）：
   - 更新 `components/spfresh/MAINTAINER_GUIDE.md` 的 “Index metadata keys” 列表（新增 3 个 item）

【DoD】
- cargo test -p spfresh 通过
- rustfmt（仅改动文件）
- public API 有 doc comment；tricky 处有注释解释“为什么这样设计最简单”

【输出要求】
- 代码变更 + 测试用例 + 运行命令与结果摘要

Self‑Check Gate
- 我为什么选择在 Txn trait 加这个 API？为什么不是更泛化/或更外层实现？
- 三个 meta item 的 key/value 字节布局是什么？是否稳定？是否与现有编码风格一致？
- 哪些测试 Txn 实现被我更新了？是否覆盖到？
- 这一步是否引入任何热路径额外 RPC/锁？（应为否，解释）
  
Review Prompt
只 review Step1 diff。
重点：API 是否最小；是否破坏现有 Txn/Store 语义；编码是否稳定；是否引入不必要分配；测试是否覆盖 None/commit/rollback。


---

Step 2 — /vector_load 协议扩展：init 增加 base_snapshot_ts；finalize 写 AppliedBaseTs=base_snapshot_ts；checkpoint 持久化

Implementation Prompt
你是 infra Rust AI agent。目标：让 bulk build finalize 后具备“从 base_snapshot_ts 开始增量订阅”的必要信息闭环（只做 /vector_load 协议与 finalize 写 AppliedBaseTs；不做 CDC）。

【硬约束标准】
- 无限上下文/禁止猜测：必须读 vector_load.rs 全链路，明确状态机与 checkpoint 语义。
- 简洁：只加 base_snapshot_ts 与 finalize 写 meta，不引入额外抽象。
- 生产质量：finalize barrier 严格；失败不许假成功。
- 高性能：不得影响 chunk ingest 热路径（不要每 chunk 增加 RPC/锁）。
- 分模块：这一步只改 vector_load + checkpoint + finalize。

【必须先读】
- AGENTS.md
- components/cloud_worker/MAINTAINER_GUIDE.md
- components/cloud_worker/src/vector_load.rs（init/put/flush/finalize/checkpoint）
- components/spfresh/src/kvstore.rs（写 AppliedBaseTs 方式）
- components/cloud_worker/src/spfresh_index_config.rs（IndexConfig）

【任务】
1) components/cloud_worker/src/vector_load.rs：
   - InitTaskRequest 增加 base_snapshot_ts: u64
   - validate: base_snapshot_ts > 0
   - 将 base_snapshot_ts 写入 VectorTask（内存态）与 TaskCheckpoint（持久化）
   - init 成功后：持久化写 `IndexState=BUILDING`（该 index 尚不可查询，/vector_search 必须 409）
2) finalize 成功路径增加严格 barrier：
   - 所有 writer ingestion 完成 + fixups wait 完成后
   - 打开 index（复用 IndexManager/ActiveIndex）
   - 在一个写事务内写：
     - `AppliedBaseTs = base_snapshot_ts`
     - `IndexState = READY`
   - 若写失败：finalize 返回 error，并且任务状态不能标 finished
3) 单测/验证（必须）：
   - 至少覆盖：checkpoint 序列化含 base_snapshot_ts（重启恢复不丢）
   - init/finalize 写 `IndexState` + `AppliedBaseTs` 的行为：可用 MockKvTxnClient 或最小集成测试证明（不能靠“名字猜”）

【DoD】
- cargo test -p cloud_worker（若太慢，至少跑覆盖 vector_load 的 tests + cargo test -p spfresh）
- rustfmt（改动文件）
- finalize 错误路径不把任务标 finished；错误可观测（log/resp）

【输出】
- diff + 测试/验证命令 + 结果摘要

Self‑Check Gate
- 我确认 base_snapshot_ts 写入 checkpoint 且重启恢复后仍存在吗？指出字段路径与加载逻辑位置。
- finalize 写 AppliedBaseTs 的时机是否严格在 ingest+fixups barrier 之后？指出代码位置。
- 我是否避免了每 chunk/每 record 的额外 RPC/锁？（必须说明为什么没有）
- finalize 失败时状态机是否可恢复（不进入 finished）？
  
Review Prompt
只 review Step2 diff。
重点：状态机与 barrier 是否正确；失败处理是否会“假成功”；是否影响 ingest 热路径；checkpoint 持久化是否完整；测试是否真正验证行为而非表面覆盖。


---

Step 3 — /vector_search 双时间戳：index 用 latest start_ts；table lookup 用 AppliedBaseTs（不 fallback）

Implementation Prompt
你是 infra Rust AI agent。目标：实现已确认的一致性模型：index_search_ts=req.start_ts（latest），table_lookup_ts=AppliedBaseTs（索引元数据）。不允许 silent fallback。

【硬约束标准】
- 必须读完整 vector_search.rs pipeline：search_candidates + table lookup + rerank。
- 只支持 start_ts=latest 近似语义（按设计文档 4.4）：
  - 不做“证明 latest”的 per-request PD RPC（避免把 PD RPC 放进热路径）
  - 用 staleness guardrail：若 start_ts 过旧（age > `vector_search.max_start_ts_age_ms`）返回 400，要求 client 重试新 start_ts
- 高性能：避免每请求额外多次 TiKV RPC；读取 meta（IndexState/AppliedBaseTs）MVP 允许 1 次 snapshot 读，但不能引入不安全缓存。

【必须先读】
- AGENTS.md + cloud_worker MAINTAINER
- components/cloud_worker/src/vector_search.rs
- components/spfresh/src/kvstore.rs（读取 AppliedBaseTs helper）
- components/cloud_worker/src/spfresh_index_config.rs（vector_column_id 获取路径）

【任务】
1) 修改 components/cloud_worker/src/vector_search.rs：
   - index search：继续用 req.start_ts
   - 在 index_search_ts=req.start_ts 的 **同一个 MVCC snapshot** 里读取：
     - `IndexState`
     - `AppliedBaseTs`
     （不得用进程内 cache 替代该 snapshot 读）
   - gate（错误码要稳定、可观测）：
     - `IndexState != READY`：409（BUILDING/NEEDS_REBUILD 都拒绝）
     - `AppliedBaseTs` 缺失：404（index 未初始化/未 finalize）
     - start_ts 过旧：400（按 `vector_search.max_start_ts_age_ms` guardrail）
   - table lookup：改用 `AppliedBaseTs`（table_lookup_ts=applied_base_ts），禁止 silent fallback
2) 单测（必须）：
   - 把 gate/ts 选择逻辑抽成纯函数单测：
     - IndexState=BUILDING/NEEDS_REBUILD
     - AppliedBaseTs missing
     - start_ts 过旧（age 超限）
     - 正常路径
3) 可观测（建议）：
   - 日志或 stats 增加 applied_base_ts（不要新增高基数 label；字段值放 log）
   - 在 `/vector_search` stage breakdown 增加 `meta_get` stage（计数 + 延迟）

【DoD】
- targeted tests 通过
- ts 选择无 fallback
- 热路径没有新增不必要分配（rerank loop 不得变慢）

【输出】
- diff + 测试命令 + 结果摘要 + 性能影响分析（定性即可，但要具体到哪条路径）

Self‑Check Gate
- 我是否证明 table snapshot 一定使用 applied_base_ts？指出代码位置。
- AppliedBaseTs 缺失时错误是否可定位（信息/码）？
- 我是否引入每请求额外 RPC？如果有，是多少次？是否能通过缓存优化？（说明下一步计划但不实现复杂抽象）
- 单测是否覆盖 start_ts 过旧的 guardrail 与 IndexState gate？
  
Review Prompt
只 review Step3 diff。
重点：ts 语义是否严格；是否存在 fallback；错误码/信息是否可观测；是否引入额外 RPC 或分配；是否破坏现有缓存/并发限制逻辑。


---

Step 4 — 增量 apply 核心引擎（不接 CDC）：commit_ts 全序 apply + 原子推进 AppliedBaseTs + 背压上界

Implementation Prompt
你是 infra Rust AI agent。实现一个可单独测试的 IndexIncrementalUpdater 核心（不接 CDC），输入 row 变更与 watermark，输出对 SPFresh 的 insert/delete，并在同一事务内推进 AppliedBaseTs。

【硬约束标准】
- 禁止假设 CDC 顺序：跨 region/重试会乱序/重复；必须按 commit_ts 全序 apply（至少对同 key 必须正确）。
- 简洁：一个模块一个职责；队列必须有上界；背压策略必须明确且可观测。
- 高性能：尽量避免 per-row 分配/拷贝。至少做到 key 用 Bytes slice（零拷贝），vector decode 复用 scratch buffer（如可行且不复杂）。
- old_value 缺失：对 update/delete 缺 old_value -> NEEDS_REBUILD 并停止（必须实现）。
  - 注意：dedup 后 `Index::delete == false` 也必须视为不可证明一致性 -> NEEDS_REBUILD（按设计文档 7.2）

【必须先读】
- AGENTS.md
- spfresh MAINTAINER_GUIDE
- components/spfresh/src/index.rs（delete 需要 vec；delete 返回 bool 的语义）
- components/spfresh/src/tikv_row_vector.rs（extract_vector_payload / decode_vector_payload_*）
- components/cloud_worker/src/spfresh_index_config.rs（vector_column_id 来源）
- components/spfresh/src/kvstore.rs / kvtxn.rs（事务与提交语义）

【接口要求（建议但可调整，必须解释取舍）】
- RowChange（对齐设计文档 6.2/6.3 的 buffer 语义）：
  - `{ commit_ts: u64, op_type, row_key: Bytes, handle_bytes: Bytes, new_row_value: Option<Bytes>, old_row_value: Option<Bytes> }`
  - `row_key` 用于 `(commit_ts,row_key)` dedup；`handle_bytes` 直接喂给 SPFresh（避免重复 strip 前缀）
- Updater::push_row(change)
- Updater::push_resolved_ts(resolved_ts)
- Updater 内部维护：
  - `applied_base_ts`（来自 meta）
  - `buffer: ordered map commit_ts -> per-commit dedup map keyed by row_key`
  - `ingested_resolved_ts/global_resolved_ts` 上界（由 Step6/7 提供）
- apply 规则（必须写成硬约束并加注释解释“为什么必须这样做”）：
  - ingest filter：丢弃 `commit_ts <= applied_base_ts` 的事件（重复/重启安全）
  - dedup：同一 `(commit_ts,row_key)` 重复到达必须 payload 完全一致；否则 NEEDS_REBUILD
  - batch 只能是 **commit_ts 前缀**：不能拆分一个 commit_ts（do not split commit_ts）
  - oversize：单 commit_ts 超出预算必须立刻 NEEDS_REBUILD（不能无限缓存，也不能拆分）
  - 在同一 TiKV txn 中（按设计文档 6.3/9.3）：
    - verify+renew `IncrementalOwnerLease`
    - apply index mutations
    - 写 `AppliedBaseTs=new_applied_ts`（可选：同时写 `IndexState=READY` 或 `NEEDS_REBUILD`）
    - commit 成功后才 pop buffer + 推进内存 applied_base_ts

【关键语义（必须实现）】
- row_prefix = encode_table_row_key_prefix(keyspace_id, table_id)
- handle_bytes = key.strip_prefix(row_prefix) 的 suffix bytes（必须用 Bytes slice，避免 copy）
- PUT/UPDATE：old Some + new Some => delete(old, handle) 然后 insert(new, handle)
- DELETE：必须有 old_vec，否则 NEEDS_REBUILD
- 只允许提交 <=target_ts 的变更（保证索引不超前 AppliedBaseTs）

【测试（必须，且要短）】
- 乱序反例：commit_ts=102 的 update 先到，commit_ts=101 的 update 后到；最终 applied_base_ts=102 时必须是 102 的最终状态（给出最小表述/断言）
- AppliedBaseTs 只在 commit 成功后推进（rollback 不推进）
- old_value 缺失触发 NEEDS_REBUILD，并停止推进
- 重复事件（<=AppliedBaseTs）必须被忽略或不破坏正确性（dedup + ingest filter）
- dedup 后 `delete == false` 必须触发 NEEDS_REBUILD（构造最小用例/断言）

【DoD】
- cargo test 覆盖该模块并通过
- 代码无无界队列；背压策略明确（超限行为：NEEDS_REBUILD 或阻塞，二选一）
- public API 有 doc comment；排序/事务边界有注释解释“为什么必须这样做”

【输出】
- diff + 单测 + 运行命令/结果摘要 + 背压/内存上界说明（以数字给出：最大 entries/bytes）

Self‑Check Gate
- 为什么必须 commit_ts 全序？给最小反例（必须写出）。
- buffer 上界是多少（entries/bytes）？超限时系统行为是什么？为什么不会 silent 腐化？
- 每条事件是否产生不必要 clone？key/handle 是否做到零拷贝？
- AppliedBaseTs 推进条件是否严格与索引写同事务？指出代码位置与测试覆盖。
  
Review Prompt
只 review Step4 diff。
重点：commit_ts 全序是否真的实现；是否存在索引超前 AppliedBaseTs；事务边界是否原子；背压是否有上界且行为明确；是否引入大量分配/clone；测试是否覆盖乱序与 rollback。


---

Step 5 — CDC 事件解析与行向量抽取模块（纯函数/可单测，不做网络）

Implementation Prompt
你是 infra Rust AI agent。实现一个“CDC Row -> RowChange（含 handle_bytes + vector 解码引用/拷贝策略）”的独立模块，优先做成纯函数/小对象，便于单测与性能优化。暂不做网络 CDC 订阅。

【硬约束标准】
- 禁止猜测 row value 编码：必须使用 tidb_query_datatype row codec（复用 spfresh::tikv_row_vector.rs 里现成逻辑）。
- 高性能：尽可能避免把整行 value copy 多次；vector decode 尽量复用 buffer；对齐情况下用 bytemuck cast 避免拷贝。
- 简洁：模块职责单一：解析/抽取，不做 apply、不做网络。

【必须先读】
- components/spfresh/src/tikv_row_vector.rs（extract_vector_payload、decode_vector_payload/owned）
- cdcpb.proto Row 字段（key/value/old_value/op_type/commit_ts/type）
- components/cdc 的 Row event 语义（哪些 type/LogType 才代表 committed）
- components/cloud_worker/src/vector_search.rs（handle_bytes 约定：row key suffix）

【任务】
- 定义并实现：
  - parse_cdc_row_event(row, row_prefix, vector_column_id) -> ParsedRowDelta
    - 只接受 COMMITTED/COMMIT 等你确认的“最终提交态”事件；其它忽略或报错（必须说明为什么）
    - 输出 handle_bytes（Bytes slice），new_vec/old_vec（尽量为 VectorRef 或借用/复用 scratch）
- 单测覆盖：
  - PUT/DELETE 的基本解析
  - handle_bytes 提取正确
  - value/old_value 缺失/空值/NULL 的分支
  - 非 committed 事件被忽略/报错的行为

DoD：
- cargo test 覆盖该模块
- 明确写出：哪些事件类型会被处理、为什么

Self‑Check Gate
- 我确认 CDC Row 的哪些 LogType 才代表最终提交值？引用代码/协议位置。
- handle_bytes 是否保证为 row-key suffix（不是 full key）？如何验证？
- vector decode 是否避免了不必要分配？具体说明对齐与不对齐路径。
  
Review Prompt
只 review Step5 diff。
重点：事件类型过滤是否正确；handle_bytes 约定是否与 /vector_load /vector_search 一致；vector 抽取是否高效且不会 panic；单测是否覆盖 NULL/空值/非 committed 分支。


---

Step 6 — CDC Client Phase 1（最小闭环）：单 key-range 覆盖多 region 的订阅骨架 + per-store 连接缓存（先跑通，再补齐容错）

Implementation Prompt
你是 infra Rust AI agent。在 components/cloud_worker 内实现 CDC client Phase 1：能订阅 [row_prefix, prefix_next(row_prefix)) 的所有 regions，并把 Row/ResolvedTs 流水送入 Step4 Updater。Phase1 目标是“能跑通”，但必须保持代码结构简单、可扩展 Phase2；不要把 Phase2 一次做完导致复杂。

【硬约束标准】
- 禁止猜测 CDC client 选型：必须复用 repo 现有 kvproto + grpcio stubs（参考 components/cdc/src/service.rs tests 的 ChangeDataClient 用法）。
- region 覆盖必须通过 PD scan_regions（components/pd_client/src/client.rs），不能拍脑袋。
- 连接必须按 region leader store 建立；NotLeader 暂可简单重试，但必须有 backoff，避免风暴。
- 所有队列有上界；禁止无界 channel；日志节流。

【必须先读】
- components/pd_client/src/client.rs（scan_regions/get_region_info）
- components/cdc/src/service.rs tests（ChangeDataClient event_feed_v2 的用法）
- cdcpb.proto ChangeDataRequest 字段要求（region_id/region_epoch/checkpoint_ts/start_key/end_key/request_id/extra_op）
- components/replication_worker/MAINTAINER_GUIDE.md（背压/重试风格）
- 你将把 CDC 事件送到 Step5 解析模块，再送 Step4 Updater

【任务】
1) region 覆盖扫描：
   - 用 PD scan_regions(start_key, end_key, limit) 获取覆盖范围内 regions（处理分页）
2) per-region 订阅：
   - 对每个 region 构造 ChangeDataRequest.register（含 epoch）
   - extra_op = ReadOldValue
   - checkpoint_ts = AppliedBaseTs（从 spfresh meta 读）
   - start_key/end_key 设为该 region 与全局范围的交集（必须说明为何要取交集）
3) per-store 连接：
   - 维护 store_id -> grpc channel/client 的缓存（上界）
   - 订阅发到 leader store 地址（从 PD region leader 拿）
4) 事件循环：
   - 解析 ChangeDataEvent：Row entries + ResolvedTs
   - Row 走 Step5 解析成 delta，再 push 到 Step4 Updater
   - ResolvedTs 必须遵守“per-stream in-order + ingested_resolved_ts”规则（设计文档 5.4）：
     - 同一 gRPC stream 内 Row 与 ResolvedTs 必须按收到顺序处理
     - ResolvedTs 不能 bypass 早先 Row 的入队（否则 applier 可能看到不完整 commit_ts group）
     - 最简单实现：每个 region stream 用单 task 顺序处理消息，并通过**单通道**把 `(RowDelta | ResolvedTs)` 发送给 Updater
     - 如果 Row 与 ResolvedTs 分属不同 task/channel：必须引入 `ingested_resolved_ts` 并只用它计算全局 watermark
   - Phase1 可以先用“全局最小”模型，但只能基于 **ingested_resolved_ts**（不是“看见的 resolved_ts”）；且必须说明限制
5) backoff：
   - 任何错误重试必须带指数退避与上限；避免 tight loop

【验证（必须）】
- 提供一个可复现的最小手工验证步骤（不要求集成测试）：
  - 启动本地集群
  - 对目标表做 insert/update/delete
  - 观察日志：收到 Row/ResolvedTs；Updater 推进 AppliedBaseTs

DoD：
- 编译通过、可运行
- 无界队列/风暴风险可控（用上界+backoff）
- 代码结构不复杂（一个模块负责 CDC client；一个模块负责 apply）

Self‑Check Gate
- 我如何从 PD 得到 region leader store 地址？引用代码位置。
- 为什么需要 per-region start/end 的交集？如果不做会怎样？
- 连接缓存是否有上界？上限是多少？满了怎么办？
- 错误重试是否带 backoff？tight loop 是否消除？
  
Review Prompt
只 review Step6 diff。
重点：region 覆盖是否正确；请求字段是否齐全（epoch/checkpoint/start/end/extra_op）；是否可能订阅到 follower 导致频繁 NotLeader；backoff 是否有效；队列/连接缓存是否有上界。


---

Step 7 — CDC Client Phase 2（生产级）：错误处理、split/merge、resolved_ts=min(regions) 严格推进、重复/乱序安全【Gate B：60K e2e 你确认】

Implementation Prompt
你是 infra Rust AI agent。把 Step6 升级为生产级 CDC client：正确处理 NotLeader/EpochNotMatch/RegionNotFound/split/merge；严格维护 per-region resolved_ts，并合成全局 watermark=min(all active regions)；确保 AppliedBaseTs 只推进到已完全 apply 的 watermark。

【硬约束标准】
- 正确性优先：宁可停滞也不能越过（AppliedBaseTs 不能跳到未完整 apply 的 ts）。
- 跨 region 乱序/重复：依赖 Step4 的 commit_ts 全序 apply + AppliedBaseTs 边界过滤；必要时添加去重（但优先保持简单）。
- 背压必须有上界：事件 buffer、重订阅并发、重试频率都要限制。
- 可观测：必须补齐 metrics + debug endpoint，能定位 lag/region 状态/错误原因。

【必须先读】
- components/replication_worker/MAINTAINER_GUIDE.md（尤其 resolved-ts 与订阅恢复章节）
- 你在 Step6 写的 CDC client 与 Updater 的接口
- pd_client scan_regions 的行为与 region leader 变化的获取方式

【任务】
0) correctness gate：修复 TiKV CDC old_value ts 语义（必须在 Gate B 前完成）
   - 按设计文档 7.1 的说明核对实现：
     - `components/cdc/src/delegate.rs:sink_txn_put` 的 read_old_ts 传参
     - `components/cdc/src/old_value.rs:get_old_value` 的 `query_ts - 1`
   - 目标语义：对 UPDATE/DELETE，old_value 必须等价于 base-table 在 `commit_ts - 1` 的值（TiCDC 语义）
   - 加一个最小回归测试：同一 key 连续两次 UPDATE（commit_ts 紧邻）时，第二次事件的 old_value 必须是第一次写入后的值
1) per-region 状态机：
   - 记录 region_id、epoch、leader、request_id、resolved_ts、订阅状态
2) 错误处理：
   - NotLeader：更新 leader 并重订阅（带 backoff）
   - EpochNotMatch：重新扫描覆盖范围，更新 region 集合（增/删订阅）
   - RegionNotFound：重新扫描覆盖范围
3) resolved_ts 合成：
   - 维护每个活跃 region 的 resolved_ts
   - 全局 watermark = min(resolved_ts over regions)
   - 健康规则（设计文档 5.4，必须实现）：
     - 任一 active segment 不健康（stream error/reconnect/epoch mismatch 等）时，该 segment 的 effective resolved_ts 必须视为 `AppliedBaseTs`
     - 结果：global watermark 可能停滞，但绝不能越过
   - 把 watermark 作为 Updater 的上界（target_ts<=watermark）
   - 确保 AppliedBaseTs 的推进严格单调且仅在 commit 成功后
4) 订阅集合更新：
   - 避免 overlap/重复订阅导致重复事件（必须说明策略）
   - 移除不再覆盖范围的 regions（deregister/关闭 stream）
5) 背压：
   - 限制重订阅并发（semaphore）
   - 限制事件缓冲（bytes/entries）
   - 超限策略：NeedsRebuild 或暂停订阅（二选一，写清楚并可观测）
6) Observability：
   - metrics：active_regions、global_resolved_ts、applied_base_ts、apply_lag、reconnect_total、epoch_not_match_total、old_value_miss_total、needs_rebuild_total
   - debug endpoint：列出每个 index 的状态（Running/NeedsRebuild）、AppliedBaseTs、global_resolved_ts、lag、regions 数、最后错误

【验证（必须，作为 Gate B 的材料）】
- 用 ~/projects/tidb-vector-bench（60K）做最小 e2e：
  - bulk build finalize（确保 AppliedBaseTs=base_snapshot_ts）
  - 自动启动订阅
  - 持续 insert/update/delete
  - 查询 /vector_search：table lookup 使用 AppliedBaseTs；不出现“索引超前导致 recall 掉”的现象（至少 rows_missing/vector_missing 指标合理）
- 输出一个 e2e 记录（命令 + 关键日志/指标截图文字）

DoD：
- targeted tests（至少覆盖 NotLeader/EpochNotMatch 的模拟/触发）通过
- 60K e2e 跑通，并输出可复现步骤与关键证据

Self‑Check Gate
- 我如何保证“全局 watermark=min(regions)”在 region 集合变化时仍正确？说明边界处理。
- 我如何避免重复订阅/重叠范围导致重复事件？（策略+证据）
- AppliedBaseTs 推进是否严格只在事务 commit 后？对应测试/日志是什么？
- 背压上界是多少？超限行为是什么？是否可观测？
  
Review Prompt
只 review Step7 diff。
重点：region 状态机与重订阅是否可能泄漏/风暴；resolved_ts=min 是否严格；AppliedBaseTs 推进是否安全；订阅集合更新是否会漏订/重订；背压是否真有上界；debug/metrics 是否足够排障。


---

Step 8 — 生命周期管理：finalize 后自动订阅；重启恢复；NEEDS_REBUILD 持久化（必须）

Implementation Prompt
你是 infra Rust AI agent。实现增量订阅生命周期管理（启动/停止/重启恢复/NEEDS_REBUILD 行为一致）。目标是让系统在重启后不丢状态，并且遇到不可恢复错误不会 silent 继续。

【硬约束标准】
- 简洁：一个 LifecycleManager 管理 (keyspace_id, table_id, index_id) 的订阅任务与状态。
- 生产质量：NEEDS_REBUILD 必须可观测且必须持久化到 `IndexState=NEEDS_REBUILD`（重启后不“假恢复”）。
- 高性能：生命周期管理不进入热路径；状态读取尽量缓存。

【必须先读】
- cloud_worker 启动流程 components/cloud_worker/src/lib.rs（Context 里有哪些 manager）
- vector_load finalize 路径（你在 Step2 改的）
- spfresh meta 的读写方式（AppliedBaseTs/IndexState/IncrementalOwnerLease）

【任务】
1) finalize 后自动启动订阅：
   - finalize 成功且写 `AppliedBaseTs` + `IndexState=READY` 后：
     - 向 LifecycleManager 注册 index
     - 尝试 acquire `IncrementalOwnerLease`（不是 owner 则不启动 pipeline）
     - 成功后启动订阅任务（checkpoint_ts=AppliedBaseTs）
2) worker 重启恢复：
   - 启动时恢复 pipeline：
     - 优先：依赖“finalize 注册”路径（避免全量扫描）
     - 如必须扫描：只能对 `IndexState==READY` 且 `AppliedBaseTs` 存在的 index 尝试启动；并且必须先 acquire owner lease
3) NEEDS_REBUILD：
   - 触发：old_value 缺失、buffer 超限、GC safepoint 相关失败、dedup 不一致、spfresh_delete_miss 等（按设计文档 reason enum）
   - 行为（必须与设计文档一致）：
     - 持久化写 `IndexState=NEEDS_REBUILD`
     - 停止订阅、停止推进、清空 buffer
     - 停止 service safe point refresh（不再 pin GC）
     - `/vector_search` 必须返回 409（拒绝查询，提示需要 rebuild），不能 silent fallback
4) Owner lease heartbeat（必须）：
   - owner 持有期间每 `ttl/3` 续租一次（轻量 txn，仅 verify+renew lease，不写索引）
   - lease 丢失（verify 失败/写冲突/过期）：
     - 立即停止订阅 + applier + safepoint refresh
     - 记录可观测错误（reason=owner_lease_lost）
     - 不自动写 NEEDS_REBUILD（按设计文档）
5) GC safepoint refresh（必须）：
   - 仅当 `IndexState==READY` 且当前是 owner 时 refresh service safe point
   - 维护 lag budget（now - applied_base_ts 的物理时间差），超限则进入 NEEDS_REBUILD 并停止 refresh
   - PD 返回 UnsafeServiceGcSafePoint 等不可恢复错误时进入 NEEDS_REBUILD
6) debug/metrics 与状态一致性：
   - debug endpoint 输出必须包含：状态、AppliedBaseTs、global_resolved_ts、lag、最后错误

DoD：
- build->finalize->auto subscribe 与重启恢复路径可复现
- NEEDS_REBUILD 行为一致且可观测

Self‑Check Gate
- 我如何扫描“已有 index”？是否会误扫/漏扫？说明依据（key 前缀/IndexConfig key）。
- NEEDS_REBUILD 是否会在重启后丢失？我是否证明 `IndexState=NEEDS_REBUILD` 会被持久化且被 /vector_search gate？
- /vector_search 在 NEEDS_REBUILD 状态下的行为是否明确且与文档一致？
  
Review Prompt
只 review Step8 diff。
重点：生命周期是否引入竞态（重复启动/重复订阅）；重启恢复是否会导致重复 apply/索引膨胀；NEEDS_REBUILD 是否可观测且行为清晰；是否引入额外热路径开销。


---

Step 9 — TiDB 侧对齐（~/projects/tidb-cse）：传 base_snapshot_ts；search 传 latest start_ts

Implementation Prompt
你是 TiDB Go AI agent。在 ~/projects/tidb-cse 做最小必要改动，使 TiDB 与 worker 协议对齐。

【硬约束标准】
- 无限上下文/禁止猜测：base_snapshot_ts 必须来自 TiDB backfill/DDL 使用的 snapshot ts 变量；必须读到源头。
- 简洁：不改 DML 写路径；只改 build index 调用 /vector_load init 的请求字段与 search start_ts 语义。
- 生产质量：必要注释/单测；错误可观测。

【必须先读】
- 调用 /vector_load 的代码路径：pkg/lightning/backend/remote/remote.go（或实际调用点）
- 调用 /vector_search 的代码：pkg/executor/spfresh_vector_search.go
- TiDB 内部 DDL/backfill 的 snapshot ts 来源（沿调用链追）

【任务】
1) /vector_load init 请求增加 base_snapshot_ts（>0）
2) /vector_search start_ts 使用 latest（上界语义），与 worker 只支持 latest 一致
3) 最小验证：
   - 单测或日志断言：init payload 包含 base_snapshot_ts 且 >0

DoD：
- TiDB 相关 tests 通过
- 不影响 DML 写路径

Self‑Check Gate
- base_snapshot_ts 的来源是什么？我是否追到具体变量/函数并引用文件路径？
- 是否可能错误使用“当前 ts”而不是 backfill snapshot？我如何证明不是？
- 我是否改动了 DML 路径？（必须为否，说明）
  
Review Prompt
只 review Step9 diff。
重点：base_snapshot_ts 是否真来自 backfill snapshot；start_ts 是否为 latest；是否误触 DML；测试是否覆盖关键字段。


---

Step 10 — VectorDBBench 前置修正（~/projects/VectorDBBench）：建表即建 SPFresh index；optimize 变为追平屏障【Gate C0】

Implementation Prompt
你是 benchmark harness AI agent。在 ~/projects/VectorDBBench 做最小必要改动，把 TiDB/SPFresh 的 benchmark 流程改成适配“增量异步写索引”的真实链路。

【硬约束标准】
- 禁止猜测：必须读到 TiDB client 的建表 / optimize / load-search 调用链，确认当前确实是“先 insert，再 alter table add vector index”。
- 简洁：只改 TiDB/SPFresh 路径；不要误改其他数据库 backend。
- 正确性优先：`optimize()` 必须保证“所有已插入数据都已经进入 SPFresh index 可读水位”后，benchmark 才进入 search 阶段。
- 可复现：需要记录追平等待的 barrier / AppliedBaseTs / lag，供后续 Step11 报告引用。

【必须先读】
- `vectordb_bench/backend/clients/tidb/tidb.py`
- `vectordb_bench/backend/task_runner.py`
- 如有必要：TiKV worker debug endpoint / lifecycle 输出格式（用于追平）

【任务】
1) 建表即建 SPFresh index：
   - 修改 TiDB/SPFresh 建表逻辑：
     - `CREATE TABLE` 时直接带上 `VECTOR INDEX ... USING SPFRESH`
   - 不再使用“数据全量导入后再 `ALTER TABLE ADD VECTOR INDEX`”的旧流程
2) `optimize()` 改成“追平屏障”：
   - `optimize()` 不再执行 `ALTER TABLE ADD VECTOR INDEX`
   - 所有 insert 完成后，拿一个 fresh barrier ts（必须晚于最后一批 insert commit）
   - 轮询 worker debug endpoint，直到目标 index 的 `applied_base_ts >= barrier ts`
   - 同时检查：
     - `state != NEEDS_REBUILD`
     - 没有 runtime failure / last_error
     - 超时要显式失败，不能 silent 进入 search
   - 输出/日志必须包含：barrier ts、applied_base_ts、global_resolved_ts、lag
3) 语义澄清（必须）：
   - TiDB/SPFresh 路径的 `optimize_duration` 不再表示“离线 add index DDL 时间”
   - 它现在表示“异步增量索引从基表写入追平到可测水位的等待时间”
   - 需要在代码注释或说明里写清楚，避免后续误读 benchmark 结果
4) 最小验证：
   - 至少补一个测试，证明建表 SQL 已内联 SPFresh vector index
   - 至少补一个测试或 mock 验证，证明 `optimize()` 走的是 barrier wait，而不是 `ALTER TABLE ADD VECTOR INDEX`

DoD：
- TiDB/SPFresh benchmark 路径不再走 post-load add-index DDL
- benchmark search 开始前，`optimize()` 已证明 index 追平到 barrier ts
- 追平失败 / NEEDS_REBUILD / 超时会显式失败

Self‑Check Gate
- barrier ts 如何保证晚于最后一批 insert commit？我是否明确说明依据？
- 我等待的是“索引 AppliedBaseTs 追平”，而不是仅仅等待插入线程结束，对吗？
- 我是否只改了 TiDB/SPFresh 路径，没有影响其他数据库 backend？
- `optimize_duration` 的语义变化是否被明确记录，避免 Step11 误读？
  
Review Prompt
只 review Step10 diff。
重点：是否真的消除了“先 insert 再 add index”；barrier wait 是否正确；是否可能提前开始 search；失败路径是否清晰；是否误改其他 backend。


---

Step 11 — Correctness + Perf 报告（含 VectorDBBench 1M/10M 与 vectors_scanned 回归检查）【Gate C】

这一阶段明确要求用你已有的 skill：spfresh-vector-index-perf。

Implementation Prompt
你是验证/性能 AI agent。产出两份 markdown 报告：Correctness Report + Perf Report。所有结论必须可复现（命令+关键输出）。

【硬约束标准】
- 不能“口头正确”：必须给证据（命令、日志片段、关键指标）
- perf 必须 warmed + A/B/A（避免误判）
- 写入/增量相关改动必须做 vectors_scanned 回归检查（防索引垃圾膨胀）
- 必须先完成上一步 `~/projects/VectorDBBench` harness 修正；任何 1M/10M 结果都必须基于“建表即建 SPFresh index，`optimize()` 只做追平屏障”的新流程

A) Correctness Report（必须）
- 单元测试：列出关键用例（乱序、重复、rollback 不推进、old_value 缺失->NEEDS_REBUILD）
- 60K 数据集：~/projects/tidb-vector-bench（source env/bin/activate）
  - bulk build finalize
  - 自动订阅增量
  - 持续 insert/update/delete
  - /vector_search 的 table lookup 使用 AppliedBaseTs；行为符合“落后但自洽”的快照语义
  - 给关键证据：AppliedBaseTs 推进、global_resolved_ts、lag、以及 search stats（rows_missing/vector_missing 等）

B) Perf Report（必须）
- 严格按 /DATA/disk1/qiuyang/projects/cloud-storage-engine/.agents/skills/spfresh-vector-index-perf/SKILL.md 执行
- 跑 1M：load-search-1m-local + 至少两次 search-1m-local（取第2次 warmed）
- 跑 10M：按现有 bench 目标/脚本
- 必做 vectors_scanned 回归检查（skill 4.2）
- 输出对比基线：build 耗时、QPS、recall、vectors_scanned

DoD：
- 两份报告齐全、可复现
- 明确结论：是否可上线；若不可，给最小下一步优化建议（优先简化，不堆复杂机制）

Self‑Check Gate
- 我是否给了完整可复现命令？（包含环境激活、playground 启动参数等）
- 我是否做了 warmed-run 与 A/B/A？输出里是否注明第几次 run？
- vectors_scanned 是否稳定在预期范围？若不稳定，是否定位原因（例如重复向量垃圾）？
- Correctness 是否覆盖乱序与 old_value 缺失的真实行为？
  
Review Prompt
只 review Step11 两份报告。
重点：证据是否充分；命令是否可复现；perf 对比是否公平（warmed/A-B-A）；vectors_scanned 是否回归；结论是否合理且不夸大。

---

Step 12 — 1M QPS / recall 回退定位、最小修复与复验【Gate D】

这一阶段只关注 1M 数据集；10M 明确不在本 step 范围内。

这一阶段明确要求继续使用你已有的 skill：spfresh-vector-index-perf。

Implementation Prompt
你是 infra / perf AI agent。目标是在不扩大 scope 的前提下，定位并尽量修掉 Step11 暴露出来的 1M 回退：
- 当前 warmed 1M QPS 约 `604`
- 当前 warmed 1M recall 约 `0.6862`
- 参考基线（skill 中已有）约为：
  - warmed QPS `~930`
  - recall `~0.9511`

【硬约束标准】
- 禁止猜测：必须先读代码、报告、日志，再给结论；如果只是“怀疑”，必须继续补证据。
- 证据优先：每个“根因判断”都要能落到具体代码位置、运行日志、统计输出或对比实验。
- 简洁：优先找最可能的单点/少数几个根因；不要把 scope 扩展成“重写写入链路”或“重做搜索策略”。
- 最小修复：优先修 invariant、参数、路径选择、质量退化点；不要为了追指标引入新的复杂后台机制。
- 性能敏感：如果改到读写热路径，必须检查 RPC 数、扫描量、额外拷贝、锁/await 范围。
- 10M 不在本 step 范围内；不要因为 10M 环境问题阻塞 1M 回退修复。

【必须先读】
- /DATA/disk1/qiuyang/projects/cloud-storage-engine/AGENTS.md
- components/spfresh/MAINTAINER_GUIDE.md
- /DATA/disk1/qiuyang/projects/cloud-storage-engine/.agents/skills/spfresh-vector-index-perf/SKILL.md
- doc/reports/spfresh-incremental-cdc-perf-report.md
- doc/reports/spfresh-incremental-cdc-correctness-report.md
- components/cloud_worker/src/vector_search.rs
- components/cloud_worker/src/spfresh_incremental.rs
- components/cloud_worker/src/spfresh_incremental_lifecycle.rs
- components/spfresh/src/searcher.rs
- components/spfresh/src/search_set.rs
- components/spfresh/src/index.rs
- ~/projects/VectorDBBench/vectordb_bench/backend/clients/tidb/tidb.py

【任务】
1) 先稳定复现 Step11 的 1M 回退：
   - 跑 `load-search-1m-local`
   - 在同一份数据上至少跑两次 `search-1m-local`
   - 跑一次 `vectors_scanned` 回归检查
   - 记录 fresh / warmed / vectors_scanned 三类日志与 commit id，作为 this-step baseline

2) 先做“归因分层”，不要一上来乱改：
   - 判断 recall 下降更像是：
     - 索引内容/索引质量退化
     - 搜索参数/搜索路径变化
     - table lookup 快照语义导致结果缺失
     - 增量 apply / fixup / split / merge 对最终搜索质量的影响
   - 判断 QPS 下降更像是：
     - `vectors_scanned` / `partitions_scanned` 膨胀
     - table lookup 额外开销
     - search path 退化（例如 fixup / fallback / beam 参数变化）
     - 生命周期/增量追平对读路径引入了额外同步成本
   - 每个方向都必须给“排除或确认”的证据，不接受只列猜想。

3) 做最小必要修复：
   - 优先修最能同时解释 recall 与 QPS 的根因
   - 允许加最少量临时观测代码或日志帮助定位，但最终保留的代码必须是生产可接受的；无必要的临时调试代码要删掉
   - 不要引入新协议、新长期后台线程、或新的跨组件复杂协调

4) 验证修复结果：
   - 跑最小必要单测 / 集成验证，覆盖你实际修到的根因
   - 重新跑：
     - `load-search-1m-local`
     - 至少两次 `search-1m-local`
     - `vectors_scanned` 回归检查
   - 用 warmed 第 2 次结果与 Step11 baseline 对比，明确：
     - QPS 提升了多少
     - recall 提升了多少
     - `vectors_scanned` 是否仍在合理区间

5) 更新文档：
   - 更新 `doc/reports/spfresh-incremental-cdc-perf-report.md`
   - 必须新增 “Step12 follow-up” 或等价章节，说明：
     - 根因
     - 修复点
     - before / after 指标
     - 残余差距（如果仍未达到 sign-off）

【DoD】
- 已有稳定复现的 1M 回退基线
- 对回退原因给出明确证据链，而不是泛泛猜测
- 完成最小必要修复，并有针对性验证
- 修复后重新跑完 1M fresh + 至少两次 warmed + vectors_scanned
- perf report 已更新，并明确说明：
  - 是否达到可接受上线门槛
  - 若仍未达到，最小下一步是什么
- 10M 不作为 this-step 的阻塞项

Self‑Check Gate
- 我是否先做了“复现 + 归因”，再动代码？
- 我是否证明了 recall 下降和/或 QPS 下降的根因，而不是只凭直觉调参？
- 我是否避免把 scope 扩展成新的大设计？
- 我是否在修复后重新跑了 fresh + 两次 warmed + vectors_scanned？
- 我是否把 before / after 和残余问题写进 perf report？

Review Prompt
只 review Step12 的根因分析、修复最小性、验证充分性与最终 perf 结论。
重点：
- 根因归因是否有证据链，是否存在“把相关性当因果”
- 修复是否真的最小、是否无意扩大系统复杂度
- warmed 对比是否公平，vectors_scanned 是否回归正常
- 如果指标仍不够，报告是否诚实地说明剩余差距与最小下一步

---

Step 13 — 1M 导入性能回退修复与全量复验【Gate E】

这一阶段只关注 1M 数据集；10M 仍然明确不在本 step 范围内。

设计前提（必须遵守）：
- SPFresh 索引写入是异步的，理论上不应该也不会阻塞前台写入。
- 因此当前 1M `insert_duration` / `load_duration` 大幅升高本身就是异常，需要修复，而不是接受为“新常态”。

这一阶段继续要求使用你已有的 skill：spfresh-vector-index-perf。

Implementation Prompt
你是 infra / perf AI agent。目标是在不扩大 scope 的前提下，修复 1M fresh 导入性能回退，同时保持 Step12 已恢复的 recall / scan width，不让 QPS 再次回退。

【当前已知事实（必须作为起点，而不是重新猜）】
- Step12 已有强证据显示：1M fresh load 时间里，大量时间花在 load-time backpressure 等待，而不是最终 `optimize()` barrier。
- 现有 fresh 1M 指标大致为：
  - `load_duration ~= 2539.7187s`
  - `insert_duration ~= 2535.6975s`
  - `optimize_duration ~= 4.0212s`
  - warmed recall 已恢复到 `0.9527`
  - warmed QPS 约 `720`
- Step13 不是再去证明“问题存在”，而是基于现有证据直接修复这个问题。

【硬约束标准】
- 禁止 scope 膨胀：优先修实际导致 load-time 变慢的节流 / 背压 / 吞吐限制，不要重写 CDC / lifecycle 大框架。
- 设计一致性：修复后仍必须满足“索引异步写入不阻塞前台写入”的预期；如果必须保留某种背压，也必须证明其粒度和触发条件不会把 async 写退化成“准同步”。
- 证据优先：每个修复决策都必须有 before / after 指标或分阶段时间拆解支持。
- 最小修复：优先修 VectorDBBench harness 的节流策略、阈值、等待粒度、或必要的 worker 侧单点吞吐瓶颈；不要引入新长期机制。
- 性能敏感：如果改到热路径，必须检查额外 RPC、锁范围、await 点、拷贝和扫描量。
- 10M 不在本 step 范围内；不要让 10M 阻塞 1M 修复。

【必须先读】
- /DATA/disk1/qiuyang/projects/cloud-storage-engine/AGENTS.md
- components/spfresh/MAINTAINER_GUIDE.md
- /DATA/disk1/qiuyang/projects/cloud-storage-engine/.agents/skills/spfresh-vector-index-perf/SKILL.md
- workflow.md 中的 Step12 / Step13
- doc/reports/spfresh-incremental-cdc-perf-report.md
- ~/projects/VectorDBBench/vectordb_bench/backend/clients/tidb/tidb.py
- ~/projects/VectorDBBench/tests/test_tidb_spfresh.py
- 如有必要再读：
  - components/cloud_worker/src/spfresh_incremental_lifecycle.rs
  - components/cloud_worker/src/spfresh_incremental.rs
  - components/spfresh/src/index.rs

【任务】
1) 以 Step12 的结论为起点，直接修导入性能主瓶颈：
   - 优先检查并修复导致 load-time 大量同步等待的机制：
     - coarse load backpressure 阈值
     - 等待粒度 / 触发频率
     - 是否把“异步索引追平”错误地放进每一小批导入路径
   - 如果发现 worker 侧吞吐本身是主瓶颈，也只能做最小必要修复，不要扩成大改

2) 保留必要保护，但避免把异步写退化成准同步：
   - 如果必须保留 backpressure，必须把它改到合理粒度
   - 必须说明：
     - 为什么修复后仍不会冲垮 worker backlog
     - 为什么前台导入时间不会再主要由 backpressure 等待主导

3) 做最小必要验证：
   - 跑你实际修改点的 targeted test
   - 如果改了 VectorDBBench harness，也补最小必要测试
   - 如需 release binary，按最小必要范围重编

4) 做 1M 全量复验：
   - fresh `load-search-1m-local`
   - 至少两次 warmed `search-1m-local`
   - `vectors_scanned` 回归检查
   - 必须拆解并记录：
     - `insert_duration`
     - `optimize_duration`
     - `load_duration`
     - 如果可行，再给出导入阶段等待时间拆解（例如 backpressure wait 总时长）

5) 更新 perf report：
   - 更新 `doc/reports/spfresh-incremental-cdc-perf-report.md`
   - 必须新增 “Step13 follow-up” 或等价章节，说明：
     - 修复点
     - 为什么它符合“异步索引不阻塞前台写入”的设计预期
     - before / after 的 load / insert / warmed QPS / recall / vectors_scanned
     - 是否已基本对齐历史水平；若仍未对齐，剩余差距是什么

【DoD】
- 已完成最小必要修复，且目标直指 1M 导入性能回退主瓶颈
- fresh 1M 的 `insert_duration` / `load_duration` 明显下降，不再主要被 load-time backpressure 主导
- warmed recall 维持在 `~0.95` 水平
- warmed QPS 不能因修复 load path 而明显回退，并以历史 warmed 基线 `~930` 作为对齐目标
- `vectors_scanned` 仍在合理区间（约 `~60k`）
- perf report 已更新并诚实说明是否达到可接受上线门槛
- 10M 不作为 this-step 阻塞项

Self‑Check Gate
- 我是否直接修了主瓶颈，而不是又回去做泛泛调查？
- 我是否证明修复后导入时间不再主要耗在 coarse backpressure 等待？
- 我是否保护了 async 设计目标，而不是把风险简单转移到 worker？
- 我是否重新跑了 fresh + 两次 warmed + vectors_scanned？
- 我是否把 insert/load/QPS/recall 的 before / after 全部写进了 perf report？

Review Prompt
只 review Step13 的修复最小性、导入性能改善证据、以及最终 1M 指标结论。
重点：
- 修复是否真的命中了导入性能主瓶颈
- 是否仍保持“异步索引不阻塞前台写入”的设计预期
- recall / warmed QPS / vectors_scanned 是否没有被修坏
- 报告是否清楚说明已经恢复了什么、还缺什么

Execution Notes (2026-04-12)
- 已完成 Step 13 的 1M fresh + warmed + vectors_scanned 复验。
- 最终有效修复：
  - `VectorDBBench`：
    - load-time backpressure 从 full barrier 改成 lifecycle relief，并保留实际 backlog floor
    - 导入改为优先填满单个 SPFresh/TiDB txn，再做并发分片
    - 最终 load relief 阈值定为 `8k rows / 32 MiB`
  - `cloud_worker`：
    - incremental bootstrap budget 放宽到 `16384 events / 128 MiB / 4096 events-per-commit / 16 MiB`
- 最终 fresh 结果：
  - `insert_duration = 919.4215s`
  - `optimize_duration = 21.0693s`
  - `load_duration = 940.4908s`
  - `qps = 591.9668`
  - `recall = 0.9512`
- warmed reruns：
  - run1 `qps = 580.0100`, `recall = 0.9512`
  - run2 `qps = 594.4798`, `recall = 0.9512`
  - run3 `qps = 589.5536`, `recall = 0.9512`（额外确认）
- `vectors_scanned = 58431`, `partitions_scanned = 639`
- Step12 中 fresh load-time backpressure 为 `333` 次、约 `1797.5s`；Step13 最终 fresh 仅 `1` 次、约 `16s`
- 结论：
  - 1M 导入性能回退主瓶颈已修复，前台 load 不再被 coarse backpressure 主导
  - recall / scan width 保持正常
  - warmed QPS 仍停留在 `~580-595`，低于 Step12 的 `~720` 和历史 `~930`，这部分仍是残余 gap

Step 14 — 1M warmed QPS 残余回退定位、最小修复与复验【Gate F】

这一阶段只关注 Step13 留下的 warmed-search QPS gap；fresh 导入回退已经在 Step13 修复，不要把 Step14 再做回“重新修 fresh load”。

Implementation Prompt
你是 infra / perf AI agent。目标是在保持 Step13 已恢复的 `load_duration` / `insert_duration` / recall / scan width 前提下，定位并修复 1M warmed-search QPS 仍低于 Step12 的残余回退。

【当前已知事实（必须作为起点）】
- Step13 已把 fresh load 从 `2539.7187s` 修到 `940.4908s`，并且 load-time backpressure 从 `333` 次、约 `1797.5s` 降到 `1` 次、约 `16s`
- Step13 最终 fresh / warmed / scan 结果：
  - fresh: `insert_duration = 919.4215s`, `optimize_duration = 21.0693s`, `load_duration = 940.4908s`, `qps = 591.9668`, `recall = 0.9512`
  - warmed run1: `qps = 580.0100`, `recall = 0.9512`
  - warmed run2: `qps = 594.4798`, `recall = 0.9512`
  - warmed run3: `qps = 589.5536`, `recall = 0.9512`
  - `vectors_scanned = 58431`, `partitions_scanned = 639`
- Step12 warmed 基线约为 `720-727 QPS`，更早历史参考约为 `~930`
- 因此 Step14 的问题不是 correctness 或 scan-width，而是 warmed-search throughput residual gap

【硬约束标准】
- 禁止把 Step13 的 fresh load 修复弄坏；任何尝试都必须重新检查：
  - `insert_duration`
  - `load_duration`
  - load-time backpressure 总等待是否重新膨胀
- 最小修复优先：优先排查 load 形态改变是否改变最终 index 结构 / search 吞吐，而不是随意重写 search path
- 证据优先：必须先把 warmed QPS 残余 gap 的主因缩小到可操作范围，再改代码
- recall 和 `vectors_scanned` 不能回退
- 10M 仍然不在范围内

【建议调查方向】
1) 先隔离 warmed QPS 回退是由哪类变化引入：
   - VectorDBBench load batching / backpressure 阈值变化
   - worker incremental apply budget 放宽
   - 环境噪声（如果怀疑是环境问题，必须拿出证据，不要口头猜）
2) 如果怀疑是 load 形态改变了最终 index 结构：
   - 必须用至少一个结构或运行时证据支撑，不要只看最终 QPS 数字
3) 若能通过更小的 worker / harness 阈值回调恢复 warmed QPS：
   - 必须证明 fresh load 不会退回 Step12 的 `~2500s`

【任务】
1) 基于 Step13 结果做最小定位：
   - 先给出 2~3 个最可能主因，并用现有日志 / 新实验缩小范围
2) 在确认主因后做最小修复：
   - 优先只动一个维度（例如 harness threshold、worker apply batch、或别的单点）
3) 做 targeted verification：
   - 改 harness 就补 / 跑 harness 测试
   - 改 worker 就跑最小必要 build / test
4) 做 1M 复验：
   - fresh `load-search-1m-local`
   - 至少两次 warmed `search-1m-local`
   - `vectors_scanned`
5) 更新 perf report：
   - 新增 Step14 follow-up，写清楚 warmed QPS 是否恢复；如果没有完全恢复，也要诚实写剩余 gap

【DoD】
- 已把 warmed QPS 回退主因缩小到一个清楚、可验证的范围
- 若找到最小修复，则：
  - warmed QPS 相比 Step13 明显回升
  - recall 保持 `~0.95`
  - `vectors_scanned` 保持在 `~60k`
  - fresh load 不重新回到 Step12 的 `~2500s`
- 若未能完全恢复到历史 `~930`，报告必须清楚写明当前最接近的上限和剩余瓶颈

Execution Notes（2026-04-13）
- `2x250` + 旧 `6k/24 MiB` 阈值在 `~800k` 附近仍会失败；失败后 lifecycle endpoint 显示
  `buffered_events = 16402`、`buffered_bytes = 51052544`、`last_error = buffer_budget_exceeded`，
  说明单看 worker 上报的 `buffered_events < threshold` 会低估真实 backlog。
- 纯阈值回调到 `4k/16 MiB` 能避免立刻 rebuild，但会把 load 路径重新拉回“半同步”等待：
  首个 `100k` 变成 `164s`，前 `~5m24s` 只到 `192500` 行，并且已经出现 `41` 次 load-time relief、
  总等待约 `156.2s`；该方案已放弃。
- 最安全的 harness-side 候选是：`2x250` + stale-backlog guard + `6k/24 MiB`
  - fresh: `insert_duration = 1506.4909s`, `optimize_duration = 4.0675s`, `load_duration = 1510.5583s`,
    `qps = 588.2869`, `recall = 0.9525`
  - warmed run1/run2: `585.5621 / 603.8283`
  - `vectors_scanned = 58544`, `partitions_scanned = 644`
  - 结论：这个安全点能防住 stale backlog rebuild，但 warmed QPS 仍只在低 `600s`，没有回到
    Step12 的 `~720-727`
- 更激进的 `4x125` + stale-backlog guard 探测结果：
  - fresh: `insert_duration = 1383.7754s`, `optimize_duration = 4.0223s`, `load_duration = 1387.7977s`,
    `qps = 540.4194`, `recall = 0.6896`
  - 结论：继续减小 commit 粒度会在 warmed QPS 回来之前先把 recall 打坏，因此不可接受
- Gate F 结论：
  - warmed QPS residual gap 已经被缩小到一个清楚范围：单靠 VectorDBBench 侧 batching / backpressure
    调整，没有找到同时满足 warmed QPS、recall、fresh load 的最小修复
  - 当前这一轴上最接近的安全上限是 warmed `603.8283 QPS`（`recall = 0.9525`）
  - 剩余 gap 需依赖其他轴继续分析；详见 `doc/reports/spfresh-incremental-cdc-perf-report.md`
