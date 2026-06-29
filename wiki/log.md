# Wiki 更新日志

## [2025-06] v2 — 流程主线 + 短页面扩充

### 新增：流程主线 (`wiki/flows/`)
- `write-request.md` (13.5KB) — 写请求全生命周期（PessimisticLock → Prewrite → Commit 完整时序图 + 8 阶段详解）
- `read-request.md` (5.8KB) — 读请求全生命周期（KV Get + Coprocessor DAG Scan + 远程下推）
- `raft-consensus.md` (8.6KB) — Raft 共识完整流程（propose → WAL → broadcast → apply + 选举 + 日志GC）
- `flush-compaction.md` (8.9KB) — MemTable Flush → SSTable → Compaction → ChangeSet Raft 同步全流程
- `backup-restore.md` (7.5KB) — 备份恢复全流程（Native BR / Backup Stream / Archive / 恢复）
- `recovery.md` (4.7KB) — 故障恢复流程（6 种故障场景 + cse-ctl 速查）

### 扩充：短页面
- `gc-worker.md` (752B → 6.9KB) — GcWorker 5 个文件详解、GcTask 枚举、AutoGcManager 流程、WriteCompactionFilter 核心逻辑
- `lock-manager.md` (692B → 8.5KB) — WaiterManager + Deadlock Detector 架构、Waiter/Delay/Locks 数据结构、分布式死锁检测流程、Pipelined/In-memory 悲观锁
- `columnar.md` (471B → 9.7KB) — 文件格式（Pack/Block/Footer）、ColumnarFileBuilder 构建、ColumnarReader 全类型解码、FilterOperator 过滤下推、与 KvEngine 集成

### 更新
- `index.md` — 新增"流程主线"section（6 个流程页面），更新总页面数为 33
- `log.md` — 记录 v2 变更

### Wiki 总量
- 33 个文件 | 流程 6 × ~8KB + 子系统 11 × ~6KB + 特性 13 × ~1.5KB + 架构 10KB = **~175KB**

## [2025-06] v1 — 初始化

### 新增
- `wiki/index.md` — CSE Wiki 索引页
- `wiki/architecture.md` (10KB) — CSE 整体架构
- `wiki/log.md` — 更新日志
- `wiki/subsystems/` — 11 个子系统页面
- `wiki/features/` — 12 个特性页面

### 基础数据
- 源码分析：使用 semble 搜索 + 源码阅读
- 已有文档：`doc/features/`（13 个特性文档）、`doc/sop.md`、`doc/deploy.md`