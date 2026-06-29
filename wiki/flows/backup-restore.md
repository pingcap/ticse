# 备份与恢复全流程

> CSE 的备份恢复全流程：Native BR 全量/增量备份、Lightweight BR、Archive 归档、恢复。
> 与标准 TiKV 的 BR (Go) 不同，CSE 内置 Rust 实现。

## 全局视图

```
┌─────────────────────────────────────────────────────────────┐
│                     备份流程                                 │
│                                                             │
│  ┌─────────────┐    ┌──────────────┐    ┌───────────────┐ │
│  │ TiDB/TiKV   │    │ Cloud Worker │    │    S3/DFS     │ │
│  │ (数据源)    │    │ (Native BR)  │    │  (备份存储)   │ │
│  └──────┬──────┘    └──────┬───────┘    └───────┬───────┘ │
│         │                  │                    │          │
│         │ ◄──── scan ──────│                    │          │
│         │ ───── data ─────►│                    │          │
│         │                  │ ──── upload ──────►│          │
│         │                  │ ◄─── backup meta ──│          │
│         │                  │                    │          │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│                     恢复流程                                 │
│                                                             │
│  ┌─────────────┐    ┌──────────────┐    ┌───────────────┐ │
│  │  CSE 集群   │    │  cse-ctl /   │    │    S3/DFS     │ │
│  │ (目标)      │    │  Cloud Worker│    │  (备份源)     │ │
│  └──────┬──────┘    └──────┬───────┘    └───────┬───────┘ │
│         │                  │                    │          │
│         │                  │ ──── read meta ───►│          │
│         │                  │ ◄─── backup meta ──│          │
│         │                  │ ──── download ────►│          │
│         │                  │ ◄─── SST files ───│          │
│         │ ◄─── ingest ─────│                    │          │
│         │                  │                    │          │
└─────────────────────────────────────────────────────────────┘
```

## 备份类型

| 类型 | 实现 | 描述 |
|------|------|------|
| **全量备份** | Native BR | 扫描所有 SSTable，上传到 S3 |
| **增量备份** | Backup Stream (CDC) | 捕获变更，持续上传 |
| **轻量级备份** | Lightweight BR | 优化的快速备份 |
| **归档** | Archive | 每天第一个备份的长期归档 |

## 流程 A：全量备份 (Native BR)

**触发**：TiDB 调度 / 手动 (cse-ctl)

**路径**：`cloud_worker/native_br.rs` + `components/native_br/`

```
1. 初始化
   ├─► 连接 PD → 获取集群拓扑
   ├─► 获取当前 backup_ts (TSO)
   └─► 创建 BackupCluster

2. 扫描数据
   ├─► 遍历所有 Store
   │     └─► 每个 Store 扫描 KvEngine SSTable
   ├─► 按 keyspace/shard 组织
   └─► 范围: [start_key, end_key)

3. 上传数据
   ├─► SSTable 文件上传到 S3
   │     └─► DFS::put_file(backup_path/file_id, data)
   ├─► BlobTable 文件上传到 S3
   └─► 列式文件上传到 S3

4. 写入 Meta
   ├─► 构建 BackupMeta:
   │     ├─► cluster_id
   │     ├─► backup_ts
   │     ├─► file_list: [(file_id, size, checksum)]
   │     └─► range_list
   └─► 上传 meta 到 S3

5. 完成
   └─► 返回 BackupMeta 给 TiDB
```

## 流程 B：增量备份 (Backup Stream)

**路径**：`components/backup-stream/`

```
1. 注册 CDC 订阅
   └─► 监听所有 Region 的数据变更

2. 变更捕获
   ├─► CDC Event → 编码为 KV 变更
   └─► 按 table_id / keyspace 分组

3. 刷写到 S3
   ├─► 积累到一定大小或时间
   ├─► 编码为 SSTable 格式
   └─► 上传到 S3

4. 更新元数据
   └─► 记录 [flush_ts, global checkpoint]
```

## 流程 C：归档

**路径**：`cmd/cse-ctl/src/archive.rs`

```
1. 触发归档
   └─► 每天的第一个全量备份触发归档

2. 归档内容
   ├─► 快照元数据 (snapshot meta)
   ├─► RfEngine 日志 (rlog)
   ├─► WAL chunks
   └─► SST 文件地址聚合

3. 恢复路径
   ├─► 指定日期 → 获取 cluster backup meta
   ├─► 加载该日期之后的所有索引文件
   ├─► 恢复 RfEngine (snapshot + rlog + wal chunks)
   ├─► 检查 SST 文件存在性，缺失则从归档恢复
   └─► 重置 truncate_ts = backup_ts
```

## 流程 D：恢复

**工具**：`cse-ctl restore` / Cloud Worker

```
1. 读取 BackupMeta
   └─► 从 S3 下载 meta → 获取文件列表

2. 下载 SSTable
   ├─► 遍历 file_list
   └─► 从 S3 下载到本地缓存

3. 恢复到 KvEngine
   ├─► 方式 A: Ingest SSTable
   │     ├─► 上传 SSTable 到 DFS
   │     ├─► 构建变更集
   │     └─► 通过 Raft Apply 到所有副本
   │
   └─► 方式 B: 直接写入
         ├─► 逐 key 写入 (Elt-wise)
         └─► 触发 Flush + Compaction

4. 更新元数据
   ├─► 更新 Region 范围
   └─► 更新 PD 信息
```

## 故障恢复

### 场景 A：多数副本丢失 (Unsafe Recover)

**工具**：`cse-ctl unsafe-recover`

```
1. 查看损坏的 Region
   ./cse-ctl --host <host>:<port> unsafe-recover show-remove-list

2. 移除失败副本
   ./cse-ctl unsafe-recover remove-stores --stores <store_ids>

3. 创建空 Region (如果所有副本丢失)
   ./cse-ctl unsafe-recover create-empty-region <region_id>

4. 等待 PD 重新调度
```

### 场景 B：SST 文件损坏

```
1. 检测损坏
   ./cse-ctl show scan-bad-table-file

2. DFS 自动修复
   ├─► 检测到损坏 → 从 S3 重新下载
   └─► checksum 验证

3. 手动 Compaction
   POST /kvengine/compactor
```

### 场景 C：MVCC 不一致

```
1. 检查 MVCC
   ./cse-ctl mvcc <key>

2. 检查数据一致性
   ./cse-ctl check-table <table_id>

3. 清理残留锁
   ./cse-ctl resolve-lock --region <region_id>
```

## 参考交叉

- [[native-br]] — Native BR 特性
- [[archive]] — 归档机制
- [[recovery-mode]] — 恢复模式
- [[backup]] — Backup 子系统
- [[kvengine#DFS]] — DFS 文件存储
- [[raft-consensus]] — Raft Apply 流程