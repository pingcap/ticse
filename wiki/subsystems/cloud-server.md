# Cloud Server — 服务入口与 gRPC

> Cloud Server 是 CSE 的服务入口组件，负责启动所有子系统、gRPC 服务、HTTP status server、
> RaftKv 适配层等。是 CSE 对外的统一接口。

## 概述

Cloud Server 替代标准 TiKV 的 server 组件，在 TiKV server 基础上增加了 CSE 特定的初始化逻辑（KvEngine/RfEngine/RfStore 初始化）和定制的 gRPC 服务。

## 核心组件

### TikvServer（`tikv_server.rs`，1786 行）

CSE 的主入口，负责启动所有组件：

```
TikvServer::run_tikv()
  ├─► 解析配置
  ├─► 初始化 PD client
  ├─► init_kv_engine()          # 初始化 KvEngine（DFS/S3/BlockCache）
  ├─► init_rf_engine()          # 初始化 RfEngine
  ├─► setup rfstore             # 创建 RaftBatchSystem
  ├─► init storage layer        # 初始化 Storage (MVCC/Txn)
  ├─► init coprocessor          # 初始化 Coprocessor
  ├─► init cloud_worker         # 初始化 Cloud Worker
  ├─► start_server()            # 启动 gRPC 服务
  └─► start_status_server()     # 启动 HTTP status server
```

### RaftKv（`raftkv.rs`，1719 行）

Storage 层与 Raft 层的适配器，将 KV 操作转换为 Raft 命令：

| 核心方法 | 职责 |
|----------|------|
| `write()` | 将 WriteData 转换为 RaftCmdRequest 并 propose |
| `snapshot()` | 获取 Region 快照 |
| `async_write()` | 异步写入 |
| `pre_write()` | Prewrite 优化（Txn File 支持） |

关键实现：
- 将 `Modify` 列表编码为 `RaftCmdRequest`
- 支持 `CustomRequest`（ChangeSet 等 CSE 特有请求）
- `ReadIndex` 读取保证线性一致性

### Service/KV（`service/kv.rs`，2055 行）

gRPC KV 服务实现，处理所有 KV RPC：

| 服务 | 描述 |
|------|------|
| `kv_get` | 读取 |
| `kv_scan` | 范围扫描 |
| `kv_prewrite` | Prewrite |
| `kv_commit` | Commit |
| `kv_pessimistic_lock` | 悲观锁 |
| `kv_batch_get` | 批量读取 |
| `kv_pessimistic_rollback` | 悲观回滚 |
| `kv_cleanup` | 清理锁 |
| `kv_batch_rollback` | 批量回滚 |
| `kv_txn_heart_beat` | 事务心跳 |
| `kv_check_txn_status` | 事务状态检查 |
| `kv_scan_lock` | 扫描锁 |

Service 结构体持有：
- `storage: Storage<RaftKv, L, F>` — Storage 层
- `copr: Endpoint<RaftKv>` — Coprocessor
- `ch: T` — Raft 路由器

### RaftClient（`raft_client.rs`，1049 行）

Raft 消息的客户端，负责与其他 CSE 节点通信：

| 功能 | 描述 |
|------|------|
| `send_raft_msg()` | 发送 Raft 消息 |
| 连接管理 | 管理 gRPC 连接池 |
| 批量发送 | 批量聚合 Raft 消息 |
| 背压 | 流控机制 |

### Node（`node.rs`，416 行）

节点管理，与 PD 交互：

| 功能 | 描述 |
|------|------|
| `start()` | 启动节点，注册到 PD |
| region heartbeat | 定期向 PD 报告 region 状态 |
| store heartbeat | 定期向 PD 报告 store 状态 |

### Setup（`setup.rs`，350 行）

初始化辅助，包含：
- 配置加载
- 日志初始化
- 安全初始化

### Server（`server.rs`，435 行）

HTTP/HTTPS 服务器封装（Cloud Worker 的 HTTP 接口）。

### StatusServer（`status_server/`）

HTTP 状态服务器，提供调试/管理接口：

| 接口 | 描述 |
|------|------|
| `/metrics` | Prometheus 指标 |
| `/status` | 服务状态 |
| `POST /kvengine/compactor` | 触发 compaction |
| `cse-ctl` 相关接口 | 管理操作 |

### Transport（`transport.rs`，58 行）

Raft 消息的传输层抽象。

## 关键流程

### 启动流程

```
main() → run_tikv(config)
  │
  ▼
TikvServer::new()
  ├─► 配置校验
  ├─► PD client 初始化
  └─► Security manager 初始化
  │
  ▼
TikvServer::setup()
  ├─► init_kv_engine()
  │     ├─► 创建 DFS (S3Fs/CacheFs)
  │     ├─► 创建 BlockCache
  │     └─► 创建 KvEngine
  ├─► init_rf_engine()
  │     └─► RfEngine::open()
  ├─► 创建 RaftBatchSystem
  │     ├─► Store/Peer channel
  │     └─► 注册 meta_change_listener
  ├─► init rfstore (load_peers)
  ├─► init Storage (MVCC/Txn/Scheduler)
  ├─► init Coprocessor Endpoint
  ├─► init Cloud Worker
  ├─► start_server() (gRPC)
  └─► start_status_server() (HTTP)
```

### 写请求处理

```
gRPC Request
  │
  ▼
service/kv.rs::kv_prewrite()
  │
  ▼
storage.async_prewrite(prewrite)
  │
  ▼
scheduler.run(cmd)
  │
  ▼
cmd.process_write()  # MVCC 写入
  │
  ▼
engine.async_write(writes)  # RaftKv
  │
  ▼
raftkv.write() → 构建 RaftCmdRequest
  │
  ▼
rfstore_router.send(cmd)  # 发送到 RfStore
  │
  ▼
peer.propose()  # Raft propose
```

## 源码索引

| 文件 | 行数 | 职责 |
|------|------|------|
| `tikv_server.rs` | 1786 | 主入口、组件初始化 |
| `raftkv.rs` | 1719 | RaftKv 适配层 |
| `service/kv.rs` | 2055 | gRPC KV 服务 |
| `raft_client.rs` | 1049 | Raft 消息客户端 |
| `node.rs` | 416 | 节点管理（PD 交互） |
| `setup.rs` | 350 | 初始化辅助 |
| `server.rs` | 435 | HTTP 服务器 |
| `status_server/` | — | HTTP 状态服务 |
| `service/batch.rs` | 320 | 批量请求处理 |
| `service/sst_service.rs` | 722 | SST 导入服务 |
| `transport.rs` | 58 | Transport 抽象 |
| `resolve.rs` | 300 | PD 地址解析 |
| `memory.rs` | 37 | 内存工具 |
| `mock_kv_engine.rs` | 238 | Mock KvEngine（测试） |