# 故障恢复流程

> CSE 的故障场景和恢复流程：从 Raft 副本恢复到 S3 文件损坏处理。

## 故障场景总览

| 场景 | 严重程度 | 恢复方式 |
|------|----------|----------|
| 单副本宕机 | 低 | Raft 自动恢复（重新选举 + 日志追赶） |
| 多数副本丢失 | 高 | cse-ctl unsafe recover |
| SST 文件损坏 | 中 | DFS 自动重新下载 / 手动 compaction |
| RfEngine 损坏 | 中 | Manifest 恢复 + WAL 回放 |
| MVCC 不一致 | 中 | cse-ctl 检查和修复 |
| 磁盘满 | 中 | 手动 compaction + 清理 |
| GC 不及时 | 低 | 调整 GC 策略 |

## 场景 1：单副本宕机（Raft 自动恢复）

```
副本 A (Leader) 正常
副本 B 宕机
副本 C 正常
  │
  ▼ Raft 检测到 B 无响应
选举超时 → B 不参与投票
  │
  ▼ A+C 组成多数派，继续服务
B 恢复后:
  │
  ▼
Leader 发送 MsgAppend (缺失的 entries)
  │
  ▼
B 追赶日志 → 追上后恢复为 Follower
```

## 场景 2：多数副本丢失（Unsafe Recover）

**工具**：`cse-ctl unsafe-recover`

**场景**：Region 的 3 个副本中 2 个丢失，无法达成共识。

```
1. 诊断
   ./cse-ctl --host <alive_host>:<port> unsafe-recover show-remove-list
   └─► 查看需要移除的副本

2. 移除失败副本
   ./cse-ctl unsafe-recover remove-stores --stores <failed_store_ids>
   └─► 直接修改 RfEngine 数据，移除失败 peer

3. 如果所有副本丢失（极端情况）:
   ./cse-ctl unsafe-recover create-empty-region <region_id> \
     --start-key <start> --end-key <end>
   └─► 创建空 Region（数据丢失）

4. 验证恢复
   └─► PD 重新调度副本到健康节点

⚠️ 警告: unsafe-recover 直接修改 Raft Engine 数据，操作前务必备份
```

## 场景 3：SST 文件损坏

### 自动修复

```
KvEngine 读取 SSTable
  │
  ▼ checksum 验证失败
  │
  ▼
从 DFS (S3) 重新下载文件
  ├─► 验证 S3 上的文件 checksum
  └─► 替换本地缓存
```

### 手动修复

```bash
# 1. 检测损坏文件
./cse-ctl --host <host>:<port> show scan-bad-table-file

# 2. 触发 compaction（重建 SSTable）
curl -X POST http://<host>:<status_port>/kvengine/compactor

# 3. 如果 S3 文件也损坏 → 从备份恢复
./cse-ctl restore --backup-ts <ts>
```

## 场景 4：RfEngine 损坏

```
RfEngine 文件损坏
  │
  ▼
RfEngine::open() 恢复:
  ├─► 读取 MANIFEST
  │     ├─► 恢复内存状态
  │     └─► 如果 MANIFEST 损坏 → 尝试回退到上一个 MANIFEST
  │
  ├─► 回放未压缩的 WAL 文件
  │     └─► 重建缺失的日志条目
  │
  ├─► 恢复 CompactWorker 状态
  │     └─► 继续未完成的 WAL compaction
  │
  └─► 如果 WAL 文件损坏:
        ├─► 尝试部分回放
        └─► 丢失的 entries 通过 Raft 追赶恢复
              └─► Leader 发送缺失的 entries
```

## 场景 5：磁盘满恢复

```
1. 诊断
   ├─► 检查磁盘使用率
   └─► 确认是 SSTable/日志/还是其他文件占用

2. 清理策略
   ├─► 手动触发 compaction（减少 SSTable 数量）
   │     curl -X POST http://<host>:<status_port>/kvengine/compactor
   │
   ├─► 清理本地缓存（RemoteCached）
   │     └─► 本地缓存可安全删除（从 S3 重新下载）
   │
   └─► 加速 GC
         └─► 调整 safe_point 推进速度
```

## 场景 6：GC 不及时

```
现象：存储使用量持续增长
  │
  ▼ 排查
1. 检查 safe_point 推进:
   └─► PD → 查看当前 safe_point

2. 检查 GC Worker 状态:
   └─► metrics → tikv_gcworker_gc_tasks

3. 检查 Compaction Filter:
   └─► metrics → tikv_gc_compaction_filtered

4. 解决:
   ├─► 如果 safe_point 不推进 → 检查是否有长事务阻塞
   ├─► 如果 GC Worker 慢 → 增加 gc_worker_count
   └─► 如果 compaction filter 未生效 → 检查 enable_compaction_filter 配置
```

## cse-ctl 工具速查

| 命令 | 场景 |
|------|------|
| `unsafe-recover` | 多数副本丢失 |
| `show sst` | SST 文件信息 |
| `show scan-bad-table-file` | 检测损坏文件 |
| `mvcc <key>` | MVCC 版本检查 |
| `check-table <id>` | 数据一致性检查 |
| `resolve-lock` | 清理残留锁 |
| `backup` | 创建备份 |
| `restore` | 从备份恢复 |
| `archive` | 管理归档 |
| `dfsgc` | DFS 文件 GC |

## 参考交叉

- [[recovery-mode]] — 恢复模式特性
- [[backup-restore]] — 备份恢复全流程
- [[rfengine#故障恢复]] — RfEngine 恢复
- [[gc-worker]] — GC Worker
- [[kvengine#DFS]] — DFS 文件管理