# CSE 2F1A 成本收益再评估：存算分离架构下的伪命题

> 本文基于对 CSE 存储架构的代码级分析，重新评估 2F1A（2 副本 + 仲裁）在云存储引擎架构下的真实成本收益。

---

## 一、核心结论

**在 CSE 存算分离架构下，3 副本 → 2 副本的收益被大幅削弱，而代价不变甚至更大。2F1A 是传统架构下的合理方案，但在存算分离架构下是伪命题。**

建议：**保持 3 副本，通过调整本地 SST cache 大小来控制成本。**

---

## 二、CSE 存储架构事实

以下事实来自代码分析（附文件路径），是成本分析的基础。

### 2.1 数据持久层：S3 只存一份

```
数据写入路径:
  Client → Leader propose → Raft 复制 → Follower ACK → Commit → Apply

Apply 阶段:
  Leader 执行 flush，将 MemTable 转为 SST (L0 files)
  → SST 通过 DFS 上传到 S3
  → 生成 ChangeSet（元数据），通过 Raft 复制给 Follower
  → Follower apply ChangeSet 时只注册元数据（file_id），不重复上传 S3
```

代码证据：
- `kvengine/src/flush.rs:155`：`flush_normal()` 构建 L0 SST，调用 `persist_table()` 上传到 DFS
- `kvengine/src/flush.rs:477`：`persist_table()` 调用 `self.fs.create(file_id, data, ...)`，`fs` 即 S3
- `rfstore/src/store/apply.rs`：Follower apply ChangeSet 时注册 L0Create 元数据，不重复 flush

**结论：无论 3 副本还是 2 副本，S3 上只有一份数据。副本数不影响 S3 存储成本。**

### 2.2 本地磁盘：缓存 + Raft Log

每个 CSE 节点的本地 SSD 存储内容：

| 内容 | 大小 | 性质 | 3→2 能否省 |
|------|------|------|:---:|
| Raft Log (RfEngine WAL) | 几 GB ~ 几十 GB | 共识协议必需 | ✅ 省 1/3 |
| SST 元数据索引 | 几百 MB | 共识协议必需 | ✅ 省 1/3 |
| **SST Cache (BlockCache)** | **可配，几十 GB ~ 几百 GB** | **可选缓存** | **✅ 省 1/3** |
| MemTable | 几 GB | 临时态 | ✅ 省 1/3 |

代码证据：
- `rfengine/src/engine.rs:225`：WAL 写本地磁盘（`wal_dir`/`wal_sync_dir`）
- `kvengine/src/engine.rs:336`：DFS（S3）作为持久层，本地只缓存

**结论：本地 SSD 的主要开销是 SST Cache。Cache 大小可配置（可以很小甚至为 0），想要省钱缩小 cache size 即可。**

### 2.3 节点双重身份：Raft Member + KV Service

每个 CSE 节点同时是：
1. **Raft 成员**——投票、日志复制、参与 quorum
2. **KV Service 提供者**——处理读写请求、执行计算、flush SST 到 S3

**这意味着不能用"低配第 3 节点"来省钱**——因为第 3 个节点也要提供 KV 服务：
- PD 的 balance-leader 可能把 Leader 分配给它 → 该 Region 性能急剧下降
- 节点 1 故障时，第 3 节点被动当选 Leader → 低配节点扛不住
- PD 调度器假设节点同质 → 需要定制调度策略
- 两类节点规格 → 运维复杂度倍增

---

## 三、成本对比

### 3.1 传统架构 vs CSE 架构

```
传统 TiKV（数据存本地磁盘）:
  3 副本 = 3 × 完整数据 = 3TB 数据需要 9TB 本地存储 + 3 台高配机器
  2 副本 = 2 × 完整数据 = 3TB 数据需要 6TB 本地存储 + 2 台高配机器
  节省: 3TB 存储 + 1 台机器 = 33%  ← 值得！

CSE（数据存 S3，本地只缓存）:
  3 副本 = 1 × S3 数据 + 3 × 本地 cache + 3 台机器
  2 副本 = 1 × S3 数据 + 2 × 本地 cache + 2 台机器
  节省: 1 台机器的 cache SSD + 少量 raft 网络流量  ← 有限
```

### 3.2 TCO 分解

| 成本项 | 占 TCO 比例 | 3→2 是否影响 | 节省幅度 |
|--------|:---:|:---:|:---:|
| S3 存储 | 30-40% | ❌ 不变 | 0 |
| S3 上传流量 | 10-15% | ❌ 不变 | 0 |
| 本地 SSD（cache） | 15-20% | ✅ 省 1/3 | 5-7% |
| 计算（CPU/内存） | 20-25% | ✅ 省 1/3 | 7-8% |
| Raft 复制网络 | 5-10% | ✅ 省 1/3 | 2-3% |
| **合计** | | | **~14-18%** |

**对比传统架构 33% 的节省，CSE 的节省约 14-18%，力度减半。**

### 3.3 进一步分析：计算成本不可等比例缩减

上表"计算省 1/3"是乐观估计。实际上：
- 总请求量不变，2 个节点要分担原来 3 个节点的负载
- 每个节点的 CPU/内存配置可能需要提升
- 实际计算成本节省可能只有 5-10%

**修正后的 TCO 节省约 10-15%。**

---

## 四、可用性代价

### 4.1 Quorum 退化

```
3 副本: quorum = 2/3
  - 容忍 1 个节点故障 → 写入不中断
  - 容忍 1 个慢节点 → 不影响写入延迟
  - 容忍 1 个网络分区 → 多数派仍可用

2 副本: quorum = 2/2
  - 0 容错 → 任何节点故障 → 写入立即中断
  - 慢节点拖慢所有写入（每次写都要等它的 ACK）
  - 网络分区 → 双方都无法达成 quorum → 全部不可用
```

### 4.2 故障恢复对比

| 场景 | 3 副本 | 2 副本 |
|------|--------|--------|
| 单节点宕机 | 自动 Leader 切换，<3s 恢复写入 | 写入中断，需 unsafe recovery（ForceLeader + Demote），5-30s |
| 慢节点 | 不影响可用性 | 写入延迟飙升，PD 无法区分"慢"和"死" |
| 网络分区 | 多数派可用 | 全部不可用 |
| 滚动升级 | 逐节点重启，无感知 | 每次重启 = quorum 丢失，需复杂编排 |

### 4.3 定量：不可用概率

假设单节点年故障时间（含维护）为 8 小时（≈99.9% 可用性）：

```
3 副本不可用（≥2 节点同时故障）:
  P(不可用) ≈ C(3,2) × 0.001² × 0.999 + 0.001³
           ≈ 0.003 × 0.001 = 3 × 10⁻⁶
  年不可用时间 ≈ 2.6 分钟

2 副本不可用（≥1 节点故障）:
  P(不可用) ≈ 2 × 0.001 - 0.001² ≈ 0.002
  年不可用时间 ≈ 17.5 小时

差距: 2 副本的不可用时间约为 3 副本的 400 倍
```

**注意：2 副本的 17.5 小时是"需要人工/自动化恢复的时间"，恢复后仍可写入。但恢复期间的 RTO 是实打实的不可用。**

---

## 五、开发成本

让 2 副本可用，需要大量开发工作：

| 开发项 | 估行数 | 复杂度 | 说明 |
|--------|--------|--------|------|
| rfstore ForceLeader 状态机 | ~800 行 | 高 | 从 raftstore 移植，适配 rfstore 架构 |
| rfstore DemoteFailedVoters | ~300 行 | 中 | 在 quorum 破裂时直接修改配置 |
| PD 自动恢复触发 | ~500 行 | 高 | PD unsafe recovery controller 对接 rfstore |
| PD 2 副本感知调度策略 | ~400 行 | 高 | 避免迁移过程中 quorum 破裂 |
| rfstore witness 支持（如选此方向） | ~150 行 | 中 | 跳过 apply + 空 snapshot + 拒绝读写 |
| 测试 | ~2000 行 | - | 单测 + 集成测试 + 混沌测试 |
| **合计** | **~4000+ 行** | | |

**这些开发工作可节省的方式：保持 3 副本，零代码。**

---

## 六、正确的成本优化方向

### 6.1 调小本地 cache（推荐）

```
3 副本不变，每个节点的 SST cache 配额调小:
  - cache miss 时从 S3 拉，延迟增加但功能正常
  - 热数据仍然在本地 cache，冷数据按需加载
  - 零开发成本，一个配置参数搞定
  
  例: cache 从 500GB → 200GB，每节点省 300GB SSD
      3 节点共省 900GB，但保留 3 副本 quorum
```

代码证据：kvengine 的 cache 大小通过 config 控制（`kvengine/src/config.rs`），可在线调整。

### 6.2 存储分级

通过 PD placement rule，将不同 Region 分配不同优先级的 cache 配额：
- 热租户 Region → 大 cache 节点
- 冷租户 Region → 小 cache 节点

3 副本不变，只是节点规格差异化（通过软件层调度，而非硬件层混部）。

### 6.3 S3 侧优化

- S3 生命周期策略：冷数据自动降级到更低存储层级
- S3 智能分层（Intelligent Tiering）
- Compaction 策略优化：减少写放大 → 减少 S3 上传流量

这些不涉及 Raft 副本数，成本收益直接且无可用性代价。

---

## 七、总结

| 维度 | 2F1A 在传统架构 | 2F1A 在 CSE 架构 |
|------|:---:|:---:|
| 存储成本节省 | 33%（省一份完整数据） | ~5-7%（只省一份 cache） |
| TCO 节省 | ~33% | ~10-15% |
| 可用性退化 | 容忍 0 节点故障 | 同左 |
| 开发成本 | 低（协议层原生） | 4000+ 行（unsafe recovery 路径） |
| 慢节点容忍 | ❌ | ❌ |
| 滚动升级 | 复杂 | 复杂 |

**在 CSE 存算分离架构下，数据已经只在 S3 存一份，本地 SSD 只是缓存。把缓存从 3 份减到 2 份省的钱，不抵可用性退化 + 开发成本 + 运维复杂度。正确的省钱方式是缩小每份缓存的大小，而不是减少缓存份数。**

---

## 附录：关键代码路径索引

| 架构事实 | 代码位置 |
|----------|----------|
| SST flush 到 S3 | `kvengine/src/flush.rs:155` (`flush_normal`)，调用 `persist_table` |
| S3 上传实现 | `kvengine/src/flush.rs:477` (`persist_table` → `self.fs.create`) |
| DFS trait 定义 | `kvengine/src/dfs/mod.rs:51` |
| Follower apply ChangeSet（只注册元数据） | `rfstore/src/store/apply.rs` |
| Raft Log 存本地磁盘 | `rfengine/src/engine.rs:225` (`wal_dir`) |
| kvengine cache 配置 | `kvengine/src/config.rs` |
| rfstore 无 witness 代码 | `rfstore/src/store/` (grep "witness" = 0 matches) |
| rfstore apply 跳过逻辑位置 | `rfstore/src/store/apply.rs:903` (`apply_raft_log`) |
| rfstore snapshot 生成 | `rfstore/src/store/peer_storage.rs:477` (`snapshot`) |
| rfstore 读路径 | `rfstore/src/store/peer.rs:2792` (`ready_to_handle_read`) |
| rfstore transfer leader | `rfstore/src/store/peer.rs:3176` (`ready_to_transfer_leader`) |