# 2F1A (Extended Raft Witness) 设计文档

> 状态：Draft v3
> 日期：2026-06-29
> 组件：raft-rs, CSE rfstore, PD

## 1. 背景与目标

### 1.1 什么是 2F1A

2F1A = 2 Fire（数据副本）+ 1 Arbitrator（仲裁副本）。目标是在 2 副本成本下实现**高可用强一致**——能容忍 1 个节点故障，同时保持 Raft 强一致性语义。相比传统 3 副本方案，节省 1/3 存储成本。

本设计的核心价值是 **HA + Strong Consistency**，而非性能优化。

### 1.2 技术方案：Extended Raft

传统 Raft witness 有根本性缺陷——witness 仍需存储 raft log。Extended Raft 通过引入 replication set 和 subterm 机制解决：

- Witness 不存储 raft log，只维护最小状态 `(term, subterm, last_log_index, last_log_term)`
- Leader 动态调整 replication set，在故障时将 witness 纳入投票集
- 全程保持 3 成员 group，通过 replication set 变化实现 majority 可用

详见 [raft-2F1A 博客](https://github.com/etcd-io/raft/issues/133) 和 raft-rs 中的 `design/extended-raft.md` 设计文档。

> **参考论文**：本方案的算法基础来自 Extended Raft 的学术研究，设计中的"论文 §4.3"、"论文 §4.4"等引用指代该研究论文。详见 raft-rs `design/extended-raft.md` 中的参考文献列表。

### 1.3 设计目标

1. **租户级（keyspace 级别）**：不同 keyspace 可以独立配置 2F1A 或 3F
2. **灰度上线**：支持按 keyspace 粒度逐步开启 2F1A
3. **Witness 存储可插拔**：WitnessStorage trait 抽象，支持 etcd / S3 等多种后端
4. **向后兼容**：不配置 witness 的 region 行为与标准 Raft 完全一致

> **注**：双向 2F1A ↔ 3F 在线切换不在本期范围内，已推迟至后续规划（见 §3.5）。

### 1.4 方案选型

在确定 Extended Raft 方案之前，我们评估了多个技术方向。以下简要记录被否决的方案及其淘汰原因，供后续维护者理解决策背景。

#### 方案 A：共识层 2 副本 + Unsafe Recovery 降级

**思路**：正常态 2 voter，1 个故障时通过 ForceLeader / unsafe recovery 机制绕过 quorum，将存活节点降级为单副本 leader。

**否决原因**：
- 2 副本下 ConfChange 死锁——故障节点无法被正常移除（ConfChange 需要 majority=2 commit，故障节点不可达时永远无法 commit），必须走 unsafe recovery，侵入性大。
- CSE 现有 unsafe recovery 是离线操作（需重启节点，中断 10-30s），无法满足快速恢复要求。
- 网络分区场景下，两个 voter 互相不可达但各自与 PD 连通，PD 无法通过 store 心跳检测 peer 级分区，存在脑裂风险。
- 滚动升级困难——每次重启一个节点即丢失 quorum，需复杂编排。
- 不可用概率是 3 副本的约 67 倍（从年不可用 ~2.6 分钟到 ~17.5 小时），恢复期间存在实际写入中断。

#### 方案 B：共识层 3 副本 + 传统 Raft Witness

**思路**：保持 3 成员 raft group，第 3 个成员为 witness——不存数据、不 apply，只参与投票。

**否决原因**：传统 Raft witness 仍需存储 raft log。在 CSE 架构中，3 副本 apply 进度不一致，不 apply 数据的 witness 日志容易跑得更快。Leader 故障后，witness 可能因日志领先而当选 leader，但 witness 无法提供服务，需要 voter 追日志，导致较长时间不可用，且落后量可能无上界。

#### 方案 C：共识层 3 Voter + 数据层 1 IA（3V+IA）

**思路**：共识层保持 3 voter，但通过 `force_ia` 配置让其中一个节点的数据走 IA（S3 range read），不在本地保存完整 SST。

**否决原因**：
- IA 节点当选 leader 后，compaction 输出文件被当作 IA 处理，数据块读取走 S3 range read，性能浪费严重。
- rfstore 当前没有基于 IA 状态的 leader 选举限制机制（未使用 raft priority）。
- Follower read 无法路由到 IA 节点（PD 不知道 store 的 IA 状态），热数据读取性能受限。
- 本质上是存储分层优化而非共识层优化，可独立于 2F1A 实施（见 `doc/features/` 中的 IA 相关设计），不解决"减少共识副本"的问题。

#### 方案 D：改 raft-rs 实现 OceanBase 式双 quorum

**思路**：fork raft-rs，在 `ProgressTracker` 中引入 `commit_voters` / `election_voters` 双集合——commit 用 2 voter，election 用 2 voter + witness。

**否决原因**：需修改 `maybe_commit()`、`check_quorum()`、`Changer` 等核心模块（~900 行），影响所有 quorum 计算，安全性风险极高，且需永久维护 fork。Extended Raft 方案（方案 E）同样修改 raft-rs，但改动更结构化、有学术界理论支撑，安全性论证更充分。

#### 方案 E（选定）：Extended Raft Witness ✓

Extended Raft 通过 replication set 和 subterm 机制，在算法层原生支持 witness 角色。Witness 不存储 raft log，仅维护最小状态 `(term, subterm, last_log_index, last_log_term)`。全程保持 3 成员 group，故障时通过 replication set 动态调整实现 majority 可用。

**选定原因**：
- **无 ConfChange 死锁**：3 成员 group 始终保持 majority 语义，不存在 2 副本的 commit 陷阱。
- **Witness 零存储开销**：不存 raft log、不存数据，状态量恒定。
- **稳态零通信**：正常路径下 witness 完全不参与复制，仅在 subterm 变更（故障事件）和 leader 选举时被联系。
- **理论完备**：基于学术界 2F1A 论文，安全性有形式化论证。
- **改动可维护**：raft-rs 改动集中在新增模块（`witness.rs`、`tracker.rs` 扩展），不侵入核心 quorum 语义的已有逻辑。

业界 OceanBase、TDSQL、TDengine、MongoDB 均有生产级 2F1A 实现，验证了该模式的可行性。它们的共同特征是仲裁节点在共识协议设计之初就是内建角色——Extended Raft 走的也是这条路。

### 1.5 成本收益

> CSE 采用存算分离架构（S3 为数据持久化主拷贝，本地 SSD 仅做缓存），这使得 2F1A 的成本收益与传统架构不同。

**存储成本**：

| 成本项 | 3→2 副本影响 | 理由 |
|--------|:---:|------|
| S3 存储 | ❌ 不变 | S3 自身有多副本/EC，不随 raft 副本数变化 |
| S3 上传流量 | ❌ 不变 | 存活节点独立 flush，减少副本不减少 flush 量 |
| 本地 SSD（cache + raft log） | ✅ 省 1/3 | 少一个副本的缓存和 raft log |
| 计算资源（CPU/内存） | ⚠️ 轻微 | 少一个副本的 raft 开销，但请求总量不变 |

在 CSE 云模式下，TCO 节省约 **7-15%**（传统自部署为 33%）。大规模集群下绝对值仍可观（100 节点集群约 14-30 万美元/年）。2F1A 的 witness 副本额外开销可忽略（仅维护最小状态，稳态零通信）。

> **注意**：Extended Raft 方案的成本收益与上述分析一致——witness 不存数据、不存 raft log，不产生本地 SSD 和 S3 开销，仅在故障时有一次性的少量 gRPC + 存储写入。

### 1.6 PD 旧 witness 说明

PD 中已有 witness 相关代码（`BecomeWitness` operator、`SwitchWitness` admin command、`Rule.IsWitness` placement 字段等），但**从未真正上线使用**。我们的 Extended Raft witness 可以直接替代这些代码，无需考虑与旧 witness 的兼容性。旧 witness 调度路径将在后续清理中移除。

## 2. 整体架构

```
┌─────────────────────────────────────────────────────────────────────┐
│                              PD (pd-cse)                             │
│                                                                      │
│  Placement Rule（per-keyspace）                                      │
│  ┌─────────────────────────────────────────────┐                    │
│  │ Keyspace A: 2 voter + 1 witness              │                    │
│  │ Keyspace B: 3 voter                          │                    │
│  │ Keyspace C: 2 voter + 1 witness (灰度中)      │                    │
│  └─────────────────────────────────────────────┘                    │
│                                                                      │
│  调度引擎: 通过 ConfChangeAddWitness 添加 witness 成员                │
└──────────────────────────┬──────────────────────────────────────────┘
                           │
           ConfChange / Heartbeat Response (gRPC)
                           │
┌──────────────────────────▼──────────────────────────────────────────┐
│                      CSE rfstore                                     │
│                                                                      │
│  ┌─────────────┐  ┌─────────────┐  ┌──────────────┐                 │
│  │ Voter Peer  │  │ Voter Peer  │  │ Witness Peer │                 │
│  │ (RawNode)   │  │ (RawNode)   │  │ (Peer +      │                 │
│  │ PeerStorage │  │ PeerStorage │  │  Witness)    │                 │
│  │ PeerWorker  │  │ PeerWorker  │  │ PeerWorker   │                 │
│  └─────────────┘  └─────────────┘  └──────────────┘                 │
│                                                                      │
│  WitnessMessage 通过现有 gRPC Transport 传输                          │
│  WitnessStorage Trait (可插拔)                                        │
│  ├── EtcdWitnessStorage (通过 PD etcd)                               │
│  └── S3WitnessStorage (通过 S3 object store)                         │
└──────────────────────────┬──────────────────────────────────────────┘
                           │ RawNode API / Ready
                           │
┌──────────────────────────▼──────────────────────────────────────────┐
│                      raft-rs (已完成)                                 │
│  Extended Raft: Witness / Replication Set / Subterm / WitnessMessage │
└─────────────────────────────────────────────────────────────────────┘
```

### 2.1 核心概念

以下术语贯穿全文设计，在此统一定义：

- **Replication set（复制集）**：raft-rs 中每个半区（incoming/outgoing）的投票者集合。在 2F1A 中，正常态 replication set = 2 voter（witness 被排除）；降级态 replication set = 1 存活 voter + witness（witness 参与 quorum）。Replication set 通过 `change_replication_set()` 动态调整。
- **Subterm（子任期）**：Extended Raft 引入的概念，每次 replication set 发生变更时递增。用于 witness 判断是否需要被重新联系。同一 subterm 内，shortcut replication 生效，witness 无需参与。
- **Degradation trigger（降级触发）**：leader 通过 raft-rs 的 `ProgressTracker.RecentActive` 标志检测 voter 不可达 → 触发 `change_replication_set()` → subterm 递增 → 进入降级态。

### 2.2 Witness 访问模型（核心机制）

**这是理解 2F1A 性能特征的关键**。Witness 不是"持续通信"的副本，而是一个"事件驱动"的仲裁者。根据 raft-rs 中 `maybe_commit()`（raft.rs:1103-1145）的实现，witness 的访问模式分三个阶段：

#### 正常路径（2 个 voter 健康）

Witness **不在** active replication set 中。`one_less_than_quorum_in_replication_set()` 不返回 witness。Leader **从不**联系 witness，零开销。集群行为等同于标准 2 副本 Raft。

#### 降级路径（1 个 voter 宕机）— 新 subterm 的首次写入

1. Leader 检测到 voter 故障 → `change_replication_set()` → subterm 递增
2. `send_append_to_witness()` 通过 gRPC 发送**一条** `WitnessMessage` 给 witness peer
3. Witness peer 持久化 `WitnessHardState`（通过 `WitnessStorage::conditional_save()`）
4. 这是**每个 subterm 变更的一次性操作**

#### 降级稳态（同一 subterm 内持续写入）

首次联系后，`witness_subterm[half] == current_subterm` → **shortcut replication** 在 leader 内存中本地合成 witness 的 ack（raft.rs:1121-1127: `pr.matched = *idx`）：

- **不发送任何 RPC 给 witness**
- **不访问任何外部存储**
- witness 通信为零

#### Witness 被联系的时机（仅两种）

1. **Subterm 变更**（故障事件：voter 宕机、voter 恢复）
2. **Leader 选举**（candidate 需要 witness 投票）

**关键结论**：在一个稳定的降级集群中（1 个 voter 宕机，持续写入），witness 在 voter 宕机时被联系**一次**，之后直到下一个故障事件前**不再被联系**。Witness 的通信开销是 O(故障次数)，而非 O(写入次数)。

### 2.3 降级流程详解

§2.2 描述了 witness 访问模型的三个阶段，本节详细拆解从正常态到降级态的完整转换流程。

#### 降级流程（voter 故障 → 降稳态）

1. **正常态**：2 voter 健康，witness 不在 replication set 中，零通信
2. **Voter B 故障**：leader 通过 `RecentActive` 检测到 B 不可达（raft-rs 的 `ProgressTracker` 维护 `RecentActive` 标志）
3. **Replication set 调整**：`change_replication_set()` 将存活 voter A + witness 组成新的 quorum 配置
4. **Subterm 递增**：`maybe_start_new_subterm()` → subterm+1
5. **首个 commit**：`send_append_to_witness()` 通过 gRPC 发送 `WitnessMessage`（包含当前 committed_index）
   → witness 持久化 `WitnessHardState`（subterm + commit_index）
   → witness 返回确认
   → leader 合成 witness 的 ack，commit 成功
6. **降稳态**（同 subterm 内后续 commit）：
   → `maybe_commit()` 检测 `witness_subterm == current_subterm`
   → shortcut replication：leader 在内存中设置 witness 的 `pr.matched = committed_index`
   → 无 gRPC 调用，无 witness 通信，witness 消息计数为 0
7. **Voter B 恢复**：以 learner 身份追赶日志 → 追上后 ConfChange 提升回 voter → replication set 再次调整 → subterm+1 → 一次性 witness 联系

#### Shortcut replication 机制说明

Shortcut replication 的核心机制：leader 在 `maybe_commit()` 中检测到 `witness_subterm[half] == current_subterm` 时，直接在内存中设置 witness Progress 的 matched 为当前 commit index（raft.rs:1121-1127: `pr.matched = *idx`），合成 witness 的 ack，无需任何网络通信。Witness 仅在 subterm 变更时被联系一次以建立基线，此后直到下一个故障事件前完全静默。

### 2.4 正常态读写路径

理解 2F1A 的正常态行为至关重要——在绝大多数运行时间内，集群处于此状态。

#### 写路径

正常态下，2F1A 的写路径与标准 2 副本 Raft **完全一致**：

1. Client 向 Leader（voter A）发起写入
2. Leader propose → raft log entry 复制到 voter B
3. Voter B ACK → majority（2/2）满足 → commit
4. Leader apply → 写入 memtable → flush 到 S3 → 生成 ChangeSet 通过 raft 复制
5. Voter B apply ChangeSet → 从 S3 加载 SST 元数据到本地

Witness **完全不参与上述流程**。raft-rs 在 `maybe_send_append()` 中跳过 witness peer（`if pr.is_witness { skip }`），不发送任何 `MsgAppend`。witness 消息计数为 0。

#### 读路径

- **Leader read**：与 3F 完全一致，直接读 leader 本地数据
- **Follower read**：可以路由到任意 voter（A 或 B），但不能路由到 witness peer——witness 不存储数据，不服务读请求

#### 与 3F 的行为差异

| 维度 | 3F（3 voter） | 2F1A 正常态 |
|------|:---:|:---:|
| 写 quorum | 2/3 | 2/2 |
| 读副本数 | 3 | 2（witness 不可读） |
| Raft log 复制目标 | 3 个 voter | 2 个 voter（witness 被 skip） |
| 容错能力 | 容忍 1 voter 故障 | 容忍 1 voter 故障（需降级，见 §2.3） |
| Witness 通信 | N/A | 零 |

**关键区别**：3F 在 1 voter 故障后自动继续（剩余 2 voter 仍满足 majority）；2F1A 在 1 voter 故障后需要进入降级流程（replication set 调整 + witness 参与），才能恢复写入。正常运行期间两者对上层透明。

## 3. Keyspace 级别 2F1A

### 3.1 为什么是 keyspace 级别

CSE 是多租户系统，keyspace 是租户隔离的基本单位。不同租户对成本和可用性的需求不同：

- 成本敏感型租户：选择 2F1A，节省 1/3 存储
- 高可用敏感型租户：选择 3F，最大容错能力

### 3.2 实现机制

CSE 的副本决策完全由 PD 控制。KeySpace 级别 2F1A 通过 PD Placement Rule 实现：

```json
// PD Placement Rule 示例
{
  "group_id": "keyspace-1",
  "group_index": 1,
  "rules": [
    {
      "group_id": "keyspace-1",
      "id": "2f1a",
      "start_key": "<keyspace-1 的 key 前缀>",
      "end_key": "<keyspace-1 的 key 前缀 + 1>",
      "role": "voter",
      "count": 2
    },
    {
      "group_id": "keyspace-1",
      "id": "2f1a-witness",
      "start_key": "<同上>",
      "end_key": "<同上>",
      "role": "witness",      // 新增 role 类型
      "count": 1
    }
  ]
}
```

PD 调度引擎看到 witness role 的 rule 后，通过 `ConfChangeAddWitness` 下发变更。CSE 收到后创建 witness peer（复用 `Peer` 结构体，`is_witness=true`）。

### 3.3 PD Placement Rule 扩展

当前 PD 的 `PeerRoleType` 有 `voter` / `leader` / `follower` / `learner`，placement rule 中有 `IsWitness bool` 字段但从未被实际使用。

**改动**：将旧的 `IsWitness` 语义替换为 Extended Raft witness。当 rule 的 `IsWitness=true` 时，PD 通过 `ConfChangeAddWitness` 下发（而非旧的 AddNode + SwitchWitness 路径）。

### 3.4 灰度上线

灰度按 keyspace 粒度推进：

```
阶段 1: 选一个低优先级 keyspace，配置 2F1A placement rule
         → 观察 1-2 周，收集可用性数据
阶段 2: 扩展到 N 个 keyspace
         → 持续监控
阶段 3: 新 keyspace 默认 2F1A（可选）
         → 老的 3F keyspace 保持不变
```

灰度切换不需要停服，只需在 PD 侧修改 placement rule。

### 3.5 2F1A ↔ 3F 切换（推迟至后续规划）

> **本期范围外**。双向在线切换推迟到后续版本规划。但在此记录兼容性分析，证明不存在"不可实现的死角"。

#### 决策：使用 Simple ConfChange（单步变更），不使用 Joint Consensus

**理由**：
1. 每一步的 quorum 计算可预测
2. 调试简单
3. 避免 Joint Consensus + witness 交互的复杂测试

#### 2F1A → 3F 路径

```
1. RemoveNode(witness)  →  2F（2 voter）
2. AddNode(voter)       →  3F（3 voter）
```

每一步都是 Simple ConfChange（单成员变更），无 Joint Consensus 中间态。

#### 3F → 2F1A 路径（供未来参考）

```
1. RemoveNode(voter)    →  2F（2 voter）
2. AddWitness(witness)  →  2F1A（2 voter + 1 witness）
```

同样是 Simple ConfChange。

#### raft-rs 代码确认

- `remove()`（changer.rs）会清除 `cfg.witnesses[0]`
- `make_witness()` 会设置 `cfg.witnesses[0]`
- `apply_conf_change()` 在 `has_witness()` 返回 true 时触发 `maybe_start_new_subterm()`

因此切换路径在算法层完全支持，无需额外修改 raft-rs。

## 4. 各组件改动设计

### 4.1 raft-rs（已完成）

已实现 Extended Raft 全部算法层：

- Proto：`Entry.subterm`、`ConfState.witness`、`ConfChangeAddWitness`、`WitnessHardState`、`WitnessMessage`
- 算法：Replication Set 动态调整、Subterm、Shortcut Replication、Witness 投票
- RawNode：`Ready.witness_messages` + `take_witness_messages()`
- Witness 模块：`Witness` 结构体 + `WitnessStorage` trait

关键算法确认（raft.rs）：
- `maybe_send_append()`：witness peer 被 skip（`if pr.is_paused() || pr.is_witness { skip }`），不会收到标准 `MsgAppend`
- `maybe_commit()`（raft.rs:1103-1145）：实现 shortcut replication，同 subterm 内本地合成 witness ack
- `send_append_to_witness()`：仅 subterm 变更时发送 `WitnessMessage`

### 4.2 CSE rfstore

#### 4.2.1 依赖切换

`Cargo.toml` 的 `[patch.crates-io]` 中 raft-rs 从 tikv/master 切换到扩展版 fork。无 witness 配置时行为不变（subterm=0，replication set=all voters）。

#### 4.2.2 WitnessStorage Trait

```rust
pub trait WitnessStorage: Send + Sync {
    /// 条件保存 witness 硬状态（带 subterm 版本检查，CAS 语义防过期覆盖）。
    /// 仅在 expected_subterm 匹配时写入成功，返回是否写入。
    fn conditional_save(
        &self, region_id: u64, state: &WitnessHardState, expected_subterm: u64
    ) -> Result<bool>;

    /// 读取 witness 硬状态。
    fn load(&self, region_id: u64) -> Result<Option<WitnessHardState>>;
}
```

> **设计说明**：WitnessStorage 仅负责 witness 硬状态的持久化，不负责消息传输。Witness 消息通过 gRPC Transport 传输（见 §4.2.3），不再通过存储层"收件箱"模式。

**EtcdWitnessStorage**（首选实现）：
- Key 设计：`/cse/witness/{region_id}/state`
- 条件写用 etcd TXN（compare subterm）
- 低延迟（< 10ms），PD 内置无需额外部署

**S3WitnessStorage**（可选实现）：
- Key 设计同上，用 S3 conditional write（If-Match ETag）
- 延迟更高（10-50ms），但与存算分离架构一致
- 适合生产环境降低 PD 负载

#### 4.2.3 WitnessMessage 传输

Witness 消息通过**现有 gRPC Transport** 传输，不引入新的通信机制。

**Leader 侧（发送）**：

```
handle_raft_ready()
  → 从 Ready 中提取 witness_messages
  → 每个 WitnessMessage 封装进 RaftMessage（通过新增的 witness_msg 字段）
  → 通过现有 gRPC Transport 发送到 witness peer 所在的 store
```

**Proto 扩展**：

```protobuf
message RaftMessage {
    // ... 现有字段 ...
    WitnessMessage witness_msg = 13;  // 新增字段
}
```

**Witness peer 侧（接收）**：

```
PeerFsm::on_raft_message(msg)
  → if msg.has_witness_msg()
      → dispatch to Witness::process(msg.witness_msg)
      → 不走 Peer::step()（witness 不运行完整 Raft 状态机）
    else
      → 走标准 Peer::step(msg) 路径
```

**WitnessResponse 处理**：

Witness `process()` 返回 `WitnessResponse`，有两种情况：

- **`WitnessResponse::VoteGrant(bool)`**：转换为标准 `eraftpb::Message { msg_type: MsgRequestVoteResponse, reject: !grant }`，通过现有 Transport 发回给 candidate。**无需新增 response proto**。
- **`WitnessResponse::Persist(WitnessHardState)`**：在本地调用 `WitnessStorage::conditional_save()` 持久化状态。

#### 4.2.4 Witness Peer 复用 `Peer` 结构体

Witness peer **复用现有的 `Peer` 结构体**，与 Learner peer 的处理方式一致——不创建独立的 struct。

- `metapb::Peer.is_witness: bool`（proto 中已存在）区分 witness peer
- raft-rs 确保 witness peer 不会收到标准 `MsgAppend`（`maybe_send_append()` 中 `if pr.is_paused() || pr.is_witness { skip }`）
- PeerStorage 正常初始化，但 raft-rs 算法保证不会为 witness peer 存储 raft log entries
- Witness peer 运行在标准的 `PeerWorker` / `PeerFsm` 框架中，通过 `on_raft_message` 路由到 `Witness::process()`

| 维度 | 普通 Voter/Learner Peer | Witness Peer |
|------|------------------------|--------------|
| 结构体 | `Peer` | `Peer`（复用） |
| 标记 | `is_witness = false` | `is_witness = true` |
| Raft 角色 | RawNode（完整 RaftCore） | `Witness`（被动响应器） |
| 存储 | PeerStorage（raft log + KV） | PeerStorage 初始化 + WitnessStorage（元数据） |
| 线程模型 | PeerWorker | PeerWorker（复用） |
| Snapshot | 需要 | 不需要 |
| Read | 服务读请求 | 不服务读 |
| Write | 参与 Raft 复制 | 仅降级时参与投票 |

生命周期管理：
- **创建**：ConfChange apply 时检测 `peer.is_witness`，初始化 `Witness` 实例
- **运行**：随 PeerWorker 正常运行，被动响应 `WitnessMessage`
- **销毁**：ConfChange RemoveNode 时，清理 `Witness` + 后端存储数据

#### 4.2.5 ConfChange 适配

| 变更类型 | 处理 |
|---------|------|
| `AddWitness` | 新增校验分支；apply 时初始化 `Witness` 实例 |
| `RemoveNode`（witness 目标） | 清理 `Witness` + 后端存储 |
| Witness ↔ Voter 切换 | 通过 Remove + Add 组合实现（不支持直接切换） |

`check_conf_change()` 新增 `ConfChangeAddWitness` 校验：确保 region 配置合法（2 voter + 1 witness）。

**涉及的具体文件**：

- `store_fsm.rs`：需要在 ConfChange 处理路径中添加 `ConfChangeType::AddWitness` 分支（参考现有 `AddNode`/`AddLearnerNode` 的处理逻辑，初始化 `Witness` 实例）
- `apply.rs`：`region_apply_conf_change` 函数需要添加 `AddWitness` 处理（更新 region 的 peer 列表，将 witness peer 加入 `region.peers`）

### 4.3 PD（pd-cse）

#### 4.3.1 核心改动

1. **Placement Rule**：`IsWitness=true` 的 rule 触发 `ConfChangeAddWitness` 下发（替代旧的 AddNode + SwitchWitness）
2. **调度引擎**：新增 witness operator——直接下发 `ConfChangeAddWitness`，不走 `BecomeWitness` 路径
3. **Region Heartbeat**：正确识别和上报 witness peer 状态
4. **旧 witness 代码清理**：移除 `BecomeWitness`/`BecomeNonWitness`/`BatchSwitchWitness` 等旧调度逻辑（可选，不阻塞）

#### 4.3.2 调度流程

```
PD 检测到 region 不满足 placement rule（需要 witness）
  ↓
Rule Checker 生成 AddWitness operator
  ↓
Heartbeat response 下发 ChangePeerV2（含 ConfChangeAddWitness）
  ↓
CSE 执行 ConfChange，创建 witness peer（复用 Peer，is_witness=true）
  ↓
Witness 初始化，通过 WitnessStorage 加载状态，加入 raft group
  ↓
下次 heartbeat 上报新配置，PD 确认变更完成
```

#### 4.3.3 Keyspace 级别配置

PD 需要支持按 keyspace 配置不同的 placement rule group。当前 PD placement rule 已经支持按 key range 配置，keyspace 在 key 编码中是前缀（u32），所以天然支持按 keyspace 范围配置 rule。

#### 4.3.4 Witness 放置策略

Witness peer 的 store 放置需要考虑以下约束：

- **不能与 voter 同 store**：witness 和 voter 必须分布在不同 store 上，否则 store 故障会同时丢失 voter 和 witness
- **优先低配 store**：witness 不存数据、不服务读写，可以放在规格较低或负载较轻的节点上，进一步降低成本
- **跨 AZ 放置**：如果集群跨多个 AZ，witness 应放在不同于两个 voter 的 AZ，确保单 AZ 故障时仍有仲裁

PD 的 placement rule 通过 `location_labels` 和 `count` 约束 store 选择。Witness rule 应设置独立的 location 约束，避免与 voter rule 冲突。

#### 4.3.5 Region 心跳适配

PD 通过 region heartbeat 感知 witness peer 的存在和状态：

- **Region meta 下发**：heartbeat response 中的 region 信息需要包含 witness peer 的 `is_witness` 标记，确保 CSE 正确识别
- **Down peer 处理**：witness peer 被 PD 标记为 down 时，不应触发普通的副本补充（add learner → promote），而应直接重新调度 witness。PD 的 region heartbeat handler 需要区分 witness peer 和 voter peer 的 down 处理逻辑
- **Witness 不可用不影响可用性**：witness 故障期间，2F 正常工作（quorum=2/2）。PD 不应因 witness down 而告警集群不可用，但应记录并尽快重新调度

## 5. 兼容性

### 5.1 向后兼容

- **无 witness 的 region**：行为完全不变，subterm 默认 0
- **Proto 兼容**：新增字段使用新 tag number，proto3 未知字段被旧版本忽略
- **滚动升级**：混合版本期间旧节点忽略 witness 相关字段，功能不激活直到所有节点升级完成

### 5.2 滚动升级路径

```
Step 1: 升级 CSE 节点（rfstore 切换到扩展版 raft-rs）
  → 集群行为不变（无 witness 配置 = 标准 Raft）
  → 验证 1-2 天

Step 2: 升级 PD
  → PD 支持 ConfChangeAddWitness 调度
  → 集群行为不变（placement rule 未改）

Step 3: 对第一个 keyspace 配置 2F1A placement rule
  → PD 调度 witness，灰度开始
  → 持续监控

Step 4: 逐步扩展到更多 keyspace
```

### 5.3 版本约束

- Witness peer 必须运行在支持 Extended Raft 的 CSE 版本上
- PD 调度时校验目标 store 的版本，避免将 witness 调度到旧版本节点
- CSE 在收到 `ConfChangeAddWitness` 时校验自身 raft-rs 版本

## 6. 安全性与边界情况

### 6.1 Witness 投票安全约束

**不变量**：CSE **必须**在持久化 `WitnessHardState`（通过 `WitnessStorage::conditional_save()`）成功之后，才能发送 `MsgRequestVoteResponse` 回 candidate。

**如果持久化失败**：
- 投票响应**必须被丢弃**（不发送给 candidate）
- Candidate 会因 election timeout 超时重新发起选举

**为什么**：如果 witness 在持久化前 crash，重启后可能丢失已投票记录，导致对同一 term 的不同 candidate 重复投票 → split brain。

**例外**：`VoteGrant(false)`（拒绝投票）不需要持久化，因为拒绝投票不改变任何 safety-relevant 状态。

### 6.2 Witness 状态一致性保证

**问题**：Witness 的 `WitnessHardState` 通过外部存储（etcd/S3）持久化。如果条件写失败或网络分区，witness 可能使用过期状态。

**方案**：
- raft-rs 的 `conditional_save(expected_subterm)` 保证版本单调性（CAS 语义）
- etcd TXN 的 CAS 保证了原子性
- Witness 投票时会校验 `(term, subterm, last_log_index, last_log_term)` 的新鲜度，过期状态会被拒绝

### 6.3 级联失败（论文 §4.3）

**场景**：罕见的边界情况——witness 持有的状态比存活的 regular server 更新。此时集群无法选出 leader，直到另一个宕机的 server 重启恢复。

**原因**：如果 voter A 宕机，leader 将 witness 纳入 replication set 并推进了 subterm。此时 voter B 也宕机，A 尚未恢复。Witness 的 `(term, subterm, last_log_index, last_log_term)` 可能比刚恢复的 A 更新（如果 A 的 log 落后），导致 A 无法获得 witness 的选票。

**缓解**：论文建议在 witness 端的 `HandleAppendEntriesToWitnessRequest` 中加入适度延迟（如随机 backoff），降低级联失败发生的概率。实践中此场景极罕见（需要多个故障在时间上精确叠加），但需在监控中记录发生次数。

### 6.4 追赶恢复（论文 §4.4）

**场景**：宕机的 voter 恢复重新加入时，如果其 log 落后较多，leader 无法在有限时间内完成 commit（因为 quorum 需要 2 voter，落后的 voter 无法及时 ack）。

**方案**：恢复的 voter 先以 **learner** 角色重新加入，追赶数据，追上后再通过 ConfChange 提升为 voter。2F1A 原生支持 learner 角色，无需额外机制。

```
Voter A 宕机 → 恢复
  ↓
以 learner 角色重新加入（不参与 quorum 计算）
  ↓
Leader 发送 snapshot + raft log 追赶
  ↓
追赶完成（leader 确认 log 连续）
  ↓
ConfChange: learner → voter（Simple ConfChange，触发 subterm 变更）
```

### 6.5 运维场景

#### Region Split

Region 分裂时，新 region 继承原 region 的 peer 配置。如果原 region 有 witness peer，新 region 也会继承 witness peer。PD 负责在新 region 上调度新的 witness 位置（可能不同于原 region），以满足 placement rule 对 store 分布的要求。

#### Region Merge

Region 合并时，被合并 region 的 witness peer 随之销毁。WitnessStorage 中的对应 key（`/cse/witness/{region_id}/state`）需要清理，避免残留无效数据。

#### Witness Storage GC

当 witness 被移除（`ConfChange RemoveNode`）或 region 被销毁时，CSE 需要清理 etcd 中的 `/cse/witness/{region_id}/state` key。清理方式有两种：

- **同步清理**：在 ConfChange 处理逻辑中直接调用 `WitnessStorage::delete()`，确保状态即时回收
- **异步清理**：在 PD 调度的 region 清理流程（如 region tombstone）中批量清理，降低关键路径开销

生产环境建议优先使用异步清理（避免影响 ConfChange 延迟），同步清理作为兜底。

## 7. 监控指标

| 指标 | 说明 |
|------|------|
| `cse_witness_message_count` | Witness 消息收发计数（仅 subterm 变更和选举时） |
| `cse_witness_vote_latency` | Witness 投票延迟分布 |
| `cse_witness_storage_op_latency` | WitnessStorage 操作延迟 |
| `cse_witness_storage_op_failed` | WitnessStorage 操作失败计数 |
| `cse_witness_peer_count` | 当前 witness peer 数量 |
| `cse_raft_replication_set_changes` | Replication set 变更次数 |
| `cse_raft_subterm` | 当前 subterm（per region） |
| `cse_2f1a_degraded_regions` | 处于降级状态的 region 数 |

## 8. 未来扩展

- **S3WitnessStorage**：大规模生产环境的 witness 存储后端
- **2F1A ↔ 3F 在线切换**：基于 Simple ConfChange 的双向切换（见 §3.5 分析）
- **跨集群 witness**：Witness 部署在异地机房，实现跨机房仲裁

## 9. 参考文献

- **Extended Raft 算法**：raft-rs `design/extended-raft.md`——本方案的算法实现文档，含 Replication Set、Subterm、Shortcut Replication 的详细设计
- **etcd-io/raft PR #168**：Extended Raft 原始提案 <https://github.com/etcd-io/raft/pull/168>
- **etcd-io/raft issue #133**：2F1A Witness 支持讨论 <https://github.com/etcd-io/raft/issues/133>
- **方案选型决策记录**：`doc/design/2f1a-investigation-report.md`（调研）、`doc/design/2f1a-debate.md`（正反辩论）、`doc/design/2f1a-cost-benefit-analysis.md`（成本分析）——记录了从方案探索到最终选型的完整决策过程
