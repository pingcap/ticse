# 2F1A (Extended Raft Witness) 设计文档

> 状态：Draft v3
> 日期：2025-06-27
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

**Witness 的本质**：在 raft-rs 的实现中，witness 是一个**纯逻辑实体**——确定性的 `Witness::process()` 逻辑 + `WitnessStorage` 中的持久化状态。它不运行完整 RaftCore，不存储 raft log，不存储数据，不是一个独立进程。Witness 的安全保障来自 `WitnessStorage` 的 CAS（基于存储原生 revision）+ 确定性算法，而非"运行在独立节点上"。这意味着 witness **不占用任何 CSE store**，只需要一个高可用的 `WitnessStorage` 后端（CSE 中使用 PD 的 etcd）。

这一特性使得 witness 的部署位置高度灵活：2 台 CSE 机器即可部署 2F1A，witness 状态存放在 PD 的 etcd 中，不依赖第三个 CSE store。

详见 [raft-2F1A 博客](https://github.com/etcd-io/raft/issues/133) 和 raft-rs 中的 `design/extended-raft.md` 设计文档。

> **参考论文**：本方案的算法基础来自 Extended Raft 的学术研究，设计中的"论文 §4.3"、"论文 §4.4"等引用指代该研究论文。详见 raft-rs `design/extended-raft.md` 中的参考文献列表。

### 1.3 设计目标

1. **租户级（keyspace 级别）**：不同 keyspace 可以独立配置 2F1A 或 3F
2. **灰度上线**：支持按 keyspace 粒度逐步开启 2F1A
3. **WitnessStorage 可插拔**：WitnessStorage trait 抽象，默认使用 PD etcd，未来可扩展到 S3 等后端
4. **部署灵活**：witness 不占用 CSE store，2 台机器即可部署 2F1A
5. **向后兼容**：不配置 witness 的 region 行为与标准 Raft 完全一致

> **注**：双向 2F1A ↔ 3F 在线切换不在本期范围内，已推迟至后续规划（见 §3.5）。

### 1.4 方案选型

在确定 Extended Raft 方案之前，我们评估了多个技术方向。以下记录被否决的方案及其淘汰原因，供后续维护者理解决策背景。

#### 方案 A：共识层 2 副本 + Unsafe Recovery 降级

**思路**：正常态 2 voter，1 个故障时通过 unsafe recovery 机制绕过 quorum，将存活节点降级为单副本 leader。

**现状**：CSE 的敏捷模式（自部署、无 PD 调度的精简部署模式）目前就是采用这个方案——2 副本运行，故障时通过 unsafe recovery 恢复。敏捷模式下这套方案是可行的，因为敏捷模式不依赖 PD 持续调度，集群运行期间几乎没有 ConfChange 操作，所以 2 副本固有的 ConfChange 死锁问题在实际中很少触发。

**否决原因（云上 CSE 不适用）**：

云上 CSE 依赖 PD 进行持续的集群调度——负载均衡、副本搬迁、Region split/merge、故障恢复等都是常态。每次调度都涉及 ConfChange，而 2 副本下 ConfChange 存在根本性死锁：

- ConfChange 需要 majority=2 commit 才能生效，但在调度过程中如果目标节点不可达（网络抖动、节点重启、慢节点），这条 ConfChange 永远无法 commit，也无法回退，集群卡死。
- PD 的 balance leader / balance region 调度器假设可以安全地增删副本，但 2 副本下任何调度窗口内的单节点不可用都会导致 quorum 丢失。
- 滚动升级时每次重启一个节点即丢失 quorum，需要复杂的临时扩缩容编排。
- 网络分区场景下，两个 voter 互相不可达但各自与 PD 连通，PD 无法通过 store 心跳检测 peer 级分区，存在脑裂风险。

简而言之：敏捷模式可以无调度地运行，2 副本的缺陷被掩盖；云上 CSE 无法避免持续调度，2 副本的缺陷会被频繁触发。

#### 方案 B：共识层 3 副本 + 传统 Raft Witness

**思路**：保持 3 成员 raft group，第 3 个成员为传统 Raft witness——不存数据、不 apply，但仍需存储 raft log 并参与投票。

**否决原因**：这是 TiKV 已经尝试过并失败的路线。传统 Raft witness 仍需存储 raft log，3 副本 apply 进度不一致时，不 apply 数据的 witness 日志容易跑得更快。Leader 故障后，witness 可能因日志领先而当选 leader，但 witness 无法提供服务，需要 voter 追日志，导致较长时间不可用，且落后量可能无上界。TiKV 的实践经验已经验证了这条路行不通，且 TiKV 与 CSE 架构差异较大（CSE 存算分离，TiKV 数据存本地），不适合直接照搬到云上。

#### 方案 C：共识层 3 Voter + 数据层 1 IA（3V+IA）

IA 是 Infrequent Access，CSE 在实现冷热分离的时候已经有这块的基础设施。

**思路**：共识层保持 3 voter，但通过 `force_ia` 配置让其中一个节点的数据走 IA（S3 range read），不在本地保存完整 SST。

**否决原因**：
- IA 节点当选 leader 后，compaction 输出文件被当作 IA 处理，数据块读取走 S3 range read，性能浪费严重。
- rfstore 当前没有基于 IA 状态的 leader 选举限制机制（未使用 raft priority）。
- Follower read 无法路由到 IA 节点（PD 不知道 store 的 IA 状态），热数据读取性能受限。
- 本质上是存储分层优化而非共识层优化，可独立于 2F1A 实施（见 `doc/features/` 中的 IA 相关设计），不解决"减少共识副本"的问题。

#### 方案 D（选定）：Extended Raft Witness ✓

Extended Raft 通过 replication set 和 subterm 机制，在算法层原生支持 witness 角色。Witness 不存储 raft log，仅维护最小状态 `(term, subterm, last_log_index, last_log_term)`。全程保持 3 成员 group，故障时通过 replication set 动态调整实现 majority 可用。

**选定原因**：
- **无 ConfChange 死锁**：3 成员 group 始终保持 majority 语义，不存在 2 副本的 commit 陷阱。PD 可以像调度普通 3 副本一样安全地调度。
- **Witness 零存储开销**：不存 raft log、不存数据，状态量恒定。
- **稳态零通信**：正常路径下 witness 完全不参与复制，仅在 subterm 变更（故障事件）和 leader 选举时被联系。
- **理论完备**：基于学术界 2F1A 论文，安全性有形式化论证。
- **改动可维护**：raft-rs 改动集中在新增模块（`witness.rs`、`tracker.rs` 扩展），不侵入核心 quorum 语义的已有逻辑。

业界 OceanBase、TDSQL、TDengine、MongoDB 均有生产级 2F1A 实现，验证了该模式的可行性。它们的共同特征是仲裁节点在共识协议设计之初就是内建角色——Extended Raft 走的也是这条路。

### 1.5 PD 旧 witness 说明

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
│  etcd: WitnessStorage 后端 (/cse/witness/{region_id}/state)          │
└──────────────────────────┬──────────────────────────────────────────┘
           ConfChange / Heartbeat Response (gRPC)
                           │
┌──────────────────────────▼──────────────────────────────────────────┐
│                      CSE rfstore                                     │
│                                                                      │
│  ┌─────────────┐  ┌─────────────┐                                   │
│  │ Voter Peer  │  │ Voter Peer  │  ← 只有 2 个 voter，无 witness peer │
│  │ (RawNode)   │  │ (RawNode)   │                                   │
│  │ PeerStorage │  │ PeerStorage │                                   │
│  │ PeerWorker  │  │ PeerWorker  │                                   │
│  └─────────────┘  └─────────────┘                                   │
│                                                                      │
│  handle_raft_ready():                                                │
│    1. 提取 witness_messages → 本地调用 Witness::process()            │
│    2. Witness::process() 读写 WitnessStorage (etcd, CAS 语义)        │
│    3. 响应通过 raft_group.step() 注入                                 │
│                                                                      │
│  无 gRPC witness 消息传输，无 witness peer 实体                       │
│  WitnessStorage Trait (可插拔)                                        │
│  └── EtcdWitnessStorage (通过 PD etcd)                               │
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
2. `send_append_to_witness()` 将 `WitnessMessage` 放入 `Ready.witness_messages`
3. Leader 的 `handle_raft_ready()` 本地调用 `Witness::process()` → 通过 `WitnessStorage::cas_save()` 持久化 `WitnessHardState`（CAS on revision）

#### 降级稳态（同一 subterm 内持续写入）

首次联系后，`witness_subterm[half] == current_subterm` → **shortcut replication** 在 leader 内存中本地合成 witness 的 ack（raft.rs:1121-1127: `pr.matched = *idx`）：

- **不发送任何 RPC**
- **不访问 WitnessStorage**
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
5. **首个 commit**：`send_append_to_witness()` 将 `WitnessMessage` 放入 `Ready.witness_messages`
   → leader 的 `handle_raft_ready()` 本地调用 `Witness::process()`
      → `WitnessStorage::cas_save()` 持久化 `WitnessHardState`（subterm + commit_index, CAS on revision）
   → 响应通过 `raft_group.step()` 注入
   → leader 合成 witness 的 ack，commit 成功
6. **降稳态**（同 subterm 内后续 commit）：
   → `maybe_commit()` 检测 `witness_subterm == current_subterm`
   → shortcut replication：leader 在内存中设置 witness 的 `pr.matched = committed_index`
   → 无 WitnessStorage 访问，witness 消息计数为 0
7. **Voter B 恢复**：以 learner 身份追赶日志 → 追上后 ConfChange 提升回 voter → replication set 再次调整 → subterm+1 → 一次性 witness 联系

#### Shortcut replication 机制说明

Shortcut replication 的核心机制：leader 在 `maybe_commit()` 中检测到 `witness_subterm[half] == current_subterm` 时，直接在内存中设置 witness Progress 的 matched 为当前 commit index（raft.rs:1121-1127: `pr.matched = *idx`），合成 witness 的 ack，无需任何网络通信或存储访问。Witness 仅在 subterm 变更时被联系一次以建立基线，此后直到下一个故障事件前完全静默。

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
- **Follower read**：可以路由到任意 voter（A 或 B）；witness 不是物理 peer，不存储数据，不服务读请求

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

PD 调度引擎看到 witness role 的 rule 后，通过 `ConfChangeAddWitness` 下发变更。CSE leader apply 后，raft-rs 将 witness 加入 `ConfState.witnesses`，但**不创建任何物理 peer**——witness 是纯逻辑成员，其状态由 `WitnessStorage`（etcd）管理。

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

> **本期范围外**。双向在线切换推迟到后续版本规划。但在此记录完整分析，证明不存在"不可实现的死角"。

#### 决策：使用 Joint Consensus（ConfChangeV2），不使用 Simple ConfChange

**理由**：
1. **零风险窗口**——joint 态下任意时刻都有 3 成员仲裁能力，不存在 2F 中间态
2. raft-rs 已完整实现 Joint Consensus + witness 的交互（两个半区独立管理 replication set / witness 投票）
3. PD 编排更简单——一条 ConfChangeV2（enter_joint + auto_leave）替代多步 Simple ConfChange

> **无状态模型的简化**：witness 不创建物理 peer，切换的生命周期管理大幅简化——没有 PeerFsm 创建/销毁、没有 PeerStorage 初始化。RemoveNode(witness) 只需清理 etcd key，AddWitness 只需 raft-rs 更新 ConfState + etcd key 惰性创建。

#### Joint Consensus + Witness 的底层机制

Joint state 下配置分为两个半区，raft-rs 为每个半区独立管理 witness：

```
ConfState {
    voters.incoming: {...}     witnesses[0]: incoming 的 witness (0 = 无)
    voters.outgoing: {...}     witnesses[1]: outgoing 的 witness (0 = 无)
}
```

- **`enter_joint()`**（changer.rs:80）：将 `witnesses[0]` 复制到 `witnesses[1]`（旧配置快照），变更应用到 incoming
- **`leave_joint()`**（changer.rs:121）：清除 outgoing 和 `witnesses[1]`
- **`reset_replication_set()`**（tracker.rs:719）：为两个半区独立构建 replication set，各有自己的 witness / excluded / non_witness_voters
- **`maybe_commit()`**（raft.rs:1108）：对两个半区独立执行 shortcut replication 检查
- **`get_witness_vote_request_readiness()`**（raft.rs:1068）：按 `[incoming_diff, outgoing_diff]` 分别判断两个半区是否需要 witness 投票

Joint quorum 语义（joint.rs:84）：incoming 和 outgoing **同时**满足 majority 才算 Won。

```
majority(C_new) ∩ majority(C_old) → 需要两个半区各自凑齐 quorum
```

> **注意**：Joint Consensus 允许一次变更多个 voter。`simple()` 限制 `symmetric_difference ≤ 1`，但 `enter_joint()` 无此限制——可以在一步中同时 RemoveNode(W) + AddNode(C)。

#### 2F1A → 3F

**ConfChangeV2(enter_joint, auto_leave, [RemoveNode(W), AddNode(C)])**

```
初始:  incoming = {A, B, W}, witnesses[0] = W

enter_joint 后:
  outgoing = {A, B, W}, witnesses[1] = W     ← 旧配置快照
  incoming = {A, B, C}, witnesses[0] = 0     ← remove(W) + make_voter(C)

Joint quorum:
  majority({A,B,C}) = 2  ∩  majority({A,B,W}) = 2
  {A, B} 同时满足两个半区 → 零可用性损失

auto_leave (leader apply 后自动触发):
  outgoing 清除, witnesses[1] = 0
  W 被 remove (不在 incoming 中)
  → CSE 清理 etcd witness 状态: WitnessStorage::delete(region_id)

最终: incoming = {A, B, C} = 3F ✓
```

**故障容错**（joint 期间 B 宕机）：
- incoming {A,B,C}：需要 A+C（2/3），正常 3F quorum
- outgoing {A,B,W}：需要 A+W，witness 机制生效——`change_replication_set()` 排除 B，shortcut replication 联系 witness
- 两个半区各自独立维持 quorum，集群持续可用

#### 3F → 2F1A

**ConfChangeV2(enter_joint, auto_leave, [RemoveNode(C), AddWitness(W)])**

```
初始:  incoming = {A, B, C}, witnesses[0] = 0

enter_joint 后:
  outgoing = {A, B, C}, witnesses[1] = 0      ← 旧配置快照
  incoming = {A, B, W}, witnesses[0] = W      ← remove(C) + make_witness(W)

Joint quorum:
  majority({A,B,W}) = 2  ∩  majority({A,B,C}) = 2
  {A, B} 同时满足两个半区 → 零可用性损失

auto_leave:
  outgoing 清除, witnesses[1] = 0
  C 被 remove (不在 incoming 中)
  → raft-rs: apply_conf_change() 检测 has_witness() → maybe_start_new_subterm()
  → etcd witness 状态惰性创建 (首次 Witness::process 时)

最终: incoming = {A, B, W} = 2F1A ✓
```

**故障容错**（joint 期间 B 宕机）：
- incoming {A,B,W}：需要 A+W，witness 机制生效
- outgoing {A,B,C}：需要 A+C（2/3），正常 3F quorum
- 集群持续可用

#### 与 Simple ConfChange 的对比

| 维度 | Simple ConfChange | Joint Consensus ✅ |
|------|:---:|:---:|
| 2F1A → 3F 步骤 | 3 步（AddLearner → RemoveWitness → PromoteVoter） | 1 步（enter_joint + auto_leave） |
| 3F → 2F1A 步骤 | 2 步（RemoveVoter → AddWitness） | 1 步（enter_joint + auto_leave） |
| 2F 风险窗口 | 不可避免（1~2 raft round，< 1 秒） | **完全消除** |
| joint 期间容错 | N/A | 任一 voter 宕机，两个半区各自降级 |
| raft-rs 支持 | ✅ 已实现 | ✅ 已实现 |
| PD 编排 | 多步 + 等待追赶 | 单步，auto_leave 自动完成 |

> **Simple ConfChange 作为降级路径**：如果未来遇到 Joint Consensus 的边界 bug 需要紧急规避，可以降级为 Simple ConfChange 多步方案。两者在 raft-rs 中都已实现，PD 可以通过配置切换。

#### PD 驱动方式

切换由 PD 发起：修改 keyspace 的 placement rule，PD rule checker 检测到配置不匹配后生成 operator。

**2F1A → 3F**：PD rule 从 `2 voter + 1 witness` 改为 `3 voter`

```
PD 生成 operator:
  1. 选择新 voter 的目标 store (排除已有 voter 的 store)
  2. 分配新 voter peer_id
  3. 下发 ConfChangeV2 (enter_joint, auto_leave=true, changes=[RemoveNode(W), AddNode(C)])
  4. raft-rs auto_leave 自动完成，PD 通过 heartbeat 确认
```

**3F → 2F1A**：PD rule 从 `3 voter` 改为 `2 voter + 1 witness`

```
PD 生成 operator:
  1. 选择要移除的 voter (负载最低 / 即将下线的 store 上的 voter)
  2. 分配新 witness peer_id (store_id=0)
  3. 下发 ConfChangeV2 (enter_joint, auto_leave=true, changes=[RemoveNode(C), AddWitness(W)])
  4. raft-rs auto_leave 自动完成，PD 通过 heartbeat 确认
```

#### raft-rs 代码确认

以下 raft-rs 机制确保 Joint Consensus + witness 路径正确：

- **`enter_joint()`**（changer.rs:80）：`witnesses[1] = witnesses[0]`，将旧配置的 witness 快照到 outgoing
- **`leave_joint()`**（changer.rs:121）：清除 `witnesses[1]` 和 outgoing，保留 `witnesses[0]` 作为最终配置的 witness
- **`check_invariants()`**（changer.rs:387）：校验每个半区的 witness 必须是该半区的 voter——两个方向都通过
- **`reset_replication_set()`**（tracker.rs:719）：为两个半区独立构建 replication set（witness / excluded / non_witness_voters）
- **`maybe_commit()`**（raft.rs:1108）：对两个半区独立执行 shortcut replication——`one_less_than_quorum_in_replication_set()` 同时处理 `replicate_to_witness()` 返回的 `(incoming_needs_witness, outgoing_needs_witness)`
- **`get_witness_vote_request_readiness()`**（raft.rs:1068）：按 `[incoming_diff, outgoing_diff]` 分别判断两个半区是否需要 witness 投票
- **`apply_conf_change()`**（raft.rs:3084）：leader 且 `has_witness()` 返回 true 时触发 `maybe_start_new_subterm()`——joint 态下 `has_witness()` 检查两个半区

所有切换路径在 raft-rs 算法层完全支持，无需额外修改。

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

CAS 条件**必须**基于存储系统的原生版本号（revision / ETag），而非业务字段（subterm）。原因见 §6.1 安全分析：`handle_vote()` 不修改 `last_log_subterm`，如果 CAS on subterm，两个并发 candidate 可以各自 CAS 成功，导致 witness 对同一 term 的不同 candidate 重复投票 → split brain。

```rust
/// 存储系统的版本标记，具体含义由后端实现决定。
/// 对调用方不透明——只需在 load 时获取，cas_save 时传回。
/// - EtcdWitnessStorage: mod_revision
/// - 未来 S3WitnessStorage: ETag
pub struct StorageVersion(Vec<u8>);

pub trait WitnessStorage: Send + Sync {
    /// 加载 witness 硬状态 + 当前版本 token。
    /// 返回 None 表示该 region 的 witness 状态尚未初始化。
    fn load(&self, region_id: u64) -> Result<Option<(WitnessHardState, StorageVersion)>>;

    /// CAS 写入：仅当当前版本 == expected 时写入成功。
    /// 返回 true 表示写入成功，false 表示版本不匹配（被其他写入者抢先）。
    fn cas_save(
        &self,
        region_id: u64,
        state: &WitnessHardState,
        expected: &StorageVersion,
    ) -> Result<bool>;

    /// 无条件删除（用于 ConfChange RemoveNode / Region destroy 清理）。
    fn delete(&self, region_id: u64) -> Result<()>;
}
```

> **设计说明**：WitnessStorage 是 witness 唯一的外部依赖。Witness 消息不通过 gRPC 传输，而是由 leader/candidate 在 `handle_raft_ready()` 中**本地调用** `Witness::process()` 处理（见 §4.2.3）。

**EtcdWitnessStorage**（唯一实现）：
- Key 设计：`/cse/witness/{region_id}/state`
- `load` 返回 `WitnessHardState` + etcd `mod_revision`
- `cas_save` 用 etcd TXN：`IF mod_revision == expected THEN PUT`
- 低延迟（< 10ms），PD 内置无需额外部署
- etcd 自身是 3 副本高可用，满足 witness 对存储可靠性的要求

> **为什么不用 subterm 做 CAS？** `handle_vote()` 只修改 `(term, vote)`，不修改 `last_log_subterm`。如果 CAS on subterm，并发的两个 candidate 各自基于相同的 subterm 做 CAS，都能成功——CAS 条件不成立。使用存储原生的 revision（每次写入都递增）能保证只有一个并发写入者成功。详见 §6.1 安全分析。

#### 4.2.3 Witness 本地处理模型

Witness 消息**不通过 gRPC 传输**。Leader 和 candidate 在 `handle_raft_ready()` 中**本地调用** `Witness::process()` 处理 witness 消息，直接读写 `WitnessStorage`（etcd）。

这是 witness 设计的自然实现方式——raft-rs 的 `Witness::process()` 本身就是纯确定性逻辑，不依赖任何网络身份或进程隔离。安全保障来自 etcd 的 CAS（`cas_save` on `mod_revision`）+ 算法的确定性，而非"运行在独立进程"。

**处理流程**：

```rust
// handle_raft_ready() 中新增 witness 处理
fn handle_witness_messages(
    raft_group: &mut RawNode,
    storage: &dyn WitnessStorage,
    region_id: u64,
) {
    let witness_msgs = raft_group.take_witness_messages();
    for msg in &witness_msgs {
        // 1. 从 etcd 加载当前 witness 状态 + 版本 token
        let (mut witness, version) = match storage.load(region_id)? {
            Some((hs, ver)) => (Witness::from_hard_state(hs), ver),
            None => (Witness::new(witness_id), StorageVersion::initial()),
        };

                // 2. 本地执行确定性逻辑
        let is_pre_vote = msg.msg_type == MessageType::MsgRequestPreVote;

        match witness.process(msg) {
            // Leader 的 append / heartbeat 处理结果
            Some(WitnessResponse::Persist(hs)) => {
                // 3. CAS 写回 etcd（版本检查）
                storage.cas_save(region_id, &hs, &version)?;
            }

            // Candidate 的 request vote 处理结果（pre-vote 或 real vote）
            Some(WitnessResponse::VoteGrant(grant)) if grant && !is_pre_vote => {
                // 4a. Real vote, grant=true：改了 (term, vote)，必须先持久化
                let hs = witness.to_hard_state();
                if !storage.cas_save(region_id, &hs, &version)? {
                    // CAS 失败：另一个 candidate 已抢先写入投票。
                    // 丢弃此 vote response，不注入 raft——避免 split brain。
                    // 当前 candidate 会因缺少 witness 选票而竞选超时。
                    continue;
                }
                // CAS 成功：安全注入 vote response
                let resp = build_vote_response(true);
                raft_group.step(resp)?;
            }

            Some(WitnessResponse::VoteGrant(grant)) => {
                // 4b. 其余情况，无需持久化，直接注入：
                // - Real vote grant=false：拒绝投票不改安全状态
                // - Pre-vote grant=true/false：raft-rs 的 handle_vote(is_pre_vote=true)
                //   不修改 self.vote，按 Raft 语义 pre-vote 不持久化任何状态
                let resp = build_vote_response(grant);
                raft_group.step(resp)?;
            }

            None => {} // 忽略过期消息（stale term 等）
        }
    }
}
```

**两种 WitnessResponse 的处理**：

- **`WitnessResponse::Persist(WitnessHardState)`**：leader 的 `MsgAppend` / `MsgHeartbeat` 处理结果。调用 `WitnessStorage::cas_save()` 写回 etcd（CAS on version 确保 subterm 单调递增）。无需向 raft 注入任何消息——leader 会在下一次 `maybe_commit()` 中检测到 witness 已联系（`witness_subterm == current_subterm`），从而进入 shortcut replication。
- **`WitnessResponse::VoteGrant(true)` + real vote**：`MsgRequestVote` 处理结果。**必须先 `cas_save()` 持久化投票状态**，CAS 成功后才注入 `MsgRequestVoteResponse`。CAS 失败说明另一个并发 candidate 已抢先获得 witness 投票，当前 candidate 丢弃此 response（会因缺少 witness 选票而竞选超时）。
- **`WitnessResponse::VoteGrant` + pre-vote，或 `VoteGrant(false)`**：无需持久化。Pre-vote（`MsgRequestPreVote`）按 Raft 语义不修改 `self.vote`（raft-rs `handle_vote(is_pre_vote=true)` 跳过 `self.vote = msg.from`），不产生持久状态变更。`VoteGrant(false)` 同理。两者直接注入 raft 状态机。

**关键属性**：

- **确定性**：`Witness::process()` 是纯函数，给定相同状态和消息产出相同结果
- **状态共享**：witness 状态存放在 etcd 中，所有 voter 通过 `WitnessStorage` 访问同一份状态
- **并发安全**：两个 voter 同时竞选（相同 term）时，都 load 到相同的 witness 状态和版本，各自 `handle_vote()` 得到 grant=true，但 `cas_save()` 基于存储 revision——只有先写入的 CAS 成功，后写入的 CAS 失败（revision 已变）。失败的一方丢弃 vote response，不会获得 witness 选票。这是 CAS on version 而非 CAS on subterm 的根本原因：`handle_vote()` 不修改 `last_log_subterm`，CAS on subterm 无法区分两个并发写入。
- **无网络传输**：整个流程不涉及任何 gRPC 调用或 RaftMessage 封装

**与 raft-rs 的接口**：

raft-rs 通过 `Ready.witness_messages` 输出需要处理的 `WitnessMessage`，通过 `RawNode::take_witness_messages()` 获取。处理结果通过 `RawNode::step()` 注入。这个接口本身就是传输无关的——raft-rs 不关心消息如何被处理。

#### 4.2.4 ConfChange 适配

Witness 不创建物理 peer，ConfChange 处理比 voter/learner 更简单：

| 变更类型 | 处理 |
|---------|------|
| `AddWitness` | raft-rs 将 witness 加入 `ConfState.witnesses`；**不创建 Peer/PeerFsm/PeerWorker**。WitnessStorage 中初始化空状态（或保持不存在，首次访问时惰性创建） |
| `RemoveNode`（witness 目标） | raft-rs 从 `ConfState.witnesses` 移除；调用 `WitnessStorage` 清理 etcd 中的 witness 状态 |
| Witness ↔ Voter 切换 | 通过 Remove + Add 组合实现（不支持直接切换） |

`check_conf_change()` 新增 `ConfChangeAddWitness` 校验：确保 region 配置合法（2 voter + 1 witness）。

**涉及的具体文件**：

- `peer_storage.rs` / `store_fsm.rs`：ConfChange 处理路径中添加 `ConfChangeType::AddWitness` 分支。与 `AddNode` 不同，**不创建 Peer 实例**——只需更新 region 的 peer 列表（`region.peers` 中添加 witness peer 条目，`is_witness=true`）
- `apply.rs`：`region_apply_conf_change` 函数添加 `AddWitness` 处理（更新 region 的 peer 列表）
- `handle_raft_ready()`：新增 witness 消息处理逻辑（见 §4.2.3）

### 4.3 PD（pd-cse）

#### 4.3.1 Placement Rule 结构

2F1A 的 placement rule 由两条 rule 组成，共用相同的 key range（即 keyspace 的 key 前缀范围），通过 `role` 区分：

```json
[
  {
    "group_id": "keyspace-1",
    "id": "2f1a-voter",
    "start_key": "<keyspace-1 key range start>",
    "end_key": "<keyspace-1 key range end>",
    "role": "voter",
    "count": 2,
    "location_labels": ["zone", "host"]
  },
    {
    "group_id": "keyspace-1",
    "id": "2f1a-witness",
    "start_key": "<同上>",
    "end_key": "<同上>",
    "role": "witness",
    "count": 1
  }
]
```

PD 的 rule checker 对每个 region 计算"期望配置"（2 voter + 1 witness），与实际配置对比后生成调度 operator。`role: "witness"` 是新增的 PeerRoleType，触发 `ConfChangeAddWitness` 而非普通的 `AddNode`。

**Witness 放置**：

Witness 不占用任何 CSE store——它是一个纯逻辑成员，状态由 PD 的 etcd 管理。因此：

- **无需 store 选择**：PD 不需要为 witness 选择目标 store，witness peer 的 `store_id` 设为保留值 0
- **无需跨 AZ 规划**：witness 的可靠性由 etcd 自身的 3 副本高可用保证，不依赖 CSE store 的拓扑
- **无需资源成本**：witness 不消耗 CPU、内存、磁盘，零存储成本

#### 4.3.2 Operator 与调度流程

由于 witness 不占用 store，PD 的调度大幅简化——无需 store 选择、无需搬迁、无需健康检查。

| Operator Step | 触发条件 | 动作 |
|---------------|---------|------|
| `AddWitness` | region 缺少 witness peer | 下发 `ConfChangeAddWitness`（peer_id 新分配，store_id=0） |
| `RemoveWitness` | region 有多余 witness peer | 下发 `ConfChangeRemoveNode`（目标为 witness peer） |

> 不需要 `MoveWitness`——witness 不在 store 上，没有"位置错误"的概念。

**Witness 上线流程**：

```
PD Rule Checker 发现 region 不满足 placement rule（缺少 witness）
  ↓
生成 AddWitness operator（分配 peer_id，无需选择 store）
  ↓
Region heartbeat response 下发 ConfChangeAddWitness
  ↓
CSE leader 执行 ConfChange → raft-rs apply → witness 加入 ConfState
  ↓（不创建物理 peer，不初始化 PeerStorage）
下次 heartbeat 上报新配置（含 witness peer），PD 确认变更完成
```

**Witness 下线流程**（placement rule 变更，如 2F1A → 3F）：

```
PD 检测到 region 不再需要 witness（placement rule 变更）
  ↓
生成 RemoveWitness operator
  ↓
Heartbeat response 下发 ConfChangeRemoveNode（目标为 witness peer）
  ↓
CSE 执行 ConfChange → raft-rs 从 ConfState 移除 witness → 清理 etcd witness 状态
```

#### 4.3.3 与现有调度的交互

Witness 是纯逻辑成员，对 PD 已有的调度器行为**透明**：

**Balance leader**：

Witness 不能成为 leader。由于 witness 不在物理 store 上（store_id=0），PD 的 balance leader 调度器天然不会选择它。无需额外适配。

**Balance region / 副本搬迁**：

Voter 搬迁的标准流程（add learner → learner 追数据 → promote to voter → remove old voter）完全不涉及 witness。Witness 不在 store 上，不存在搬迁冲突问题。

**Store 下线 / 驱逐**：

Witness 不在任何 store 上，store 下线不需要处理 witness peer。只有 voter peer 需要标准的副本搬迁流程。

> 与旧设计的对比：旧设计要求"witness 不能与 voter 同 store"，store 下线时需要搬迁 witness（RemoveWitness + AddWitness）。无状态模型完全消除了这一复杂度。

#### 4.3.4 Region 心跳适配

PD 通过 region heartbeat 感知和下发 witness peer 信息：

- **Region meta 下发**：heartbeat response 中的 region 信息包含 witness peer 条目（`is_witness=true`, `store_id=0`），确保 CSE 正确处理
- **Peer 状态上报**：CSE 在 heartbeat 中上报的 peer 列表包含 witness peer。PD 检查 witness peer 是否存在（而非是否在"正确 store 上"），来决定是否需要调度
- **Witness down 处理**：witness 状态存储在 etcd 中，etcd 自身是 3 副本高可用。如果 etcd 暂时不可用，witness 处理会失败（`WitnessStorage` 操作超时），此时降级态的写入会受阻。但正常态（2 voter 健康）不受影响——witness 不被联系。PD 不需要单独检测 witness 是否 "down"，因为 witness 的可用性等同于 etcd 的可用性，PD 自身依赖 etcd
- **Voter down 处理**：如果 2F1A region 的某个 voter down，PD 的处理逻辑与普通 3 副本 region 相同——等待 `max_peer_down_duration` 后标记为 down peer，触发副本补充。补充新 voter 时，raft-rs 会自动触发 subterm 变更，将 witness 纳入 replication set 以维持 majority

#### 4.3.5 Keyspace 级别配置

PD placement rule 已经支持按 key range 配置。Keyspace 在 key 编码中是前缀（u32），所以天然支持按 keyspace 范围配置 rule group。不同 keyspace 可以独立配置 2F1A 或 3F，实现租户级别的副本策略。

#### 4.3.6 版本校验

Witness 不占用 store，PD 无需为 witness 选择目标 store，因此不需要 witness 专用的 store 版本校验。但 PD 需要确认 cluster 中所有 store 都已升级到支持 Extended Raft 的版本后，才下发 `ConfChangeAddWitness`：
- PD 通过 cluster version 机制确认所有 store 支持 Extended Raft
- 如果集群中存在旧版本 store，暂停 witness 调度，等待滚动升级完成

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

- 所有 CSE store 必须升级到支持 Extended Raft 的版本，才能开启 2F1A
- PD 通过 cluster version 机制确认全局升级完成后，才下发 `ConfChangeAddWitness`
- CSE 在收到 `ConfChangeAddWitness` 时校验自身 raft-rs 版本

## 6. 安全性与边界情况

### 6.1 Witness 投票安全约束

**不变量**：CSE **必须**在持久化 `WitnessHardState`（通过 `WitnessStorage::cas_save()` CAS 成功）之后，才能将 `VoteGrant(true)` 对应的 `MsgRequestVoteResponse` 注入本地 raft 状态机。

**为什么 CAS 必须基于存储 revision 而非业务字段（subterm）**：

`Witness::handle_vote()` 处理投票请求时只修改 `(term, vote)`，**不修改** `last_log_subterm`。如果 CAS 条件检查 `expected_subterm == current.subterm`，以下竞态会导致 split brain：

```
初始 etcd 状态: (term=T, vote=0, subterm=3, rev=R)

Voter A (candidate term T+1):
  load → (term=T, vote=0, subterm=3, rev=R)
  handle_vote → grant=true, 状态变为 (term=T+1, vote=A, subterm=3)
  cas_save(expected=rev R) → 成功！etcd 状态 → (T+1, A, 3, rev=R+1)

Voter B (candidate term T+1，与 A 并发，B 在 A 写入前 load):
  load → (term=T, vote=0, subterm=3, rev=R)
  handle_vote → grant=true, 状态变为 (term=T+1, vote=B, subterm=3)

  如果 CAS on subterm: expected_subterm=3 == current_subterm=3 → 也成功！脑裂
  如果 CAS on revision: expected_rev=R ≠ current_rev=R+1 → 失败，投票被丢弃 ✓
```

存储 revision 在每次写入后都会变化（etcd 的 `mod_revision` 是全局递增），因此 CAS on revision 能正确地保证只有一个并发写入者成功。

**如果持久化失败（CAS 失败）**：
- 投票响应**必须被丢弃**（不注入 `raft_group.step()`）
- Candidate 会因缺少 witness 选票而竞选超时，重新发起选举（term+1）

**例外（无需持久化）**：
- `VoteGrant(false)`：拒绝投票不改变 safety-relevant 状态
- Pre-vote（`MsgRequestPreVote`）：raft-rs 的 `handle_vote(is_pre_vote=true)` 不执行 `self.vote = msg.from`，不产生投票承诺。按 Raft 语义 pre-vote 不持久化任何状态

### 6.2 Witness 状态一致性保证

**问题**：Witness 的 `WitnessHardState` 通过 etcd 持久化。如果 CAS 失败或 etcd 暂时不可用，witness 处理会使用过期状态。

**方案**：
- `WitnessStorage::cas_save()` 基于存储原生 revision 做 CAS，保证并发写入的线性化（linearizability）
- etcd TXN 的原子性保证了 read-modify-write 的不可分割
- Witness 处理逻辑会校验 `(term, subterm, last_log_index, last_log_term)` 的新鲜度，过期消息会被拒绝
- CAS 失败是安全的——调用方丢弃结果，不会将过期状态注入 raft 状态机

### 6.3 级联失败（论文 §4.3）

**场景**：罕见的边界情况——witness 持有的状态比存活的 regular server 更新。此时集群无法选出 leader，直到另一个宕机的 server 重启恢复。

**原因**：如果 voter A 宕机，leader 将 witness 纳入 replication set 并推进了 subterm。此时 voter B 也宕机，A 尚未恢复。Witness 的 `(term, subterm, last_log_index, last_log_term)` 可能比刚恢复的 A 更新（如果 A 的 log 落后），导致 A 无法获得 witness 的选票。

**缓解**：论文建议在 witness 的 `HandleAppendEntriesToWitnessRequest` 处理中加入适度延迟（如随机 backoff），降低级联失败发生的概率。实践中此场景极罕见（需要多个故障在时间上精确叠加），但需在监控中记录发生次数。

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

### 6.5 PD 持续调度中的 Witness 处理

以下场景不是人工运维操作，而是 PD 在日常运行中持续执行的标准调度。由于 witness 是纯逻辑成员（不占用 store），这些场景的处理大幅简化。

#### 6.5.1 Region Split

Region 分裂时，parent region 的 peer 配置被继承到 child regions。如果 parent 有 witness peer，每个 child region 都会继承一份 witness peer。

**需要处理的细节**：

- **Witness peer 继承**：child region 初始即带有 witness peer（`store_id=0`），无需 PD 再次调度。raft-rs 在 split 时复制 `ConfState`（含 `witnesses` 字段），child region 从第一个 entry 开始就是 2F1A 配置。
- **无 store 冲突**：witness 不在物理 store 上（`store_id=0`），不存在 split 后 witness 与 voter 同 store 的冲突问题。旧设计中"split 后需要检查 witness 放置约束"的复杂度完全消除。
- **WitnessStorage 数据继承**：child region 的 witness peer 需要自己的 `WitnessHardState`（key 为 `/cse/witness/{child_region_id}/state`）。split 时 parent 的 witness 状态不能直接复制给 child——child 的 `last_log_index` 从 0 开始，必须重新初始化。CSE 在 split 时为新 child region 创建空的 witness 状态条目。

#### 6.5.2 Region Merge

Region 合并时，source region 的所有 peer（包括 witness）被销毁，数据合并到 target region。

**需要处理的细节**：

- **Source region witness 销毁**：source region 的 witness peer 随 region 一起 destroy。CSE 在 destroy 时需要清理 `WitnessStorage` 中对应的 key（`/cse/witness/{source_region_id}/state`），避免残留。
- **Target region witness 不变**：target region 的 witness peer 不受 merge 影响，继续正常运行。
- **无放置约束检查**：witness 不在 store 上，merge 后无需检查 witness 与 voter 的 store 分布。

#### 6.5.3 副本搬迁（Balance / Eviction）

PD 持续进行副本搬迁以实现负载均衡或 store 驱逐。

**Witness 不参与搬迁**：由于 witness 不在任何 store 上，副本搬迁完全不涉及 witness。Voter 搬迁的标准流程（add learner → promote → remove old voter）不受 witness 存在的影响。旧设计中"witness 与 voter 不能同 store"的约束、"搬迁前先移 witness"的前置检查、"witness 搬迁窗口"的可用性风险，全部消除。

**Store 下线**：store 下线时只需要处理该 store 上的 voter peer。Witness 不在 store 上，无需任何操作。

#### 6.5.4 WitnessStorage 生命周期管理

Witness 的外部存储状态（`WitnessHardState`）有独立的生命周期，需要与 raft group 生命周期同步：

| 事件 | WitnessStorage 操作 | 执行方 |
|------|---------------------|--------|
| ConfChange AddWitness | 惰性创建（首次 Witness::process 时创建空状态） | CSE（handle_raft_ready） |
| ConfChange RemoveNode(witness) | 删除 `/cse/witness/{region_id}/state` | CSE（ConfChange apply） |
| Region 被 destroy | 删除对应 key | CSE（region tombstone） |
| Subterm 变更 | cas_save 更新状态 | CSE（Witness::process） |
| Region Split | 为每个 child 创建空状态 | CSE（split apply） |

**清理方式**：优先使用异步清理（在 ConfChange apply 流程中异步调用 `WitnessStorage::delete()`），避免影响 ConfChange 延迟。同步清理作为兜底——如果异步清理失败，下次该 region 的 ConfChange 或 PD tombstone 流程会再次尝试清理。

## 7. 监控指标

| 指标 | 说明 |
|------|------|
| `cse_witness_message_count` | Witness 消息处理计数（仅 subterm 变更和选举时触发） |
| `cse_witness_vote_latency` | Witness 投票延迟分布（含 etcd 读写） |
| `cse_witness_storage_op_latency` | WitnessStorage 操作延迟 |
| `cse_witness_storage_op_failed` | WitnessStorage 操作失败计数 |
| `cse_witness_region_count` | 当前含 witness 的 region 数量 |
| `cse_raft_replication_set_changes` | Replication set 变更次数 |
| `cse_raft_subterm` | 当前 subterm（per region） |
| `cse_2f1a_degraded_regions` | 处于降级状态的 region 数 |

## 8. 未来扩展

- **S3WitnessStorage**：如果 etcd 负载过高，可扩展 WitnessStorage 后端到 S3（用 conditional write 实现 CAS），将 witness 状态从 etcd 卸载
- **2F1A ↔ 3F 在线切换**：基于 Simple ConfChange 的双向切换（见 §3.5 分析）
- **跨集群 witness**：Witness 部署在异地机房，实现跨机房仲裁

## 9. 参考文献

- **Extended Raft 算法**：raft-rs `design/extended-raft.md`——本方案的算法实现文档，含 Replication Set、Subterm、Shortcut Replication 的详细设计
- **etcd-io/raft PR #168**：Extended Raft 原始提案 <https://github.com/etcd-io/raft/pull/168>
- **etcd-io/raft issue #133**：2F1A Witness 支持讨论 <https://github.com/etcd-io/raft/issues/133>
- **方案选型决策记录**：`doc/design/2f1a-investigation-report.md`（调研）、`doc/design/2f1a-debate.md`（正反辩论）、`doc/design/2f1a-cost-benefit-analysis.md`（成本分析）——记录了从方案探索到最终选型的完整决策过程

## 附录 A：混沌验证结果

### A.1 验证目标

验证 2F1A Extended Raft witness 机制在单节点故障场景下的自动恢复能力：当集群中一个 TiKV voter 被隔离时，业务能否**在不修复故障的前提下**仅凭 witness 投票完成 leader 选举并恢复服务。

### A.2 测试环境

- **部署方式**：`tests/chaos/start-cluster-2f1a.sh` 一键启动
- **集群规模**：PD（tiup 管理）+ 2 个 TiKV（127.0.0.1 / 127.0.0.2）+ TiDB + MinIO + Prometheus + Grafana
- **Region 数量**：~65（全部配置 witness）
- **故障注入方式**：`kill -STOP`（SIGSTOP）冻结目标 TiKV 进程

### A.3 为什么用 SIGSTOP 而非 iptables

在 loopback 环境下，Linux 对所有 outgoing 连接选择 `127.0.0.1` 作为源 IP（无论 bind 地址）。因此 `iptables -s 127.0.0.2` 永远不会匹配。仅用 `-d 127.0.0.2` 会创建**非对称分区**：被"隔离"的节点仍能向 PD/witness 发送心跳和写入，进入 degraded mode 并推进 subterm，导致 witness 状态污染（`last_log_index` 超前于存活 voter），后续选举时 witness 拒绝投票。

SIGSTOP 干净地冻结进程：无心跳、无 witness 更新、无 degraded mode 副作用。

### A.4 验证结果

| 指标 | 结果 |
|------|------|
| 故障前 leader 分布 | Store 1: 11, Store 6: 54 |
| 故障后 leader 分布 | Store 1: 65（全部接管） |
| 新选举 leader 数 | 55 |
| Witness 投票批准 | 110（每个 region 2 票：pre-vote + vote） |
| Witness 投票拒绝 | **0** |
| 首个 leader 选举延迟 | **3 秒**（SIGSTOP 后） |
| 全部 leader 选举完成 | **9 秒**（SIGSTOP 后） |
| SQL 读恢复 | ✓ |
| SQL 写恢复 | ✓ |
| 故障节点是否恢复 | **否**（SIGSTOP 持续，不修复） |

### A.5 单 Region 选举流程（4 毫秒完成）

```
13:14:10.947  starting a new election          (term 7)
13:14:10.947  became pre-candidate              (term 7)
13:14:10.947  broadcasting pre-vote request     (→ Store 6 peer)
13:14:10.948  witness vote=true  ← PRE-VOTE 批准 (approvals=2, rejections=0)
13:14:10.948  became candidate                  (term 8)
13:14:10.948  broadcasting vote request
13:14:10.951  witness vote=true  ← 正式投票批准  (approvals=2, rejections=0)
13:14:10.951  became leader at term 8           ← 完成
```

**关键观察**：witness 在 pre-vote 和正式投票两轮中均立即批准，无需重试。`approvals=2` 表示存活 voter 的自投票 + witness 票，满足 quorum。

### A.6 结论

Extended Raft witness 机制在单 voter 故障场景下**完全可用**：集群在 ~10 秒内自动恢复全部 region 的 leader 选举和 SQL 读写能力，无需修复故障节点。验证脚本位于 `tests/chaos/test-witness-recovery.sh`。