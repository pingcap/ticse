# 2F1A (Extended Raft Witness) 总体规划

> 状态：Draft v3
> 日期：2025-06-20（v3 更新）

## 1. 项目概述

在 CSE 中实现 2F1A 部署模式（2 数据副本 + 1 仲裁副本），作为**租户级（keyspace 级别）功能**提供。不同 keyspace 可独立选择 2F1A 或 3F 部署模式，支持灰度上线。

2F1A 的核心价值是 **高可用 + 强一致性 + 成本节约**（相比 3F 节省 1/3 存储成本），而非追求更高性能。

> **关于 2F1A ↔ 3F 在线切换**：经分析，双向切换在技术上是可行的（基于 Simple ConfChange 两步式执行），但实现复杂度较高且不阻塞核心能力。本版本将在线切换从范围内移除，推迟到后期规划。

### 1.1 涉及组件

| 组件 | 仓库 | 改动性质 |
|------|------|---------|
| raft-rs | `~/project/raft-rs` | ✅ 已完成（Extended Raft 算法实现） |
| CSE rfstore | `~/project/cloud-storage-engine` | 核心：集成层、witness 生命周期、gRPC 通信 |
| PD | `~/project/pd-cse` | 调度逻辑、placement rule 适配、旧 witness 代码清理 |

### 1.2 工作量分布

这不是一个纯开发项目。代码只是工程的一小部分。

| 工作类型 | 占比 | 说明 |
|---------|------|------|
| **开发** | ~30% | CSE rfstore 集成 + PD 调度 + Witness 通信 |
| **测试** | ~40% | 单元测试、集成测试、chaos/故障注入、长期稳定性 |
| **文档** | ~15% | 设计文档、用户文档、测试报告文档 |
| **联调与修 bug** | ~15% | 组件间联调、集成问题修复 |

## 2. 阶段拆解

### Phase 0: 设计与工程准备（2 周）

**目标**：设计文档定稿，raft-rs 编译通过，现有测试无回归。

| 任务 | 产出 |
|------|------|
| 设计文档 review 和定稿 | `2f1a-extended-raft-design.md` 最终版 |
| raft-rs 依赖切换 | CSE `Cargo.toml` 指向扩展版 |
| 编译通过 + 现有测试无回归 | `make build` + `cargo test -p rfstore` 通过 |
| 初始用户文档草案 | `2f1a-user-guide.md`（初稿，后续迭代） |

> 性能基线：2F1A 的目标是 HA + 强一致性 + 成本节约（节省 1/3 存储），不是性能提升。性能验证以"正常读写无回归"为准，不建立专门的 3F 性能基线作为硬性对比基准。

**里程碑 M1**：设计定稿，编译通过。

---

### Phase 1: Witness gRPC 通信 + 基础集成（3 周）

**目标**：扩展 RaftMessage proto 支持 WitnessMessage，leader 通过 gRPC 向 witness 发送消息，witness 在 PeerFsm 内联处理。可独立测试。

| 任务 | 产出 |
|------|------|
| 扩展 RaftMessage proto | 新增 WitnessMessage 字段，gRPC 传输 |
| CSE handle_raft_ready 提取 witness_messages | 消息提取 + 通过 gRPC 发送给 witness 节点 |
| Witness 侧 PeerFsm 内联处理 | WitnessMessage 到达时，PeerFsm 直接路由到 Witness 状态机 |
| gRPC 通信链路 | leader → witness 的单跳 gRPC 调用，无需中间存储层 |
| 单元测试 | mock gRPC 链路，覆盖正常写、消息路由、错误处理 |

> **通信模型说明**：Witness 不使用 etcd 轮询。Leader 仅在 **subterm 变化（故障事件）** 或 **leader 选举** 时联系 witness。稳态下 shortcut replication 不联系 witness，witness 消息计数为 0。

**里程碑 M2**：gRPC 通信链路就绪，leader ↔ witness 消息通路打通。

---

### Phase 2: Witness Peer 生命周期 + ConfChange（3 周）

**目标**：Witness peer 能在 CSE 中正确创建、运行、销毁。ConfChangeAddWitness 完整支持。

| 任务 | 产出 |
|------|------|
| Witness peer 初始化（复用 Peer 结构体，is_witness=true） | 复用现有 Peer，设置 witness 标志 |
| Witness peer 创建/销毁 | ConfChange apply 处理 |
| Peer 路由适配 | witness peer 在 PeerFsm 中接收 WitnessMessage（gRPC），内联处理 |
| ConfChangeAddWitness 校验 | check_conf_change 新增分支 |
| 单元测试 | witness 生命周期、消息处理（MsgAppend/MsgVote/MsgHeartbeat） |

**里程碑 M3**：Witness peer 完整运行，能处理 leader 的 shortcut replication 和投票请求。

---

### Phase 3: PD 调度（3 周，可与 Phase 2 并行）

**目标**：PD 能按 keyspace placement rule 调度 2F1A，下发 ConfChangeAddWitness。

| 任务 | 产出 |
|------|------|
| Placement Rule witness role 适配 | `IsWitness=true` → ConfChangeAddWitness |
| 调度 operator | 新增 AddWitness / RemoveWitness operator |
| Region heartbeat 适配 | witness peer 状态正确上报和下发 |
| Keyspace 级别 rule group | PD 支持 per-keyspace placement rule |
| 旧 witness 调度代码清理 | 移除 BecomeWitness/SwitchWitness 等无用代码 |
| PD 侧单元测试 | 调度逻辑、rule 匹配、heartbeat 处理 |

**里程碑 M4**：PD 能成功调度 2F1A region，端到端 witness 上线。

---

### Phase 4: 故障降级与恢复（3 周）

**目标**：Voter 故障时自动降级，witness 参与投票保持可用；voter 恢复后自动 rejoin。

| 任务 | 产出 |
|------|------|
| Replication set 动态调整 | RecentActive 监听，subterm 递增触发降级/恢复 |
| 降级场景验证 | 杀 1 voter，另一个 voter + witness 持续写入 |
| 恢复场景验证 | 恢复 voter 追日志，重新加入 replication set |
| 集成测试 | 完整的降级/恢复测试用例 |

> **不在本阶段范围**：2F1A ↔ 3F 在线切换。经分析该功能可行（Simple ConfChange 两步式），但实现推迟到后期规划。

**里程碑 M5**：故障降级/恢复全部可用。

---

### Phase 5: 深度测试（6-8 周，与 Phase 2-4 部分重叠）

这是项目的重头戏。不是写完代码就结束了，而是要证明它在各种极端条件下是正确的。

> **测试场景规划**：以下列出的是从 grill-me session 中整理出的**初步测试场景设想**，具体测试用例、参数和验收指标将在进入测试阶段时详细制定。测试始终保持 ~40% 的总工作量分配。

#### 5.1 集成测试（2 周）

| 场景 | 说明 |
|------|------|
| 2F1A 正常读写 | 2 voter + 1 witness 稳态读写 |
| 添加/移除 witness | ConfChangeAddWitness 全流程 |
| Keyspace 级别配置 | 不同 keyspace 独立 2F1A/3F |
| 灰度上线 | 指定 keyspace 开启 2F1A，其他不受影响 |
| Voter 故障降级 | 杀 1 voter，另一个 voter + witness 持续写入 |
| Voter 恢复 rejoin | 恢复的 voter 追上日志，重新加入 replication set |
| Witness 故障 | Witness 不可用时，2F 正常工作 |
| 滚动升级 | 3F 集群滚动升级到新版本，全程无中断 |

#### 5.2 Failpoint 测试（2 周）

利用 failpoint 注入故障，验证各种边界条件。

| 场景 | 说明 |
|------|------|
| Witness gRPC 不可达 | leader 向 witness 发送失败，降级投票路径 |
| subterm 变化竞态 | 并发故障注入，验证 replication set 调整正确 |
| leader 选举 + witness 联系 | 选举后 leader 正确联系 witness |
| 网络分区恢复 | 分区恢复后 replication set 收敛 |

#### 5.3 Chaos 长期测试 + Jepsen（2-4 周）

| 类别 | 要求 |
|------|------|
| Chaos 长期测试 | 72h+ 连续运行，随机 kill / 网络抖动 / 磁盘延迟，无 panic/死锁/泄漏 |
| Jepsen 风格一致性 | 网络分区 + 消息丢失 + 重配置组合，验证线性一致性 |

#### 5.4 压力测试 TODO

> **TODO（待实现）**：验证 witness access pattern —— 稳态下 shortcut replication 不联系 witness（witness 消息计数为 0），降级瞬间 witness 被联系一次。需要增加 witness 消息计数器指标，在压测中验证此 access pattern。

**里程碑 M6**：所有测试场景通过，稳定性达标。

---

### Phase 6: 文档与发布（3-4 周，与 Phase 5 重叠）

**目标**：完成三类交付文档，发布就绪。

详见第 7 节文档清单。

**里程碑 M7**：文档定稿，发布就绪。

## 3. 时间估算

### 3.1 各阶段工期

| 阶段 | 工期 | 累计 | 说明 |
|------|------|------|------|
| Phase 0: 设计与准备 | 2 周 | 2 周 | 设计定稿 |
| Phase 1: gRPC 通信 | 3 周 | 5 周 | |
| Phase 2: Witness 生命周期 | 3 周 | 8 周 | |
| Phase 3: PD 调度 | 3 周 | 8-11 周 | 与 Phase 2 并行 |
| Phase 4: 降级与恢复 | 2-3 周 | 10-14 周 | 移除切换后缩短 |
| Phase 5: 深度测试 | 6-8 周 | 14-22 周 | Chaos/Jepsen |
| Phase 6: 文档与发布 | 3-4 周 | 16-24 周 | 与 Phase 5 重叠 |

**总工期（单人）**：约 **16-22 周（4-5.5 个月）**。

### 3.2 时间线（两人并行）

| 人 | 路径 |
|----|------|
| A（CSE 侧） | Phase 0 → 1 → 2 → 4 → 5(CSE 部分) → 6 |
| B（PD 侧） | Phase 0(参与) → 3 → 5(PD 部分) → 6(文档) |

**总工期（两人）**：约 **12-15 周（3-3.5 个月）**。

### 3.3 时间分配

```
开发     ████████░░░░░░░░░░░░░░░░░░░░░░  ~30%
测试     ░░░░░░░░████████████████░░░░░░░  ~40%
文档     ░░░░░░░░░░░░░░░░░░░░█████░░░░░░  ~15%
联调     ░░░░░░░░░░░░░░░░░░░░░░░░████░░░  ~15%
         Week 1                    Week 22
```

## 4. 验收标准

### 4.1 功能验收

| # | 场景 | 验收标准 |
|---|------|---------|
| F1 | 2F1A 正常读写 | 2 voter + 1 witness，读写正常 |
| F2 | 添加/移除 witness | PD 调度 ConfChangeAddWitness，witness 上线/下线 |
| F3 | Keyspace 级别配置 | 不同 keyspace 独立配置 2F1A/3F |
| F4 | 灰度上线 | 指定 keyspace 开启 2F1A，其他 keyspace 不受影响 |
| F5 | Voter 故障降级 | 杀 1 voter，另一个 voter + witness 持续写入，零数据丢失 |
| F6 | Voter 恢复 rejoin | 恢复的 voter 追上日志，重新加入 replication set |
| F7 | Witness 故障 | Witness 不可用时，2F 正常工作 |
| F8 | 滚动升级 | 3F 集群滚动升级到新版本，全程无中断 |

> **后期规划（不在当前范围）**：
> - 2F1A → 3F 在线切换（不停服，切换后 3 voter 正常运行）
> - 3F → 2F1A 在线切换（不停服，切换后 2F1A 正常运行）
>
> 经分析，双向切换技术上可行（Simple ConfChange 两步式），实现推迟到后期规划。

### 4.2 测试验收

| 类别 | 要求 |
|------|------|
| 单元测试 | 覆盖率 ≥ 80%（新增代码） |
| 集成测试 | 所有 F1-F8 场景自动化，纳入 CI |
| Failpoint 测试 | Phase 5.2 中所有场景通过 |
| Chaos 长期测试 | 72h 连续运行无 panic/死锁/泄漏 |
| 一致性验证 | Jepsen 风格测试通过，无数据不一致 |
| Witness access pattern | 稳态下 witness 消息计数为 0，降级瞬间被联系一次（压测验证） |

### 4.3 性能验收

本功能的核心目标是 HA + 强一致性 + 成本节约（节省 1/3 存储），非性能优化。性能验收以"无回归"为准则：

| 指标 | 要求 |
|------|------|
| 正常态读写 | 与 3F 相比无明显回归（同数量级） |
| 降常态写延迟 P99 | < 50ms（witness 参与投票） |
| 资源占用 | 2 voter + 1 witness 相比 3F 节省 ~1/3 存储成本 |

### 4.4 文档验收

| 文档 | 状态要求 |
|------|---------|
| 设计文档 | review 通过，定稿 |
| 用户文档 | 用户能独立按文档操作开启/使用 2F1A |
| 测试报告 | 所有场景有记录，CI 自动化测试有清单 |

## 5. 里程碑

| 里程碑 | 时间点（单人） | 检查内容 |
|-------|---------------|---------|
| M1: 设计定稿 + 编译通过 | Week 2 | 设计文档 review，`make build` 通过 |
| M2: gRPC 通信就绪 | Week 5 | leader ↔ witness gRPC 通信链路打通 |
| M3: Witness 完整运行 | Week 8 | Witness peer 生命周期、消息处理正确 |
| M4: PD 调度可用 | Week 8-11 | 端到端 2F1A region 上线（与 M3 可并行） |
| M5: 降级与恢复可用 | Week 11-14 | 故障降级/恢复功能可用 |
| M6: 深度测试通过 | Week 14-22 | Chaos/Jepsen 全部达标 |
| M7: 文档定稿，发布就绪 | Week 16-22 | 所有文档完成 |

## 6. 关键风险

| 风险 | 概率 | 影响 | 缓解 |
|------|------|------|------|
| raft-rs Extended Raft 算法有未知 bug | 中 | 高 | Phase 0 充分运行 raft-rs 集成测试；Phase 5 Jepsen 验证 |
| Witness gRPC 通信链路复杂度超预期 | 中 | 中 | 基于现有 RaftMessage gRPC 通道扩展，复用成熟链路 |
| Chaos 测试发现严重问题 | 高 | 高 | Phase 5 充分预留时间，发现问题是正常的，修复需要时间 |
| PD 调度逻辑复杂度超预期 | 中 | 中 | PD 有旧 witness 基础设施可参考；Phase 3 可独立推进 |
| 故障降级/恢复边界条件复杂 | 中 | 高 | 充分的 failpoint 测试 + witness access pattern 验证 |
| 工期超预期 | 高 | 中 | Phase 5 测试时间有弹性，可根据情况调整范围 |

## 7. 文档清单

三类核心交付文档：

### 7.1 设计文档（技术）

| 文档 | 阶段 | 路径 |
|------|------|------|
| 详细设计文档 | Phase 0 | `docs/design/2f1a-extended-raft-design.md` |
| 总体规划 | Phase 0 | `docs/design/2f1a-master-plan.md` |
| PD 调度设计 | Phase 3 | pd-cse 仓库内 |
| MAINTAINER_GUIDE 更新 | Phase 6 | `components/rfstore/MAINTAINER_GUIDE.md` |

### 7.2 用户文档（如何使用、成本、权衡、FAQ）

| 文档 | 阶段 | 路径 |
|------|------|------|
| 用户指南 | Phase 4-6 | `docs/user/2f1a-user-guide.md` |
| FAQ | Phase 4-6 | `docs/user/2f1a-faq.md` |

### 7.3 测试报告（测试场景、CI 自动化清单）

| 文档 | 阶段 | 路径 |
|------|------|------|
| 测试报告 | Phase 5 | `docs/test/2f1a-test-report.md` |