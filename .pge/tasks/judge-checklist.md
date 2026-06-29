# 2F1A 文档完整性审查 — Judge 输入

你是一个独立审查者。请阅读以下两份设计文档，检查是否有遗漏的重要信息。

## 待审查文档

1. `/Users/genius/project/cloud-storage-engine/docs/design/2f1a-extended-raft-design.md` — 技术设计文档
2. `/Users/genius/project/cloud-storage-engine/docs/design/2f1a-master-plan.md` — 总体规划文档

## 审查标准

以下是设计会话中确认的关键决策点和技术事实。请逐一检查每一点是否在文档中**清晰、准确、无歧义**地体现。标记每一项的状态：✅ 已覆盖 / ⚠️ 部分覆盖 / ❌ 缺失。

### A. Witness 访问模式（最关键）

- [ ] A1: 正常态（2 voter 健康）下 witness 零参与、零通信
- [ ] A2: 降级瞬间（voter 宕机）→ subterm+1 → 第一个 commit 需要 `send_append_to_witness()`，是一次性 gRPC 调用
- [ ] A3: 降稳态（同 subterm 持续写入）→ shortcut replication 在 leader 内存中本地合成 ack（`pr.matched = *idx`），零 witness 通信
- [ ] A4: witness 仅在两种情况下被联系：(1) subterm 变更（故障事件）(2) leader 选举
- [ ] A5: 不存在任何形式的"轮询"机制（持续轮询 etcd 或定期 ping witness 都不存在）
- [ ] A6: 文档中没有暗示 witness 会增加正常态的延迟或开销

### B. 投票安全约束

- [ ] B1: CSE 必须在 `WitnessStorage::conditional_save()` 持久化成功后才能发送 `MsgRequestVoteResponse`
- [ ] B2: 持久化失败时投票响应必须被丢弃（candidate 会 timeout 重试）
- [ ] B3: `VoteGrant(false)` 不需要持久化（拒绝投票不改变 safety 状态）
- [ ] B4: `conditional_save` 使用 CAS 语义（expected_subterm 保证版本单调性）

### C. 传输与路由

- [ ] C1: WitnessMessage 通过扩展 `RaftMessage` proto 的 `witness_msg` 字段（field 13）传输
- [ ] C2: 复用现有 gRPC Transport 基础设施，不需要新的网络通道
- [ ] C3: 接收端在 `PeerFsm::on_raft_message` 中通过 `has_witness_msg()` 分流到 `Witness::process()`
- [ ] C4: `VoteGrant` 响应转换为标准 `MsgRequestVoteResponse`（使用 `reject` 字段），不新增 proto
- [ ] C5: `Persist(WitnessHardState)` 在本地处理，不发回给 leader

### D. 组件设计

- [ ] D1: WitnessPeer 复用现有 `Peer` 结构体（类似 learner），不独立结构体
- [ ] D2: `metapb::Peer.is_witness: bool` 区分 witness peer
- [ ] D3: raft-rs 的 `maybe_send_append()` 对 witness 跳过（`pr.is_witness` 检查）
- [ ] D4: PeerStorage 正常初始化，但 witness peer 不会存储 raft log entries
- [ ] D5: CSE `store_fsm.rs` 需要添加 `ConfChangeType::AddWitness` 分支
- [ ] D6: CSE `apply.rs` 需要添加 `AddWitness` 处理

### E. ConfChange 路径

- [ ] E1: 使用 Simple ConfChange（单步变更），不用 Joint Consensus
- [ ] E2: 决策理由：可预测的 quorum 计算、简化调试、避免 joint+witness 复杂测试
- [ ] E3: PD 发送顺序：2F1A→RemoveNode(witness)→2F→AddNode(voter)→3F
- [ ] E4: `apply_conf_change()` 在移除 witness 后不触发新 subterm（`has_witness()` 返回 false）
- [ ] E5: 2F1A↔3F 双向切换明确标记为本期范围外

### F. WitnessStorage

- [ ] F1: 先实现 etcd 版本，trait 预留 S3 可插拔
- [ ] F2: etcd 通过 PD 延迟更低（选择 etcd 而非 S3 的理由）

### G. 论文边界情况

- [ ] G1: 级联失败（§4.3）：witness 比 voter 更新 → voter 无法当选 → 需等故障 voter 恢复
- [ ] G2: 追赶恢复（§4.4）：恢复 voter 以 learner 身份追赶，追完后 ConfChange 提升为 voter
- [ ] G3: 级联失败的缓解建议（随机 backoff 延迟）

### H. 范围与目标

- [ ] H1: 卖点是 HA + 强一致性 + 成本节约（1/3 存储），不是性能
- [ ] H2: 没有性能基准对比表或 QPS/latency target
- [ ] H3: Keyspace 级别功能，具有灰度发布能力
- [ ] H4: 三类文档交付物：设计文档、用户文档、测试报告
- [ ] H5: 测试占比 ~40%，chaos/jepsen 级别
- [ ] H6: rfstore 是活跃代码路径，不是 raftstore（遗留）

### I. 额外检查（开放性）

- [ ] I1: 文档中是否有技术细节互相矛盾的地方？
- [ ] I2: 是否有关键概念被提到但没有解释（假设读者已了解）？
- [ ] I3: 监控指标是否仍然引用了不存在的"轮询"相关指标？
- [ ] I4: master plan 的时间线是否与移除切换后的范围一致？
- [ ] I5: 是否有其他你认为重要但文档遗漏的技术风险或设计决策？

## 输出格式

请对每个检查项输出状态（✅/⚠️/❌）和简要说明。对于 ⚠️ 和 ❌ 项，请给出具体的修改建议。

最后给出总体判定：
- `APPROVED` — 文档完整，仅有微小的可选改进
- `CHANGES_REQUESTED` — 有重要信息缺失，需要修改

将完整审查结果写入 `/tmp/judge-review-r1.md`。