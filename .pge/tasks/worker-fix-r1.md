## Task: Fix 2F1A Documents Based on Judge Review (Round 1)

You are fixing issues found by an independent reviewer in two design documents.

### Documents to Fix
1. `/Users/genius/project/cloud-storage-engine/docs/design/2f1a-extended-raft-design.md`
2. `/Users/genius/project/cloud-storage-engine/docs/design/2f1a-master-plan.md`

### Issues to Fix (5 items, prioritized)

#### Fix 1 (CRITICAL): Contradiction between docs — WitnessPeer vs reuse Peer

**Problem**: Design doc §4.2.4 says "Witness peer 复用现有的 Peer 结构体...不创建独立的 struct". But master plan Phase 2 says "WitnessPeer 结构体 | 轻量 peer，持有 Witness 状态机" — implying a separate struct.

**Fix**: In master plan (`2f1a-master-plan.md`), Phase 2 task table, change "WitnessPeer 结构体 | 轻量 peer，持有 Witness 状态机" to align with design doc. Replace with something like "Witness peer 初始化（复用 Peer 结构体，is_witness=true）| 复用现有 Peer，设置 witness 标志".

Read both files to find the exact text and fix it.

#### Fix 2 (IMPORTANT): Degradation flow not walked through step-by-step

**Problem**: The design doc mentions `send_append_to_witness()` on subterm change and "shortcut replication" in steady state, but never walks through the complete degradation transition.

**Fix**: In the design doc, add a new subsection (e.g., §2.2 "降级流程详解") with a step-by-step numbered flow:

```
降级流程（voter 故障 → 降稳态）：

1. 正常态：2 voter 健康，witness 不在 replication set 中，零通信
2. Voter B 故障：leader 通过 RecentActive 检测到 B 不可达（raft-rs 的 ProgressTracker 维护 RecentActive 标志）
3. Replication set 调整：change_replication_set() 将存活 voter A + witness 组成新的 quorum 配置
4. Subterm 递增：maybe_start_new_subterm() → subterm+1
5. 首个 commit：send_append_to_witness() 通过 gRPC 发送 WitnessMessage（包含当前 committed_index）
   → witness 持久化 WitnessHardState（subterm + commit_index）
   → witness 返回确认
   → leader 合成 witness 的 ack，commit 成功
6. 降稳态（同 subterm 内后续 commit）：
   → maybe_commit() 检测 witness_subterm == current_subterm
   → shortcut replication：leader 在内存中设置 witness 的 pr.matched = committed_index
   → 无 gRPC 调用，无 witness 通信，witness 消息计数为 0
7. Voter B 恢复：以 learner 身份追赶日志 → 追上后 ConfChange 提升回 voter → replication set 再次调整 → subterm+1 → 一次性 witness 联系
```

Also explain shortcut replication mechanism explicitly (2-3 sentences):
"Shortcut replication 的核心机制：leader 在 maybe_commit() 中检测到 witness_subterm[half] == current_subterm 时，直接在内存中设置 witness Progress 的 matched 为当前 commit index（raft.rs:1121-1127: `pr.matched = *idx`），合成 witness 的 ack，无需任何网络通信。witness 仅在 subterm 变更时被联系一次以建立基线。"

#### Fix 3 (MODERATE): Missing file references for AddWitness ConfChange

**Problem**: Design doc mentions CSE needs AddWitness handling but doesn't name the specific files.

**Fix**: In design doc §4.2.5 (ConfChange 适配), add explicit file references:
- `store_fsm.rs`: 需要在 ConfChange 处理路径中添加 `ConfChangeType::AddWitness` 分支（参考现有 `AddNode`/`AddLearnerNode` 的处理）
- `apply.rs`: `region_apply_conf_change` 函数需要添加 `AddWitness` 处理（更新 region 的 peer 列表）

#### Fix 4 (IMPORTANT): Undefined core concepts

**Problem**: "Replication set", "subterm lifecycle", and "degradation trigger" are used but never formally defined.

**Fix**: In design doc §2, add a subsection "核心概念" defining:

- **Replication set（复制集）**: raft-rs 中每个半区（incoming/outgoing）的投票者集合。在 2F1A 中，正常态 replication set = 2 voter（witness 被排除）；降级态 replication set = 1 存活 voter + witness（witness 参与 quorum）。
- **Subterm（子任期）**: Extended Raft 引入的概念，每次 replication set 发生变更时递增。用于 witness 判断是否需要被重新联系。同一 subterm 内，shortcut replication 生效，witness 无需参与。
- **Degradation trigger（降级触发）**: leader 通过 raft-rs 的 ProgressTracker.RecentActive 标志检测 voter 不可达 → 触发 change_replication_set() → subterm 递增 → 进入降级态。

#### Fix 5 (MODERATE): Missing operational scenarios — region split/merge + witness GC

**Problem**: No discussion of how witness peers interact with region split/merge, and no witness storage GC mechanism.

**Fix**: In design doc, add a subsection (e.g., §6.5 "运维场景" or in §5 兼容性) covering:

1. **Region Split**: region 分裂时，新 region 继承原 region 的 peer 配置。如果原 region 有 witness peer，新 region 也会继承 witness peer。PD 负责在新 region 上调度新的 witness 位置（可能不同于原 region）。
2. **Region Merge**: region 合并时，被合并 region 的 witness peer 随之销毁。WitnessStorage 中的对应 key 需要清理。
3. **Witness Storage GC**: 当 witness 被移除（ConfChange RemoveNode）或 region 被销毁时，CSE 需要清理 etcd 中的 `/cse/witness/{region_id}/state` key。可在 ConfChange 处理逻辑中同步清理，或在 PD 调度的 region 清理流程中异步清理。

### Instructions
1. Read both documents first to understand current content and find exact text to change
2. Apply all 5 fixes
3. Make sure fixes are consistent across both documents
4. Write in Chinese, matching existing document style
5. Output `DONE` when complete