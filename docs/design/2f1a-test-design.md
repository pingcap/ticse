# 2F1A Extended Raft 测试设计文档

## 1. 现状

### 1.1 Feature 改动范围（三个仓库）

| 仓库 | 新增代码行 | 关键文件 |
|------|-----------|---------|
| raft-rs | ~3230 行 | `src/witness.rs`, `src/tracker.rs`, `src/raft.rs`, `src/raw_node.rs`, `src/confchange/changer.rs`, `proto/proto/eraftpb.proto` |
| CSE (cloud-storage-engine) | ~1161 行 | `components/rfstore/src/store/witness_storage.rs`, `peer.rs`, `store_fsm.rs`, `apply.rs`, `metrics.rs`, `components/raftstore/src/store/util.rs`, `components/cloud_server/src/tikv_server.rs`, `components/test_pd_client/` |
| PD-CSE | ~609 行 | `pkg/schedule/checker/rule_checker.go`, `pkg/schedule/operator/step.go`, `builder.go`, `pkg/schedule/placement/fit.go`, `rule.go`, `pkg/versioninfo/feature.go` |

### 1.2 已有测试覆盖

#### raft-rs（✅ 充分）

`tests/witness_integration.rs` — 40+ 个测试覆盖：proto 序列化、ConfChange AddWitness/RemoveWitness、campaign with witness、shortcut replication、joint state witness 处理、witness module 投票逻辑、不变量校验。

#### PD-CSE（✅ 调度逻辑覆盖好）

- `rule_checker_test.go`: `TestFixRuleExtendedWitnessMissing` / `OrphanRemoval` / `Satisfied`
- `step_test.go`: `TestAddWitness` / `TestRemoveWitness`
- `fit_test.go`: `TestWitnessFitRegion`
- `rule_test.go`: `TestWitnessPeerRoleType`

#### CSE（❌ 核心路径严重缺口）

`tests/cloud_engine/rfstore/test_witness.rs` 仅有 3 个测试（add witness / no physical peer / split inheritance），全部不涉及 witness **功能**验证。

**根本原因**：测试集群未接线 `WitnessStorage`（`ctx.global.witness_storage = None`），`peer.rs::handle_witness_messages()` 在遇到 `None` 时直接 drop 所有 witness 消息。

| CSE 新增代码 | 已有覆盖 | 状态 |
|-------------|---------|------|
| `peer.rs::handle_witness_messages()` (188 行) | 从未被触发 | ❌ 零覆盖 |
| `conf_state_from_region()` witness 字段映射 (17 行) | 无测试 | ❌ 零覆盖 |
| `apply.rs::region_apply_conf_change()` witness 分支 (22 行) | 无测试 | ❌ 零覆盖 |
| `store_fsm.rs` AddWitness handler (104 行) | 仅元数据路径被间接覆盖 | ⚠️ 部分 |
| `witness_storage.rs` (562 行) | 9 个 `#[cfg(test)]` 单测 | ✅ 有覆盖 |

**注意**：CSE 是从 TiKV 改造而来，`components/raftstore/` 下的部分 `#[cfg(test)]` 模块是从 TiKV 继承的死代码，不会在 CSE 的编译配置下运行。本测试设计只关注 2F1A 新增代码的覆盖。

### 1.3 测试基础设施能力盘点

`test_rfstore` 框架现有能力：

| 能力 | API | 可用性 |
|------|-----|--------|
| 进程内模拟集群 | `new_node_cluster(0, count)` | ✅ |
| 停止/重启节点 | `cluster.stop_node(id)` / `cluster.run_node(...)` | ✅ |
| 网络分区 | `cluster.partition(s1, s2)`, `IsolationFilterFactory::new(id)` | ✅ |
| 消息过滤/注入 | `add_send_filter`, `add_recv_filter`, `RegionPacketFilter` | ✅ |
| PD client mock | `TestPdClient` 支持 `must_add_witness()` / `Operator::AddWitness` | ✅ |
| Failpoint | `fail_point!` 宏遍布 rfstore（60+ 处） | ✅ |
| WitnessStorage 接线 | ❌ 测试集群未接线 | **需新增**（需在 `Cluster<T>` 上新增字段 + 方法 + 修改 `run_node()`，详见 §3） |

### 1.4 覆盖率工具

项目已集成 `cargo-llvm-cov`：

```bash
# 单测覆盖率（仅收集 UNIT_TEST_PACKAGES 中的包）
make collect-unit-coverage-data

# 集成测试覆盖率
make collect-integration-coverage-data

# 生成报告
make post-coverage-report  # 输出到 coverage/ 目录，含 HTML + lcov

# L1+L2 合并覆盖率（推荐：一次性运行单测+集成测试并收集覆盖率）
cargo llvm-cov nextest -P coverage -p rfstore --tests --no-report
cargo llvm-cov report --html --output-dir coverage/

# 注意：make 的两个 target 分别收集，手动合并需用 lcov 工具：
# lcov -a unit.info -a integration.info -o merged.info
# genhtml merged.info -o coverage/
```

可使用 lcov 的 `--filter` 或 HTML 报告中的文件级视图，精确查看 2F1A 新增文件的覆盖率。

### 1.5 WitnessStorage 接线缺口

**生产路径**（`cloud_server/src/tikv_server.rs:1022`）：

```rust
if let Some(witness_storage) = create_etcd_witness_storage(&self.config.pd.endpoints, ...) {
    self.system.set_witness_storage(witness_storage);
}
```

**测试路径**：`test_rfstore/src/node.rs` 创建 node 时 **完全没有** 调用 `set_witness_storage`。

`InMemoryWitnessStorage`（`witness_storage.rs`）是 `Send + Sync`（内部 `Mutex`），可通过 `Arc` 共享给集群中所有 node。它已经是 `pub struct`，且 `witness_storage` 模块也是 `pub mod`（`mod.rs`），因此测试 crate 可直接使用，**无需修改可见性**。

## 2. 为什么需要这份测试设计

### 2.1 核心痛点

1. **核心价值主张零验证**：2F1A 的核心价值是 "kill 1 voter → 集群仍可用"，这个场景从未被测试过
2. **WitnessStorage 断链**：所有 witness 消息在测试中被静默丢弃，核心代码路径零覆盖
3. **刚修复的 bug 无回归保护**：`conf_state_from_region()` 不设置 `ConfState.witness` 的 bug 刚修复，但无测试防止回归
4. **by-design 局限性无文档化验证**：级联失败、追赶恢复等场景需要验证 "行为符合预期"（不可用但不脑裂/不丢数据）
5. **CAS 安全性仅覆盖 InMemory 实现**：`EtcdWitnessStorage` 的 CAS 正确性从未被验证

### 2.2 交付风险

- 未验证 witness 投票 CAS 安全性 → 生产环境可能脑裂
- 未验证降级后集群可用性 → 生产环境可能数据不可用
- 未验证重启后配置恢复 → 生产环境可能配置丢失
- 未验证版本兼容性 → 升级/降级可能导致集群不可用

### 2.3 Scope

**In-scope（本测试设计覆盖）**：

- Extended Raft 共识层：witness 投票、降级/恢复、subterm 机制、CAS 安全性
- Raft 存储层（RfStore）：`handle_witness_messages`、`conf_state_from_region`、witness peer 生命周期
- PD 调度层：witness peer placement、rule checker、heartbeat 上报
- 关键 feature 交集：Region Split/Merge、Snapshot、ConfChange（Joint Consensus）、Recovery Mode、Native BR、Leader Lease
- 版本兼容性：升级、降级、mixed version
- 端到端正确性：L3 混沌测试（Counter/Bank/Set/Heap workload + 随机故障注入）

**Out-of-scope（本测试设计不覆盖）**：

- raft-rs 库内部正确性（已有 40+ 测试，覆盖充分）
- PD-CSE 内部调度算法（已有 9 测试，覆盖充分）
- 性能基准测试（本设计包含性能门槛，但不包含完整的 benchmark 框架）
- 多数据中心部署测试（CSE 当前为单数据中心架构）
- Blob Store / DFS / Columnar 的功能正确性（与 2F1A 无直接交集）
- Remote Coprocessor / Worker Scaler / Overload Protector（与 2F1A 无直接交集）

## 3. 测试分层策略

### 三层结构

| 层级 | 环境 | 范围 | 故障手段 | 验收标准 |
|------|------|------|---------|---------|
| **L1: 单测** | `#[cfg(test)]` 模块 | 单模块/单函数 | mock 依赖 | 见 §5 验收标准 |
| **L2: 集成测试** | `test_rfstore` 进程内模拟集群 | 跨模块/跨组件 | `stop_node` / `partition` / failpoint | P0 场景全部通过 |
| **L3: 混沌测试** | 真实进程（单机多进程） | 端到端 | Go 程序 `tests/chaos/` | 正确性不变量 + 降级可用性 |

### 前置工作：WitnessStorage 测试接线

在 L2 测试开始前，需要在 `test_rfstore` 中新增基础设施。`Cluster<T>`（`cluster.rs:150`）当前没有 `witness_storage` 字段，需要以下改动：

**实现清单**：

1. **在 `Cluster<T>` struct 中添加字段**：
   ```rust
   pub struct Cluster<T: Simulator> {
       // ... existing fields ...
       witness_storage: Option<Arc<dyn WitnessStorage>>,
   }
   ```
2. **在 `Cluster<T>` 上添加 setter 方法**：
   ```rust
   pub fn set_witness_storage(&mut self, storage: Arc<dyn WitnessStorage>) {
       self.witness_storage = Some(storage);
   }
   ```
3. **在 `Cluster::run_node()`（`cluster.rs`）中注入**：`RaftBatchSystem::new()` 创建 system 后、传入 `sim.run_node()` 之前，插入：
   ```rust
   if let Some(ws) = &self.witness_storage {
       system.set_witness_storage(ws.clone());
   }
   ```
   - **注意**：`set_witness_storage()` 签名为 `&mut self`，需将现有代码 `let system = RaftBatchSystem::new(...)` 改为 `let mut system = RaftBatchSystem::new(...)`，否则编译报错
   - `RaftBatchSystem::set_witness_storage()` 是 `pub`（`store_fsm.rs:143`），注释明确 "Must be called before `spawn()`"
   - `spawn()` 在 sim 层的 `run_node()` 中调用，所以 system 在传入 sim 前设置即可
   - **不需要改 `Simulator` trait 签名**
4. **`stop_node` + `run_node` 重启时**也需要重新注入（`run_node` 每次创建新的 `RaftBatchSystem`，上述 step 3 会自动覆盖）

> `InMemoryWitnessStorage` 已经是 `pub struct`，`witness_storage` 模块也已是 `pub mod`，测试 crate 可直接使用，无需修改可见性。

### 前置工作：Failpoint 补充

以下场景依赖 failpoint 控制时序或注入故障，但当前代码中 **witness 相关的 failpoint 为零**。测试工程师需要先在代码中添加这些 failpoint，再编写对应测试：

| Failpoint 名称 | 插入位置 | 用途 | 使用场景 |
|---------------|---------|------|---------|
| `witness_cas_save_delay` | `peer.rs::handle_witness_messages` 中 `storage.cas_save()` 调用前 | 注入 100ms-1s 延迟 | F3c（慢 witness storage） |
| `witness_cas_save_err` | `peer.rs::handle_witness_messages` 中 `storage.cas_save()` 调用处 | 注入 CAS 返回 Err | F3（WitnessStorage 不可达） |
| `witness_load_err` | `peer.rs::handle_witness_messages` 中 `storage.load()` 调用处 | 注入 load 返回 Err | F3（WitnessStorage 不可达） |
| `witness_delete_err` | `witness_storage.rs` 的 `delete()` 方法中 | 注入首次 delete 返回 Err，第二次正常 | D6（key 清理重试） |
| `witness_after_cas_before_step` | `peer.rs::handle_witness_messages` 中 `cas_save(Ok)` 之后、`raft_group.step()` 之前 | 模拟 CAS 成功但 step 前进程崩溃 | F6（crash consistency） |

> **`before_subterm_advance`（F1 时序控制）**：此 failpoint 需要插入 raft-rs 的 `raft.rs` 中 `maybe_start_new_subterm` 调用处。但 raft-rs 是外部依赖，不在 CSE 仓库内，添加此 failpoint 需要修改 raft-rs 源码、发布新版本、更新 CSE 的 `Cargo.toml` 依赖。与上述 5 个 CSE 内部 failpoint（直接在 `components/rfstore/` 内添加即可）不同，此改动跨仓库，复杂度显著更高。
>
> **替代方案**（推荐）：在 CSE 侧用进程级控制代替 failpoint（见 §F1 进程级近似方案）。如进程级时序控制精度不足，再评估 raft-rs failpoint。

> **注意**：`handle_witness_messages`（`peer.rs:1928`）当前已有 failpoint import（`use fail::fail_point`），但未在 witness 路径中使用。添加 failpoint 属于测试工作的一部分，不影响 production 行为（failpoint 仅在 `--features failpoints` 时生效）。

接线方式为 **显式开关**（非默认行为）：现有测试使用标准 3F/5F 配置，不含 witness peer，即使接线也不会触发 witness 代码路径。显式开关保持关注点分离。

## 4. 测试场景

### 4.1 L1 单元测试

目标：覆盖新增代码的所有执行路径，不依赖集群基础设施。

#### L1-1: `conf_state_from_region()` witness 字段映射

**被测函数**: `components/raftstore/src/store/util.rs:741`

**测试放置位置**（两种方案）：

- **方案 A**：在 `raftstore/src/store/util.rs` 中**扩展现有 `test_conf_state_from_region`**（`util.rs:1896`）。现有 `gen_region` 辅助函数不支持 `is_witness`，**不要修改共享的 `gen_region`**（会影响其他测试），改为在测试用例内单独构造带 `is_witness=true` 的 peer：
  ```rust
  let mut peer = metapb::Peer::default();
  peer.set_id(witness_peer_id);
  peer.set_role(PeerRole::Voter);
  peer.set_is_witness(true);
  region.mut_peers().push(peer);
  ```
- **方案 B（推荐）**：在 `rfstore` 的测试模块中新建测试，通过 `use raftstore::store::util::conf_state_from_region;` 引入（`rfstore` 已有此 import 模式，见 `peer_storage.rs:28`）。完全独立构造 region，不影响 `raftstore` 的共享测试辅助函数。

无论哪种方案，都需要构造带 `is_witness=true` 的 `metapb::Peer`。

**覆盖率说明**：`conf_state_from_region` 位于 `components/raftstore/`，但 `raftstore` 不在 `UNIT_TEST_PACKAGES`（Makefile 中定义的覆盖率收集包列表）内。L1-1 的单元测试用于**逻辑正确性验证**，不计入覆盖率指标。覆盖率通过 L2 集成测试间接收集——集成测试覆盖率范围为 `-p tests`（Makefile `collect-integration-coverage-data` target），包含全部依赖的覆盖率数据，因此 `raftstore` 中的 witness 分支会在 L2 中被计入。

验证各种 peer role + is_witness 组合下 `ConfState.witness` / `witness_outgoing` 的正确设置：

| 用例 | Region 配置 | 期望 ConfState |
|------|------------|---------------|
| Voter + is_witness | 2 Voter + 1 witness Voter | `witness = witness_peer_id` |
| IncomingVoter + is_witness (joint state) | 2 Voter + 1 IncomingVoter witness | `witness = witness_peer_id` |
| DemotingVoter + is_witness (joint state) | 2 Voter + 1 DemotingVoter witness | `witness_outgoing = witness_peer_id` |
| 无 witness | 3 Voter | `witness = 0`, `witness_outgoing = 0` |
| 混合 | 2 Voter + 1 witness Voter + 1 普通 Learner | `witness = witness_peer_id`, learners 含普通 learner |

#### L1-2: WitnessStorage trait 契约测试

**文件**: `components/rfstore/src/store/witness_storage.rs`

验证 `WitnessStorage` trait 的 **接口契约**（使用 `InMemoryWitnessStorage` 作为测试实现）：

- `cas_save()` 成功路径：返回 `Ok(true)`，state 被写入，version 递增
- `cas_save()` CAS 失败路径：revision 不匹配时返回 `Ok(false)`（非 `Err`）
- `cas_save()` 存储错误路径：返回 `Err(...)`（如后端不可达、序列化失败）
- `cas_save()` 并发竞态：两个并发 `cas_save(expected_rev=R)` 只有一个返回 `Ok(true)`
- `load()` 读取最近写入的状态
- `load()` 不存在的 key 返回 `Ok(None)`（非 error）
- `delete()` 删除后 `load()` 返回 `Ok(None)`
- PreVote 不持久化（`VoteGrant(false)` 不写入）
- VoteGrant(true) 持久化 `(term, vote)`

**类型说明**：`WitnessHardState` 是 protobuf 类型 `raft_proto::eraftpb::WitnessHardState`，包含 `term`、`vote`、`subterm` 等字段。构造方式参考 `witness_storage.rs` 中现有单测（使用 `WitnessHardState::default()` 或通过 `Witness::to_hard_state()` 生成）。

**测试构造说明**：首次 `cas_save` 需要传入 `expected` version 参数，使用 `StorageVersion::initial()` 表示"key 尚不存在"（空 `Vec<u8>`）。后续 CAS 使用前一次成功写入返回的 version。参考 `witness_storage.rs` 中现有单测的用法模式。

**重要说明**：L1-2 验证的是 trait 接口契约的正确性。`InMemoryWitnessStorage` 和 `EtcdWitnessStorage` 是两个独立实现——`InMemoryWitnessStorage` 的 CAS 正确不能保证 `EtcdWitnessStorage` 的 CAS 正确。后者的验证在 L2（通过 PD 的 etcd）和 L3（真实集群）中进行。

#### L1-3: `apply.rs::region_apply_conf_change()` witness 分支

**文件**: `components/rfstore/src/store/apply.rs`（被测函数位于 `apply.rs:2964`）

**可见性说明**：`region_apply_conf_change` 为 `pub(crate)` 可见性，仅在 `rfstore` crate 内可见。测试必须放在 `components/rfstore/src/store/apply.rs` 的 `#[cfg(test)]` 模块内，不能放在外部 test crate 中。

验证 `ConfChangeAddWitness` 变更正确设置 peer 的 `is_witness=true` 并添加到 region peers 列表中。注意：被测函数（`region_apply_conf_change`）只设置 `is_witness` 和 role，不修改或校验 `store_id`——`store_id` 由调用方（PD 创建 peer 时）设置，被测函数保持传入值不变。测试中应在构造输入 peer 时设置 `store_id`，但不应将其作为被测函数的行为断言点。

> **L1-4 已移至 L2 集成测试**：`handle_witness_messages()` 需要 `Peer` + `RaftContext` + `Ready` 完整上下文，构造单测 mock 成本过高。改为在进程内集群中通过行为测试覆盖（参见 L2 场景中 witness 消息处理相关测试）。

### 4.2 L2 集成测试

目标：验证跨模块交互和故障场景下的行为正确性。

**前置**：每个 2F1A 测试在集群创建后调用 `cluster.set_witness_storage(Arc::new(InMemoryWitnessStorage::new()))`。

#### 优先级模型

| 优先级 | 含义 | 场景组 |
|--------|------|--------|
| **P0** | must-have for GA decision，不通过则不可发布 | B1, B2, C1, E1, F1, D5, J1, J2, I1 |
| **P1** | 强烈建议在 GA 前覆盖 | B3, B4, C2, C3, D1, D4, E2, E3, F2, F3, F4, F5, F6, D6, J3, J4, J5, I2, I3 |
| **P2** | 边缘场景或已知限制验证 | A1-A3, D2, D3, F3b, F3c, G1, G2, J6, J7, J8 |

#### A. 基础功能（前置验证）

##### A1: witness 添加后集群正常工作
- 2F 集群 + witness → 读写正常
- 验证 region metadata 包含 witness peer（`is_witness=true`, `store_id=0`）

##### A2: witness 消息正确路由
- 2F1A 集群运行一段时间
- 验证 witness heartbeat 出现在 `ready.witness_messages`（而非 `ready.messages`）
- 验证 `InMemoryWitnessStorage` 中有 witness 状态数据

##### A3: conf_state_from_region 修复验证（重启后配置恢复）
- 2F1A 集群 → stop 全部 node → restart
- 验证重启后 kill 1 voter → 集群仍能通过 witness 降级可用（间接验证 witness 配置已正确恢复）
- 验证读写正常
- **注意**：`has_witness()` 是 raft-rs 内部 `Raft<T>` 的私有方法，CSE 的 `test_rfstore` 不暴露 `Peer` 内部 raft 状态。不能直接断言 `has_witness()`，改用上述行为级验证。

#### B. 降级与恢复（核心路径）

##### B1: kill 非 leader voter → 集群保持可用 ★P0
- 2F1A 集群，leader 在 store 1
- `stop_node(2)`（kill follower）
- 验证 `must_put` 成功（写入可达）
- 验证 `get` 成功（读取可达）
- 验证 witness 消息被处理（通过 metrics `tikv_rfstore_witness_message_total` 递增间接验证）

##### B2: kill leader → 新 leader 通过 witness 投票当选 ★P0
- 2F1A 集群，leader 在 store 1
- `stop_node(1)`（kill leader）
- 验证 store 2 上的 follower 通过 witness 投票成为新 leader
- 验证 `must_put` / `get` 成功

##### B3: kill 1 voter → 恢复 → 集群回到正常 2F1A 模式
- `stop_node(2)` → 等待降级 → `run_node(2)`
- 验证 voter 重新加入后集群恢复正常 quorum=2 操作
- 验证 subterm 在恢复后正确推进

##### B4: kill 1 voter → 持续写入 → 恢复 → 数据一致
- `stop_node(2)` → 写入 N 条 → `run_node(2)` → 等待追赶
- 验证恢复的 node 上数据与 leader 一致

#### C. 网络分区

##### C1: leader 被隔离 → 剩余 voter + witness 选出新 leader ★P0
- 2F1A 集群，leader 在 store 1
- `add_send_filter(IsolationFilterFactory::new(1))`（隔离 store 1）
- 验证 store 2 上的 follower + witness 选出新 leader
- 验证写入可达

##### C2: 两 voter 互相分区 → 无双 leader
- `cluster.partition(vec![1], vec![2])`
- 验证最多只有一个 leader（witness 只能给一个 candidate 投票，CAS 保证）
- 验证只有能联系 witness 的一方可以成为 leader

##### C3: 分区恢复 → 集群收敛
- `partition(vec![1], vec![2])` → 等待选举 → `clear_send_filters()`
- 验证旧 leader step down，新配置收敛
- 验证数据一致

#### D. 生命周期交互

##### D1: region split 时 kill 1 voter → 子 region 都能降级
- 2F1A 集群 → split → `stop_node(2)`
- 验证两个子 region 都有 witness 且都能降级工作

##### D2: leader transfer with witness
- 2F1A 集群 → `must_transfer_leader` 到另一个 voter
- 验证 transfer 成功
- 验证 transfer 后 witness 配置不变

##### D3: witness removal（2F1A → 3F 升级路径）
- 2F1A 集群 → `must_remove_peer(witness_peer)`
- 验证 witness 被移除后集群以 3F 模式工作
- 验证 kill 1 voter 后集群仍可用（3F quorum=2，证明 witness 已不在配置中——如果 witness 仍在，kill 1 voter 后是 1 voter + witness 的降级态，而非正常 3F）

##### D4: region merge 时 witness 处理
- 两个 2F1A region → merge
- 验证 source region 的 witness 状态被清理
- 验证 target region 的 witness 不受影响

##### D5: 降级态下的 ConfChange（核心运维操作）★P0
- **场景**：2F1A 集群 kill 1 voter → 处于降级态（1 voter + witness）→ 能否执行 ConfChange 添加新 voter？
- **背景**：这是降级态下的核心运维操作——通过添加新 voter 恢复冗余。2F 固有的 ConfChange 需要 majority=2 commit，降级态的 majority 是 `{voter + witness}`。
- **验证**：
  - 降级态 AddNode（learner）是否成功
  - learner 追上后 promote 为 voter 是否成功
  - 如果不支持：记录为已知限制，给出手动恢复流程
- **关联**：与 F2（追赶恢复）密切相关

##### D6: WitnessStorage key 清理
- **场景**：region destroy / ConfChange RemoveNode(witness) 后，WitnessStorage 中的 `/cse/witness/{region_id}/state` 应被删除
- **验证**：
  - region destroy 后 key 被清理（用 failpoint 注入首次 delete 失败 → 重试成功）
  - region merge 后 source region 的 key 被清理
  - ConfChange RemoveNode(witness) 后 key 被清理
  - 孤儿 key 不会导致 etcd 数据膨胀

#### E. 重启与持久化

##### E1: kill 1 voter → restart → conf_state_from_region 正确恢复 ★P0
- 2F1A 集群 → `stop_node(2)` → `run_node(2)`
- 验证 restart 后 kill 另一个 voter → 集群仍能通过 witness 降级可用（间接证明 witness 配置已恢复）
- **这是刚修复的 bug 的回归保护测试**
- **注意**：`has_witness()` 是 raft-rs 内部方法，无法从 `Cluster<T>` 直接访问，改用行为级断言。

##### E2: 全部节点重启 → witness 配置恢复
- 2F1A 集群 → `stop_node` 全部 → `run_node` 全部
- 验证所有节点重启后 witness 配置正确恢复
- 验证新 leader 选出后 subterm 机制正常

##### E3: leader 重启后 subterm 机制正常
- 2F1A 集群 → kill leader → restart → 新 leader 选出
- 验证新 leader 的 `maybe_start_new_subterm` 正常执行

#### F. 已知局限性场景（by-design，验证行为+记录恢复预案）

##### F1: 级联失败 ★P0
- **目标场景时序**：stop(A) → B + witness 降级，B 成为 leader，推进 subterm → stop(B) → run(A)
- **验证 A**：A 恢复但 log 落后 → 无法获得 witness 选票 → 集群不可用
- **安全不变量**：不脑裂，不丢已 commit 的数据
- **恢复预案**：等 B 恢复，或手动 unsafe recovery
- **进程级近似方案**（实际执行步骤）：
  1. `stop_node(A)` → B 降级为 leader（对应目标时序"stop A"）
  2. 在降级态持续写入，确保 B 推进 subterm（对应"B 推进 subterm"）
  3. `stop_node(B)` → 此时集群完全不可用（对应"stop B"）
  4. `run_node(A)` → A 恢复但 log 落后于 witness（对应"run A"）
  5. 验证 A 无法当选 leader（集群仍不可用）
- **局限**：进程级方案无法精确控制 B 推进 subterm 的时机。如需更精确的时序控制，需评估在 raft-rs 中添加 `before_subterm_advance` failpoint（跨仓库改动，见 §3 Failpoint 补充说明）

##### F2: 追赶恢复
- stop(A) 较长时间 → A 的 log 严重落后 → run(A)
- 验证 A 以正确角色重新加入（设计文档建议 learner 角色）
- 验证 A 追上后集群恢复正常
- **Phase 0 spike**：调查当前实现是否支持自动 learner 追赶路径。这决定 F2 的测试预期：
  - **如果支持**：验证 A 自动以 learner 身份加入，追上日志后 PD promote 为 voter
  - **如果不支持**：验证 A 不会被错误提升为 voter（保持 learner 或拒绝加入），PD rule checker 正确调度。同时记录为已知限制，给出手动恢复流程

##### F3: witness storage 不可达 → 优雅降级
- 2F1A 集群正常运行 → mock witness storage 返回错误（`cas_save` 全部失败）
- **实现方式**：编写一个 `FailingWitnessStorage` mock（实现 `WitnessStorage` trait，`witness_storage.rs:35`），所有方法返回 `Err`，在集群启动时通过 `cluster.set_witness_storage(Arc::new(FailingWitnessStorage))` 注入。最小骨架：
    ```rust
  use tikv_util::box_err;

  pub struct FailingWitnessStorage;
  impl WitnessStorage for FailingWitnessStorage {
      fn load(&self, _region_id: u64) -> Result<Option<(WitnessHardState, StorageVersion)>> {
          Err(box_err!("failing witness storage"))
      }
      fn cas_save(&self, _region_id: u64, _state: &WitnessHardState, _expected: &StorageVersion) -> Result<bool> {
          Err(box_err!("failing witness storage"))
      }
      fn delete(&self, _region_id: u64) -> Result<()> {
          Err(box_err!("failing witness storage"))
      }
  }
  ```
- 验证：2F 正常操作不受影响（读写正常）
- 验证：降级路径暂时不可用（kill 1 voter 后集群不可用，因为 witness 无法投票）
- 恢复 witness storage → 验证降级路径恢复

##### F3b: PD 后端可用性（真实 PD 重启）
- 2F1A 集群正常运行 → 重启 PD 进程（etcd 内置高可用，单节点 PD 重启即可测试）
- 验证：2F 正常读写不受影响（PD 短暂不可达期间，已 elected 的 leader 继续服务）
- 验证：降级路径在 PD 不可达期间暂时不可用（WitnessStorage 写入失败）
- PD 恢复后降级路径自动恢复
- **优先级**：P2（PD 内置 etcd 高可用已充分验证，此处验证 CSE 集成层行为）

##### F3c: 慢 witness storage（延迟注入）
- 通过 failpoint 在 `cas_save` 路径注入 100ms-1s 延迟
- 验证：2F 写入延迟影响在可接受范围（不阻塞 raft ready 处理循环）
- 验证：`handle_witness_messages` 的 `load` + `cas_save` 延迟不会导致 election timeout

##### F4: CAS 竞态（两个 voter 同时竞选）
- L1-2 验证 trait 接口层的 CAS 正确性
- L2 验证：在进程内集群中，两个 voter 几乎同时发起选举 → 只有一个获得 witness 投票

##### F5: 降级态 lease read 正确性（blocked on Phase 0）
- **场景**：2F1A 集群 kill 1 voter → 降级态（1 voter + witness）→ 验证 leader 的读操作不会返回 stale data
- **背景**：witness 不参与 lease（不运行状态机、不发心跳 ack）。如果 leader 基于 lease 提供强一致读，降级态下 lease 的有效性取决于实现。
- **Phase 0 前置调查**：确认当前实现中降级态 lease read 的实际行为——lease 仍然有效，还是自动降级为 read-index。
- **验证**（根据调查结论选择对应分支）：
  - 降级态写入 → 立即读取 → 验证读到最新值
  - 降级态下模拟旧 leader 复活 → 验证不会读到旧 leader 的 stale data
  - **如果 lease 有效**：验证降级态下 lease read 延迟正常，不会因 witness 缺失而退化
  - **如果 lease 降级为 read-index**：验证降级态读延迟符合 read-index 路径预期，不违反线性一致性

##### F6: Crash consistency（CAS 成功但 step() 前崩溃）
- **场景**：witness storage 的 `cas_save()` 成功写入 → 进程在 `raft.step()` 应用投票结果前崩溃 → 重启
- **验证**：
  - 重启后 witness 的投票状态与 storage 一致（`cas_save` 已持久化）
  - 重启后不会出现"重复投票"（witness 已投过票，不会对同一 term 再次投票）
  - 重启后 leader 选举正确进行（基于已持久化的 witness 状态）

#### G. 多 region 交叉

##### G1: 混合配置（部分 region 有 witness，部分没有）
- 集群中 region A 是 2F1A，region B 是 3F
- 验证：region A 的 witness 操作不影响 region B
- 验证：kill 1 voter 后只有 region A 降级，region B 正常 quorum

##### G2: 多 region 同时降级
- 多个 2F1A region 共享一个 `InMemoryWitnessStorage`
- kill 1 voter → 多个 region 同时降级
- 验证：所有 region 的 witness 操作互不干扰（不同 region 有不同的 witness state key）

#### I. 版本兼容性测试

版本兼容性是 2F1A 特性的安全边界——升级和降级操作如果处理不当，可能导致集群不可用。此系列测试覆盖升级、降级、混合版本运行三个场景。

##### I1: 升级兼容性（旧版本 → 新版本）★P0
- **场景**：3F 集群运行在旧版本 CSE（不支持 Extended Raft）→ 滚动升级到新版本
- **验证**：
  - 升级过程中集群持续可用
  - 升级完成后 PD 可以下发 `ConfChangeAddWitness`
  - 升级后 region 配置正确，新版本的 `conf_state_from_region()` 正确解析旧版本产生的 region metadata
- **注意**：如果无法做真实的滚动升级测试（需要编译旧版本 binary），至少手动验证：
  - 旧版本的 region 数据文件（无 `is_witness` 字段，protobuf 默认 false）能被新版本正确加载
  - 新版本代码对 `is_witness=false` 的处理与旧版本完全一致（无行为变化）

##### I2: 降级兼容性（新版本 → 旧版本）

降级是版本兼容性中最危险的场景。旧版本不认识 witness peer，如果直接降级会导致未定义行为。

**推荐降级流程**：
1. 通过 PD placement rule 变更，移除所有 witness peer（ConfChangeRemoveNode）
2. 确认所有 region 回到标准 2F/3F 配置（无 `is_witness=true` 的 peer）
3. 执行滚动降级

**测试场景**：

| 场景 | 操作 | 期望行为 |
|------|------|---------|
| I2a: 正常降级流程 | remove witness → 降级 | 集群正常运行 |
| I2b: 未移除 witness 直接降级 | 直接降级 | **必须**报错并拒绝启动（见下方安全防护） |
| I2c: 降级中途失败 | 部分节点已降级、部分仍是新版本 | 新版本节点不应 panic |

**安全防护要求**：

对于 I2b（未移除 witness 直接降级），不能仅依赖运维流程约束，需要**代码级保障**：
- 旧版本（如果仍在维护）启动时应检查 region 配置中是否存在 `is_witness=true` 的 peer
- 如果存在，**拒绝启动**并输出明确错误信息（包含 region_id、peer 信息、建议操作）
- 这确保即使操作者忘记移除 witness，也不会导致数据损坏

> **注意**：如果旧版本已经发布且无法增加此检查，则 I2b 测试应验证并记录旧行为（可能是 panic、静默忽略、或数据损坏），并评估是否需要发布 hotfix。

**如果不能自动化（需要编译旧版本 binary），必须手动验证并完整记录每个步骤的行为**。

##### I3: mixed version 运行
- 集群中部分节点是新版本、部分是旧版本（滚动升级中间状态）
- 验证：旧版本节点收到含 `is_witness=true` 的 region 配置时不 crash
- 验证：protobuf 向后兼容性（旧版本忽略未知字段 `is_witness`）

#### J. Feature 交集场景

2F1A 不是孤立特性——它与 CSE 现有的多个子系统存在交集。以下场景验证这些交集不会产生数据不一致或功能异常。

##### J1: ConfChange Joint Consensus（2F1A ↔ 3F 切换）★P0

- **交集**：2F1A ↔ 3F 切换使用 Joint Consensus（ConfChangeV2）。joint 态下两个半区各自独立管理 witness。Voter 副本搬迁（add learner → promote → remove old voter）与 witness 共存。
- **场景**：
  - 2F1A → 3F：add voter → joint commit → remove witness → 最终 3F
  - 3F → 2F1A：add witness → joint commit → remove 1 voter → 最终 2F1A
  - **joint 态中间 kill 1 voter**：验证 joint 态的故障容错
- **风险**：Joint Consensus + witness 的交互是 raft-rs 中最复杂的改动之一

##### J2: Recovery Mode × 2F1A ★P0

- **交集**：`cse-ctl unsafe-recover` 直接修改 RfEngine 数据来移除失败 peer。如果 region 有 witness peer，unsafe-recover 需要正确处理 witness 的移除。
- **测试实现**：`cse-ctl` 是 CLI 工具，测试中通过 HTTP API 触发：`GET http://{status_addr}/unsafe_recover/clear?cluster_id={}&region_id={}`。参考 `tests/cloud_engine/unsafe_recover.rs` 中的 `request_unsafe_recover()` 实现模式。
- **场景**：
  - 2F1A region 的两个 voter 都丢失 → unsafe-recover 移除失败 voter → 验证 witness 状态（etcd）被同步清理
  - unsafe-recover 后新 region 配置不含 witness → 验证后续 PD 调度正常
- **风险**：unsafe-recover 后 witness 状态（etcd）与 raft state 不同步 → 降级失败或脑裂

##### J3: Native BR × 2F1A

- **交集**：备份/恢复 2F1A keyspace 时，region metadata 含 witness peer（`store_id=0`, `is_witness=true`）。
- **场景**：
  - 2F1A keyspace → backup → restore 到新集群 → 验证恢复后的 region 配置正确
  - 恢复后 witness peer 的 `store_id=0` 配置是否正确处理（新集群 PD 可能无 store 0）
- **风险**：恢复后 witness 配置异常导致 PD 调度混乱

##### J4: Keyspace 隔离 × 2F1A

- **交集**：2F1A 的核心价值是 keyspace 级配置——不同 keyspace 可独立选择 2F1A 或 3F。Placement Rule 按 keyspace 的 key range 配置。
- **场景**：
  - 同集群 2 个 keyspace，一个 2F1A 一个 3F → 验证 region 调度正确隔离
  - 运行中切换某个 keyspace 的 placement rule 到 2F1A → 其他 keyspace 不受影响
- **风险**：keyspace 边界处理不正确 → witness 误调度到非目标 keyspace

##### J5: Leader Transfer × 2F1A

- **交集**：Leader Transfer 不应将 leader 角色转移到 witness。`check_conf_change()` 的 leader transfer guard 需要排除 witness peer。
- **场景**：
  - 对 2F1A region 执行 leader transfer → 验证只能 transfer 到 voter
  - 降级态下 leader transfer → 验证 transfer 到唯一的存活 voter

##### J6: Raft Log GC × 2F1A

- **交集**：`on_raft_log_gc_tick` 检查 follower 进度时不应考虑 witness 的 progress（witness 无 raft log progress）。
- **场景**：
  - 2F1A region 大量写入触发 raft log GC → 验证 GC tick 不因 witness peer 的 progress 缺失而 panic 或错误
  - GC 触发 compaction → 降级正常工作

##### J7: Hibernate Regions × 2F1A

- **交集**：Hibernate 模式减少心跳频率，可能影响降级检测灵敏度。
- **场景**：
  - Hibernate 模式下的 2F1A region → kill 1 voter → 验证降级正常触发（检测延迟在可接受范围）
  - Hibernate + 2F1A 的稳态 witness 消息计数为 0

##### J8: Lock Manager × 2F1A

- **交集**：降级态下 pessimistic lock proposal 走 voter + witness quorum。
- **场景**：
  - 降级态下执行 pessimistic lock 事务 → 验证锁正常 propose 和 commit
  - 降态恢复后验证无残留锁

### 4.3 L3 混沌测试

目标：在真实物理集群上验证长时间随机故障下的安全性和可用性。**这是交付验收的重点。**

#### 设计原则

**L3 测试必须是仓库内的代码，有版本管理，下次 `make chaos-test` 就能跑。** 不依赖一次性脚本，不依赖外部框架（K8s/Chaos Mesh/Jepsen），只需编译好的 binary + Linux 环境。

#### 技术方案：Go 程序（`tests/chaos/`）

参考 Jepsen 的设计理念（建模 + 注入错误），用 Go 实现一个自包含的混沌测试程序。选择 Go 是因为 CSE 生态有完整的 Go client（client-go transactional KV API、PD client），且 Go 的 `os/exec` + `syscall` 能直接管理进程和注入故障。

##### 目录结构

```
tests/chaos/
├── main.go                  # 入口：解析参数 → 启动集群 → 运行 workload+nemesis → 校验 → 报告
├── cluster.go               # 集群生命周期管理：启动/停止 PD + TiKV 子进程
├── client.go                # KV client 封装（通过 PD 发现 region，直连 TiKV gRPC）
├── workload/
│   ├── workload.go          # Workload 接口定义
│   ├── counter.go           # 并发 +1，校验最终值 == 总操作数
│   ├── bank.go              # 并发转账，校验总额不变
│   └── set.go               # 并发唯一写入，校验集合一致
├── nemesis/
│   ├── nemesis.go           # Nemesis 接口定义 + 调度器
│   ├── kill.go              # kill -9 + 自动重启
│   ├── partition.go         # iptables 网络分区
│   └── pause.go             # kill -STOP / kill -CONT
├── checker/
│   └── checker.go           # 不变量校验 + 结果报告（输出到 stdout + JSON）
├── go.mod
└── Makefile                 # make chaos-test 一键运行
```

##### 架构

```
┌──────────────────────────────────────────────┐
│              tests/chaos/main.go              │
│                                              │
│  1. 启动集群（cluster.go）                     │
│     ├── os/exec 启动 PD binary（子进程）       │
│     ├── os/exec 启动 3 个 TiKV binary（子进程） │
│     ├── 通过 PD API 配置 2F1A placement rule   │
│     └── 等待集群 ready                         │
│                                              │
│  2. 运行 workload + nemesis                   │
│     ├── 启动 N 个 workload worker（goroutine） │
│     ├── 启动 1 个 nemesis scheduler            │
│     └── 运行指定时长                           │
│                                              │
│  3. 停止 nemesis → 等待集群收敛                │
│                                              │
│  4. 校验不变量（checker.go）                   │
│     ├── 读取所有 key                           │
│     ├── 验证不变量                             │
│     └── 输出 PASS/FAIL + 报告                  │
│                                              │
│  5. 清理集群（kill 子进程，清理数据目录）       │
└──────────────────────────────────────────────┘
```

##### 集群管理（cluster.go）

Go 程序自己管理集群生命周期，不依赖外部编排：

```go
type Cluster struct {
    pdBin     string   // PD binary 路径
    tikvBin   string   // TiKV binary 路径
    dataDir   string   // 临时数据目录
    pdProc    *os.Process
    tikvProcs []*os.Process
    ports     []int    // 动态分配端口
}

func (c *Cluster) Start() error {
    // 1. 创建临时数据目录（os.MkdirTemp）
    // 2. 生成 PD 配置文件（etcd embed，指定端口）
    // 3. os/exec 启动 PD，等待 etcd ready
    // 4. 生成 3 份 TiKV 配置文件（不同 port、data-dir）
    // 5. 依次启动 3 个 TiKV，等待 store 注册到 PD
    // 6. 通过 PD API 设置 2F1A placement rule
}

func (c *Cluster) Stop() {
    // kill 所有子进程，清理数据目录
}

func (c *Cluster) KillStore(idx int) error {
    // kill 指定 TiKV 进程
}

func (c *Cluster) RestartStore(idx int) error {
    // 重新启动指定 TiKV 进程（用相同的 data-dir）
}
```

**端口分配**：用 `net.Listen(":0")` 动态获取可用端口，避免硬编码。

**Binary 路径**：通过命令行参数或环境变量指定，默认在 `target/release/` 或 `target/debug/` 下查找。

##### KV Client（client.go）

**最终决定：使用 client-go transactional KV API**，不部署 TiDB。理由：
1. 不需要额外部署 TiDB binary，L3 测试只需 PD + TiKV
2. 减少 SQL 层带来的额外故障面（混沌测试应聚焦 raft 共识层）
3. client-go 天然支持事务（Bank workload 需要）

API 使用示例：

```go
import "github.com/tikv/client-go/v2/tikv"

// 初始化 client（PD 地址列表）
client, err := tikv.NewTxnClient([]string{"127.0.0.1:2379"})

// 事务读写
txn, err := client.Begin()
// 写入
err = txn.Set([]byte("k1"), []byte("v1"))
// 读取
val, err := txn.Get(context.TODO(), []byte("k1"))
// 提交
err = txn.Commit(context.TODO())
```

初始 `go.mod`：
```
module chaos-test

go 1.21

require github.com/tikv/client-go/v2 v2.0.4
```

> **备选方案**：如果 workload 后续需要 SQL 语义，可切换为 TiDB SQL 层方案（使用 `github.com/go-sql-driver/mysql` driver + `--tidb-bin` 参数部署 TiDB）。

##### Workload 建模（参考 tidb-jepsen）

tidb-jepsen 定义了以下 workload，我们选取适合的子集：

###### L3-W1: Counter（monotonic）

**不变量**：N 个并发 worker 各自对同一个 key 执行 `+1` 操作，运行 M 轮后，最终值必须 == M。

```go
// 每个 worker:
for i := 0; i < M/N; i++ {
    for {
        v := client.GetInt("counter")
        // 注意：KV 层不支持原子 CAS，需用事务模式
        // BEGIN; SELECT counter WHERE k='counter'; UPDATE counter SET v=v+1 WHERE k='counter'; COMMIT;
        if client.TxnUpdate("counter", v, v+1) { break }
    }
}
// 校验：client.GetInt("counter") == M
```

**故障注入**：运行过程中随机 kill TiKV 进程 / 网络分区。
**通过条件**：counter 最终值 == M，无丢失。

###### L3-W2: Bank（转账）

**不变量**：K 个账户，初始每个 100 块，总额 K×100。并发随机转账，任意时刻总额不变。

```go
// 每个 worker:
for {
    from, to := randomPair(K)
    amount := rand.Intn(100) + 1
    client.Txn(func(tx *Txn) error {
        b1 := tx.GetInt(fmt.Sprintf("bank/%d", from))
        b2 := tx.GetInt(fmt.Sprintf("bank/%d", to))
        if b1 < amount { return nil } // skip
        tx.Put(fmt.Sprintf("bank/%d", from), b1-amount)
        tx.Put(fmt.Sprintf("bank/%d", to), b2+amount)
        return nil
    })
}
// 定期校验：sum(all_balances) == K * 100
```

**故障注入**：运行过程中 kill / partition。
**通过条件**：每次校验总额恒定，无凭空创造或消灭。

###### L3-W3: Set（unique append）

**不变量**：并发 worker 各自写入唯一值，最终读取的 set 必须包含所有已确认写入的值，不多不少。

```go
// 每个 worker:
for {
    v := atomic.AddInt64(&counter, 1)
    client.Put(fmt.Sprintf("set/%d", v), v)
    confirmed.Add(v) // 记录已确认写入
}
// 校验：读取所有 set/ 前缀的 key，集合 == confirmed
```

**故障注入**：kill / partition。
**通过条件**：所有已确认的写入最终可读，无丢失。

###### L3-W4: Heap（堆属性，高级）

**不变量**：并发向数组结构写入数据，最终结果满足堆属性（每个父节点 ≥ 子节点）。

```go
// 每个 worker:
for {
    idx := rand.Intn(HEAP_SIZE)
    val := rand.Int63n(MAX_VAL)
    client.Txn(func(tx *Txn) error {
        cur := tx.GetInt(fmt.Sprintf("heap/%d", idx))
        parent := tx.GetInt(fmt.Sprintf("heap/%d", (idx-1)/2))
        // 维护堆属性：新值不能大于父节点（max-heap）
        if idx > 0 && val > parent {
            val = parent // clamp
        }
        tx.Put(fmt.Sprintf("heap/%d", idx), val)
        return nil
    })
}
// 校验：遍历数组，验证 ∀i: arr[i] >= arr[2i+1] && arr[i] >= arr[2i+2]
```

**注意**：此 workload 需要在事务内做"读+比较+写"，验证并发事务下的隔离性。

##### 故障注入（nemesis/）

故障注入全部是 Go 代码，通过 `syscall` 和 `os/exec` 实现：

```go
// KillNemesis: kill -9 + 自动重启
type KillNemesis struct {
    cluster *Cluster
    rng     *rand.Rand
}

func (n *KillNemesis) Inject() {
    idx := n.rng.Intn(len(n.cluster.tikvProcs))
    n.cluster.KillStore(idx)
    time.Sleep(time.Duration(n.rng.Intn(30)+10) * time.Second)
    n.cluster.RestartStore(idx)
}

// PartitionNemesis: iptables 网络分区
type PartitionNemesis struct {
    cluster *Cluster
}

func (n *PartitionNemesis) Inject() {
    idx := n.rng.Intn(len(n.cluster.tikvProcs))
    port := n.cluster.ports[idx]
    // iptables -A INPUT -p tcp --dport <port> -j DROP
    exec.Command("iptables", "-A", "INPUT", "-p", "tcp",
        "--dport", strconv.Itoa(port), "-j", "DROP").Run()
    time.Sleep(duration)
    // iptables -D INPUT -p tcp --dport <port> -j DROP
    exec.Command("iptables", "-D", "INPUT", "-p", "tcp",
        "--dport", strconv.Itoa(port), "-j", "DROP").Run()
}

// PauseNemesis: kill -STOP / kill -CONT
type PauseNemesis struct {
    cluster *Cluster
}

func (n *PauseNemesis) Inject() {
    idx := n.rng.Intn(len(n.cluster.tikvProcs))
    pid := n.cluster.tikvProcs[idx].Pid
    syscall.Kill(pid, syscall.SIGSTOP)
    time.Sleep(duration)
    syscall.Kill(pid, syscall.SIGCONT)
}
```

##### 运行方式

```bash
# 编译 CSE binary
make release

# 编译混沌测试程序
cd tests/chaos && go build -o chaos-test

# 一键运行（推荐 client-go 方案，无需 TiDB binary）
./chaos-test \
    --pd-bin ../../bin/pd-server \
    --tikv-bin ../../target/release/tikv-server \
    --workload counter,bank \
    --nemesis kill,partition \
    --time-limit 4h \
    --concurrency 8 \
    --output report.json

# 如果使用 TiDB SQL 层方案，追加 --tidb-bin：
#   --tidb-bin ../../bin/tidb-server \

# 或通过 Makefile
make chaos-test  # 使用默认参数
```

**退出码**：0 = PASS（所有不变量通过），1 = FAIL（不变量被违反），2 = 环境错误。

##### 限制

- **Linux only**：`iptables` / `tc` / `SIGSTOP` 需要 Linux。macOS 无法运行（WSL2 可能可行但未验证）
- **需要 root 或 CAP_NET_ADMIN**：`iptables` 操作需要权限。如果没有 root，可只运行 KillNemesis + PauseNemesis（不需要网络权限）
- **单机部署**：所有 TiKV 在同一台机器上，共享 CPU/内存/磁盘。资源竞争可能导致假阳性（如 OOM 导致进程被 kill，而非故障注入）。需合理设置 `--tikv-memory-limit`

#### L3 测试场景

##### L3-1: 正确性验证 + 随机故障（核心验收）★P0
- 运行：`./chaos-test --workload counter,bank,set --nemesis kill,partition,pause --time-limit 4h`
- 集群：1 PD + 3 TiKV，2F1A keyspace
- Workload 并发：8 个 worker
- Nemesis 频率：每 30-60s 随机注入一次故障
- **通过条件**：所有不变量不被违反（counter 最终值正确、bank 总额恒定、set 无丢失）

##### L3-2: 专项降级测试 ★P0
- 运行：`./chaos-test --workload bank --nemesis kill --time-limit 1h --kill-target single`
- KillNemesis 每次只 kill 1 个 TiKV，等待 10-60s 后重启
- Bank workload 持续运行，降级期间读写应不中断
- 重复 ≥ 20 轮
- **通过条件**：
  - 每次降级后集群可用（< 30s 恢复读写）
  - Bank 不变量不被违反（总额恒定）

##### L3-3: 级联失败在真实环境的验证
- 运行：精确控制时序的 Go 测试（非随机）
- 步骤：kill A → 等待 B 降级（轮询 PD API 确认 subterm 推进）→ kill B → restart A
- 验证集群确实不可用（预期行为）：写入超时
- 验证恢复预案：restart B → 集群恢复，写入成功
- **通过条件**：行为符合预期（不可用但不脑裂、不丢已 commit 数据）

##### L3-4: CAS 安全性——真实 etcd 验证 ★P0
- 集群使用真实 PD（含 embedded etcd），`EtcdWitnessStorage` 连接到该 etcd
- **此场景验证 L2 无法覆盖的内容**：`EtcdWitnessStorage`（etcd TXN CAS）在真实分布式环境下的正确性。L2 仅验证了 `InMemoryWitnessStorage` 的 CAS（trait 契约），`EtcdWitnessStorage` 的 etcd revision-based CAS 只能在真实 etcd 环境中验证。
- 连续 kill leader 10+ 次，每次触发选举
- 通过 metrics `tikv_rfstore_witness_vote_latency_seconds` 的 count 确认投票次数
- 通过 PD API 确认 leader 状态
- **验证**：每次选举只有一个 candidate 获得 witness 投票
- **验证**：无 split brain（PD 中只有 1 个 leader）
- **验证**：`EtcdWitnessStorage` 的 revision-based CAS 语义与 `InMemoryWitnessStorage` 一致

##### L3-5: 长时间稳定性测试
- 运行：`./chaos-test --workload counter,bank --nemesis kill,partition --time-limit 24h`
- 每 2 小时随机 kill 1 节点 → 等降级 → 恢复
- **通过条件**：无 panic，无 OOM，无数据丢失

##### L3-6: 版本兼容性手动验证
- I1（升级）、I2（降级）、I3（mixed version）如果无法自动化，在此阶段手动执行
- 记录每个步骤的行为和结果

## 5. 覆盖率目标与验收

### L1+L2 覆盖率验收标准

**单仓库内，L1 单测 + L2 集成测试合计覆盖新增代码行 ≥ 80%**。

各仓库独立衡量：

| 仓库 | 新增行 | 覆盖率目标 |
|------|--------|-----------|
| CSE（~1161 行） | witness_storage, peer, store_fsm, util, apply | L1+L2 合计 ≥ 80% |
| raft-rs（~3230 行） | 已有 40+ 测试，覆盖充分 | 不纳入本次验收 |
| PD-CSE（~609 行） | 已有 9 测试，覆盖充分 | 不纳入本次验收 |

### L2 验收标准

所有标记 ★P0 的场景必须通过：
- B1, B2: 核心降级路径
- C1: 网络分区降级
- E1: 重启配置恢复
- F1: 级联失败（验证不可用但安全）
- D5: 降级态 ConfChange（核心运维操作）
- J1: ConfChange Joint Consensus（2F1A ↔ 3F 切换）
- J2: Recovery Mode × 2F1A（unsafe-recover 后状态一致）

### L3 验收标准

| 场景 | 通过条件 | 最小运行时间 |
|------|---------|-------------|
| L3-1 正确性 + 随机故障 | Counter/Bank/Set 不变量不被违反 | ≥ 4 小时 |
| L3-2 专项降级 | 20 轮全部成功，读写 < 30s 恢复 | 20 轮 |
| L3-3 级联失败 | 行为符合预期（不可用但安全），恢复预案有效 | 1 次 |
| L3-4 CAS 安全性 | 无 split brain，每次只有一个 candidate 获票 | 10+ 次选举 |
| L3-5 长时间稳定性 | 无 panic / OOM / 数据丢失 | 24 小时 |
| L3-6 版本兼容性 | 手动验证通过，记录完整 | 1 次 |

### 性能门槛

2F1A 引入了额外的 WitnessStorage CAS 操作（etcd round-trip），需要验证不影响稳态性能和降级恢复延迟。

| 指标 | 基线（3F） | 2F1A 稳态 | 2F1A 降级态 | 测试方式 |
|------|-----------|----------|------------|---------|
| Point Get P99 latency | < 30ms | ≤ 基线 +5ms | ≤ 基线 +20ms | L2 benchmark + L3 观测 |
| Write throughput | > 30MB/s | ≥ 基线 90% | ≥ 基线 50% | L2 benchmark |
| 降级恢复时间（读写恢复） | N/A | < 30s | < 30s | L3-2 专项降级 |
| `handle_witness_messages` 耗时 | N/A | < 5ms P99 | < 5ms P99 | L2 failpoint + metrics |

**注意**：性能门槛不是严格的 benchmark 回归测试，而是防止严重性能退化的 guard rail。如果 L3 混沌测试中观测到明显异常（如降级后读写 > 60s 恢复），即使不变量未被违反也应调查。

## 6. 实施顺序

```
Phase 0: Spike（设计验证）
├── 调查当前实现是否支持自动 learner 追赶路径（F2 前置）
├── 调查降级态下 lease read 的实际行为（F5 前置）
└── 确认上述设计问题，更新测试预期

Phase 1: 基础设施 + L1 单测
├── test_rfstore 接线 set_witness_storage()
├── L1-1: conf_state_from_region 单测
├── L1-2: WitnessStorage trait 契约测试
├── L1-3: apply.rs witness 分支单测
├── 添加 witness 相关 failpoint（F1/F3c/D6/F6 前置）
└── 覆盖率验证（cargo llvm-cov L1+L2 ≥ 80%）

Phase 2: L2 核心路径
├── A1-A3: 基础功能
├── B1-B4: 降级与恢复（★P0）
├── C1-C3: 网络分区（★P0）
├── E1-E3: 重启与持久化（★P0）
├── D5: 降级态 ConfChange（★P0）
├── J1: ConfChange Joint Consensus（★P0）
├── J2: Recovery Mode × 2F1A（★P0）
└── P0 场景全部通过

Phase 3: L2 边界场景
├── D1-D4: 生命周期交互
├── D6: WitnessStorage key 清理
├── F1: 级联失败（★P0）
├── F2: 追赶恢复（基于 Phase 0 结论）
├── F3, F3b, F3c: WitnessStorage 故障
├── F4: CAS 竞态
├── F5: 降级态 lease read（blocked on Phase 0，不得在 Phase 0 完成前开始）
├── F6: Crash consistency
├── G1-G2: 多 region
├── J3-J8: Feature 交集（BR/Keyspace/Transfer/GC/Hibernate/Lock）
├── I1-I3: 版本兼容性（或记录为手动验证）
└── 全部场景通过

Phase 4: L3 混沌测试（交付验收）
├── 编写 tests/chaos/ Go 程序（cluster + workload + nemesis + checker）
├── 部署到 Linux 16c64g 环境
├── L3-2: 专项降级测试（★P0）
├── L3-4: CAS 安全性验证（★P0）
├── L3-3: 级联失败验证
├── L3-1: 正确性 + 随机故障 4h（★P0）
├── L3-6: 版本兼容性手动验证
├── L3-5: 24 小时稳定性测试
└── 交付验收
```

## 7. 已知局限性记录

### 级联失败（F1）

**现象**：A 宕机 → B 联合 witness 成为 leader → B 宕机 → A 恢复但 log 落后 → witness 的状态比 A 更新 → A 无法获得 witness 选票 → 集群不可用。

**根因**：Extended Raft 的固有 tradeoff。Witness 的 `(term, subterm, last_log_index, last_log_term)` 在降级期间被 B 推进，A 恢复时 log 落后于 witness。

**恢复预案**：
1. 恢复 B（最优解）
2. 手动 unsafe recovery（将 A 降级为单副本 leader，绕过 quorum）
3. 如果 A 的 log 差距不大，等待 A 追赶（但当前实现需要验证是否支持）

**监控指标**：`tikv_rfstore_witness_storage_op_failed_total` 持续递增或 `tikv_rfstore_witness_message_total` 异常时告警。

### 追赶恢复（F2）

**设计意图**：恢复的 voter 以 learner 身份重新加入，追上后 promote。

**待验证**：当前 CSE 实现是否支持自动 learner 追赶路径。如不支持，需记录为已知限制，设计手动恢复流程。

### 版本降级（I2）

**风险**：新版本 region metadata 中含 `is_witness=true` 的 peer，旧版本不认识此字段（protobuf 向后兼容，默认 false），但旧版本可能对 `store_id=0` 的 peer 产生异常行为。

**缓解**：推荐流程是先移除所有 witness peer 再降级。对于未移除 witness 直接降级的情况，需要**代码级防护**（见 §I2 的安全防护要求）——旧版本启动时检测 `is_witness=true` 并拒绝启动。如果旧版本已发布无法修改，需评估发布 hotfix。

### N/A 声明（显式排除）

以下场景经评估后确认不需要测试覆盖，记录原因如下：

| 场景 | 原因 |
|------|------|
| Blob Store × 2F1A | 纯 kvengine 层优化，与 raft 共识层完全独立 |
| DFS × 2F1A | DFS 是存储层抽象，witness 不涉及 S3 操作 |
| Remote Coprocessor × 2F1A | 计算下推，不涉及 raft 配置 |
| Worker Scaler × 2F1A | Worker 扩缩，不涉及 raft 配置 |
| Overload Protector × 2F1A | 限流逻辑，不涉及 raft 配置 |
| Schema Manager × 2F1A | Schema 同步逻辑，与 witness 无直接交互 |
| Columnar 功能正确性 × 2F1A | Columnar ChangeSet 通过 raft 同步，但 raft quorum 变化不影响 ChangeSet 语义 |
| GC Worker × 2F1A | GC 基于 safe_point，不涉及 raft 配置 |
| Snapshot × witness data 交互 | witness 不存储数据、不接收 snapshot，无交集 |

## 8. 参考

### tidb-jepsen workloads（适配参考）

| jepsen workload | 对应 L3 模型 | 说明 |
|----------------|-------------|------|
| bank | L3-W2 Bank | 并发转账，总额不变 |
| monotonic | L3-W1 Counter | 并发自增，最终值确定 |
| set | L3-W3 Set | 并发唯一写入，集合一致 |
| register | — | 单 key 原子读写（较简单，KV 层意义不大） |
| append | — | 列表追加（需要事务支持） |
| sequential | — | 顺序一致性（需要多 key） |

### tidb-jepsen nemeses（适配参考）

| jepsen nemesis | 对应 L3 故障 | 实现方式 |
|---------------|-------------|---------|
| kill | L3 kill | `kill -9 <pid>` |
| kill-kv | L3 kill (指定 TiKV) | 同上 |
| partition | L3 partition | `iptables -A INPUT -j DROP` |
| partition-one | L3 partition (单节点) | 同上 |
| pause | L3 pause | `kill -STOP <pid>` |
| clock-skew | — | 暂不覆盖（CSE 对时钟不如 TiDB 敏感） |
| shuffle-leader | — | PD 调度，L3 不需要 |

## 9. L3 Chaos Test — Implementation Status

### 9.1 实现概览

框架已完整实现，可直接使用。代码在 `tests/chaos/`，单二进制 `chaos-test`，两种运行模式。

**实际目录结构（与 §4.3 设计对比）：**

```
tests/chaos/
├── main.go              # CLI 入口，attach/managed 两种模式
├── cluster.go           # PD API client + store 发现/等待
├── managed_cluster.go   # Managed 模式：start MinIO + tiup playground → chaos → stop
├── nemesis.go           # 所有 nemesis 实现（Kill/Pause/Partition/Cascade）
├── workload.go          # Counter workload
├── workload_bank.go     # Bank workload（转账）
├── workload_set.go      # Set workload（INSERT IGNORE）
├── probe.go             # WriteProbe：故障期间持续写，测量可用性窗口
├── retry.go             # 瞬态错误检测 + 指数退避重试
├── checker.go           # CheckReporter：不变量校验 + JSON 报告
├── tikv_args.go         # TiKV 命令行参数解析
├── run.sh               # 统一 shell 入口（start-cluster / check / attach / managed）
├── start-cluster.sh     # 启动 MinIO + tiup playground（2F1A witness 自动配置）
├── env.sh               # 环境变量模板
├── README.md            # 使用说明
├── go.mod / go.sum
└── .gitignore
```

### 9.2 Nemesis 实现

| Nemesis | 实现方式 | 验证内容 | 状态 |
|---------|---------|---------|------|
| **Kill** | `kill -9 <pid>` → 等待 15-60s → 重启（通过读取 `/proc/<pid>/cmdline` 恢复进程） | Store 恢复 + Region leader 恢复 + 写可用性（WriteProbe） | ✅ 已验证 |
| **Pause** | `kill -STOP <pid>` → 等待 15-60s → `kill -CONT <pid>` | 同上，WriteProbe 精确测量不可用窗口 | ✅ 已验证 |
| **Partition** | `net_cls` cgroup + iptables：所有 TiKV PID 移入 cgroup → iptables DROP cgroup 流量到 TiKV 端口。TiDB↔TiKV 流量不受影响（TiDB 不在 cgroup 内） | Store 状态 + Leader 分布 + 分区恢复 + 无 split-brain | ✅ 已验证 |
| **Cascade** | Kill voter A → 等待 20s（让 survivor 降级）→ Kill voter B → WriteProbe 验证不可用（≥80% 写入失败）→ 重启两者 → 恢复 | 级联故障不可用性 + 恢复完整性 + 无 split-brain | ✅ 已验证 |

**KillTarget 支持：** 每个 nemesis 支持 `--kill-target random|follower|leader`，可精确选择目标 store。

### 9.3 Workload 实现

| Workload | 实现 | 不变量 |
|----------|------|--------|
| **Counter** | 并发 `UPDATE counter SET val = val + 1` | 最终值 == 总操作数 |
| **Bank** | 并发转账：`UPDATE accounts SET balance = balance ± amount`（多行事务） | 总额不变（`SUM(balance)` == 初始值） |
| **Set** | 并发 `INSERT IGNORE INTO chaos_set VALUES (id, val)` | 所有插入的行都可见 |

### 9.4 关键设计决策

**Partition 为什么用 cgroup 而不是 iptables `--dport`/`--sport`？**

旧方案用 `iptables -A INPUT -p tcp --dport <tikv_port> -j DROP` 会阻断**所有**发往 TiKV 端口的流量，包括 TiDB→TiKV。这会导致"TiDB 也连不上 TiKV"，不是纯粹的 TiKV↔TiKV 分区。

新方案只对 TiKV PID 的流量做标记（`net_cls` cgroup），iptables 规则精确 DROP 带该标记的包。TiDB 进程不在 cgroup 内，流量不受影响。**这正确模拟了 TiKV 间的网络分区。**

**Cascade 为什么用 ≥80% 失败率（而不是 100%？）**

级联故障后集群理论上完全不可用（2 voters 都死了）。但 WriteProbe 每 500ms 写一次，可能有 inflight 写入在 gRPC 连接完全断开前成功。用 80% 阈值避免这种竞态导致的 false positive。

**Kill restart 为什么不直接用 `exec.Command` 重跑 `tikv-server` 命令？**

tiup playground 监控子进程，会在 TiKV 被 kill 后自动重启。如果我们的代码也重启，两个进程绑定同一地址，TiKV 会 panic "duplicated store address"。解决方案：重启前先检查 PID liveness（`/proc` 扫描），如果已被 tiup 自动重启则跳过。

### 9.5 已验证结果摘要

| Nemesis | Workload | 结果 |
|---------|----------|------|
| Kill (follower) | Bank (38 transfers) | ✅ 零数据丢失，0ms 不可用窗口 |
| Kill (follower) | Counter | ✅ 计数一致 |
| Partition (cgroup) | Bank (14 transfers) | ✅ 无 split-brain，恢复 < 15s |
| Pause (random) | Bank | ✅ WriteProbe 测量到精确不可用窗口 |
| Cascade (order=[1,2]) | Bank (482 transfers) | ✅ 级联后不可用（80%+ 写入失败），恢复后数据完整 |

**Cascade 报告示例（`report.json`）：**

```json
{
  "nemesis_cascade": {
    "pass": true,
    "detail": "store_up_ms=2860, region_consistency_ms=0, order=[1,4], no_split_brain=true"
  },
  "final_health": {
    "pass": true,
    "detail": "Cluster healthy (all stores Up, all regions have leader, no split-brain)"
  }
}
```

### 9.6 监控验证

使用 `tiup playground --mode tidb-cse --kv 2` 时，Prometheus 自动 scrape TiKV 指标。Grafana 地址 `http://127.0.0.1:3000`，Prometheus `http://127.0.0.1:9090`。关键指标：

- `tikv_raftstore_region_heartbeats` — region 心跳
- `tikv_raftstore_raft_leader_missing` — leader missing 报警
- `tikv_rfstore_witness_storage_op_failed_total` — witness storage 操作失败
- `tikv_engine_write_stall_duration_seconds` — 写入 stall

`start-cluster.sh` 启动后自动验证 Prometheus 已 scrape 到 ≥2 个 TiKV target。

### 9.7 使用方法

```bash
# 1. 设置环境变量（只需一次）
source tests/chaos/env.sh
# 编辑 env.sh，确保 MINIO_BIN / MC_BIN / PD_BINPATH 指向正确路径

# 2. 起集群（终端1，阻塞直到 Ctrl+C）
bash tests/chaos/run.sh start-cluster

# 3. 跑 chaos test（终端2）
bash tests/chaos/run.sh attach

# 4. 自定义组合
bash tests/chaos/run.sh attach -- --nemesis cascade --workload bank --time-limit 5m
```

### 9.8 与设计的差异

| 项目 | 设计（§4.3） | 实际实现 |
|------|------------|---------|
| KV client | 直连 TiKV gRPC（通过 PD 发现 region） | 通过 TiDB SQL（`mysql` driver）— 简化实现，TiDB 自动处理 region 路由和事务 |
| Workload | 4 种（counter/bank/set/heap） | 3 种（counter/bank/set），heap 未实现 |
| Cluster 管理 | `os/exec` 直接启 PD+TiKV | 使用 `tiup playground` 管理（更稳定，含 Prometheus+Grafana） |
| Partition 实现 | iptables `--dport`/`--sport` | `net_cls` cgroup（精确隔离 TiKV↔TiKV） |
| Managed 模式 | 自建 MinIO+PD+TiKV | `tiup playground` + 外部 MinIO |
| Makefile | `make chaos-test` | `bash tests/chaos/run.sh attach` |

### 9.9 待完成项

- [ ] L3-1 4 小时长跑验证
- [ ] L3-5 24 小时稳定性测试
- [ ] Heap workload（堆属性验证）
- [ ] CAS 安全性专项验证（L3-4）— 已有 `cascade` nemesis 基础，需扩展到 leader kill × N 次选举
- [ ] `make chaos-test` / `make chaos-check` Makefile target