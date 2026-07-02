# Task: L1-1 conf_state_from_region() witness 字段映射单测

## Outcome
为 `conf_state_from_region()` 函数添加单元测试，验证各种 peer role + is_witness 组合下 `ConfState.witness` / `witness_outgoing` 的正确设置。

## Background
被测函数位于 `components/raftstore/src/store/util.rs:741`，已支持 witness 字段映射（Extended Raft 2F1A）。但现有测试 `test_conf_state_from_region`（`util.rs:1896`）不覆盖 witness 场景。设计文档推荐**方案 B**：在 `rfstore` 的测试模块中新建测试，通过 `use raftstore::store::util::conf_state_from_region;` 引入（rfstore 已有此 import 模式，见 `peer_storage.rs:28`）。

**不要修改 `raftstore` 的共享测试辅助函数 `gen_region`**，因为它不支持 `is_witness` 字段，修改它会影响其他测试。

## Files to Modify
- `components/rfstore/src/store/util.rs` — 如果存在测试模块则在其中添加，否则创建 `#[cfg(test)]` 模块
- 或者 `components/rfstore/src/store/mod.rs` — 如果更合适

## Implementation Details

### 测试位置
首先检查 `components/rfstore/src/store/` 下是否已有 `util.rs` 或相关的测试模块。如果没有，可以在 `mod.rs` 的 `#[cfg(test)]` 模块中添加。

### import
```rust
use raftstore::store::util::conf_state_from_region;
```

### 测试用例（参考设计文档 §L1-1）

需要覆盖的组合：

| 用例 | Region 配置 | 期望 ConfState |
|------|------------|---------------|
| Voter + is_witness | 2 Voter + 1 witness Voter | `witness = witness_peer_id` |
| IncomingVoter + is_witness (joint state) | 2 Voter + 1 IncomingVoter witness | `witness = witness_peer_id` |
| DemotingVoter + is_witness (joint state) | 2 Voter + 1 DemotingVoter witness | `witness_outgoing = witness_peer_id` |
| 无 witness | 3 Voter | `witness = 0`, `witness_outgoing = 0` |
| 混合 | 2 Voter + 1 witness Voter + 1 普通 Learner | `witness = witness_peer_id`, learners 含普通 learner |

### 构造 witness peer
```rust
let mut peer = metapb::Peer::default();
peer.set_id(witness_peer_id);
peer.set_role(PeerRole::Voter);
peer.set_is_witness(true);
region.mut_peers().push(peer);
```

注意：`ConfState` 的 `witness` 和 `witness_outgoing` 字段默认为 0（表示无 witness）。验证时断言这些字段值。

### 测试函数命名
`test_conf_state_from_region_witness` — 按 behavior 命名。

## Acceptance Criteria
1. 测试覆盖设计文档中的全部 5 种用例
2. 测试通过 `cargo test --package rfstore test_conf_state_from_region_witness`
3. 不修改 `raftstore` 的 `gen_region` 或现有测试
4. 代码格式化通过

## Verify Command
```bash
cargo test --package rfstore test_conf_state_from_region_witness 2>&1 | tail -20
```