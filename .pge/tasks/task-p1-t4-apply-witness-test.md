# Task: L1-3 apply.rs region_apply_conf_change() witness 分支单测 (P1-T4)

## Outcome
在 `components/rfstore/src/store/apply.rs` 的 `#[cfg(test)] mod tests` 中添加测试，验证 `ConfChangeType::AddWitness` 变更正确设置 peer 的 `is_witness=true` 并添加到 region peers 列表。

## Background
被测函数 `region_apply_conf_change` 位于 `apply.rs:2964`，为 `pub(crate)` 可见性。测试必须放在 `apply.rs` 的 `#[cfg(test)]` 模块内。

witness 分支代码（`apply.rs:3113`）：
```rust
(None, ConfChangeType::AddWitness) => {
    let mut peer = peer.clone();
    peer.set_is_witness(true);
    match kind {
        ConfChangeKind::Simple => peer.set_role(PeerRole::Voter),
        ConfChangeKind::EnterJoint => peer.set_role(PeerRole::IncomingVoter),
        _ => unreachable!(),
    }
    region.mut_peers().push(peer);
}
(Some(_), ConfChangeType::AddWitness) => {
    return Err(box_err!("can not add duplicated witness ..."));
}
```

## Files to Modify
- `components/rfstore/src/store/apply.rs` — 在现有 `#[cfg(test)] mod tests` 末尾添加新测试

## Implementation Details

### 测试 1: `test_region_apply_conf_change_add_witness_simple`
- 构造一个有 2 个 Voter 的 region
- 构造 `ChangePeerRequest` with `ConfChangeType::AddWitness` 和一个新 peer（设置 `store_id=0`）
- 调用 `region_apply_conf_change(&region, &[change_req], peer_id, tag)`
- 验证返回的新 region 有 3 个 peers
- 验证新增 peer 的 `is_witness=true`，role=Voter（Simple 模式）
- 验证 conf_ver 递增了

### 测试 2: `test_region_apply_conf_change_add_witness_joint`
- 同上，但使用两个 changes（EnterJoint 模式）
- 验证 witness peer 的 role=IncomingVoter

### 测试 3: `test_region_apply_conf_change_add_witness_duplicate`
- 构造一个已有 witness peer 的 region
- 尝试再次 AddWitness 到同一个 store_id
- 验证返回 `Err`

### 构造说明
- `region_apply_conf_change` 签名：`(old_region: &Region, changes: &[ChangePeerRequest], peer_id: u64, tag: PeerTag)`
- `PeerTag` = `&'static str`（检查实际类型）
- 构造 `ChangePeerRequest`：
  ```rust
  use kvproto::raft_cmdpb::ChangePeerRequest;
  use raft::eraftpb::ConfChangeType;

  let mut req = ChangePeerRequest::default();
  req.set_change_type(ConfChangeType::AddWitness);
  let mut peer = metapb::Peer::default();
  peer.set_id(witness_peer_id);
  peer.set_store_id(0);
  req.set_peer(peer);
  ```
- 构造初始 region：用 2 个 Voter peer（store_id=1 和 2）

注意：被测函数只设置 `is_witness` 和 role，不修改或校验 `store_id`。测试中应在构造输入 peer 时设置 `store_id`，但不应将其作为被测函数的行为断言点。

## Acceptance Criteria
1. 三个测试函数覆盖 Simple/Joint AddWitness 和 duplicate error
2. 测试在 `apply.rs` 的 `#[cfg(test)] mod tests` 内
3. `cargo check --package rfstore --tests` 编译通过
4. 代码格式化通过

## Verify Command
```bash
cargo check --package rfstore --tests 2>&1 | tail -5
rustfmt --check --edition 2021 components/rfstore/src/store/apply.rs 2>&1
```