## Task: 修复 Phase 0 whitespace 污染 + 代码清理

## Context
Phase 0 的 Generator 在添加 AddWitness 占位分支时，意外修改了多处无关行的缩进（tab→spaces 或额外缩进）。需要清理这些 diff 污染。

## What to Fix

### Fix 1: components/raftstore/src/store/fsm/apply.rs — 多余缩进 + unreachable!() 清理

`pub fn inc_all` 和 `pub fn inc_success` 被多缩进了 4 个空格。恢复原始缩进。

同时，`ConfChangeType::AddWitness => unreachable!()` 是死代码（因为前面的 `if let` 已经 return 了）。改为使用 wildcard `_ => unreachable!()` 并加注释说明。

目标代码：
```rust
    pub fn inc_all(cct: ConfChangeType) {
        // Phase 0: AddWitness is not implemented yet; ignore for metrics.
        if let ConfChangeType::AddWitness = cct {
            return;
        }
        let metrics = match cct {
            ConfChangeType::AddNode => &PEER_ADMIN_CMD_COUNTER.add_peer,
            ConfChangeType::RemoveNode => &PEER_ADMIN_CMD_COUNTER.remove_node,
            ConfChangeType::AddLearnerNode => &PEER_ADMIN_CMD_COUNTER.add_learner,
            // AddWitness is filtered out above.
            _ => unreachable!(),
        };
        metrics.all.inc();
    }
```
同样的模式应用到 `inc_success`。注意恢复原始的 4 空格缩进（不是 8 空格）。

### Fix 2: components/rfstore/src/store/apply.rs — whitespace 修复

`None => unreachable!()` 这行被从 tab 缩进改成了 spaces。恢复原始 tab 缩进。

### Fix 3: components/rfstore/src/store/store_fsm.rs — 3 处 whitespace 修复

有 3 行无关代码被从 tab 改成了 spaces：
1. ~line 953: `let end_key = raw_end_key(&region);` — 恢复原始缩进
2. ~line 2887: `}` (closing brace) — 恢复原始缩进
3. ~line 2908: `}` (closing brace) — 恢复原始缩进

### Fix 4: 运行 make format

修完所有 whitespace 后，运行 `make format` 确保格式统一。

## Instructions
1. 先 `git diff` 查看当前 diff
2. 逐个修复上述问题
3. 运行 `make format`
4. 再次 `git diff` 确认 diff 只包含有意义的变更
5. 运行 `cargo check -p rfstore -p raftstore` 确认编译通过
6. Output DONE when complete