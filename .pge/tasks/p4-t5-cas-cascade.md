# Task: T5 — CAS Safety + Cascade Failure

## Goal
实现两个高价值 L3 场景的自动化测试：
1. **L3-4 (★P0)**: CAS safety — 用真实 etcd (PD embedded) 验证 repeated elections 不会 split brain
2. **L3-3 (P1)**: 级联失败验证 — kill A → kill B → 验证不可用但安全

## Files (scope)
- `tests/chaos/nemesis_cas.go` — CAS safety 专用 nemesis
- `tests/chaos/workload_cascade.go` — 级联失败 checker

## Estimated Size
M (~200 行 Go)

## Dependencies
- T3: Chaos Framework
- T4: Counter/Bank workload（可复用）
- 集群使用 **attach 模式**（使用已有集群，含真实 etcd/PD）

## 场景实现

### L3-4: CAS Safety — Repeated Election

**目标**：连续 kill leader 10+ 次，每次触发选举，验证：
- 每次选举只有 1 个 candidate 获得 witness 投票
- PD 中始终只有 1 个 leader
- 无 split brain

**方案**（不需要 Go 代码，可用 bash 脚本 + PD API 验证）：

```bash
for i in {1..10}; do
    # 1. 找出当前 leader
    leader_store=$(curl -s http://127.0.0.1:2379/pd/api/v1/regions/111 | python3 -c "import sys,json; print(json.load(sys.stdin)['leader']['store_id'])")
    
    # 2. 找出该 store 的 PID
    pid=$(ps aux | grep "tikv-server.*--addr=127.0.0.1:2016[0-9]" | grep -v grep | awk '{print $2}')
    
    # 3. Kill leader
    kill -9 $pid
    
    # 4. 等待选举完成（新 leader 出现）
    sleep 5
    
    # 5. 验证只有 1 个 leader
    # 通过 PD API 检查所有 region 的 leader
    
    # 6. 重启被杀的 TiKV
    # 用保存的参数重启
    
    # 7. 等待恢复
    sleep 10
done
```

**验证条件**：所有 region 在任意时刻只有一个 leader（通过 PD API `/pd/api/v1/regions` 检查每个 region 的 leader）。

### L3-3: Cascade Failure

**目标**：
1. Kill voter A (follower) → 降级完成（另一个 voter + witness 形成 quorum）
2. Kill voter B (剩余 voter) → 集群不可用
3. 验证：写入超时，但**无 split brain**
4. Restart B → 恢复可用
5. Restart A → 回到 2F1A

**方案**（bash + PD API）：

```bash
# Phase 1: Kill follower
kill -9 $(pid_of_follower_tikv)
sleep 15  # 等待降级完成

# 验证：leader 还存在（另一个 voter + witness 形成 quorum）
leader=$(curl -s .../regions/111 | jq '.leader.store_id')
echo "Leader after kill: $leader"

# Phase 2: Kill remaining voter
kill -9 $(pid_of_remaining_voter)
sleep 10

# 验证：集群不可用（写入超时）
# 但 PD 中不应有多个 leader

# Phase 3: Restart B
restart_tikv_with_addr "127.0.0.1:20170" ...
sleep 20

# 验证：集群恢复可用（1 voter + witness 可形成 quorum）
# 但还差一个 voter → 仍然是降级态

# Phase 4: Restart A
restart_tikv_with_addr "127.0.0.1:20160" ...
sleep 20

# 验证：回到 2F1A，读写正常
```

## Acceptance
1. L3-4: 连续 10 次 kill leader → 每次选举后 PD 中只有一个 leader
2. L3-3: 级联失败三阶段（不可用→恢复→回到 2F1A）全部通过
3. 测试报告记录每次 election 的耗时和结果