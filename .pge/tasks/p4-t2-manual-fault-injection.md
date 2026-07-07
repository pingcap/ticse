# Task: T2 — 手动故障注入 (bash 脚本)

## Goal
编写一组 bash 脚本，对 2F1A 集群执行手动故障注入测试，验证降级/恢复/分区/级联失败场景。每个脚本独立可运行，通过 PD API 自动验证结果。

## Files (scope)
新建 `tests/chaos/manual/` 目录，包含以下脚本：

- `tests/chaos/manual/kill-voter.sh` — 杀掉一个 TiKV voter，验证降级
- `tests/chaos/manual/restart-voter.sh` — 重启被杀的 TiKV，验证恢复
- `tests/chaos/manual/partition.sh` — iptables 隔离一个 TiKV，验证分区
- `tests/chaos/manual/cascade-failure.sh` — kill A → wait → kill B，验证级联失败
- `tests/chaos/manual/lib.sh` — 公共函数（get_tikv_pids, wait_for_store_up, check_region_health 等）

## Estimated Size
M (~200 行 shell)

## Dependencies
- T1: 2F1A 集群已配置运行

## 场景

### S1: Kill Follower → 降级可用
1. 找出 TiKV-0 和 TiKV-1 中谁是 follower（不是 leader 的那个）
2. `kill -9 <follower_tikv_pid>`
3. 验证：PD 检测到 store down → leader 继续服务
4. 验证：写入一条数据（通过 TiDB SQL 或 PD tso + raw put）
5. 验证：降级态读写正常

### S2: Kill Leader → Witness 投票选新 Leader
1. 找出当前 leader store
2. `kill -9 <leader_tikv_pid>`
3. 验证：剩余 voter 通过 witness 投票成为新 leader
4. 验证：写入继续

### S3: Restart → 恢复 2F1A
1. 重启被杀掉的 TiKV（`<tikv-bin> <original-args>`）
2. 验证：region 恢复 2F1A 配置（2 voter + 1 witness）
3. 验证：该 TiKV 上的 peer 追上日志

### S4: iptables 分区
1. 用 iptables 隔离 TiKV-0 的网络（drop 端口 20160 的入站流量）
2. 验证：被隔离方无法选举/服务
3. 恢复 iptables 规则
4. 验证：集群收敛

### S5: 级联失败
1. Kill TiKV-A (follower) → 降级
2. Wait 确认降级完成
3. Kill TiKV-B (剩余 voter) → 集群不可用
4. 验证：写入超时，但**无 split brain**（PD 中无多个 leader）
5. Restart TiKV-B → 恢复一个 voter
6. 验证：集群恢复可用

## Acceptance
1. 每个脚本可独立运行：`bash tests/chaos/manual/kill-voter.sh`
2. S1-S3 全通过：降级→可用→恢复→2F1A
3. S4 分区后不脑裂，恢复后收敛
4. S5 级联失败后集群不可用但不脑裂，恢复后可用
5. 所有脚本运行后集群仍正常运行（cleanup 完整）
6. iptables 修改使用 trap 保证恢复，不留脏规则