# Spec: Phase 4 — L3 Real Cluster Fault Injection Testing

## Goal
在真实多进程集群（MinIO + PD + TiKV + TiDB）上执行 2F1A 故障注入测试，验证降级/恢复/分区/级联失败等场景的正确性和不变量。

## Source
Design doc: `docs/design/2f1a-test-design.md` §L3

## Environment
- 集群：MinIO(:9000) + PD(:2379) + 2 TiKV(:20160,:20170) + TiDB(:4000)
- 当前配置：2F（2 voter, 0 witness）— 需先转为 2F1A
- 所有进程在同一台 Linux 机器上

## Acceptance Criteria

### L1 — Structural
- [ ] PD placement rule 配置为 2F1A（count=2, is_witness=true），witness peer 成功上线 — Verify: `curl -s http://127.0.0.1:2379/pd/api/v1/regions | python3 -c "import sys,json; d=json.load(sys.stdin); print(sum(1 for r in d['regions'] for p in r['peers'] if p.get('is_witness',False)))"` 输出 > 0
- [ ] Go 测试程序 `tests/chaos/chaos-test` 编译通过 — Verify: `cd tests/chaos && go build -o chaos-test .`
- [ ] Go 测试程序支持 `--workload counter,bank` 和 `--nemesis kill,partition` — Verify: `./chaos-test --help` 显示参数

### L2 — Behavioral
- [ ] **L3-2 (★P0)**: Kill 1 TiKV → 集群持续可用（写入不中断）— Verify: Kill TiKV-0, 用 client-go Counter workload 验证写入正常，恢复后 counter 最终值正确
- [ ] **L3-4 (★P0)**: 连续 10+ 次选举无 split brain — Verify: 每次选举后 PD 中只有 1 个 leader（`curl -s .../regions/111 | jq .leader.id` 稳定）
- [ ] **L3-3 (P1)**: 级联失败（kill A → 降级 → kill B）→ 集群不可用但安全（不脑裂）— Verify: 写入超时，但 PD 状态无 split brain
- [ ] **L3-1 (★P0)**: Counter + Bank workload 在随机 kill 下运行 1h，所有不变量不被违反 — Verify: counter 最终值 == M, bank 总额 == K*100
- [ ] **L3-5 (P1)**: 24h 稳定性无 panic/OOM — Verify: TiKV log 中无 panic/assert

## Constraints
- **禁止** `rm -rf ~/project/cloud-storage-engine/` 或任何破坏源代码的操作
- **禁止** `git reset --hard` / `git push --force` / `tmux kill-server`
- Kill TiKV 使用 `kill -9 <pid>`，不用 pkill -f（避免误杀）
- iptables 操作后必须恢复（`-D` 规则），使用 cleanup trap
- 测试 Go 程序用 `github.com/tikv/client-go/v2`，不依赖 TiDB SQL 层
- 不要并行跑多个 `cargo` 命令（锁冲突）
- 集群配置通过 PD HTTP API 修改，不直接改 etcd

## Tasks (Phase 4)

| Task | Name | Description | Files | Size |
|------|------|-------------|-------|------|
| T1 | 2F1A 集群配置 | 通过 PD API 将 2F 转为 2F1A，验证 witness peer 上线 | - | S |
| T2 | 手动故障注入 (bash) | Kill/restart TiKV、iptables 分区、级联失败 — bash 脚本 + PD API 验证 | `tests/chaos/manual/` 目录下脚本 | M |
| T3 | L3 Chaos Framework (Go) | Go 程序框架：cluster mgmt、workload runner、nemesis、checker | `tests/chaos/*.go` | L |
| T4 | Counter + Bank workload | 实现 L3-W1/W2 workload，配合 KillNemesis 运行 | `tests/chaos/*.go` | M |
| T5 | CAS safety + 级联失败 | L3-4 重复选举 + L3-3 级联失败，用 real etcd 验证 | `tests/chaos/*.go` | M |

## Out of Scope
- L3-W3 Set workload（复杂度高，用 Counter 已覆盖 monotonic 不变量）
- L3-W4 Heap workload（高级语义，非核心）
- I1-I3 版本兼容性测试（需旧版本 binary）
- D4 region merge 测试（需复杂基础设施，L3 不涉及）
- TiDB SQL 层测试（client-go 直连 PD+TiKV，不部署 TiDB）
- 性能基准测试（2F1A 是 HA 特性，非性能优化）