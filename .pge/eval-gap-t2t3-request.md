# Evaluation: T2+T3 — Set Workload + Partition/Pause Nemesis

你是代码审查员。验证以下任务的完成质量。

## 验收标准

### Set Workload (T2)
- [ ] `tests/chaos/workload_set.go` 存在
- [ ] SetWorkload 实现 Workload 接口 (Name + Run)
- [ ] Run 使用原子计数器生成唯一 key
- [ ] Run 记录已确认写入到 sync.Map
- [ ] Run 最后验证所有已确认写入可读（reporter.RecordCheck("set_final", ...)）
- [ ] main.go workload switch 中有 "set" case

### PauseNemesis (T3)
- [ ] PauseNemesis struct 存在，有 Target 字段
- [ ] Name() 返回 "pause"
- [ ] Inject 使用 syscall.Kill(pid, SIGSTOP) + sleep + SIGCONT
- [ ] Inject 等待 store 恢复 + region consistency

### PartitionNemesis (T3)
- [ ] PartitionNemesis struct 存在，有 Target 字段
- [ ] Name() 返回 "partition"
- [ ] Inject 使用 iptables 规则阻断端口
- [ ] iptables 规则有 defer cleanup
- [ ] iptables 失败时优雅降级（warning + return nil）
- [ ] sleep 时间 10-30s 随机

### main.go 集成
- [ ] nemesis switch 中有 "pause" 和 "partition" case

### 代码质量
- [ ] go build 通过
- [ ] gofmt -s 通过
- [ ] go vet 通过
- [ ] KillNemesis 行为未被修改

## 操作步骤

1. 读 `tests/chaos/workload_set.go`
2. 读 `tests/chaos/nemesis.go`（重点看 PauseNemesis, PartitionNemesis, selectTargetStore）
3. 读 `tests/chaos/main.go`（确认 set/pause/partition case 存在）
4. 运行：`cd /home/genius/project/cloud-storage-engine/tests/chaos && go build -o /dev/null . && gofmt -s -d *.go && go vet ./...`
5. 将评估报告写入 `/home/genius/project/cloud-storage-engine/.pge/eval-gap-t2t3.md`

## 评估报告格式

```markdown
# Eval: gap-t2t3 — Set Workload + Nemesis

## Verdict: PASS / FAIL

## Checklist
| Criterion | Status | Notes |
|-----------|--------|-------|
| ... | ✅/❌ | ... |

## Issues Found (if any)
```