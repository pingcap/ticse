# Evaluation: T1 — Cluster Lifecycle Management

你是代码审查员。请验证以下任务的完成质量。

## 验收标准

### AC1: ManagedCluster 实现
- [ ] `tests/chaos/managed_cluster.go` 存在
- [ ] ManagedCluster struct 有所有必需字段 (pdBin, tikvBin, tidbBin, minioBin, mcBin, dataDir, ports, processes, *Cluster)
- [ ] Start() 方法按正确顺序启动：MinIO → PD → TiKV×N → TiDB → 2F1A 配置
- [ ] Stop() 方法逆序 kill 所有进程 + 清理数据目录
- [ ] 端口使用 freePort() 动态分配，不硬编码
- [ ] 2F1A 配置正确：POST /pd/api/v1/config/schedule {"enable-witness":"true"} + POST /pd/api/v1/config/rule {witness rule}

### AC2: tikv_args.go 无硬编码路径
- [ ] 没有 tikvConfDir, tikvDataBase, tikvBasePort 常量
- [ ] GetStoreArgsFromProc 从 /proc/<PID>/cmdline 读取参数
- [ ] FindTiKVPids 保持不变

### AC3: main.go --managed flag
- [ ] --managed flag 存在
- [ ] --pd-bin, --tidb-bin, --minio-bin, --mc-bin flags 存在
- [ ] managed 模式：验证 binary 路径 → 启动集群 → 运行 → defer Stop()
- [ ] attach 模式：行为不变

### AC4: 退出码规范
- [ ] 环境错误 → os.Exit(2)
- [ ] 不变量 fail → os.Exit(1)
- [ ] log.Fatalf 已被替换

### AC5: 代码质量
- [ ] go build 通过
- [ ] gofmt -s -w 通过
- [ ] go vet 通过
- [ ] 代码有合理的注释
- [ ] 无 unused imports

## 操作步骤

1. 读 `tests/chaos/managed_cluster.go`
2. 读 `tests/chaos/tikv_args.go`
3. 读 `tests/chaos/main.go`
4. 读 `tests/chaos/cluster.go`（确认未破坏）
5. 运行：`cd /home/genius/project/cloud-storage-engine/tests/chaos && go build -o /dev/null . && gofmt -s -d *.go && go vet ./...`
6. 将评估报告写入 `/home/genius/project/cloud-storage-engine/.pge/eval-gap-t1.md`

## 评估报告格式

```markdown
# Eval: gap-t1 — Cluster Lifecycle

## Verdict: PASS / FAIL

## Checklist

| Criterion | Status | Notes |
|-----------|--------|-------|
| ManagedCluster struct | ✅/❌ | ... |
| Start() method | ✅/❌ | ... |
| ... | ... | ... |

## Issues Found (if any)
1. [severity] description
```